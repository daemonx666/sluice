"""Opt-in loopback-only PostgreSQL shared resource acceptance.

Requires TEST_PG_DSN and psql in PATH. Creates unique schemas in a disposable
local database; schemas are intentionally not deleted by this test.
"""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import hmac
import http.client
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import deployments as deploy_fixture
import distributed_traffic as redis_fixture
from gateway_e2e import BINARY, ROOT, free_port
import response_context as responses_fixture
import gemini_cache as gemini_fixture
import video_jobs as video_fixture

CALLER_A = "shared-resource-caller-a"
CALLER_B = "shared-resource-caller-b"
ACCOUNT_A = "shared-resource-account-a"
ACCOUNT_B = "shared-resource-account-b"
S3_ACCESS = "SLUICELOCALACCESS"
S3_SECRET = "sluice-local-fixture-secret"
S3_SESSION = "sluice-local-fixture-token"
DEPLOY_OPERATOR = "sluice-local-deployment-operator"


class HeldResponses(responses_fixture.Upstream):
    def do_POST(self):
        if self.server.hold_request.is_set():
            self.server.continuation_started.set()
            self.server.release_continuation.wait(timeout=5)
        super().do_POST()

    def do_DELETE(self):
        self.server.delete_started.set()
        super().do_DELETE()


class S3Mock(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def signed(self, body):
        auth = self.headers.get("Authorization", "")
        if not auth.startswith("AWS4-HMAC-SHA256 "):
            return False
        fields = dict(item.strip().split("=", 1) for item in auth.split(" ", 1)[1].split(","))
        access, date, region, service, terminal = fields["Credential"].split("/")
        if (access, region, service, terminal) != (S3_ACCESS, "us-east-1", "s3", "aws4_request"):
            return False
        names = fields["SignedHeaders"]
        required = {"host", "x-amz-date", "x-amz-content-sha256", "x-amz-security-token"}
        if self.command == "PUT":
            required.update({"if-none-match", "x-amz-meta-sluice-expires-at", "content-type"})
        if not required <= set(names.split(";")) or self.headers.get("x-amz-security-token") != S3_SESSION:
            return False
        digest = hashlib.sha256(body).hexdigest()
        if self.headers.get("x-amz-content-sha256") != digest:
            return False
        headers = "".join(f"{name}:{self.headers[name].strip()}\n" for name in names.split(";"))
        canonical = "\n".join((self.command, self.path, "", headers, names, digest))
        scope = "/".join((date, region, service, terminal))
        to_sign = "\n".join(("AWS4-HMAC-SHA256", self.headers["x-amz-date"], scope,
                              hashlib.sha256(canonical.encode()).hexdigest()))
        signing_key = ("AWS4" + S3_SECRET).encode()
        for part in (date, region, service, terminal):
            signing_key = hmac.digest(signing_key, part.encode(), "sha256")
        return hmac.compare_digest(fields["Signature"], hmac.digest(signing_key, to_sign.encode(), "sha256").hex())

    def serve_object(self):
        payload = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        valid = self.signed(payload)
        with self.server.lock:
            self.server.calls.append((self.command, self.path, valid))
            if not valid or self.server.denied:
                status, obj = 403, None
            elif self.command == "PUT":
                if self.path in self.server.objects or self.headers.get("If-None-Match") != "*":
                    status, obj = 412, None
                else:
                    self.server.objects[self.path] = (payload, self.headers["Content-Type"],
                                                     self.headers["x-amz-meta-sluice-expires-at"])
                    status, obj = 200, None
            else:
                obj = self.server.objects.get(self.path)
                status = 200 if obj else 404
        if self.command == "GET" and self.server.hold_get.is_set():
            self.server.get_entered.set()
            self.server.release_get.wait(timeout=5)
        self.send_response(status)
        if obj:
            body, mime, expiry = obj
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Content-Type", mime)
            self.send_header("x-amz-meta-sluice-expires-at", expiry)
        else:
            self.send_header("Content-Length", "0")
        self.end_headers()
        if obj and self.command == "GET":
            self.wfile.write(body)

    do_GET = do_HEAD = do_PUT = serve_object


class PostgresResources(unittest.TestCase):
    start_redis = redis_fixture.LocalRedis.start_redis
    stop_redis = redis_fixture.LocalRedis.stop_redis

    def setUp(self):
        dsn = os.environ.get("TEST_PG_DSN")
        psql = shutil.which("psql")
        if not dsn or not psql:
            self.skipTest("TEST_PG_DSN and psql are required")
        parsed = urlsplit(dsn)
        if parsed.scheme not in ("postgres", "postgresql") or parsed.hostname not in ("127.0.0.1", "localhost", "::1"):
            self.skipTest("TEST_PG_DSN must be a loopback PostgreSQL URL")
        params = parse_qsl(parsed.query, keep_blank_values=True)
        if any(k in ("options", "host", "hostaddr", "service") for k, _ in params):
            self.skipTest("TEST_PG_DSN must not override host or search_path")
        schema = "sluice_test_" + uuid.uuid4().hex
        result = subprocess.run([psql, dsn, "-X", "-v", "ON_ERROR_STOP=1", "-c", f'CREATE SCHEMA "{schema}"'],
                                capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 0, "could not create isolated schema")
        params = [(k, v) for k, v in params if k != "sslmode"]
        params.extend([("sslmode", "disable"), ("options", "-csearch_path=" + schema)])
        self.dsn = urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urlencode(params), parsed.fragment))
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.start_redis()
        self.responses = self.start_mock(HeldResponses)
        self.responses.hold_request = threading.Event()
        self.responses.continuation_started = threading.Event()
        self.responses.release_continuation = threading.Event()
        self.responses.delete_started = threading.Event()
        self.addCleanup(self.responses.release_continuation.set)
        self.responses.responses = {}
        self.responses.unavailable = set()
        self.gemini = self.start_mock(gemini_fixture.GeminiMock)
        self.gemini.expire_seconds = 3600
        self.video = self.start_mock(video_fixture.SeedanceMock)
        self.video.mode = "ok"
        self.video.job_status = "queued"
        self.video.artifact_url = video_fixture.ARTIFACT
        self.object_store = None
        if self._testMethodName == "test_private_object_content_is_shared_without_upstream_or_credential_leaks":
            self.object_store = self.start_mock(S3Mock)
            self.object_store.objects = {}
            self.object_store.denied = False
            self.object_store.hold_get = threading.Event()
            self.object_store.get_entered = threading.Event()
            self.object_store.release_get = threading.Event()
            self.video.artifact_mode = "normal"
        self.deployment = None
        if self._testMethodName == "test_shared_deployment_queue_dispatches_once":
            self.deployment = self.start_mock(deploy_fixture.ModelServer)
            self.deployment.redirect = False
            self.deployment.hold_mutations = threading.Event()
            self.deployment.mutation_entered = threading.Event()
            self.deployment.release_mutation = threading.Event()
            self.addCleanup(self.deployment.release_mutation.set)
        self.procs = []
        self.logs = []
        self.configs = {}
        self.addCleanup(self.stop_gateways)
        namespace = "resource-" + uuid.uuid4().hex
        self.ports = [self.start_gateway(namespace), self.start_gateway(namespace)]

    def start_mock(self, handler):
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        server.daemon_threads = True
        server.lock = threading.Lock()
        server.calls = []
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server

    def stop_gateways(self):
        for proc in self.procs:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=3)
        for log in self.logs:
            log.close()

    def start_gateway(self, namespace, *, local_resources=False):
        port = free_port()
        path = self.root / f"config-{port}.toml"
        self.configs[port] = path
        response_storage = ("path = " + json.dumps(str(self.root / "source-responses.sqlite"))) if local_resources else "shared_postgres = true"
        gemini_storage = ("path = " + json.dumps(str(self.root / "source-gemini.sqlite"))) if local_resources else "shared_postgres = true"
        jobs_storage = ("path = " + json.dumps(str(self.root / "source-jobs.sqlite"))) if local_resources else "shared_postgres = true"
        artifact = ""
        if self.object_store:
            artifact = f'''
[media_jobs.artifact_download]
max_bytes = 1048576
[media_jobs.artifact_download.egress]
allowed_hosts = ["127.0.0.1"]
allow_http = true
allow_private = true
[media_jobs.artifact_download.retention_s3]
endpoint = "http://127.0.0.1:{self.object_store.server_address[1]}"
bucket = "test-private"
prefix = "sluice/integration"
ttl_secs = 60
[media_jobs.artifact_download.retention_s3.credential]
type = "aws_sigv4"
region = "us-east-1"
service = "s3"
access_key_env = "RESOURCE_S3_ACCESS"
secret_key_env = "RESOURCE_S3_SECRET"
session_token_env = "RESOURCE_S3_SESSION"
[media_jobs.artifact_download.retention_s3.egress]
allowed_hosts = ["127.0.0.1"]
allow_http = true
allow_private = true
'''
        deployment = ""
        if self.deployment:
            deployment = f'''
[management.admins.operator]
key_env = "RESOURCE_DEPLOY_OPERATOR"
role = "operator"
[deployment_jobs]
shared_postgres = true
[egress]
allowed_hosts = ["127.0.0.1"]
allow_http = true
allow_private = true
[deployments.ollama]
base_url = "http://127.0.0.1:{self.deployment.server_address[1]}"
managed_models = ["gemma4"]
'''
        announcements = ""
        if self._testMethodName == "test_announcement_read_receipts_are_shared_and_caller_scoped":
            announcements = '''
[[portal_announcements]]
title = "shared-public"
body = "available to both"
[[portal_announcements]]
title = "private-to-a"
body = "available only to a"
callers = ["a"]
[[portal_announcements]]
title = "expired-private"
body = "no longer visible"
callers = ["a"]
ends_at = 1
'''
        path.write_text(f'''listen = "127.0.0.1:{port}"
{announcements}
[distributed_traffic]
url_env = "RESOURCE_REDIS"
namespace = "{namespace}"
node_id = "node-{port}"
[usage]
backend = "postgres"
postgres_url_env = "TEST_PG_DSN"
[response_store]
{response_storage}
[gemini_cache]
{gemini_storage}
ttl_secs = 7200
[media_jobs]
{jobs_storage}
ttl_secs = 86400
{artifact}
{deployment}
[models]
chat = [{{ upstream = "responses", model = "real" }}]
gemini = [{{ upstream = "gemini", model = "vendor-model" }}]
video = [{{ upstream = "seedance", model = "video-real" }}]
[upstreams.responses]
base_url = "http://127.0.0.1:{self.responses.server_address[1]}/v1"
[upstreams.responses.accounts]
a = "RESOURCE_ACCOUNT_A"
b = "RESOURCE_ACCOUNT_B"
[upstreams.responses.models.real]
protocols = ["responses"]
inputs = ["text"]
tools = true
streaming = true
[upstreams.gemini]
base_url = "http://127.0.0.1:{self.gemini.server_address[1]}/v1beta"
[upstreams.gemini.accounts]
a = "RESOURCE_ACCOUNT_A"
b = "RESOURCE_ACCOUNT_B"
[upstreams.gemini.models.vendor-model]
protocols = ["gemini"]
inputs = ["text"]
tools = true
streaming = true
[upstreams.seedance]
base_url = "http://127.0.0.1:{self.video.server_address[1]}/api/v3"
[upstreams.seedance.accounts]
a = "RESOURCE_ACCOUNT_A"
b = "RESOURCE_ACCOUNT_B"
[upstreams.seedance.models.video-real]
protocols = ["video_jobs"]
inputs = ["text"]
tools = false
streaming = false
[callers.a]
key_env = "RESOURCE_CALLER_A"
models = ["chat", "gemini", "video"]
[callers.b]
key_env = "RESOURCE_CALLER_B"
models = ["chat", "gemini", "video"]
''')
        env = dict(os.environ, SLUICE_CONFIG=str(path), TEST_PG_DSN=self.dsn,
                   RESOURCE_REDIS=f"redis://127.0.0.1:{self.redis_port}/0",
                   RESOURCE_CALLER_A=CALLER_A, RESOURCE_CALLER_B=CALLER_B,
                   RESOURCE_ACCOUNT_A=ACCOUNT_A, RESOURCE_ACCOUNT_B=ACCOUNT_B,
                   RESOURCE_S3_ACCESS=S3_ACCESS, RESOURCE_S3_SECRET=S3_SECRET,
                   RESOURCE_S3_SESSION=S3_SESSION, RESOURCE_DEPLOY_OPERATOR=DEPLOY_OPERATOR)
        log = open(self.root / f"gateway-{port}.log", "w+")
        self.logs.append(log)
        proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=log, stderr=log)
        self.procs.append(proc)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                log.flush()
                log.seek(0)
                self.fail("gateway exited: " + log.read())
            try:
                if self.request(port, "GET", "/readyz", key=None)[0] == 200:
                    return port
            except OSError:
                time.sleep(0.05)
        self.fail("gateway readiness timed out")

    def request(self, port, method, path, body=None, key=CALLER_A, idem=None):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        headers = {} if key is None else {"Authorization": "Bearer " + key}
        if idem is not None:
            headers["Idempotency-Key"] = idem
        payload = None if body is None else json.dumps(body).encode()
        if payload is not None:
            headers["Content-Type"] = "application/json"
        try:
            conn.request(method, path, payload, headers)
            response = conn.getresponse()
            return response.status, response.read()
        finally:
            conn.close()

    @staticmethod
    def calls(server):
        with server.lock:
            return list(server.calls)

    def cli(self, config, *arguments):
        env = dict(os.environ, SLUICE_CONFIG=str(config), TEST_PG_DSN=self.dsn,
                   RESOURCE_REDIS=f"redis://127.0.0.1:{self.redis_port}/0",
                   RESOURCE_CALLER_A=CALLER_A, RESOURCE_CALLER_B=CALLER_B,
                   RESOURCE_ACCOUNT_A=ACCOUNT_A, RESOURCE_ACCOUNT_B=ACCOUNT_B)
        return subprocess.run([str(BINARY), *map(str, arguments)], cwd=ROOT, env=env,
                              capture_output=True, timeout=30)

    def test_announcement_read_receipts_are_shared_and_caller_scoped(self):
        first, second = self.ports

        def announcements(port, key):
            status, raw = self.request(port, "GET", "/portal/announcements", key=key)
            self.assertEqual(status, 200, raw)
            return json.loads(raw)["data"]

        anonymous = announcements(first, None)
        self.assertEqual(anonymous, [{"title": "shared-public", "body": "available to both"}])
        a = announcements(first, CALLER_A)
        self.assertEqual([row["title"] for row in a], ["shared-public", "private-to-a"])
        for row in a:
            self.assertRegex(row["id"], r"^[0-9a-f]{64}$")
            self.assertIs(row["read"], False)
        public_id, private_id = (row["id"] for row in a)
        public_path = "/portal/announcements/" + public_id + "/read"
        private_path = "/portal/announcements/" + private_id + "/read"
        self.assertEqual(self.request(first, "POST", private_path, key=CALLER_B)[0], 404)
        self.assertEqual(self.request(first, "POST", public_path, key=None)[0], 401)
        for _ in range(2):
            status, raw = self.request(first, "POST", public_path, key=CALLER_A)
            self.assertEqual(status, 200, raw)
            self.assertEqual(json.loads(raw), {"id": public_id, "read": True})
        a_other_node = announcements(second, CALLER_A)
        self.assertEqual([(row["id"], row["read"]) for row in a_other_node],
                         [(public_id, True), (private_id, False)])
        b = announcements(second, CALLER_B)
        self.assertEqual([(row["id"], row["read"]) for row in b], [(public_id, False)])
        self.assertEqual(self.request(second, "POST", private_path, key=CALLER_A)[0], 200)
        self.assertTrue(announcements(first, CALLER_A)[1]["read"])
        self.assertFalse(announcements(first, CALLER_B)[0]["read"])

    def test_shared_deployment_queue_dispatches_once(self):
        self.deployment.hold_mutations.set()
        endpoint = "/admin/v1/model-deployments/ollama/pull/jobs"
        payload = {"model": "gemma4"}
        gate = threading.Barrier(2)

        def submit(port):
            gate.wait(timeout=4)
            return self.request(port, "POST", endpoint, payload, key=DEPLOY_OPERATOR, idem="deploy-once")

        try:
            with ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(submit, self.ports))
            self.assertTrue(all(status == 202 for status, _ in results), results)
            jobs = [json.loads(raw)["job"] for _, raw in results]
            self.assertEqual(jobs[0]["id"], jobs[1]["id"])
            self.assertTrue(self.deployment.mutation_entered.wait(timeout=4))
            status_path = "/admin/v1/deployment-jobs/" + jobs[0]["id"]
            for port in self.ports:
                status, raw = self.request(port, "GET", status_path, key=DEPLOY_OPERATOR)
                self.assertEqual(status, 200, raw)
                self.assertEqual(json.loads(raw)["job"]["state"], "running")
            self.assertEqual(self.request(
                self.ports[1], "POST", endpoint, payload, key=DEPLOY_OPERATOR, idem="another")[0], 409)
        finally:
            self.deployment.release_mutation.set()
        deadline = time.monotonic() + 6
        while time.monotonic() < deadline:
            status, raw = self.request(self.ports[1], "GET", status_path, key=DEPLOY_OPERATOR)
            self.assertEqual(status, 200, raw)
            if json.loads(raw)["job"]["state"] == "succeeded":
                break
            time.sleep(0.1)
        else:
            self.fail("deployment job did not complete")
        upstream = self.calls(self.deployment)
        self.assertEqual([(method, path, body) for method, path, _, body in upstream],
                         [("POST", "/api/pull", {"model": "gemma4", "stream": False})])

    def test_private_object_content_is_shared_without_upstream_or_credential_leaks(self):
        first, second = self.ports
        body = {"model": "video", "content": [{"type": "text", "text": "a small bird"}]}
        status, raw = self.request(first, "POST", "/v1/media/jobs", body, idem="object-video")
        self.assertEqual(status, 202, raw)
        job = json.loads(raw)["id"]
        base = "/v1/media/jobs/" + job
        self.video.job_status = "succeeded"
        self.video.artifact_url = f"http://127.0.0.1:{self.video.server_address[1]}/cdn/video"
        self.assertEqual(self.request(second, "GET", base + "/content", key=CALLER_B)[0], 404)
        self.assertEqual(self.calls(self.object_store), [])
        self.assertEqual(self.request(first, "GET", base + "/content"), (200, video_fixture.VIDEO))

        barrier = threading.Barrier(2)
        def retain(port):
            barrier.wait(timeout=5)
            return self.request(port, "POST", base + "/artifact/retain")
        with ThreadPoolExecutor(max_workers=2) as pool:
            result = list(pool.map(retain, self.ports))
        for status, raw in result:
            self.assertEqual(status, 200, raw)
            data = json.loads(raw)
            self.assertEqual(set(data), {"id", "content_type", "size_bytes", "expires_at"})
            self.assertEqual((data["id"], data["content_type"], data["size_bytes"]),
                             (job, "video/mp4", len(video_fixture.VIDEO)))
        self.assertEqual(result[0], result[1])
        key = "/test-private/sluice/integration/" + job
        signed_calls = self.calls(self.object_store)
        self.assertTrue(all(path == key and valid for _, path, valid in signed_calls), signed_calls)
        self.assertEqual(sum(method == "PUT" for method, _, _ in signed_calls), 1)
        video_calls = self.calls(self.video)
        self.assertTrue(all(call[2] is None for call in video_calls if call[1] == "/cdn/video"))
        self.assertEqual(self.request(second, "GET", base + "/content"), (200, video_fixture.VIDEO))
        self.assertEqual(self.request(second, "POST", base + "/artifact/retain", key=CALLER_B)[0], 404)
        self.assertEqual(self.calls(self.video), video_calls)
        self.object_store.hold_get.set()
        with ThreadPoolExecutor(max_workers=1) as pool:
            held = pool.submit(self.request, second, "GET", base + "/content")
            try:
                self.assertTrue(self.object_store.get_entered.wait(timeout=3))
                redis = [shutil.which("redis-cli") or "redis-cli", "-h", "127.0.0.1",
                         "-p", str(self.redis_port), "--raw"]
                leases = subprocess.check_output(
                    [*redis, "--scan", "--pattern", "sluice:*:managed-resource:*:lease"],
                    text=True, timeout=3).splitlines()
                self.assertEqual(len(leases), 1, leases)
                expired = subprocess.check_output([*redis, "PEXPIRE", leases[0], "0"],
                                                  text=True, timeout=3)
                self.assertEqual(expired.strip(), "1")
            finally:
                self.object_store.hold_get.clear()
                self.object_store.release_get.set()
            status, raw = held.result(timeout=8)
            self.assertEqual(status, 503, raw)
            self.assertIn(b"resource_lease_unavailable", raw)
            self.assertNotIn(video_fixture.VIDEO, raw)
        with self.object_store.lock:
            self.object_store.denied = True
        status, raw = self.request(second, "GET", base + "/content")
        self.assertEqual(status, 503, raw)
        self.assertNotIn(S3_ACCESS.encode(), raw)
        with self.object_store.lock:
            self.object_store.denied = False
            data, mime, _ = self.object_store.objects[key]
            self.object_store.objects[key] = (data, mime, "0")
        self.assertEqual(self.request(second, "GET", base + "/content")[0], 410)
        self.assertEqual(self.calls(self.video), video_calls)

    def test_local_resource_snapshots_migrate_and_retry_without_duplicate_submission(self):
        target_config = self.configs[self.ports[0]]
        source = self.start_gateway("resource-source-" + uuid.uuid4().hex, local_resources=True)
        source_config = self.configs[source]
        response_body = {"model": "chat", "input": "hello", "store": True}
        status, raw = self.request(source, "POST", "/v1/responses", response_body)
        self.assertEqual(status, 200, raw)
        response_id = json.loads(raw)["id"]
        self.assertTrue(response_id.startswith("resp_sluice_"))
        response_call = self.calls(self.responses)[-1]
        cache_body = {"model": "models/gemini", "displayName": "local-cache", "ttl": "3600s",
                      "contents": [{"role": "user", "parts": [{"text": "context"}]}]}
        status, raw = self.request(source, "POST", gemini_fixture.PREFIX, cache_body)
        self.assertEqual(status, 200, raw)
        cache_name = json.loads(raw)["name"]
        self.assertRegex(cache_name, r"^cachedContents/sluice_[0-9a-f]{32}$")
        cache_call = self.calls(self.gemini)[-1]
        job_body = {"model": "video", "content": [{"type": "text", "text": "a small bird"}]}
        status, raw = self.request(source, "POST", "/v1/media/jobs", job_body, idem="migration-video")
        self.assertEqual(status, 202, raw)
        job_id = json.loads(raw)["id"]
        self.assertTrue(job_id.startswith("job_sluice_"))
        video_call = self.calls(self.video)[-1]
        self.stop_gateways()
        self.procs = []
        self.logs = []
        source_files = [self.root / name for name in ("source-responses.sqlite", "source-gemini.sqlite", "source-jobs.sqlite")]
        before = [hashlib.sha256(path.read_bytes()).digest() for path in source_files]
        snapshot = self.root / "resource-snapshot"
        result = self.cli(source_config, "backup-resources", snapshot)
        self.assertEqual(result.returncode, 0, result.stderr.decode(errors="replace"))
        self.assertEqual([hashlib.sha256(path.read_bytes()).digest() for path in source_files], before)
        files = (("responses", "responses.sqlite"), ("gemini-cache", "gemini-cache.sqlite"),
                 ("media-jobs", "media-jobs.sqlite"))
        for kind, filename in files:
            with self.subTest(kind=kind):
                saved = snapshot / filename
                self.assertTrue(saved.is_file(), saved)
                snapshot_hash = hashlib.sha256(saved.read_bytes()).digest()
                for _ in range(2):
                    result = self.cli(target_config, "migrate-resource-postgres", kind, saved)
                    self.assertEqual(result.returncode, 0, result.stderr.decode(errors="replace"))
                    self.assertEqual(hashlib.sha256(saved.read_bytes()).digest(), snapshot_hash)
        self.assertEqual([hashlib.sha256(path.read_bytes()).digest() for path in source_files], before)
        target_namespace = "resource-target-" + uuid.uuid4().hex
        first = self.start_gateway(target_namespace)
        second = self.start_gateway(target_namespace)
        status, raw = self.request(second, "POST", "/v1/responses", {**response_body, "previous_response_id": response_id})
        self.assertEqual(status, 200, raw)
        self.assertNotIn(b"resp_provider_", raw)
        self.assertEqual(self.calls(self.responses)[-1][1], response_call[1])
        self.assertEqual(self.calls(self.responses)[-1][2]["previous_response_id"], "resp_provider_1")
        generate = {"contents": [{"role": "user", "parts": [{"text": "hello"}]}], "cachedContent": cache_name}
        status, raw = self.request(second, "POST", "/v1beta/models/gemini:generateContent", generate)
        self.assertEqual(status, 200, raw)
        self.assertNotIn(gemini_fixture.VENDOR.encode(), raw)
        self.assertEqual(self.calls(self.gemini)[-1][2], cache_call[2])
        self.assertEqual(self.calls(self.gemini)[-1][3]["cachedContent"], gemini_fixture.VENDOR)
        before_video = len(self.calls(self.video))
        status, raw = self.request(first, "POST", "/v1/media/jobs", job_body, idem="migration-video")
        self.assertEqual(status, 202, raw)
        self.assertEqual(json.loads(raw)["id"], job_id)
        self.assertEqual(len(self.calls(self.video)), before_video)
        status, raw = self.request(second, "GET", "/v1/media/jobs/" + job_id)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["id"], job_id)
        self.assertNotIn(video_fixture.PROVIDER_ID.encode(), raw)
        self.assertEqual(self.calls(self.video)[-1][2], video_call[2])

    def test_responses_cross_node_continuation_get_and_caller_scope(self):
        first, second = self.ports
        body = {"model": "chat", "input": "hello", "store": True}
        status, raw = self.request(first, "POST", "/v1/responses", body)
        self.assertEqual(status, 200, raw)
        public_id = json.loads(raw)["id"]
        self.assertTrue(public_id.startswith("resp_sluice_"))
        first_call = self.calls(self.responses)[0]
        before = len(self.calls(self.responses))
        self.assertEqual(self.request(second, "GET", "/v1/responses/" + public_id, key=CALLER_B)[0], 404)
        self.assertEqual(self.request(second, "POST", "/v1/responses", {**body, "previous_response_id": public_id}, key=CALLER_B)[0], 404)
        self.assertEqual(len(self.calls(self.responses)), before)
        status, raw = self.request(second, "GET", "/v1/responses/" + public_id)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["id"], public_id)
        self.assertNotIn(b"resp_provider_", raw)
        status, raw = self.request(second, "POST", "/v1/responses", {**body, "previous_response_id": public_id})
        self.assertEqual(status, 200, raw)
        self.assertNotIn(b"resp_provider_", raw)
        continuation = self.calls(self.responses)[-1]
        self.assertEqual(continuation[1], first_call[1])
        self.assertEqual(continuation[2]["previous_response_id"], "resp_provider_1")

    def test_continuation_holds_lease_across_nodes_until_the_upstream_finishes(self):
        first, second = self.ports
        body = {"model": "chat", "input": "hello", "store": True}
        status, raw = self.request(first, "POST", "/v1/responses", body)
        self.assertEqual(status, 200, raw)
        public_id = json.loads(raw)["id"]
        self.responses.hold_request.set()
        about_to_delete = threading.Event()

        def delete():
            about_to_delete.set()
            return self.request(second, "DELETE", "/v1/responses/" + public_id)

        with ThreadPoolExecutor(max_workers=2) as pool:
            continuation = pool.submit(self.request, first, "POST", "/v1/responses",
                                       {**body, "previous_response_id": public_id})
            try:
                self.assertTrue(self.responses.continuation_started.wait(3))
                deletion = pool.submit(delete)
                self.assertTrue(about_to_delete.wait(3))
                self.assertFalse(self.responses.delete_started.wait(.35))
            finally:
                self.responses.release_continuation.set()
            self.assertEqual(continuation.result(timeout=8)[0], 200)
            self.assertEqual(deletion.result(timeout=8)[0], 200)
        self.assertEqual(self.request(first, "GET", "/v1/responses/" + public_id)[0], 404)

    def test_gemini_cross_node_reference_and_caller_scope(self):
        first, second = self.ports
        body = {"model": "models/gemini", "displayName": "local-cache", "ttl": "3600s",
                "contents": [{"role": "user", "parts": [{"text": "context"}]}]}
        status, raw = self.request(first, "POST", gemini_fixture.PREFIX, body)
        self.assertEqual(status, 200, raw)
        self.assertNotIn(gemini_fixture.VENDOR.encode(), raw)
        name = json.loads(raw)["name"]
        self.assertRegex(name, r"^cachedContents/sluice_[0-9a-f]{32}$")
        first_call = self.calls(self.gemini)[0]
        endpoint = "/v1beta/" + name
        before = len(self.calls(self.gemini))
        self.assertEqual(self.request(second, "GET", endpoint, key=CALLER_B)[0], 404)
        self.assertEqual(len(self.calls(self.gemini)), before)
        status, raw = self.request(second, "GET", endpoint)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["name"], name)
        self.assertNotIn(gemini_fixture.VENDOR.encode(), raw)
        request = {"contents": [{"role": "user", "parts": [{"text": "hello"}]}], "cachedContent": name}
        status, raw = self.request(second, "POST", "/v1beta/models/gemini:generateContent", request)
        self.assertEqual(status, 200, raw)
        self.assertNotIn(gemini_fixture.VENDOR.encode(), raw)
        call = self.calls(self.gemini)[-1]
        self.assertEqual(call[2], first_call[2])
        self.assertEqual(call[3]["cachedContent"], gemini_fixture.VENDOR)

    def test_media_cross_node_idempotency_and_ownership(self):
        first, second = self.ports
        body = {"model": "video", "content": [{"type": "text", "text": "a small bird"}]}
        barrier = threading.Barrier(2)
        def submit(port):
            barrier.wait(timeout=5)
            return self.request(port, "POST", "/v1/media/jobs", body, idem="shared-video")
        with ThreadPoolExecutor(max_workers=2) as pool:
            replies = list(pool.map(submit, self.ports))
        for status, raw in replies:
            self.assertEqual(status, 202, raw)
            self.assertNotIn(video_fixture.PROVIDER_ID.encode(), raw)
        ids = [json.loads(raw)["id"] for _, raw in replies]
        self.assertEqual(ids[0], ids[1])
        self.assertTrue(ids[0].startswith("job_sluice_"))
        calls = self.calls(self.video)
        self.assertEqual(len([call for call in calls if call[0] == "POST"]), 1)
        before = len(calls)
        self.assertEqual(self.request(second, "GET", "/v1/media/jobs/" + ids[0], key=CALLER_B)[0], 404)
        self.assertEqual(len(self.calls(self.video)), before)
        status, raw = self.request(second, "GET", "/v1/media/jobs/" + ids[0])
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["id"], ids[0])
        self.assertNotIn(video_fixture.PROVIDER_ID.encode(), raw)
        self.assertEqual(self.calls(self.video)[-1][2], calls[0][2])


if __name__ == "__main__":
    unittest.main()
