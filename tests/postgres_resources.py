"""Opt-in loopback-only PostgreSQL shared resource acceptance.

Requires TEST_PG_DSN and psql in PATH. Creates unique schemas in a disposable
local database; schemas are intentionally not deleted by this test.
"""
from concurrent.futures import ThreadPoolExecutor
import hashlib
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
from http.server import ThreadingHTTPServer
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import distributed_traffic as redis_fixture
from gateway_e2e import BINARY, ROOT, free_port
import response_context as responses_fixture
import gemini_cache as gemini_fixture
import video_jobs as video_fixture

CALLER_A = "shared-resource-caller-a"
CALLER_B = "shared-resource-caller-b"
ACCOUNT_A = "shared-resource-account-a"
ACCOUNT_B = "shared-resource-account-b"


class HeldResponses(responses_fixture.Upstream):
    def do_POST(self):
        if self.server.hold_request.is_set():
            self.server.continuation_started.set()
            self.server.release_continuation.wait(timeout=5)
        super().do_POST()

    def do_DELETE(self):
        self.server.delete_started.set()
        super().do_DELETE()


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
        path.write_text(f'''listen = "127.0.0.1:{port}"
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
                   RESOURCE_ACCOUNT_A=ACCOUNT_A, RESOURCE_ACCOUNT_B=ACCOUNT_B)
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
