"""Local asynchronous video job acceptance; no real provider calls."""
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import os
from pathlib import Path
import socket
import sqlite3
import select
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from gateway_e2e import BINARY, ROOT, free_port

CALLER_A = "video-caller-private-a"
CALLER_B = "video-caller-private-b"
ACCOUNT_A = "video-account-private-a"
ACCOUNT_B = "video-account-private-b"
PROVIDER_ID = "upstream-task-secret"
ARTIFACT = "https://example.invalid/local-test-video.mp4"
BASE = "/api/v3/contents/generations/tasks"
VIDEO = bytes([0, 0, 0, 4, 97, 98, 99])


class SeedanceMock(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def reply(self, status, data):
        payload = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def record(self, body=None):
        with self.server.lock:
            self.server.calls.append((self.command, self.path, self.headers.get("Authorization"), body))
            return self.server.mode, self.server.job_status

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        mode, _ = self.record(body)
        if self.path != BASE:
            self.reply(404, {})
        elif mode == "error":
            self.reply(500, {"error": "upstream unavailable"})
        elif mode == "disconnect":
            self.close_connection = True
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        else:
            self.reply(200, {"id": PROVIDER_ID})

    def do_GET(self):
        _, status = self.record()
        if self.path == "/cdn/video":
            mode = self.server.artifact_mode
            if mode == "redirect":
                self.send_response(302)
                self.send_header("Location", "/cdn/redirect-target")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/html" if mode == "html" else "video/mp4")
            if mode == "hold":
                self.send_header("Connection", "close")
            else:
                self.send_header("Content-Length", str(17 if mode == "oversize" else len(VIDEO)))
            self.end_headers()
            try:
                self.wfile.write(VIDEO)
                self.wfile.flush()
                if mode == "hold":
                    readable, _, _ = select.select([self.connection], [], [], 8)
                    if readable and not self.connection.recv(1, socket.MSG_PEEK):
                        self.server.artifact_disconnected.set()
            except (BrokenPipeError, ConnectionResetError):
                self.server.artifact_disconnected.set()
            self.close_connection = True
            return
        if self.path != BASE + "/" + PROVIDER_ID:
            self.reply(404, {})
            return
        result = {"id": PROVIDER_ID, "model": "video-real", "status": status}
        if status == "succeeded":
            result["content"] = {"video_url": self.server.artifact_url}
        self.reply(200, result)

    def do_DELETE(self):
        _, status = self.record()
        if self.path != BASE + "/" + PROVIDER_ID:
            self.reply(404, {})
        elif status == "queued":
            self.reply(200, {})
        else:
            self.reply(400, {"error": "not cancelable"})


class VideoJobs(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), SeedanceMock)
        self.server.daemon_threads = True
        self.server.lock = threading.Lock()
        self.server.calls = []
        self.server.mode = "ok"
        self.server.job_status = "queued"
        self.server.artifact_url = ARTIFACT
        self.server.artifact_mode = "normal"
        self.server.artifact_disconnected = threading.Event()
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        upstream = self.server.server_address[1]
        self.path = Path(self.temp.name) / "config.toml"
        self.path.write_text(f'''listen = "127.0.0.1:{self.port}"
[media_jobs]
path = {json.dumps(str(Path(self.temp.name) / "jobs.sqlite"))}
ttl_secs = 86400
[media_jobs.artifact_download]
max_bytes = 16
[media_jobs.artifact_download.egress]
allowed_hosts = ["127.0.0.1"]
allow_private = true
allow_http = true
[models]
video = [{{ upstream = "seedance", model = "video-real" }}]
[upstreams.seedance]
base_url = "http://127.0.0.1:{upstream}/api/v3"
[upstreams.seedance.accounts]
a = "VIDEO_ACCOUNT_A"
b = "VIDEO_ACCOUNT_B"
[upstreams.seedance.models.video-real]
protocols = ["video_jobs"]
inputs = ["text"]
tools = false
streaming = false
[callers.a]
key_env = "VIDEO_CALLER_A"
models = ["video"]
[callers.b]
key_env = "VIDEO_CALLER_B"
models = ["video"]
''')
        if self._testMethodName == "test_version_one_jobs_keep_seedance_binding":
            database = sqlite3.connect(Path(self.temp.name) / "jobs.sqlite")
            try:
                database.executescript("CREATE TABLE media_jobs (\n    public_id TEXT PRIMARY KEY NOT NULL, upstream_id TEXT NOT NULL,\n    caller TEXT NOT NULL, alias TEXT NOT NULL, upstream TEXT NOT NULL, account TEXT NOT NULL,\n    model TEXT NOT NULL, base_url TEXT NOT NULL, state TEXT NOT NULL, digest TEXT NOT NULL,\n    idempotency_key TEXT, expires_at INTEGER NOT NULL, UNIQUE(caller,idempotency_key)\n);\nCREATE INDEX media_jobs_expiry ON media_jobs(expires_at);\nPRAGMA user_version=1;")
                database.execute(
                    "INSERT INTO media_jobs VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    ("job_sluice_" + "a" * 32, PROVIDER_ID, "a", "video", "seedance", "a",
                     "video-real", f"http://127.0.0.1:{upstream}/api/v3", "assigned",
                     "historical-digest", None, int(time.time()) + 300),
                )
                database.commit()
            finally:
                database.close()
        if self._testMethodName == "test_retained_content_owner_restart_and_expiration":
            (Path(self.temp.name) / "retained").mkdir(mode=0o700)
            self.path.write_text(self.path.read_text() + f'''
[media_jobs.artifact_download.retention]
directory = {json.dumps(str(Path(self.temp.name) / "retained"))}
ttl_secs = 8
''')
        if self._testMethodName == "test_cancel_content_stream_releases_upstream_and_alias_capacity":
            self.path.write_text(self.path.read_text() + "\n[traffic.models.video]\nmax_concurrent = 1\n")
        self.log = open(Path(self.temp.name) / "gateway.log", "w+")
        self.addCleanup(self.log.close)
        self.proc = None
        self.addCleanup(self.stop_process)
        self.start_process()

    def stop_server(self):
        self.server.shutdown()
        self.server.server_close()

    def start_process(self):
        env = dict(os.environ, SLUICE_CONFIG=str(self.path), VIDEO_ACCOUNT_A=ACCOUNT_A, VIDEO_ACCOUNT_B=ACCOUNT_B,
                   VIDEO_CALLER_A=CALLER_A, VIDEO_CALLER_B=CALLER_B)
        self.proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=self.log, stderr=self.log)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                self.log.flush()
                self.log.seek(0)
                self.fail("gateway exited: " + self.log.read())
            try:
                if self.request("GET", "/healthz", key=None)[0] == 200:
                    return
            except OSError:
                time.sleep(0.05)
        self.fail("gateway startup timed out")

    def stop_process(self):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=3)

    def request(self, method, path, body=None, *, key=CALLER_A, idem=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = {} if key is None else {"Authorization": "Bearer " + key}
        if idem is not None:
            headers["Idempotency-Key"] = idem
        payload = None if body is None else json.dumps(body).encode()
        if payload is not None:
            headers["Content-Type"] = "application/json"
        try:
            conn.request(method, path, payload, headers)
            response = conn.getresponse()
            raw = response.read()
            self.assertNotIn(PROVIDER_ID.encode(), raw)
            return response.status, raw
        finally:
            conn.close()

    def calls(self):
        with self.server.lock:
            return list(self.server.calls)

    def create(self, *, key=CALLER_A, idem=None, prompt="a small bird"):
        return self.request("POST", "/v1/media/jobs", {"model": "video", "content": [{"type": "text", "text": prompt}]}, key=key, idem=idem)

    def create_job(self, idem=None):
        status, raw = self.create(idem=idem)
        self.assertEqual(status, 202, raw)
        result = json.loads(raw)
        self.assertTrue(result["id"].startswith("job_sluice_"), result)
        self.assertEqual(result["model"], "video")
        self.assertIn(result["status"], ("queued", "submitted"))
        return result["id"]

    def artifact_endpoint(self):
        job = self.create_job()
        return "/v1/media/jobs/" + job + "/content"

    def artifact_calls(self):
        return [call for call in self.calls() if call[1].startswith("/cdn/")]

    def test_retention_disabled_is_not_found_without_outbound(self):
        job = self.create_job()
        before = len(self.calls())
        self.assertEqual(self.request("POST", "/v1/media/jobs/" + job + "/artifact/retain")[0], 404)
        self.assertEqual(len(self.calls()), before)

    def test_retained_content_owner_restart_and_expiration(self):
        job = self.create_job()
        retain = "/v1/media/jobs/" + job + "/artifact/retain"
        content = "/v1/media/jobs/" + job + "/content"
        before = len(self.calls())
        self.assertEqual(self.request("POST", retain, key=CALLER_B)[0], 404)
        self.assertEqual(len(self.calls()), before)
        self.server.job_status = "succeeded"
        self.server.artifact_url = f"http://127.0.0.1:{self.server.server_address[1]}/cdn/video"
        status, raw = self.request("POST", retain)
        self.assertEqual(status, 200, raw)
        result = json.loads(raw)
        self.assertEqual(result["id"], job)
        self.assertEqual(result["content_type"], "video/mp4")
        self.assertEqual(result["size_bytes"], len(VIDEO))
        self.assertGreater(result["expires_at"], time.time())
        self.assertLessEqual(result["expires_at"], time.time() + 9)
        retained = Path(self.temp.name) / "retained"
        files = [p for p in retained.rglob("*") if p.is_file()]
        self.assertEqual(len(files), 1)
        self.server.mode = "error"
        self.server.job_status = "failed"
        self.stop_process()
        self.start_process()
        before = len(self.calls())
        self.assertEqual(self.request("GET", content, key=CALLER_B)[0], 404)
        self.assertEqual(self.request("GET", content), (200, VIDEO))
        self.assertEqual(len(self.calls()), before)
        while time.time() <= result["expires_at"]:
            time.sleep(0.05)
        self.assertEqual(self.request("GET", content)[0], 410)
        self.assertEqual(len(self.calls()), before)
        self.assertTrue(files[0].read_bytes().endswith(VIDEO))

    def test_content_requires_owner_and_completion_and_strips_credentials(self):
        endpoint = self.artifact_endpoint()
        before = len(self.calls())
        self.assertEqual(self.request("GET", endpoint, key=CALLER_B)[0], 404)
        self.assertEqual(len(self.calls()), before)
        self.assertEqual(self.request("GET", endpoint)[0], 409)
        self.assertEqual(self.artifact_calls(), [])
        self.server.job_status = "succeeded"
        self.server.artifact_url = f"http://127.0.0.1:{self.server.server_address[1]}/cdn/video"
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=8)
        try:
            conn.request("GET", endpoint, headers={"Authorization": "Bearer " + CALLER_A})
            response = conn.getresponse()
            self.assertEqual(response.status, 200)
            self.assertEqual(response.getheader("Content-Type"), "video/mp4")
            self.assertEqual(response.getheader("Content-Disposition"), "attachment")
            self.assertEqual(response.getheader("X-Content-Type-Options"), "nosniff")
            self.assertEqual(response.read(), VIDEO)
        finally:
            conn.close()
        self.assertEqual(self.artifact_calls(), [("GET", "/cdn/video", None, None)])

    def test_download_rejects_unapproved_host_redirect_and_size(self):
        endpoint = self.artifact_endpoint()
        self.server.job_status = "succeeded"
        port = self.server.server_address[1]
        self.server.artifact_url = f"http://localhost:{port}/cdn/video"
        self.assertEqual(self.request("GET", endpoint)[0], 502)
        self.assertEqual(self.artifact_calls(), [])
        for mode in ("redirect", "oversize", "html"):
            with self.subTest(mode=mode):
                self.server.artifact_mode = mode
                self.server.artifact_url = f"http://127.0.0.1:{port}/cdn/video"
                self.assertEqual(self.request("GET", endpoint)[0], 502)
        self.assertEqual(len(self.artifact_calls()), 3)
        self.assertTrue(all(call[1] == "/cdn/video" and call[2] is None for call in self.artifact_calls()))

    def test_cancel_content_stream_releases_upstream_and_alias_capacity(self):
        endpoint = self.artifact_endpoint()
        self.server.job_status = "succeeded"
        self.server.artifact_mode = "hold"
        self.server.artifact_url = f"http://127.0.0.1:{self.server.server_address[1]}/cdn/video"
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=8)
        self.addCleanup(conn.close)
        conn.request("GET", endpoint, headers={"Authorization": "Bearer " + CALLER_A})
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        self.assertEqual(response.read(len(VIDEO)), VIDEO)
        before = len(self.calls())
        self.assertEqual(self.request("GET", endpoint)[0], 429)
        self.assertEqual(len(self.calls()), before)
        response.close()
        conn.close()
        self.assertTrue(self.server.artifact_disconnected.wait(5))
        self.server.artifact_mode = "normal"
        self.assertEqual(self.request("GET", endpoint), (200, VIDEO))

    def test_version_one_jobs_keep_seedance_binding(self):
        identifier = "job_sluice_" + "a" * 32
        status, result = self.request("GET", "/v1/media/jobs/" + identifier)
        self.assertEqual(status, 200, result)
        self.assertEqual(json.loads(result)["id"], identifier)
        self.assertEqual(self.calls()[-1][:3], ("GET", BASE + "/" + PROVIDER_ID, "Bearer " + ACCOUNT_A))
        database = sqlite3.connect(Path(self.temp.name) / "jobs.sqlite")
        try:
            self.assertEqual(database.execute("PRAGMA user_version").fetchone(), (2,))
            self.assertEqual(database.execute("SELECT provider FROM media_jobs").fetchone(), ("seedance",))
        finally:
            database.close()

    def test_owner_isolation_restart_account_binding_and_artifact(self):
        job = self.create_job()
        first = self.calls()[0]
        self.assertEqual(first[:3], ("POST", BASE, "Bearer " + ACCOUNT_A))
        self.assertEqual(first[3]["model"], "video-real")
        self.assertEqual(first[3]["content"], [{"type": "text", "text": "a small bird"}])
        for method, suffix in (("GET", ""), ("DELETE", ""), ("GET", "/artifact")):
            for key, identifier in ((CALLER_B, job), (CALLER_A, "job_sluice_nonexistent"), (CALLER_A, PROVIDER_ID)):
                with self.subTest(method=method, identifier=identifier):
                    before = len(self.calls())
                    self.assertEqual(self.request(method, "/v1/media/jobs/" + identifier + suffix, key=key)[0], 404)
                    self.assertEqual(len(self.calls()), before)
        self.stop_process()
        self.start_process()
        status, raw = self.request("GET", "/v1/media/jobs/" + job)
        self.assertEqual(status, 200, raw)
        self.assertEqual((json.loads(raw)["id"], json.loads(raw)["model"]), (job, "video"))
        self.assertEqual(self.calls()[-1][:3], ("GET", BASE + "/" + PROVIDER_ID, first[2]))
        self.assertEqual(self.request("GET", "/v1/media/jobs/" + job + "/artifact")[0], 409)
        self.server.job_status = "succeeded"
        status, raw = self.request("GET", "/v1/media/jobs/" + job)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["id"], job)
        self.assertEqual(self.calls()[-1][2], first[2])
        status, raw = self.request("GET", "/v1/media/jobs/" + job + "/artifact")
        self.assertEqual(status, 200, raw)
        artifact = json.loads(raw)
        self.assertEqual((artifact["id"], artifact["url"]), (job, ARTIFACT))
        self.assertTrue(all(call[2] == first[2] for call in self.calls()))

    def test_cancel_queued_uses_owner_and_running_failure_stays_failure(self):
        job = self.create_job()
        status, raw = self.request("DELETE", "/v1/media/jobs/" + job)
        self.assertIn(status, (200, 202), raw)
        deletes = [call for call in self.calls() if call[0] == "DELETE"]
        self.assertEqual(len(deletes), 1)
        self.assertEqual(deletes[0][1:3], (BASE + "/" + PROVIDER_ID, "Bearer " + ACCOUNT_A))

    def test_running_job_cannot_be_cancelled_when_provider_refuses(self):
        job = self.create_job()
        self.server.job_status = "running"
        status, raw = self.request("GET", "/v1/media/jobs/" + job)
        self.assertEqual(status, 200, raw)
        status, raw = self.request("DELETE", "/v1/media/jobs/" + job)
        self.assertTrue(400 <= status < 600, (status, raw))
        self.assertEqual([call[0] for call in self.calls()].count("DELETE"), 1)

    def test_idempotency_same_payload_and_conflicting_payload(self):
        job = self.create_job(idem="stable-key")
        status, raw = self.create(idem="stable-key")
        self.assertEqual(status, 202, raw)
        self.assertEqual(json.loads(raw)["id"], job)
        self.assertEqual([call[0] for call in self.calls()].count("POST"), 1)
        status, _ = self.create(idem="stable-key", prompt="a different bird")
        self.assertEqual(status, 409)
        self.assertEqual([call[0] for call in self.calls()].count("POST"), 1)
        # The same key from a different owner must never return the first owner's job.
        status, raw = self.create(key=CALLER_B, idem="stable-key")
        self.assertEqual(status, 202, raw)
        self.assertNotEqual(json.loads(raw)["id"], job)
        self.assertEqual([call[0] for call in self.calls()].count("POST"), 2)

    def test_concurrent_requests_claim_one_submission(self):
        barrier = threading.Barrier(2)
        def submit():
            barrier.wait(timeout=3)
            status, raw = self.create(idem="concurrent-claim")
            self.assertEqual(status, 202, raw)
            return json.loads(raw)
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(submit)
            second = pool.submit(submit)
            rows = [first.result(timeout=8), second.result(timeout=8)]
        self.assertEqual(rows[0]["id"], rows[1]["id"])
        self.assertEqual(rows[0]["submission_request_id"], rows[1]["submission_request_id"])
        self.assertEqual(len([call for call in self.calls() if call[0] == "POST"]), 1)

    def test_submission_failure_or_disconnect_never_replays_same_key(self):
        for mode in ("error", "disconnect"):
            with self.subTest(mode=mode):
                self.server.mode = mode
                before = len([call for call in self.calls() if call[0] == "POST"])
                status, _ = self.create(idem="failed-" + mode)
                self.assertGreaterEqual(status, 400)
                self.assertEqual(len([call for call in self.calls() if call[0] == "POST"]), before + 1)
                self.server.mode = "ok"
                self.create(idem="failed-" + mode)
                self.assertEqual(len([call for call in self.calls() if call[0] == "POST"]), before + 1)


GROK_BASE = "/v1/videos"


class GrokMock(SeedanceMock):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        mode, _ = self.record(body)
        if self.path != GROK_BASE + "/generations":
            self.reply(404, {})
        elif mode == "error":
            self.reply(500, {"error": "upstream unavailable"})
        elif mode == "disconnect":
            self.close_connection = True
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        else:
            self.reply(200, {"request_id": PROVIDER_ID})

    def do_GET(self):
        _, status = self.record()
        if self.path != GROK_BASE + "/" + PROVIDER_ID:
            self.reply(404, {})
            return
        result = {"status": status}
        if status == "done":
            result.update({"model": "grok-imagine-video", "video": {
                "url": ARTIFACT, "duration": 8, "respect_moderation": True},
                "usage": {"cost_in_usd_ticks": 500000000}})
        self.reply(200, result)

    def do_DELETE(self):
        self.record()
        self.reply(500, {"error": "unexpected provider delete"})


class GrokVideoJobs(unittest.TestCase):
    stop_server = VideoJobs.stop_server
    start_process = VideoJobs.start_process
    stop_process = VideoJobs.stop_process
    request = VideoJobs.request
    calls = VideoJobs.calls
    create = VideoJobs.create
    create_job = VideoJobs.create_job

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), GrokMock)
        self.server.daemon_threads = True
        self.server.lock = threading.Lock()
        self.server.calls = []
        self.server.mode = "ok"
        self.server.job_status = "pending"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        upstream = self.server.server_address[1]
        self.path = Path(self.temp.name) / "config.toml"
        self.path.write_text(f'''listen = "127.0.0.1:{self.port}"
[media_jobs]
path = {json.dumps(str(Path(self.temp.name) / "jobs.sqlite"))}
ttl_secs = 86400
[models]
video = [{{ upstream = "grok", model = "grok-imagine-video" }}]
[upstreams.grok]
base_url = "http://127.0.0.1:{upstream}/v1"
video_provider = "grok"
[upstreams.grok.accounts]
a = "VIDEO_ACCOUNT_A"
b = "VIDEO_ACCOUNT_B"
[upstreams.grok.models.grok-imagine-video]
protocols = ["video_jobs"]
inputs = ["text"]
tools = false
streaming = false
[callers.a]
key_env = "VIDEO_CALLER_A"
models = ["video"]
[callers.b]
key_env = "VIDEO_CALLER_B"
models = ["video"]
''')
        self.log = open(Path(self.temp.name) / "gateway.log", "w+")
        self.addCleanup(self.log.close)
        self.proc = None
        self.addCleanup(self.stop_process)
        self.start_process()

    def test_submission_poll_restart_and_owner_isolation(self):
        body = {"model": "video", "content": [{"type": "text", "text": "a small bird"}],
                "duration": 8, "resolution": "720p", "aspect_ratio": "16:9"}
        status, raw = self.request("POST", "/v1/media/jobs", body, idem="grok-restart")
        self.assertEqual(status, 202, raw)
        job = json.loads(raw)["id"]
        self.assertTrue(job.startswith("job_sluice_"))
        first = self.calls()[0]
        self.assertEqual(first[:3], ("POST", GROK_BASE + "/generations", "Bearer " + ACCOUNT_A))
        self.assertEqual(first[3], {"model": "grok-imagine-video", "prompt": "a small bird",
                                    "duration": 8, "resolution": "720p", "aspect_ratio": "16:9"})
        status, raw = self.request("POST", "/v1/media/jobs", body, idem="grok-restart")
        self.assertEqual(status, 202, raw)
        self.assertEqual(json.loads(raw)["id"], job)
        self.assertEqual(len(self.calls()), 1)
        for suffix in ("", "/artifact"):
            for key, identifier in ((CALLER_B, job), (CALLER_A, PROVIDER_ID)):
                before = len(self.calls())
                self.assertEqual(self.request("GET", "/v1/media/jobs/" + identifier + suffix, key=key)[0], 404)
                self.assertEqual(len(self.calls()), before)
        self.stop_process()
        self.start_process()
        status, raw = self.request("GET", "/v1/media/jobs/" + job)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["id"], job)
        self.assertIn(json.loads(raw)["status"], ("pending", "running", "queued", "submitted"))
        self.assertEqual(self.calls()[-1][:3], ("GET", GROK_BASE + "/" + PROVIDER_ID, first[2]))
        self.assertEqual(self.request("GET", "/v1/media/jobs/" + job + "/artifact")[0], 409)
        self.server.job_status = "done"
        status, raw = self.request("GET", "/v1/media/jobs/" + job)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["status"], "succeeded")
        status, raw = self.request("GET", "/v1/media/jobs/" + job + "/artifact")
        self.assertEqual(status, 200, raw)
        self.assertEqual((json.loads(raw)["id"], json.loads(raw)["url"]), (job, ARTIFACT))
        self.assertTrue(all(call[2] == first[2] for call in self.calls()))

    def test_unsupported_cancel_and_failed_status(self):
        job = self.create_job()
        endpoint = "/v1/media/jobs/" + job
        before = len(self.calls())
        self.assertEqual(self.request("DELETE", endpoint, key=CALLER_B)[0], 404)
        self.assertEqual(self.request("DELETE", endpoint)[0], 501)
        self.assertEqual(len(self.calls()), before)
        self.server.job_status = "failed"
        status, raw = self.request("GET", endpoint)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["status"], "failed")
        self.assertEqual(self.request("GET", endpoint + "/artifact")[0], 409)

    def test_ambiguous_submissions_do_not_replay(self):
        for mode in ("error", "disconnect"):
            with self.subTest(mode=mode):
                self.server.mode = mode
                before = len(self.calls())
                status, _ = self.create(idem="grok-" + mode)
                self.assertGreaterEqual(status, 400)
                self.assertEqual(len(self.calls()), before + 1)
                self.server.mode = "ok"
                self.create(idem="grok-" + mode)
                self.assertEqual(len(self.calls()), before + 1)


if __name__ == "__main__":
    unittest.main()
