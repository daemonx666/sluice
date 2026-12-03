"""Local image/speech HTTP acceptance; build first. Official SDK tests are optional."""
import http.client
import json
import os
from pathlib import Path
import select
import socket
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlencode

from gateway_e2e import BINARY, ROOT, free_port

CALLER = "media-private-caller"
ACCOUNT = "media-private-upstream"
WAV = b"RIFF\x08\x00\x00\x00WAVEtest-audio"


class MockMedia(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with self.server.lock:
            self.server.calls.append((self.path, self.headers.get("Authorization"), body))
            mode = self.server.mode
        if self.path == "/v1/images/generations":
            result = {"created": 123, "model": body["model"], "data": [
                {"b64_json": "YWJj"}, {"url": "https://example.invalid/generated.png"}],
                "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}}
            data = json.dumps(result).encode()
            content_type = "application/json"
        elif self.path == "/v1/audio/speech":
            data = b"" if mode == "empty" else WAV
            content_type = {"bad_mime": "text/html", "octet": "application/octet-stream"}.get(mode, "audio/wav")
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        if mode == "hold" and self.path == "/v1/audio/speech":
            self.send_header("Connection", "close")
            self.end_headers()
            try:
                self.wfile.write(data[:4])
                self.wfile.flush()
                self.server.first_sent.set()
                readable, _, _ = select.select([self.connection], [], [], 8)
                if readable and not self.connection.recv(1, socket.MSG_PEEK):
                    self.server.disconnected.set()
            except (BrokenPipeError, ConnectionResetError):
                self.server.disconnected.set()
            self.close_connection = True
            return
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class MediaAPI(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), MockMedia)
        self.server.daemon_threads = True
        self.server.lock = threading.Lock()
        self.server.calls = []
        self.server.mode = "ok"
        self.server.first_sent = threading.Event()
        self.server.disconnected = threading.Event()
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        upstream = self.server.server_address[1]
        path = Path(self.temp.name) / "config.toml"
        db = json.dumps(str(Path(self.temp.name) / "usage.sqlite"))
        path.write_text(f'''listen = "127.0.0.1:{self.port}"
[models]
image = [{{ upstream = "provider", model = "image-real" }}]
speech = [{{ upstream = "provider", model = "speech-real" }}]
[upstreams.provider]
base_url = "http://127.0.0.1:{upstream}/v1"
[upstreams.provider.accounts]
a = "MEDIA_ACCOUNT"
[upstreams.provider.models.image-real]
protocols = ["images"]
inputs = ["text"]
tools = false
streaming = false
[upstreams.provider.models.speech-real]
protocols = ["audio_speech"]
inputs = ["text"]
tools = false
streaming = true
[callers.team]
key_env = "MEDIA_CALLER"
models = ["image", "speech"]
[traffic.models.speech]
max_concurrent = 1
[usage]
path = {db}
''')
        self.log = open(Path(self.temp.name) / "gateway.log", "w+")
        self.addCleanup(self.log.close)
        env = dict(os.environ, SLUICE_CONFIG=str(path), MEDIA_ACCOUNT=ACCOUNT, MEDIA_CALLER=CALLER)
        self.proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=self.log, stderr=self.log)
        self.addCleanup(self.stop_process)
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

    def stop_server(self):
        self.server.shutdown()
        self.server.server_close()

    def stop_process(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=3)

    def request(self, method, path, body=None, key=CALLER):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = {} if key is None else {"Authorization": "Bearer " + key}
        payload = None if body is None else json.dumps(body).encode()
        if payload is not None:
            headers["Content-Type"] = "application/json"
        try:
            conn.request(method, path, payload, headers)
            response = conn.getresponse()
            return response.status, {k.lower(): v for k, v in response.getheaders()}, response.read()
        finally:
            conn.close()

    def calls(self):
        with self.server.lock:
            return list(self.server.calls)

    def row(self, request_id):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            status, _, raw = self.request("GET", "/v1/usage?" + urlencode({"request_id": request_id}))
            self.assertEqual(status, 200, raw)
            data = json.loads(raw)["data"]
            if data:
                self.assertEqual(len(data), 1)
                return data[0]
            time.sleep(0.02)
        self.fail("usage row not persisted")

    def test_image_json_alias_forwarding_and_usage(self):
        body = {"model": "image", "prompt": "local test", "size": "1024x1024", "n": 2}
        status, headers, raw = self.request("POST", "/v1/images/generations", body)
        self.assertEqual(status, 200, raw)
        result = json.loads(raw)
        self.assertEqual((result["model"], result["created"]), ("image", 123))
        self.assertEqual(result["data"], [{"b64_json": "YWJj"}, {"url": "https://example.invalid/generated.png"}])
        self.assertEqual(result["usage"], {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5})
        self.assertEqual(self.calls()[0], ("/v1/images/generations", "Bearer " + ACCOUNT, {**body, "model": "image-real"}))
        row = self.row(headers["x-request-id"])
        self.assertEqual((row["prompt_tokens"], row["completion_tokens"], row["total_tokens"]), (3, 2, 5))

    def test_speech_binary_safe_content_type_and_unknown_usage(self):
        body = {"model": "speech", "input": "hello", "voice": "alloy", "response_format": "wav"}
        for mode, mime in (("ok", "audio/wav"), ("octet", "application/octet-stream")):
            with self.subTest(mode=mode):
                self.server.mode = mode
                status, headers, raw = self.request("POST", "/v1/audio/speech", body)
                self.assertEqual(status, 200, raw)
                self.assertEqual(raw, WAV)
                self.assertEqual(headers["content-type"].split(";")[0], mime)
                self.assertEqual(self.calls()[-1], ("/v1/audio/speech", "Bearer " + ACCOUNT, {**body, "model": "speech-real"}))
                row = self.row(headers["x-request-id"])
                self.assertEqual((row["prompt_tokens"], row["completion_tokens"], row["total_tokens"]), (None, None, None))

    def test_empty_or_unsafe_speech_is_bad_gateway(self):
        for mode in ("empty", "bad_mime"):
            with self.subTest(mode=mode):
                self.server.mode = mode
                status, _, _ = self.request("POST", "/v1/audio/speech", {"model": "speech", "input": "hello", "voice": "alloy"})
                self.assertEqual(status, 502)

    def test_unsupported_requests_are_rejected_before_dispatch(self):
        cases = [("/v1/images/generations", {"model": "image", "prompt": "hello", "stream": True}),
                 ("/v1/audio/speech", {"model": "speech", "input": "hello", "voice": "alloy", "stream_format": "sse"}),
                 ("/v1/audio/speech", {"model": "speech", "input": "hello", "voice": {"id": "custom"}})]
        for path, body in cases:
            with self.subTest(path=path, body=body):
                before = len(self.calls())
                status, _, _ = self.request("POST", path, body)
                self.assertTrue(400 <= status < 500, status)
                self.assertEqual(len(self.calls()), before)

    def test_canceling_speech_releases_upstream_and_concurrency(self):
        self.server.mode = "hold"
        body = {"model": "speech", "input": "hello", "voice": "alloy", "response_format": "wav"}
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        self.addCleanup(conn.close)
        conn.request("POST", "/v1/audio/speech", json.dumps(body), {"Authorization": "Bearer " + CALLER, "Content-Type": "application/json"})
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        self.assertEqual(response.read(4), WAV[:4])
        self.assertTrue(self.server.first_sent.wait(1))
        before = len(self.calls())
        status, _, raw = self.request("POST", "/v1/audio/speech", body)
        self.assertEqual(status, 429, raw)
        self.assertEqual(len(self.calls()), before)
        response.close()
        conn.close()
        self.assertTrue(self.server.disconnected.wait(5))
        self.server.mode = "ok"
        deadline = time.monotonic() + 3
        while True:
            status, _, raw = self.request("POST", "/v1/audio/speech", body)
            if status != 429 or time.monotonic() >= deadline:
                break
            time.sleep(0.02)
        self.assertEqual(status, 200, raw)
        self.assertEqual(raw, WAV)
        self.assertEqual(len(self.calls()), before + 1)

    def test_optional_official_openai_sdk_images_and_speech(self):
        try:
            from openai import OpenAI
        except ImportError:
            self.skipTest("install openai to exercise the official SDK")
        client = OpenAI(api_key=CALLER, base_url=f"http://127.0.0.1:{self.port}/v1", max_retries=0)
        self.addCleanup(client.close)
        image = client.images.generate(model="image", prompt="hello")
        self.assertEqual(image.created, 123)
        self.assertEqual(image.data[0].b64_json, "YWJj")
        self.assertEqual(image.data[1].url, "https://example.invalid/generated.png")
        audio = client.audio.speech.create(model="speech", input="hello", voice="alloy", response_format="wav")
        self.assertEqual(audio.read(), WAV)
        self.assertEqual([call[0] for call in self.calls()], ["/v1/images/generations", "/v1/audio/speech"])
        self.assertEqual([call[2]["model"] for call in self.calls()], ["image-real", "speech-real"])


if __name__ == "__main__":
    unittest.main()
