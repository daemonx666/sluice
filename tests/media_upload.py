"""Local multipart image/audio acceptance; build first. Optional official SDK tests."""
from email.parser import BytesParser
from email.policy import default
import http.client
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlencode

from gateway_e2e import BINARY, ROOT, free_port

CALLER = "multipart-private-caller"
IMAGE_ONLY = "multipart-image-caller"
ACCOUNT = "multipart-private-account"
IMAGE1 = b"\x89PNG\r\n\x1a\nfirst\x00binary"
IMAGE2 = b"\x89PNG\r\n\x1a\nsecond\xffbinary"
MASK = b"\x89PNG\r\n\x1a\nmask"
AUDIO = b"RIFF\x04\x00\x00\x00WAVE\x00audio"


def multipart(parts):
    boundary = "sluice-test-boundary-42"
    result = bytearray()
    for name, value, filename, mime in parts:
        result.extend(f"--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"".encode())
        if filename is not None:
            result.extend(f'; filename="{filename}"'.encode())
        result.extend(b"\r\n")
        if mime:
            result.extend(f"Content-Type: {mime}\r\n".encode())
        result.extend(b"\r\n")
        result.extend(value if isinstance(value, bytes) else value.encode())
        result.extend(b"\r\n")
    result.extend(f"--{boundary}--\r\n".encode())
    return bytes(result), "multipart/form-data; boundary=" + boundary


def field(name, value):
    return (name, value, None, None)


def file(name, value, filename, mime):
    return (name, value, filename, mime)


class UploadUpstream(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        data = self.rfile.read(int(self.headers["Content-Length"]))
        content_type = self.headers["Content-Type"]
        message = BytesParser(policy=default).parsebytes(
            b"MIME-Version: 1.0\r\nContent-Type: " + content_type.encode() + b"\r\n\r\n" + data)
        parts = [(part.get_param("name", header="content-disposition"), part.get_filename(),
                  part.get_payload(decode=True), part.get_content_type()) for part in message.iter_parts()]
        with self.server.lock:
            self.server.calls.append((self.path, self.headers.get("Authorization"), parts))
        fields = {name: value.decode() for name, filename, value, _ in parts if filename is None}
        if self.path == "/v1/images/edits":
            result = {"created": 123, "model": fields["model"], "data": [{"b64_json": "YWJj"}]}
            body, mime = json.dumps(result).encode(), "application/json"
        elif self.path in ("/v1/audio/transcriptions", "/v1/audio/translations"):
            kind = fields.get("response_format", "json")
            if kind in ("json", "verbose_json"):
                body = json.dumps({"text": "hello world", "duration": 2.5,
                                   "usage": {"type": "duration", "seconds": 2.5}}).encode()
                mime = "application/json"
            else:
                body = {"text": b"hello world", "srt": b"1\n00:00:00,000 --> 00:00:01,000\nhello\n",
                        "vtt": b"WEBVTT\n\n00:00:00.000 --> 00:00:01.000\nhello\n"}[kind]
                mime = "text/plain"
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class MediaUpload(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), UploadUpstream)
        self.server.daemon_threads = True
        self.server.lock = threading.Lock()
        self.server.calls = []
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        upstream = self.server.server_address[1]
        path = Path(self.temp.name) / "config.toml"
        path.write_text(f'''listen = "127.0.0.1:{self.port}"
[models]
edit = [{{ upstream = "provider", model = "edit-real" }}]
transcribe = [{{ upstream = "provider", model = "transcribe-real" }}]
translate = [{{ upstream = "provider", model = "translate-real" }}]
[upstreams.provider]
base_url = "http://127.0.0.1:{upstream}/v1"
[upstreams.provider.accounts]
a = "UPLOAD_ACCOUNT"
[upstreams.provider.models.edit-real]
protocols = ["image_edits"]
inputs = ["text", "image"]
tools = false
streaming = false
[upstreams.provider.models.transcribe-real]
protocols = ["audio_transcriptions"]
inputs = ["audio"]
tools = false
streaming = false
[upstreams.provider.models.translate-real]
protocols = ["audio_translations"]
inputs = ["audio"]
tools = false
streaming = false
[callers.team]
key_env = "UPLOAD_CALLER"
models = ["edit", "transcribe", "translate"]
[callers.image-only]
key_env = "UPLOAD_IMAGE_CALLER"
models = ["edit"]
[usage]
path = {json.dumps(str(Path(self.temp.name) / "usage.sqlite"))}
''')
        self.log = open(Path(self.temp.name) / "gateway.log", "w+")
        self.addCleanup(self.log.close)
        env = dict(os.environ, SLUICE_CONFIG=str(path), UPLOAD_ACCOUNT=ACCOUNT,
                   UPLOAD_CALLER=CALLER, UPLOAD_IMAGE_CALLER=IMAGE_ONLY)
        self.proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=self.log, stderr=self.log)
        self.addCleanup(self.stop_process)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                self.log.flush()
                self.log.seek(0)
                self.fail("gateway exited: " + self.log.read())
            try:
                if self.get("/healthz", key=None)[0] == 200:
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

    def get(self, path, key=CALLER):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)
        try:
            headers = {} if key is None else {"Authorization": "Bearer " + key}
            conn.request("GET", path, headers=headers)
            response = conn.getresponse()
            return response.status, dict(response.getheaders()), response.read()
        finally:
            conn.close()

    def post(self, path, parts, key=CALLER):
        body, content_type = multipart(parts)
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)
        try:
            conn.request("POST", path, body, {"Authorization": "Bearer " + key, "Content-Type": content_type})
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
            status, _, raw = self.get("/v1/usage?" + urlencode({"request_id": request_id}))
            self.assertEqual(status, 200, raw)
            data = json.loads(raw)["data"]
            if data:
                self.assertEqual(len(data), 1)
                return data[0]
            time.sleep(0.02)
        self.fail("usage row not persisted")

    def test_image_edits_multiple_images_mask_and_text_are_preserved(self):
        parts = [field("model", "edit"), field("prompt", "turn blue"), field("size", "1024x1024"),
                 file("image[]", IMAGE1, "first.png", "image/png"), file("image[]", IMAGE2, "second.png", "image/png"),
                 file("mask", MASK, "mask.png", "image/png")]
        status, _, raw = self.post("/v1/images/edits", parts)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["data"], [{"b64_json": "YWJj"}])
        self.assertEqual(json.loads(raw)["model"], "edit")
        path, auth, received = self.calls()[0]
        self.assertEqual((path, auth), ("/v1/images/edits", "Bearer " + ACCOUNT))
        self.assertEqual([(n, v) for n, filename, v, _ in received if filename is None],
                         [("model", b"edit-real"), ("prompt", b"turn blue"), ("size", b"1024x1024")])
        self.assertEqual([(n, filename, v, mime) for n, filename, v, mime in received if filename is not None],
                         [("image[]", "first.png", IMAGE1, "image/png"), ("image[]", "second.png", IMAGE2, "image/png"),
                          ("mask", "mask.png", MASK, "image/png")])

    def test_audio_formats_keep_files_and_duration_is_not_tokens(self):
        for path, alias, upstream in (("/v1/audio/transcriptions", "transcribe", "transcribe-real"),
                                      ("/v1/audio/translations", "translate", "translate-real")):
            for fmt in ("json", "text", "srt", "vtt"):
                with self.subTest(path=path, fmt=fmt):
                    parts = [field("model", alias), field("response_format", fmt), file("file", AUDIO, "clip.wav", "audio/wav")]
                    status, headers, raw = self.post(path, parts)
                    self.assertEqual(status, 200, raw)
                    if fmt == "json":
                        result = json.loads(raw)
                        self.assertEqual((result["text"], result["duration"], result["usage"]["seconds"]), ("hello world", 2.5, 2.5))
                        row = self.row(headers["x-request-id"])
                        self.assertEqual((row["prompt_tokens"], row["completion_tokens"], row["total_tokens"]), (None, None, None))
                    else:
                        self.assertIn(b"hello", raw)
                    actual_path, auth, received = self.calls()[-1]
                    self.assertEqual((actual_path, auth), (path, "Bearer " + ACCOUNT))
                    self.assertIn(("model", None, upstream.encode(), "text/plain"), received)
                    self.assertIn(("file", "clip.wav", AUDIO, "audio/wav"), received)
                    self.assertIn(("response_format", None, fmt.encode(), "text/plain"), received)

    def test_invalid_multipart_and_capabilities_never_dispatch(self):
        audio = file("file", AUDIO, "clip.wav", "audio/wav")
        cases = [
            ("/v1/audio/transcriptions", [audio], CALLER),
            ("/v1/audio/transcriptions", [field("model", "transcribe")], CALLER),
            ("/v1/audio/transcriptions", [field("model", "transcribe"), field("model", "transcribe"), audio], CALLER),
            ("/v1/audio/transcriptions", [field("model", "transcribe"), audio, audio], CALLER),
            ("/v1/audio/transcriptions", [field("model", "transcribe"), field("file", "not-a-file")], CALLER),
            ("/v1/audio/transcriptions", [file("model", b"transcribe", "fake.txt", "text/plain"), audio], CALLER),
            ("/v1/audio/transcriptions", [field("model", "transcribe"), field("stream", "true"), audio], CALLER),
            ("/v1/audio/translations", [field("model", "translate"), audio], IMAGE_ONLY),
            ("/v1/audio/transcriptions", [field("model", "edit"), audio], CALLER),
            ("/v1/images/edits", [field("model", "edit"), field("prompt", "hi")], CALLER),
            ("/v1/images/edits", [field("model", "edit"), field("model", "edit"), field("prompt", "hi"), file("image", IMAGE1, "a.png", "image/png")], CALLER),
            ("/v1/images/edits", [field("model", "edit"), field("prompt", "hi"), field("image", "not-a-file")], CALLER),
            ("/v1/images/edits", [field("model", "edit"), field("prompt", "hi"), field("stream", "true"), file("image", IMAGE1, "a.png", "image/png")], CALLER),
            ("/v1/images/edits", [field("model", "edit"), field("prompt", "hi"), file("image", IMAGE1, "a.png", "image/png"), field("mask", "not-a-file")], CALLER),
        ]
        for path, parts, key in cases:
            with self.subTest(path=path, fields=[p[0] for p in parts]):
                before = len(self.calls())
                status, _, _ = self.post(path, parts, key)
                self.assertTrue(400 <= status < 500, status)
                self.assertEqual(len(self.calls()), before)

    def test_multipart_size_and_field_limits_are_local(self):
        cases = [
            ("/v1/audio/transcriptions", [field("model", "transcribe"), file("file", b"x" * (25 * 1024 * 1024 + 1), "big.wav", "audio/wav")]),
            ("/v1/images/edits", [field("model", "edit"), field("prompt", "hi"),
                                  file("image[]", b"x" * (24 * 1024 * 1024), "one.png", "image/png"),
                                  file("image[]", b"y" * (9 * 1024 * 1024), "two.png", "image/png")]),
            ("/v1/audio/transcriptions", [field("model", "transcribe"), file("file", AUDIO, "a.wav", "audio/wav")] +
                                          [field("extra" + str(i), "x") for i in range(95)]),
        ]
        for path, parts in cases:
            with self.subTest(path=path, count=len(parts)):
                before = len(self.calls())
                status, _, _ = self.post(path, parts)
                self.assertTrue(400 <= status < 500, status)
                self.assertEqual(len(self.calls()), before)

    def test_optional_official_openai_sdk_all_three_routes(self):
        try:
            from openai import OpenAI
        except ImportError:
            self.skipTest("install openai to exercise the official SDK")
        client = OpenAI(api_key=CALLER, base_url=f"http://127.0.0.1:{self.port}/v1", max_retries=0)
        self.addCleanup(client.close)
        result = client.images.edit(model="edit", prompt="blue", image=[("one.png", IMAGE1, "image/png"), ("two.png", IMAGE2, "image/png")],
                                    mask=("mask.png", MASK, "image/png"))
        self.assertEqual(result.data[0].b64_json, "YWJj")
        result = client.audio.transcriptions.create(model="transcribe", file=("clip.wav", AUDIO, "audio/wav"))
        self.assertEqual(result.text, "hello world")
        result = client.audio.translations.create(model="translate", file=("clip.wav", AUDIO, "audio/wav"))
        self.assertEqual(result.text, "hello world")
        self.assertEqual([call[0] for call in self.calls()], ["/v1/images/edits", "/v1/audio/transcriptions", "/v1/audio/translations"])
        self.assertEqual([next(value for name, filename, value, _ in call[2] if name == "model") for call in self.calls()],
                         [b"edit-real", b"transcribe-real", b"translate-real"])


if __name__ == "__main__":
    unittest.main()
