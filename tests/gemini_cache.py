"""Local Gemini explicit cache acceptance; SDK test skips when google-genai is absent."""
from datetime import datetime, timedelta, timezone
import http.client
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from gateway_e2e import BINARY, ROOT, free_port

CALLER_A = "gemini-cache-private-caller-a"
CALLER_B = "gemini-cache-private-caller-b"
ACCOUNT_A = "gemini-cache-private-account-a"
ACCOUNT_B = "gemini-cache-private-account-b"
VENDOR = "cachedContents/vendor-secret"
PREFIX = "/v1beta/cachedContents"


class GeminiMock(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def reply(self, status, result, mime="application/json"):
        data = result if isinstance(result, bytes) else json.dumps(result).encode()
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def record(self, body=None):
        with self.server.lock:
            self.server.calls.append((self.command, self.path, self.headers.get("x-goog-api-key"), body))
            return self.server.expire_seconds

    def cache(self, seconds):
        expiry = (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")
        return {"name": VENDOR, "model": "models/vendor-model", "displayName": "local-cache", "expireTime": expiry}

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        expiry = self.record(body)
        path = urlsplit(self.path).path
        if path == PREFIX:
            self.reply(200, self.cache(expiry))
        elif path.endswith(":generateContent"):
            self.reply(200, {"modelVersion": "vendor-model", "candidates": [{"content": {"role": "model", "parts": [{"text": "hello"}]}, "finishReason": "STOP"}]})
        elif path.endswith(":streamGenerateContent"):
            self.reply(200, b'data: {"modelVersion":"vendor-model","candidates":[{"content":{"role":"model","parts":[{"text":"hello"}]},"finishReason":"STOP"}]}\n\n', "text/event-stream")
        elif path.endswith(":countTokens"):
            self.reply(200, {"totalTokens": 3})
        else:
            self.reply(404, {})

    def do_GET(self):
        expiry = self.record()
        if urlsplit(self.path).path == "/v1beta/" + VENDOR:
            self.reply(200, self.cache(expiry))
        else:
            self.reply(404, {})

    def do_PATCH(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        expiry = self.record(body)
        if urlsplit(self.path).path == "/v1beta/" + VENDOR:
            self.reply(200, self.cache(expiry))
        else:
            self.reply(404, {})

    def do_DELETE(self):
        self.record()
        self.reply(200 if urlsplit(self.path).path == "/v1beta/" + VENDOR else 404, {})


class GeminiCache(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), GeminiMock)
        self.server.daemon_threads = True
        self.server.lock = threading.Lock()
        self.server.calls = []
        self.server.expire_seconds = 3600
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        upstream = self.server.server_address[1]
        self.path = Path(self.temp.name) / "config.toml"
        self.path.write_text(f'''listen = "127.0.0.1:{self.port}"
[gemini_cache]
path = {json.dumps(str(Path(self.temp.name) / "cache.sqlite"))}
ttl_secs = 7200
[models]
gemini = [{{ upstream = "provider", model = "vendor-model" }}]
other = [{{ upstream = "provider", model = "vendor-other" }}]
[upstreams.provider]
base_url = "http://127.0.0.1:{upstream}/v1beta"
[upstreams.provider.accounts]
a = "GEMINI_CACHE_ACCOUNT_A"
b = "GEMINI_CACHE_ACCOUNT_B"
[upstreams.provider.models.vendor-model]
protocols = ["gemini"]
inputs = ["text"]
tools = true
streaming = true
[upstreams.provider.models.vendor-other]
protocols = ["gemini"]
inputs = ["text"]
tools = true
streaming = true
[callers.a]
key_env = "GEMINI_CACHE_CALLER_A"
models = ["gemini", "other"]
[callers.b]
key_env = "GEMINI_CACHE_CALLER_B"
models = ["gemini", "other"]
''')
        self.log = open(Path(self.temp.name) / "gateway.log", "w+")
        self.addCleanup(self.log.close)
        self.proc = None
        self.addCleanup(self.stop_process)
        self.start_process()

    def stop_server(self):
        self.server.shutdown()
        self.server.server_close()

    def start_process(self):
        env = dict(os.environ, SLUICE_CONFIG=str(self.path), GEMINI_CACHE_ACCOUNT_A=ACCOUNT_A, GEMINI_CACHE_ACCOUNT_B=ACCOUNT_B,
                   GEMINI_CACHE_CALLER_A=CALLER_A, GEMINI_CACHE_CALLER_B=CALLER_B)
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

    def request(self, method, path, body=None, key=CALLER_A):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = {} if key is None else {"x-goog-api-key": key}
        payload = None if body is None else json.dumps(body).encode()
        if payload is not None:
            headers["Content-Type"] = "application/json"
        try:
            conn.request(method, path, payload, headers)
            response = conn.getresponse()
            raw = response.read()
            self.assertNotIn(VENDOR.encode(), raw)
            return response.status, raw
        finally:
            conn.close()

    def calls(self):
        with self.server.lock:
            return list(self.server.calls)

    def create(self, key=CALLER_A, ttl="3600s"):
        body = {"model": "models/gemini", "displayName": "local-cache", "ttl": ttl,
                "contents": [{"role": "user", "parts": [{"text": "context"}]}]}
        status, raw = self.request("POST", PREFIX, body, key)
        self.assertEqual(status, 200, raw)
        result = json.loads(raw)
        self.assertRegex(result["name"], r"^cachedContents/sluice_[0-9a-f]{32}$")
        self.assertEqual(result["model"], "models/gemini")
        return result["name"]

    def test_create_list_get_patch_delete_restart_and_owner(self):
        before = len(self.calls())
        self.assertEqual(self.request("GET", PREFIX, key=None)[0], 401)
        self.assertEqual(len(self.calls()), before)
        name = self.create()
        first = self.calls()[0]
        self.assertEqual(first[:3], ("POST", PREFIX, ACCOUNT_A))
        self.assertEqual(first[3]["model"], "models/vendor-model")
        for key in (CALLER_A, CALLER_B):
            status, raw = self.request("GET", PREFIX, key=key)
            self.assertEqual(status, 200, raw)
            entries = json.loads(raw).get("cachedContents", [])
            self.assertEqual([item["name"] for item in entries], [name] if key == CALLER_A else [])
        for method in ("GET", "PATCH", "DELETE"):
            for key, target in ((CALLER_B, name), (CALLER_A, VENDOR), (CALLER_A, "cachedContents/sluice_" + "0" * 32)):
                with self.subTest(method=method, key=key, target=target):
                    before = len(self.calls())
                    body = {"ttl": "60s"} if method == "PATCH" else None
                    path = "/v1beta/" + target + ("?updateMask=ttl" if method == "PATCH" else "")
                    self.assertEqual(self.request(method, path, body, key)[0], 404)
                    self.assertEqual(len(self.calls()), before)
        self.stop_process()
        self.start_process()
        status, raw = self.request("GET", "/v1beta/" + name)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["name"], name)
        self.assertEqual(self.calls()[-1][:3], ("GET", "/v1beta/" + VENDOR, first[2]))
        future = (datetime.now(timezone.utc) + timedelta(minutes=30)).isoformat().replace("+00:00", "Z")
        for mask, body in (("ttl", {"ttl": "1800s"}), ("expireTime", {"expireTime": future})):
            status, raw = self.request("PATCH", "/v1beta/" + name + "?updateMask=" + mask, body)
            self.assertEqual(status, 200, raw)
            self.assertEqual(json.loads(raw)["name"], name)
            self.assertEqual(self.calls()[-1][:3], ("PATCH", "/v1beta/" + VENDOR + "?updateMask=" + mask, first[2]))
            self.assertEqual(self.calls()[-1][3], body)
        status, raw = self.request("DELETE", "/v1beta/" + name)
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.calls()[-1][:3], ("DELETE", "/v1beta/" + VENDOR, first[2]))
        before = len(self.calls())
        self.assertEqual(self.request("GET", "/v1beta/" + name)[0], 404)
        self.assertEqual(self.generate("gemini", "generateContent", name)[0], 404)
        self.assertEqual(len(self.calls()), before)

    def generate(self, alias, action, name, key=CALLER_A):
        path = "/v1beta/models/" + alias + ":" + action
        if action == "streamGenerateContent":
            path += "?alt=sse"
        body = {"cachedContent": name, "contents": [{"role": "user", "parts": [{"text": "hello"}]}]}
        return self.request("POST", path, body, key)

    def test_generate_stream_count_use_bound_owner_and_rewrite_reference(self):
        name = self.create()
        owner = self.calls()[0][2]
        self.stop_process()
        self.start_process()
        for action in ("generateContent", "streamGenerateContent", "countTokens"):
            with self.subTest(action=action):
                status, raw = self.generate("gemini", action, name)
                self.assertEqual(status, 200, raw)
                actual = self.calls()[-1]
                self.assertEqual(actual[0], "POST")
                self.assertEqual(urlsplit(actual[1]).path, "/v1beta/models/vendor-model:" + action)
                self.assertEqual(actual[2], owner)
                self.assertEqual(actual[3]["cachedContent"], VENDOR)
                self.assertNotIn(name, json.dumps(actual[3]))
        for alias, key, ref in (("gemini", CALLER_B, name), ("other", CALLER_A, name), ("gemini", CALLER_A, VENDOR)):
            for action in ("generateContent", "streamGenerateContent", "countTokens"):
                before = len(self.calls())
                self.assertEqual(self.generate(alias, action, ref, key)[0], 404)
                self.assertEqual(len(self.calls()), before)

    def test_expired_public_name_is_rejected_without_provider_request(self):
        self.server.expire_seconds = 1
        name = self.create(ttl="1s")
        time.sleep(1.2)
        before = len(self.calls())
        self.assertEqual(self.request("GET", "/v1beta/" + name)[0], 404)
        self.assertEqual(self.generate("gemini", "generateContent", name)[0], 404)
        self.assertEqual(len(self.calls()), before)

    def test_optional_google_genai_sdk_lifecycle_and_generation(self):
        try:
            from google import genai
            from google.genai import types
        except ImportError:
            self.skipTest("install google-genai to exercise the official SDK")
        client = genai.Client(api_key=CALLER_A, http_options=types.HttpOptions(base_url=f"http://127.0.0.1:{self.port}", api_version="v1beta"))
        self.addCleanup(client.close)
        cache = client.caches.create(model="gemini", config={"contents": ["context"], "ttl": "3600s"})
        self.assertRegex(cache.name, r"^cachedContents/sluice_[0-9a-f]{32}$")
        self.assertIn(cache.name, [item.name for item in client.caches.list()])
        self.assertEqual(client.caches.get(name=cache.name).name, cache.name)
        self.assertEqual(client.caches.update(name=cache.name, config={"ttl": "1800s"}).name, cache.name)
        result = client.models.generate_content(model="gemini", contents="hello", config={"cached_content": cache.name})
        self.assertEqual(result.text, "hello")
        client.caches.delete(name=cache.name)


if __name__ == "__main__":
    unittest.main()
