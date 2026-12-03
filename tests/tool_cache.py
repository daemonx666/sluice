"""Local acceptance of caller-scoped Chat/Responses prompt cache keys."""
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

from gateway_e2e import BINARY, ROOT, free_port

CALLER_A = "cache-private-caller-a"
CALLER_B = "cache-private-caller-b"
ACCOUNT_A = "cache-private-account-a"
ACCOUNT_B = "cache-private-account-b"
USER_KEY = "private-cache-seed"
CHAT_TOOLS = [{"type": "function", "function": {"name": "lookup", "parameters": {"type": "object", "properties": {"q": {"type": "string"}}}}}]
RESP_TOOLS = [{"type": "function", "name": "lookup", "parameters": {"type": "object", "properties": {"q": {"type": "string"}}}}]


class Upstream(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with self.server.lock:
            self.server.calls.append((self.path, self.headers.get("Authorization"), body))
            self.server.received_conv_headers.append(self.headers.get("x-grok-conv-id"))
        if self.path.endswith("/chat/completions"):
            result = {"id": "chat_local", "object": "chat.completion", "created": 1, "model": body["model"],
                      "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
                      "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5,
                                "prompt_tokens_details": {"cached_tokens": 2}}}
        else:
            result = {"id": "resp_local", "object": "response", "created_at": 1, "model": body["model"], "status": "completed",
                      "output": [{"id": "msg_local", "type": "message", "role": "assistant", "status": "completed",
                                  "content": [{"type": "output_text", "text": "ok", "annotations": []}]}],
                      "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5,
                                "input_tokens_details": {"cached_tokens": 2}}}
        data = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class ToolCache(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
        self.server.daemon_threads = True
        self.server.lock = threading.Lock()
        self.server.calls = []
        self.server.received_conv_headers = []
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        upstream = self.server.server_address[1]
        path = Path(self.temp.name) / "config.toml"
        path.write_text(f'''listen = "127.0.0.1:{self.port}"
[models]
single = [{{ upstream = "single", model = "real" }}]
other = [{{ upstream = "single", model = "real" }}]
accounts = [{{ upstream = "multi", model = "real" }}]
upstreams = [{{ upstream = "single", model = "real", priority = 0 }}, {{ upstream = "mirror", model = "real", priority = 0 }}]
converted = [{{ upstream = "single", model = "responses-real", convert_from = "chat_completions" }}]
[upstreams.single]
base_url = "http://127.0.0.1:{upstream}/v1"
[upstreams.single.accounts]
a = "CACHE_ACCOUNT_A"
[upstreams.single.models.real]
protocols = ["chat_completions", "responses"]
inputs = ["text"]
tools = true
streaming = false
[upstreams.single.models.responses-real]
protocols = ["responses"]
inputs = ["text"]
tools = true
streaming = false
[upstreams.multi]
base_url = "http://127.0.0.1:{upstream}/v1"
[upstreams.multi.accounts]
a = "CACHE_ACCOUNT_A"
b = "CACHE_ACCOUNT_B"
[upstreams.multi.models.real]
protocols = ["chat_completions", "responses"]
inputs = ["text"]
tools = true
streaming = false
[upstreams.mirror]
base_url = "http://127.0.0.1:{upstream}/mirror/v1"
[upstreams.mirror.accounts]
a = "CACHE_ACCOUNT_A"
[upstreams.mirror.models.real]
protocols = ["chat_completions", "responses"]
inputs = ["text"]
tools = true
streaming = false
[callers.a]
key_env = "CACHE_CALLER_A"
models = ["single", "other", "accounts", "upstreams", "converted"]
[callers.b]
key_env = "CACHE_CALLER_B"
models = ["single", "other", "accounts", "upstreams", "converted"]
''')
        self.log = open(Path(self.temp.name) / "gateway.log", "w+")
        self.addCleanup(self.log.close)
        env = dict(os.environ, SLUICE_CONFIG=str(path), CACHE_CALLER_A=CALLER_A, CACHE_CALLER_B=CALLER_B,
                   CACHE_ACCOUNT_A=ACCOUNT_A, CACHE_ACCOUNT_B=ACCOUNT_B)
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

    def request(self, method, path, body=None, key=CALLER_A, *, extra_headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = {} if key is None else {"Authorization": "Bearer " + key}
        if extra_headers:
            headers.update(extra_headers)
        payload = None if body is None else json.dumps(body).encode()
        if payload is not None:
            headers["Content-Type"] = "application/json"
        try:
            conn.request(method, path, payload, headers)
            response = conn.getresponse()
            return response.status, response.read()
        finally:
            conn.close()

    def calls(self):
        with self.server.lock:
            return list(self.server.calls)

    def make(self, protocol="chat", alias="single", key=CALLER_A, **extra):
        if protocol == "chat":
            path = "/v1/chat/completions"
            body = {"model": alias, "messages": [{"role": "user", "content": "hello"}], **extra}
        else:
            path = "/v1/responses"
            body = {"model": alias, "input": "hello", "store": False, **extra}
        return self.request("POST", path, body, key)

    def scoped(self, protocol="chat", alias="single", key=CALLER_A, **extra):
        status, raw = self.make(protocol, alias, key, prompt_cache_key=USER_KEY, **extra)
        self.assertEqual(status, 200, raw)
        value = self.calls()[-1][2]["prompt_cache_key"]
        self.assertRegex(value, r"^[0-9a-f]{64}$")
        self.assertNotEqual(value, USER_KEY)
        return value, json.loads(raw)

    def test_scope_is_deterministic_and_isolates_caller_alias_protocol_and_user_key(self):
        original, _ = self.scoped()
        again, _ = self.scoped()
        other_caller, _ = self.scoped(key=CALLER_B)
        other_alias, _ = self.scoped(alias="other")
        other_protocol, _ = self.scoped(protocol="responses")
        self.assertEqual(original, again)
        self.assertEqual(len({original, other_caller, other_alias, other_protocol}), 4)
        status, raw = self.make(prompt_cache_key="another-private-key")
        self.assertEqual(status, 200, raw)
        changed = self.calls()[-1][2]["prompt_cache_key"]
        self.assertRegex(changed, r"^[0-9a-f]{64}$")
        self.assertNotEqual(changed, original)

    def test_account_round_robin_has_stable_distinct_scope(self):
        seen = []
        for _ in range(4):
            value, _ = self.scoped(alias="accounts")
            seen.append((self.calls()[-1][1], value))
        self.assertEqual({account for account, _ in seen}, {"Bearer " + ACCOUNT_A, "Bearer " + ACCOUNT_B})
        self.assertEqual(seen[0], seen[2])
        self.assertEqual(seen[1], seen[3])
        self.assertNotEqual(seen[0][1], seen[1][1])

    def test_upstream_scope_is_distinct_with_same_alias_and_account(self):
        values = [self.scoped(alias="upstreams")[0] for _ in range(4)]
        self.assertEqual(values[0], values[2])
        self.assertEqual(values[1], values[3])
        self.assertNotEqual(values[0], values[1])
        self.assertEqual({call[0] for call in self.calls()}, {"/v1/chat/completions", "/mirror/v1/chat/completions"})
        self.assertTrue(all(call[1] == "Bearer " + ACCOUNT_A for call in self.calls()))

    def test_native_tools_and_cached_usage_preserved_and_tool_change_scopes_key(self):
        for protocol, tools, cached_field in (("chat", CHAT_TOOLS, "prompt_tokens_details"),
                                              ("responses", RESP_TOOLS, "input_tokens_details")):
            with self.subTest(protocol=protocol):
                key1, result = self.scoped(protocol=protocol, tools=tools)
                self.assertEqual(self.calls()[-1][2]["tools"], tools)
                self.assertEqual(result["usage"][cached_field]["cached_tokens"], 2)
                key2, _ = self.scoped(protocol=protocol, tools=tools)
                self.assertEqual(key1, key2)
                changed_tools = json.loads(json.dumps(tools))
                if protocol == "chat":
                    changed_tools[0]["function"]["name"] = "lookup_other"
                else:
                    changed_tools[0]["name"] = "lookup_other"
                key3, _ = self.scoped(protocol=protocol, tools=changed_tools)
                self.assertNotEqual(key1, key3)
                self.assertEqual(self.calls()[-1][2]["tools"], changed_tools)

    def test_absent_and_null_preserve_wire_behavior(self):
        for protocol in ("chat", "responses"):
            with self.subTest(protocol=protocol):
                self.assertEqual(self.make(protocol)[0], 200)
                self.assertNotIn("prompt_cache_key", self.calls()[-1][2])
                self.assertEqual(self.make(protocol, prompt_cache_key=None)[0], 200)
                self.assertIsNone(self.calls()[-1][2].get("prompt_cache_key"))

    def test_invalid_key_is_rejected_before_dispatch(self):
        for protocol in ("chat", "responses"):
            for invalid in ("", "bad\nkey", "bad\x00key", "x" * 65, 42, False, [], {}):
                with self.subTest(protocol=protocol, invalid=invalid):
                    before = len(self.calls())
                    status, _ = self.make(protocol, prompt_cache_key=invalid)
                    self.assertEqual(status, 400)
                    self.assertEqual(len(self.calls()), before)

    def test_grok_header_uses_the_existing_scope_and_body_key_precedence(self):
        path = "/v1/responses"
        body = {"model": "single", "input": "hello", "store": False, "tools": RESP_TOOLS}
        public_key, _ = self.scoped(protocol="responses", tools=RESP_TOOLS)
        headers = {"X-Grok-Conv-Id": USER_KEY}
        result, raw = self.request("POST", path, body, extra_headers=headers)
        self.assertEqual(result, 200, raw)
        self.assertEqual(self.calls()[-1][2]["prompt_cache_key"], public_key)
        self.assertEqual(self.calls()[-1][2]["tools"], RESP_TOOLS)
        result, raw = self.request("POST", path, body, CALLER_B, extra_headers=headers)
        self.assertEqual(result, 200, raw)
        self.assertNotEqual(self.calls()[-1][2]["prompt_cache_key"], public_key)
        preferred, _ = self.scoped(protocol="responses", tools=RESP_TOOLS)
        result, raw = self.request("POST", path, {**body, "prompt_cache_key": USER_KEY},
                                   extra_headers={"x-grok-conv-id": "different-conversation"})
        self.assertEqual(result, 200, raw)
        self.assertEqual(self.calls()[-1][2]["prompt_cache_key"], preferred)
        self.assertEqual(set(self.server.received_conv_headers), {None})
        before = len(self.calls())
        result, _ = self.request("POST", path, body, extra_headers={"x-grok-conv-id": "x" * 65})
        self.assertEqual(result, 400)
        self.assertEqual(len(self.calls()), before)

    def test_chat_to_responses_conversion_passes_scoped_key(self):
        first, result = self.scoped(alias="converted", tools=CHAT_TOOLS)
        self.assertEqual(result["model"], "converted")
        self.assertEqual(self.calls()[-1][0], "/v1/responses")
        self.assertEqual(self.calls()[-1][2]["tools"][0]["name"], "lookup")
        self.assertEqual(result["usage"]["prompt_tokens_details"]["cached_tokens"], 2)
        second, _ = self.scoped(alias="converted", tools=CHAT_TOOLS)
        self.assertEqual(first, second)


if __name__ == "__main__":
    unittest.main()
