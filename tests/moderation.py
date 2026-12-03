"""Local native moderation acceptance; optional official OpenAI SDK test."""
import copy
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

CALLER = "moderation-private-caller"
UNIQUE = "moderation-private-unique"
AMBIGUOUS = "moderation-private-ambiguous"
ACCOUNT = "moderation-private-account"
PROMPT = "moderation-private-prompt-never-log"
IMAGE = "data:image/png;base64,cHJpdmF0ZS1pbWFnZQ=="
CATEGORY = "private-test-category"


class ModerationUpstream(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with self.server.lock:
            self.server.calls.append((self.path, self.headers.get("Authorization"), body))
            malformed = self.server.malformed
        results = [{"flagged": False, "categories": {CATEGORY: False}, "category_scores": {CATEGORY: 0.01}},
                   {"flagged": True, "categories": {CATEGORY: True}, "category_scores": {CATEGORY: 0.9}}]
        if malformed:
            results = [{"flagged": "yes", "categories": {}}]
        response = {"id": "mod-local", "model": body.get("model"), "results": results}
        if self.path.endswith(("/input_tokens", "/count_tokens")):
            response = {"input_tokens": 3}
        elif self.path.endswith(":countTokens"):
            response = {"totalTokens": 3}
        elif self.path.endswith("/count-tokens"):
            response = {"inputTokens": 3}
        elif self.path == "/v1/chat/completions":
            response = {"id": "chat-local", "model": body["model"], "object": "chat.completion",
                        "choices": [{"index": 0, "message": {"role": "assistant", "content": "ack"},
                                     "finish_reason": "stop"}]}
        data = json.dumps(response).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class Moderation(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), ModerationUpstream)
        self.server.daemon_threads = True
        self.server.lock = threading.Lock()
        self.server.calls = []
        self.server.malformed = False
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        upstream = self.server.server_address[1]
        path = Path(self.temp.name) / "config.toml"
        path.write_text(f'''listen = "127.0.0.1:{self.port}"
[models]
omni-moderation-latest = [{{ upstream = "provider", model = "omni-real" }}]
text = [{{ upstream = "provider", model = "text-real" }}]
vision = [{{ upstream = "provider", model = "text-real" }}, {{ upstream = "provider", model = "omni-real" }}]
limited = [{{ upstream = "provider", model = "omni-real" }}]
chat = [{{ upstream = "provider", model = "chat-real" }}]
cross = [{{ upstream = "provider", model = "cross-real" }}]
[upstreams.provider]
base_url = "http://127.0.0.1:{upstream}/v1"
[upstreams.provider.accounts]
a = "MODERATION_ACCOUNT"
[upstreams.provider.models.omni-real]
protocols = ["moderations"]
inputs = ["text", "image"]
tools = false
streaming = false
[upstreams.provider.models.text-real]
protocols = ["moderations"]
inputs = ["text"]
tools = false
streaming = false
[upstreams.provider.models.chat-real]
protocols = ["chat_completions"]
inputs = ["text"]
[upstreams.provider.models.cross-real]
protocols = ["responses", "messages", "gemini", "bedrock_converse"]
inputs = ["text"]
[callers.full]
key_env = "MODERATION_CALLER"
models = ["omni-moderation-latest", "text", "vision", "limited", "chat", "cross"]
[callers.unique]
key_env = "MODERATION_UNIQUE"
models = ["text"]
[callers.ambiguous]
key_env = "MODERATION_AMBIGUOUS"
models = ["text", "vision"]
[traffic.models.limited]
requests_per_minute = 1
[chat_request_policy.chat]
blocked_literals = ["blocked-example"]
redacted_literals = ["private-prefix", "prefix-42"]
[chat_request_policy.cross]
protocols = ["responses", "messages", "gemini", "bedrock_converse"]
blocked_literals = ["blocked-example"]
redacted_literals = ["private-prefix"]
''')
        if self._testMethodName == "test_cross_protocol_count_requests_screen_text_before_dispatch":
            path.write_text(path.read_text().replace("[chat_request_policy.", "[request_policy."))
        self.log = open(Path(self.temp.name) / "gateway.log", "w+")
        self.addCleanup(self.log.close)
        env = dict(os.environ, SLUICE_CONFIG=str(path), MODERATION_ACCOUNT=ACCOUNT, MODERATION_CALLER=CALLER,
                   MODERATION_UNIQUE=UNIQUE, MODERATION_AMBIGUOUS=AMBIGUOUS)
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

    def moderate(self, body, key=CALLER):
        return self.request("POST", "/v1/moderations", body, key)

    def calls(self):
        with self.server.lock:
            return list(self.server.calls)

    def summary(self, request_id):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            self.log.flush()
            self.log.seek(0)
            text = self.log.read()
            records = [json.loads(line).get("fields", {}) for line in text.splitlines() if line.startswith("{")]
            matches = [r for r in records if r.get("event") == "moderation_summary" and r.get("request_id") == request_id]
            if matches:
                self.assertEqual(len(matches), 1)
                return matches[0], text
            time.sleep(0.02)
        self.fail("moderation summary missing")

    def test_chat_policy_rejects_without_dispatch_and_redacts_only_prompt_text(self):
        body = {"model": "chat", "messages": [{"role": "user", "content": "contains blocked-example"}]}
        path = "/v1/chat/completions"
        self.assertEqual(self.request("POST", path, body, key=UNIQUE)[0], 404)
        self.assertEqual(self.request("POST", path, body)[0], 403)
        body["messages"][0]["content"] = "a" * 65537
        self.assertEqual(self.request("POST", path, body)[0], 413)
        self.assertEqual(self.calls(), [])
        body["messages"] = [{"role": "user", "content": [
            {"type": "text", "text": "a private-prefix-42 b"},
            {"type": "text", "text": "c private-prefix d"}]}]
        status, headers, raw = self.request("POST", path, body)
        self.assertEqual(status, 200, raw)
        forwarded = self.calls()[0][2]
        self.assertEqual(forwarded["model"], "chat-real")
        self.assertEqual(forwarded["messages"][0]["content"],
                         [{"type": "text", "text": "a [REDACTED] b"},
                          {"type": "text", "text": "c [REDACTED] d"}])
        self.log.flush()
        self.log.seek(0)
        text = self.log.read()
        self.assertIn("chat_policy_redacted", text)
        self.assertIn(headers["x-request-id"], text)
        self.assertNotIn("private-prefix", text)
        self.assertNotIn("blocked-example", text)

    def test_cross_protocol_count_requests_screen_text_before_dispatch(self):
        secret = "before private-prefix after"
        cases = [
            ("/v1/responses/input_tokens", {"model": "cross", "input": secret},
             ("input",), {"input_tokens": 3}),
            ("/v1/messages/count_tokens", {"model": "cross", "system": [{"type": "text", "text": secret}],
                                           "messages": [{"role": "user", "content": "hello"}]},
             ("system", 0, "text"), {"input_tokens": 3}),
            ("/v1beta/models/cross:countTokens", {"contents": [{"role": "user", "parts": [{"text": secret}]}]},
             ("contents", 0, "parts", 0, "text"), {"totalTokens": 3}),
            ("/v1/bedrock/count-tokens", {"model": "cross", "input": {"converse": {
                "system": [{"text": "hello"}], "messages": [{"role": "user", "content": [
                    {"guardContent": {"text": {"text": secret}}}]}]}}},
             ("input", "converse", "messages", 0, "content", 0, "guardContent", "text", "text"), {"inputTokens": 3}),
        ]
        for path, body, keys, expected in cases:
            with self.subTest(path=path):
                blocked = copy.deepcopy(body)
                field = blocked
                for key in keys[:-1]:
                    field = field[key]
                field[keys[-1]] = "blocked-example"
                count = len(self.calls())
                status, _, raw = self.request("POST", path, blocked)
                self.assertEqual(status, 403, raw)
                self.assertEqual(len(self.calls()), count)
                status, _, raw = self.request("POST", path, body)
                self.assertEqual(status, 200, raw)
                self.assertEqual(json.loads(raw), expected)
                self.assertEqual(len(self.calls()), count + 1)
                forwarded = self.calls()[-1][2]
                for key in keys:
                    forwarded = forwarded[key]
                self.assertEqual(forwarded, "before [REDACTED] after")
        self.log.flush()
        self.log.seek(0)
        log = self.log.read()
        self.assertIn("request_policy_redacted", log)
        self.assertNotIn("private-prefix", log)
        self.assertNotIn("blocked-example", log)

    def test_default_alias_and_unique_fallback_preserve_response_and_redact_audit(self):
        body = {"input": [PROMPT, "another input"]}
        status, headers, raw = self.moderate(body)
        self.assertEqual(status, 200, raw)
        response = json.loads(raw)
        self.assertEqual(response["model"], "omni-moderation-latest")
        self.assertEqual([item["flagged"] for item in response["results"]], [False, True])
        self.assertEqual(response["results"][1]["categories"], {CATEGORY: True})
        self.assertEqual(self.calls()[0], ("/v1/moderations", "Bearer " + ACCOUNT, {**body, "model": "omni-real"}))
        summary, log = self.summary(headers["x-request-id"])
        self.assertEqual((summary["checked"], summary["flagged"]), (2, 1))
        for secret in (PROMPT, IMAGE, CATEGORY, CALLER, ACCOUNT):
            self.assertNotIn(secret, log)
        status, _, raw = self.moderate({"input": "hello"}, UNIQUE)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["model"], "text")
        self.assertEqual(self.calls()[-1][2]["model"], "text-real")

    def test_image_capability_routes_to_vision_and_preserves_input(self):
        items = [{"type": "text", "text": PROMPT}, {"type": "image_url", "image_url": {"url": IMAGE}}]
        body = {"model": "vision", "input": items}
        status, headers, raw = self.moderate(body)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["model"], "vision")
        self.assertEqual(self.calls()[-1], ("/v1/moderations", "Bearer " + ACCOUNT, {**body, "model": "omni-real"}))
        _, log = self.summary(headers["x-request-id"])
        self.assertNotIn(PROMPT, log)
        self.assertNotIn(IMAGE, log)
        self.assertNotIn(CATEGORY, log)
        before = len(self.calls())
        self.assertEqual(self.moderate({"model": "text", "input": items})[0], 400)
        self.assertEqual(len(self.calls()), before)

    def test_invalid_or_unauthorized_requests_are_local(self):
        cases = [({"input": "hello"}, AMBIGUOUS, 400, "model_required"),
                 ({"model": "omni-moderation-latest", "input": "hello"}, UNIQUE, 404, None),
                 ({"model": "vision", "input": "hello"}, None, 401, None),
                 ({"model": "vision", "input": []}, CALLER, 400, None),
                 ({"model": "vision", "input": 42}, CALLER, 400, None),
                 ({"model": "vision", "input": [{"type": "unknown", "text": "hello"}]}, CALLER, 400, None),
                 ({"model": "vision", "input": "hello", "stream": True}, CALLER, 400, None)]
        for body, key, expected, code in cases:
            with self.subTest(body=body, key=key):
                before = len(self.calls())
                status, _, raw = self.moderate(body, key)
                self.assertEqual(status, expected, raw)
                if code:
                    self.assertEqual(json.loads(raw)["error"]["code"], code)
                self.assertEqual(len(self.calls()), before)

    def test_bad_upstream_response_and_local_rate_limit(self):
        self.server.malformed = True
        status, _, _ = self.moderate({"model": "vision", "input": "hello"})
        self.assertEqual(status, 502)
        self.server.malformed = False
        body = {"model": "limited", "input": "hello"}
        self.assertEqual(self.moderate(body)[0], 200)
        before = len(self.calls())
        status, _, raw = self.moderate(body)
        self.assertEqual(status, 429, raw)
        self.assertEqual(json.loads(raw)["error"]["scope"], "model")
        self.assertEqual(len(self.calls()), before)

    def test_optional_openai_sdk_moderations(self):
        try:
            from openai import OpenAI
        except ImportError:
            self.skipTest("install openai to exercise the official SDK")
        client = OpenAI(api_key=CALLER, base_url=f"http://127.0.0.1:{self.port}/v1", max_retries=0)
        self.addCleanup(client.close)
        result = client.moderations.create(input="hello", model="omni-moderation-latest")
        self.assertEqual(result.model, "omni-moderation-latest")
        self.assertEqual([item.flagged for item in result.results], [False, True])
        self.assertEqual(self.calls()[-1][2]["model"], "omni-real")


if __name__ == "__main__":
    unittest.main()
