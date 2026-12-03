"""Native protocol HTTP acceptance tests. Build first: cargo build; python3 tests/native_protocols.py"""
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

from gateway_e2e import BINARY, CALLER, ROOT, free_port

SYSTEM_KEY = "system-one-private-key"
KEYS = {"responses": "response-upstream-key", "messages": "messages-upstream-key", "gemini": "gemini-upstream-key"}
ALIASES = {"responses": "response-alias", "messages": "message-alias", "gemini": "gemini-alias"}
MODELS = {"responses": "response-real", "messages": "message-real", "gemini": "gemini-real"}


class NativeHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        headers = {k.lower(): v for k, v in self.headers.items()}
        with self.server.lock:
            self.server.calls.append((self.path, headers, body))
            status, result, content_type = self.server.reply
        payload = result if isinstance(result, bytes) else json.dumps(result).encode()
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


class NativeProtocols(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), NativeHandler)
        self.server.daemon_threads = True
        self.server.lock = threading.Lock()
        self.server.calls = []
        self.server.reply = (200, {}, "application/json")
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        upstream_port = self.server.server_address[1]
        config = f'''listen = "127.0.0.1:{self.port}"
[models]
decision-alias = [{{ upstream = "typesafe", model = "decision-real" }}]
response-alias = [{{ upstream = "responses", model = "response-real" }}]
message-alias = [{{ upstream = "messages", model = "message-real" }}]
gemini-alias = [{{ upstream = "gemini", model = "gemini-real" }}]
[upstreams.responses]
base_url = "http://127.0.0.1:{upstream_port}/v1"
[upstreams.responses.accounts]
a = "NATIVE_RESPONSES_KEY"
[upstreams.responses.models.response-real]
protocols = ["responses"]
inputs = ["text"]
tools = true
streaming = true
[upstreams.messages]
base_url = "http://127.0.0.1:{upstream_port}/v1"
[upstreams.messages.accounts]
a = "NATIVE_MESSAGES_KEY"
[upstreams.messages.models.message-real]
protocols = ["messages"]
inputs = ["text"]
tools = true
streaming = true
[upstreams.gemini]
base_url = "http://127.0.0.1:{upstream_port}/v1beta"
[upstreams.gemini.accounts]
a = "NATIVE_GEMINI_KEY"
[upstreams.gemini.models.gemini-real]
protocols = ["gemini"]
inputs = ["text"]
tools = true
streaming = true
[upstreams.typesafe]
base_url = "http://127.0.0.1:{upstream_port}/v1"
[upstreams.typesafe.accounts]
a = "TYPE_SAFE_TEST_KEY"
[upstreams.typesafe.models.decision-real]
protocols = ["system_one"]
inputs = ["text"]
[callers.team]
key_env = "NATIVE_CALLER_KEY"
models = ["decision-alias", "response-alias", "message-alias", "gemini-alias"]
[traffic.models.limited-alias]
requests_per_minute = 1
'''
        # Each model has independent admission and credential state.
        config = config.replace('gemini-alias = [{ upstream = "gemini", model = "gemini-real" }]',
                                'gemini-alias = [{ upstream = "gemini", model = "gemini-real" }]\nlimited-alias = [{ upstream = "responses", model = "response-real" }]')
        config = config.replace('"gemini-alias"]', '"gemini-alias", "limited-alias"]')
        path = Path(self.temp.name) / "config.toml"
        path.write_text(config)
        self.log = open(Path(self.temp.name) / "gateway.log", "w+")
        self.addCleanup(self.log.close)
        env = dict(os.environ, SLUICE_CONFIG=str(path), NATIVE_CALLER_KEY=CALLER,
                   NATIVE_RESPONSES_KEY=KEYS["responses"], NATIVE_MESSAGES_KEY=KEYS["messages"],
                   NATIVE_GEMINI_KEY=KEYS["gemini"], TYPE_SAFE_TEST_KEY=SYSTEM_KEY)
        self.proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=self.log, stderr=self.log)
        self.addCleanup(self.stop_process)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                self.log.flush()
                self.log.seek(0)
                self.fail("gateway exited during startup: " + self.log.read())
            try:
                if self.request("/healthz", method="GET", key=None)[0] == 200:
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

    def request(self, path, body=None, *, method="POST", key=CALLER, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = dict(headers or {})
        if key is not None:
            headers["Authorization"] = "Bearer " + key
        payload = None if body is None else json.dumps(body).encode()
        if payload is not None:
            headers["Content-Type"] = "application/json"
        try:
            conn.request(method, path, payload, headers)
            response = conn.getresponse()
            return response.status, {k.lower(): v for k, v in response.getheaders()}, response.read()
        finally:
            conn.close()

    def reply(self, result, *, status=200, content_type="application/json"):
        with self.server.lock:
            self.server.reply = (status, result, content_type)

    def calls(self):
        with self.server.lock:
            return list(self.server.calls)

    def completed(self, request_id):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            self.log.flush()
            self.log.seek(0)
            lines = self.log.read().splitlines()
            records = [json.loads(line).get("fields", {}) for line in lines if line.startswith("{")]
            matches = [r for r in records if r.get("event") == "request_completed" and r.get("request_id") == request_id]
            if matches:
                return matches[-1]
            time.sleep(0.02)
        self.fail("completion audit missing for " + request_id)

    def test_json_credentials_alias_tools_and_usage(self):
        cases = [
            ("responses", "/v1/responses", {"model": ALIASES["responses"], "input": "hello", "tools": [{"type": "function", "name": "lookup", "parameters": {"type": "object"}}]},
             {"id": "resp_1", "object": "response", "model": MODELS["responses"], "status": "completed", "output": [{"type": "function_call", "name": "lookup", "arguments": "{}", "call_id": "call_1"}], "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}}, {}, "authorization", "Bearer " + KEYS["responses"]),
            ("messages", "/v1/messages", {"model": ALIASES["messages"], "max_tokens": 20, "messages": [{"role": "user", "content": "hello"}], "tools": [{"name": "lookup", "input_schema": {"type": "object"}}]},
             {"id": "msg_1", "type": "message", "model": MODELS["messages"], "role": "assistant", "content": [{"type": "tool_use", "id": "tool_1", "name": "lookup", "input": {}}], "stop_reason": "tool_use", "usage": {"input_tokens": 3, "output_tokens": 2}}, {"x-api-key": CALLER, "anthropic-version": "2023-06-01"}, "x-api-key", KEYS["messages"]),
            ("gemini", "/v1beta/models/gemini-alias:generateContent", {"contents": [{"role": "user", "parts": [{"text": "hello"}]}], "tools": [{"functionDeclarations": [{"name": "lookup"}]}]},
             {"modelVersion": MODELS["gemini"], "candidates": [{"content": {"role": "model", "parts": [{"functionCall": {"name": "lookup", "args": {}}}]}, "finishReason": "STOP"}], "usageMetadata": {"promptTokenCount": 3, "candidatesTokenCount": 2, "totalTokenCount": 5}}, {"x-goog-api-key": CALLER}, "x-goog-api-key", KEYS["gemini"]),
        ]
        for protocol, path, body, result, inbound, auth_header, expected in cases:
            with self.subTest(protocol=protocol):
                self.reply(result)
                status, headers, raw = self.request(path, body, key=None if inbound else CALLER, headers=inbound)
                self.assertEqual(status, 200, raw)
                response = json.loads(raw)
                expected_response = dict(result)
                if protocol == "gemini":
                    expected_response["modelVersion"] = ALIASES[protocol]
                else:
                    expected_response["model"] = ALIASES[protocol]
                self.assertEqual(response, expected_response)
                outbound_path, outgoing, forwarded = self.calls()[-1]
                self.assertEqual(outgoing.get(auth_header), expected)
                self.assertNotIn(CALLER, json.dumps(outgoing))
                if protocol == "gemini":
                    self.assertEqual(outbound_path, "/v1beta/models/gemini-real:generateContent")
                    self.assertNotIn("key=", outbound_path.lower())
                    self.assertEqual(forwarded, body)
                else:
                    self.assertEqual(outbound_path, path)
                    self.assertEqual(forwarded, {**body, "model": MODELS[protocol]})
                if protocol == "messages":
                    self.assertEqual(outgoing.get("anthropic-version"), "2023-06-01")
                audit = self.completed(headers["x-request-id"])
                self.assertEqual((audit.get("prompt_tokens"), audit.get("completion_tokens"), audit.get("total_tokens")), (3, 2, 5))

    def test_system_one_preserves_typed_answers_and_accounts_for_usage(self):
        request = {"model": "decision-alias", "state": {"message": "synthetic duplicate invoice"},
                   "questions": {
                       "billing": {"type": "noul", "instructions": "Is this billing?"},
                       "tone": {"type": "choice", "criteria": {"calm": "neutral", "firm": "direct"}},
                       "urgency": {"type": "score", "criteria": ["later", "today"]},
                   }}
        answers = {"billing": {"type": "noul", "noul": 0.8},
                   "tone": {"type": "choice", "choice": "calm", "confidence": 0.9, "probabilities": {"calm": 0.9}},
                   "urgency": {"type": "score", "score": 2, "confidence": 0.7,
                               "legend": {"1": "later", "2": "today"}, "probabilities": {"2": 0.7}}}
        self.reply({"model": "decision-real", "answers": answers, "usage": {"input_tokens": 12, "output_tokens": 3}})
        status, headers, raw = self.request("/v1/systemone", request)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["model"], "decision-alias")
        self.assertEqual(json.loads(raw)["answers"], answers)
        upstream, auth, forwarded = self.calls()[-1]
        self.assertEqual(upstream, "/v1/systemone")
        self.assertEqual(auth["authorization"], "Bearer " + SYSTEM_KEY)
        self.assertEqual(forwarded, {**request, "model": "decision-real"})
        audit = self.completed(headers["x-request-id"])
        self.assertEqual((audit["prompt_tokens"], audit["completion_tokens"], audit["total_tokens"]), (12, 3, 15))

        self.reply({"model": "decision-real", "answers": answers})
        status, headers, raw = self.request("/v1/systemone", request)
        self.assertEqual(status, 200, raw)
        audit = self.completed(headers["x-request-id"])
        self.assertIsNone(audit.get("prompt_tokens"))
        self.assertIsNone(audit.get("completion_tokens"))

    def test_system_one_rejects_unsupported_requests_and_mismatched_answers(self):
        request = {"model": "decision-alias", "state": ["example"],
                   "questions": {"question": {"type": "noul"}}}
        for patch in ({"stream": True}, {"questions": {}}, {"state": 5}, {"assets": []},
                      {"questions": {"question": {"type": "box", "criteria": ["text"]}}}):
            with self.subTest(patch=patch):
                before = len(self.calls())
                status, _, raw = self.request("/v1/systemone", {**request, **patch})
                self.assertEqual(status, 400, raw)
                self.assertEqual(len(self.calls()), before)
        for answers in ({"different": {"type": "noul", "noul": 0.8}},
                        {"question": {"type": "score", "score": 1, "confidence": 1,
                                      "legend": {}, "probabilities": {}}}):
            self.reply({"model": "decision-real", "answers": answers})
            status, _, raw = self.request("/v1/systemone", request)
            self.assertEqual(status, 502, raw)
        self.reply({"detail": [{"msg": "private-validation-input"}]}, status=422)
        status, _, raw = self.request("/v1/systemone", request)
        self.assertEqual(status, 422, raw)
        self.assertNotIn(b"private-validation-input", raw)

    def test_count_endpoints_and_default_anthropic_version(self):
        cases = [
            ("/v1/responses/input_tokens", {"model": "response-alias", "input": "hello"}, "/v1/responses/input_tokens", {"input_tokens": 3}, "response-real"),
            ("/v1/messages/count_tokens", {"model": "message-alias", "messages": [{"role": "user", "content": "hello"}]}, "/v1/messages/count_tokens", {"input_tokens": 3}, "message-real"),
            ("/v1beta/models/gemini-alias:countTokens", {"contents": [{"parts": [{"text": "hello"}]}]}, "/v1beta/models/gemini-real:countTokens", {"totalTokens": 3}, None),
        ]
        for path, body, target, result, model in cases:
            with self.subTest(path=path):
                self.reply(result)
                status, _, raw = self.request(path, body)
                self.assertEqual(status, 200, raw)
                self.assertEqual(json.loads(raw), result)
                actual_path, headers, forwarded = self.calls()[-1]
                self.assertEqual(actual_path, target)
                self.assertEqual(forwarded, {**body, "model": model} if model else body)
                if "messages" in path:
                    self.assertEqual(headers.get("anthropic-version"), "2023-06-01")

    @staticmethod
    def events(raw):
        events = []
        for block in raw.decode().strip().split("\n\n"):
            kind = None
            data = []
            for line in block.splitlines():
                if line.startswith("event:"):
                    kind = line[6:].strip()
                elif line.startswith("data:"):
                    data.append(line[5:].strip())
            if data:
                events.append((kind, json.loads("\n".join(data))))
        return events

    def test_sse_native_events_and_tools_are_preserved(self):
        cases = [
            ("/v1/responses", {"model": "response-alias", "input": "hello", "stream": True}, b'event: response.function_call_arguments.delta\ndata: {"type":"response.function_call_arguments.delta","delta":"{}"}\n\nevent: response.completed\ndata: {"type":"response.completed","response":{"model":"response-real","status":"completed","usage":{"input_tokens":3,"output_tokens":2,"total_tokens":5}}}\n\n', "response-alias"),
            ("/v1/messages", {"model": "message-alias", "max_tokens": 20, "messages": [], "stream": True}, b'event: content_block_delta\ndata: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{}"}}\n\nevent: message_stop\ndata: {"type":"message_stop"}\n\n', None),
            ("/v1beta/models/gemini-alias:streamGenerateContent?alt=sse", {"contents": [{"parts": [{"text": "hello"}]}]}, b'data: {"candidates":[{"content":{"parts":[{"functionCall":{"name":"lookup","args":{}}}]},"finishReason":"STOP"}],"modelVersion":"gemini-real"}\n\n', "gemini-alias"),
        ]
        for path, body, event, alias in cases:
            with self.subTest(path=path):
                self.reply(event, content_type="text/event-stream")
                status, headers, raw = self.request(path, body)
                self.assertEqual(status, 200, raw)
                self.assertIn("text/event-stream", headers.get("content-type", ""))
                self.assertEqual(len(self.calls()), cases.index((path, body, event, alias)) + 1)
                expected_events = self.events(event)
                if alias == "response-alias":
                    expected_events[-1][1]["response"]["model"] = alias
                elif alias == "gemini-alias":
                    expected_events[-1][1]["modelVersion"] = alias
                self.assertEqual(self.events(raw), expected_events)
                if "streamGenerateContent" in path:
                    self.assertEqual(self.calls()[-1][0], "/v1beta/models/gemini-real:streamGenerateContent?alt=sse")

    def test_failed_and_incomplete_streams_are_not_replayed(self):
        for terminal in ("failed", "incomplete"):
            event = (f'event: response.{terminal}\ndata: {{"type":"response.{terminal}","response":{{"status":"{terminal}"}}}}\n\n').encode()
            self.reply(event, content_type="text/event-stream")
            before = len(self.calls())
            status, _, raw = self.request("/v1/responses", {"model": "response-alias", "input": "hello", "stream": True})
            self.assertEqual(status, 200)
            self.assertEqual(self.events(raw), self.events(event))
            self.assertEqual(len(self.calls()), before + 1)

    def test_managed_context_rejected_without_outbound(self):
        cases = [
            ("/v1/responses", {"model": "response-alias", "input": "hello", "previous_response_id": "resp_private"}),
            ("/v1/responses", {"model": "response-alias", "input": "hello", "conversation": "conv_private"}),
            ("/v1beta/models/gemini-alias:generateContent", {"contents": [{"parts": [{"text": "hello"}]}], "cachedContent": "cachedContents/private"}),
        ]
        for path, body in cases:
            with self.subTest(path=path, body=body):
                status, _, _ = self.request(path, body)
                self.assertEqual(status, 400)
                self.assertEqual(self.calls(), [])
        self.reply({"id": "resp_2", "object": "response", "model": "response-real", "status": "completed", "output": []})
        status, _, _ = self.request("/v1/responses", {"model": "response-alias", "input": [{"type": "function_call_output", "call_id": "call_1", "output": "ok"}]})
        self.assertEqual(status, 200)
        self.assertEqual(len(self.calls()), 1)

    def test_local_rate_limit_on_native_endpoint(self):
        self.reply({"id": "resp_1", "object": "response", "model": "response-real", "status": "completed", "output": []})
        body = {"model": "limited-alias", "input": "hello"}
        self.assertEqual(self.request("/v1/responses", body)[0], 200)
        status, headers, raw = self.request("/v1/responses", body)
        self.assertEqual(status, 429)
        self.assertEqual(json.loads(raw)["error"]["code"], "local_rate_limit")
        self.assertEqual(json.loads(raw)["error"]["scope"], "model")
        self.assertIn("retry-after", headers)
        self.assertEqual(len(self.calls()), 1)

    def test_optional_openai_sdk_responses(self):
        try:
            from openai import OpenAI
        except ImportError:
            self.skipTest("install openai to exercise the official SDK")
        client = OpenAI(api_key=CALLER, base_url=f"http://127.0.0.1:{self.port}/v1", max_retries=0)
        self.addCleanup(client.close)
        self.reply({"id": "resp_sdk", "object": "response", "created_at": 1, "status": "completed",
                    "model": "response-real", "output": [{"id": "msg_sdk", "type": "message", "role": "assistant",
                    "status": "completed", "content": [{"type": "output_text", "text": "hello", "annotations": []}]}],
                    "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}})
        response = client.responses.create(model="response-alias", input="hello")
        self.assertEqual(response.model, "response-alias")
        self.assertEqual(response.output_text, "hello")
        self.reply(b'event: response.output_text.delta\ndata: {"type":"response.output_text.delta","item_id":"msg_sdk","output_index":0,"content_index":0,"delta":"hello","sequence_number":0}\n\n'
                   b'event: response.completed\ndata: {"type":"response.completed","sequence_number":1,"response":{"id":"resp_sdk","object":"response","created_at":1,"status":"completed","model":"response-real","output":[]}}\n\n',
                   content_type="text/event-stream")
        events = list(client.responses.create(model="response-alias", input="hello", stream=True))
        self.assertEqual([event.type for event in events], ["response.output_text.delta", "response.completed"])
        self.assertEqual(events[0].delta, "hello")
        self.assertEqual(events[1].response.model, "response-alias")
        self.assertEqual([call[0] for call in self.calls()], ["/v1/responses", "/v1/responses"])

    def test_optional_anthropic_sdk_messages(self):
        try:
            from anthropic import Anthropic
        except ImportError:
            self.skipTest("install anthropic to exercise the official SDK")
        client = Anthropic(api_key=CALLER, base_url=f"http://127.0.0.1:{self.port}", max_retries=0)
        self.addCleanup(client.close)
        self.reply({"id": "msg_sdk", "type": "message", "model": "message-real", "role": "assistant",
                    "content": [{"type": "text", "text": "hello"}], "stop_reason": "end_turn", "stop_sequence": None,
                    "usage": {"input_tokens": 3, "output_tokens": 2}})
        result = client.messages.create(model="message-alias", max_tokens=20, messages=[{"role": "user", "content": "hello"}])
        self.assertEqual((result.model, result.content[0].text), ("message-alias", "hello"))
        self.reply(b'event: content_block_delta\ndata: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello"}}\n\n'
                   b'event: message_stop\ndata: {"type":"message_stop"}\n\n', content_type="text/event-stream")
        events = list(client.messages.create(model="message-alias", max_tokens=20,
                                           messages=[{"role": "user", "content": "hello"}], stream=True))
        self.assertEqual([event.type for event in events], ["content_block_delta", "message_stop"])
        self.assertEqual(events[0].delta.text, "hello")
        self.assertEqual([call[0] for call in self.calls()], ["/v1/messages", "/v1/messages"])

    def test_optional_google_genai_sdk_content(self):
        try:
            from google import genai
            from google.genai import types
        except ImportError:
            self.skipTest("install google-genai to exercise the official SDK")
        client = genai.Client(api_key=CALLER, http_options=types.HttpOptions(
            base_url=f"http://127.0.0.1:{self.port}", api_version="v1beta"))
        self.addCleanup(client.close)
        self.reply({"modelVersion": "gemini-real", "candidates": [{"content": {"role": "model",
                    "parts": [{"text": "hello"}]}, "finishReason": "STOP"}],
                    "usageMetadata": {"promptTokenCount": 3, "candidatesTokenCount": 2, "totalTokenCount": 5}})
        result = client.models.generate_content(model="gemini-alias", contents="hello")
        self.assertEqual((result.model_version, result.text), ("gemini-alias", "hello"))
        self.reply(b'data: {"modelVersion":"gemini-real","candidates":[{"content":{"role":"model","parts":[{"text":"hello"}]},"finishReason":"STOP"}]}\n\n',
                   content_type="text/event-stream")
        chunks = list(client.models.generate_content_stream(model="gemini-alias", contents="hello"))
        self.assertEqual(len(chunks), 1)
        self.assertEqual((chunks[0].model_version, chunks[0].text), ("gemini-alias", "hello"))
        self.assertEqual([call[0] for call in self.calls()], [
            "/v1beta/models/gemini-real:generateContent", "/v1beta/models/gemini-real:streamGenerateContent?alt=sse"])


if __name__ == "__main__":
    unittest.main()
