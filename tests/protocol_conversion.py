"""Local acceptance for opt-in stateless Chat/Responses conversion; build first."""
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

CALLER = "conversion-caller"
ACCOUNT = "conversion-account"


class Upstream(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with self.server.lock:
            self.server.calls.append((self.path, self.headers.get("Authorization"), body))
            result = self.server.reply
        payload = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


class ProtocolConversion(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
        self.server.daemon_threads = True
        self.server.lock = threading.Lock()
        self.server.calls = []
        self.server.reply = {}
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        self.config = f'''listen = "127.0.0.1:{self.port}"
[models]
chat-via-responses = [{{ upstream = "provider", model = "responses-real", convert_from = "chat_completions" }}]
responses-via-chat = [{{ upstream = "provider", model = "chat-real", convert_from = "responses" }}]
chat-native-first = [{{ upstream = "provider", model = "responses-real", convert_from = "chat_completions" }}, {{ upstream = "provider", model = "chat-real" }}]
responses-native-first = [{{ upstream = "provider", model = "chat-real", convert_from = "responses" }}, {{ upstream = "provider", model = "responses-real" }}]
[upstreams.provider]
base_url = "http://127.0.0.1:{self.server.server_address[1]}/v1"
[upstreams.provider.accounts]
a = "CONVERSION_ACCOUNT"
[upstreams.provider.models.responses-real]
protocols = ["responses"]
inputs = ["text"]
tools = true
streaming = true
[upstreams.provider.models.chat-real]
protocols = ["chat_completions"]
inputs = ["text"]
tools = true
streaming = true
[callers.team]
key_env = "CONVERSION_CALLER"
models = ["chat-via-responses", "responses-via-chat", "chat-native-first", "responses-native-first"]
'''
        self.path = Path(self.temp.name) / "config.toml"
        self.path.write_text(self.config)
        self.log = open(Path(self.temp.name) / "gateway.log", "w+")
        self.addCleanup(self.log.close)
        self.env = dict(os.environ, SLUICE_CONFIG=str(self.path), CONVERSION_CALLER=CALLER,
                        CONVERSION_ACCOUNT=ACCOUNT)
        self.proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=self.env, stdout=self.log, stderr=self.log)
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
            return response.status, response.read()
        finally:
            conn.close()

    def reply(self, value):
        with self.server.lock:
            self.server.reply = value

    def calls(self):
        with self.server.lock:
            return list(self.server.calls)

    def test_chat_to_responses_text_tools_and_usage(self):
        self.reply({"id": "resp_up", "object": "response", "created_at": 1, "model": "responses-real", "status": "completed",
                    "output": [{"type": "message", "role": "assistant", "status": "completed", "content": [{"type": "output_text", "text": "checking", "annotations": []}]},
                               {"type": "function_call", "call_id": "call_1", "name": "lookup", "arguments": '{"q":1}' },
                               {"type": "function_call", "call_id": "call_2", "name": "other", "arguments": "{}"}],
                    "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}})
        messages = [{"role": "system", "content": "rules"}, {"role": "user", "content": "hello"},
                    {"role": "assistant", "content": None, "tool_calls": [
                        {"id": "old_1", "type": "function", "function": {"name": "lookup", "arguments": "{}"}},
                        {"id": "old_2", "type": "function", "function": {"name": "other", "arguments": "{}"}}]},
                    {"role": "tool", "tool_call_id": "old_1", "content": "one"},
                    {"role": "tool", "tool_call_id": "old_2", "content": "two"}]
        tools = [{"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}}]
        status, raw = self.request("POST", "/v1/chat/completions", {"model": "chat-via-responses", "messages": messages, "tools": tools})
        self.assertEqual(status, 200, raw)
        result = json.loads(raw)
        self.assertEqual(result["model"], "chat-via-responses")
        self.assertEqual(result["object"], "chat.completion")
        choice = result["choices"][0]
        self.assertEqual(choice["message"]["content"], "checking")
        self.assertEqual(choice["finish_reason"], "tool_calls")
        self.assertEqual([(t["id"], t["function"]["name"], t["function"]["arguments"]) for t in choice["message"]["tool_calls"]],
                         [("call_1", "lookup", '{"q":1}'), ("call_2", "other", "{}")])
        self.assertEqual(tuple(result["usage"][key] for key in ("prompt_tokens", "completion_tokens", "total_tokens")), (3, 2, 5))
        path, auth, body = self.calls()[0]
        self.assertEqual((path, auth, body["model"]), ("/v1/responses", "Bearer " + ACCOUNT, "responses-real"))
        self.assertEqual(body["tools"][0]["name"], "lookup")
        converted = body["input"]
        self.assertEqual([item["call_id"] for item in converted if item.get("type") == "function_call"], ["old_1", "old_2"])
        self.assertEqual([(item["call_id"], item["output"]) for item in converted if item.get("type") == "function_call_output"], [("old_1", "one"), ("old_2", "two")])
        self.assertFalse(body.get("store", False))

    def test_responses_to_chat_text_tools_and_usage(self):
        self.reply({"id": "chat_up", "object": "chat.completion", "created": 1, "model": "chat-real", "choices": [{"index": 0,
                    "message": {"role": "assistant", "content": "checking", "tool_calls": [
                        {"id": "call_1", "type": "function", "function": {"name": "lookup", "arguments": "{}"}},
                        {"id": "call_2", "type": "function", "function": {"name": "other", "arguments": "{}"}}]}, "finish_reason": "tool_calls"}],
                    "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}})
        inputs = [{"role": "user", "content": "hello"},
                  {"type": "function_call", "call_id": "old_1", "name": "lookup", "arguments": "{}"},
                  {"type": "function_call", "call_id": "old_2", "name": "other", "arguments": "{}"},
                  {"type": "function_call_output", "call_id": "old_1", "output": "one"},
                  {"type": "function_call_output", "call_id": "old_2", "output": "two"}]
        tools = [{"type": "function", "name": "lookup", "parameters": {"type": "object"}}]
        status, raw = self.request("POST", "/v1/responses", {"model": "responses-via-chat", "input": inputs, "tools": tools, "store": False})
        self.assertEqual(status, 200, raw)
        result = json.loads(raw)
        self.assertEqual((result["model"], result["object"], result["status"]), ("responses-via-chat", "response", "completed"))
        output = result["output"]
        self.assertEqual([item["call_id"] for item in output if item["type"] == "function_call"], ["call_1", "call_2"])
        self.assertTrue(any(part.get("text") == "checking" for item in output if item["type"] == "message" for part in item["content"]))
        self.assertEqual(tuple(result["usage"][key] for key in ("input_tokens", "output_tokens", "total_tokens")), (3, 2, 5))
        path, auth, body = self.calls()[0]
        self.assertEqual((path, auth, body["model"]), ("/v1/chat/completions", "Bearer " + ACCOUNT, "chat-real"))
        self.assertEqual(body["tools"][0]["function"]["name"], "lookup")
        forwarded = body["messages"]
        assistant_calls = [call for item in forwarded if item.get("role") == "assistant" for call in item.get("tool_calls", [])]
        self.assertEqual([item["id"] for item in assistant_calls], ["old_1", "old_2"])
        self.assertEqual([(item["tool_call_id"], item["content"]) for item in forwarded if item["role"] == "tool"], [("old_1", "one"), ("old_2", "two")])
        self.assertNotIn("previous_response_id", body)
        self.assertNotIn("store", body)

    def test_unsupported_conversion_requests_never_go_outbound(self):
        cases = [
            ("/v1/chat/completions", {"model": "chat-via-responses", "messages": [], "stream": True}),
            ("/v1/chat/completions", {"model": "chat-via-responses", "messages": [], "response_format": {"type": "json_schema", "json_schema": {"name": "x", "schema": {"type": "object"}}}}),
            ("/v1/responses", {"model": "responses-via-chat", "input": "hi", "stream": True}),
            ("/v1/responses", {"model": "responses-via-chat", "input": "hi", "store": True}),
            ("/v1/responses", {"model": "responses-via-chat", "input": "hi", "previous_response_id": "resp_existing"}),
            ("/v1/responses", {"model": "responses-via-chat", "input": "hi", "text": {"format": {"type": "json_schema", "name": "x", "schema": {"type": "object"}}}}),
        ]
        for path, body in cases:
            with self.subTest(path=path, body=body):
                status, _ = self.request("POST", path, body)
                self.assertTrue(400 <= status < 500, status)
                self.assertEqual(self.calls(), [])

    def test_native_matching_route_wins_over_conversion(self):
        self.reply({"id": "native_chat", "object": "chat.completion", "model": "chat-real", "choices": [], "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}})
        for _ in range(4):
            status, raw = self.request("POST", "/v1/chat/completions", {"model": "chat-native-first", "messages": [{"role": "user", "content": "hi"}]})
            self.assertEqual(status, 200, raw)
            self.assertEqual(json.loads(raw)["model"], "chat-native-first")
        self.assertTrue(all(path == "/v1/chat/completions" and body["model"] == "chat-real" for path, _, body in self.calls()))
        self.reply({"id": "native_response", "object": "response", "model": "responses-real", "status": "completed", "output": []})
        for _ in range(4):
            status, raw = self.request("POST", "/v1/responses", {"model": "responses-native-first", "input": "hi", "store": False})
            self.assertEqual(status, 200, raw)
            self.assertEqual(json.loads(raw)["model"], "responses-native-first")
        self.assertTrue(all(path == "/v1/responses" and body["model"] == "responses-real" for path, _, body in self.calls()[4:]))

    def test_invalid_convert_from_profile_configuration_rejected_at_startup(self):
        bad_config = self.config.replace('model = "responses-real", convert_from = "chat_completions"', 'model = "chat-real", convert_from = "chat_completions"', 1)
        bad_config = bad_config.replace(f"127.0.0.1:{self.port}", f"127.0.0.1:{free_port()}", 1)
        bad_path = Path(self.temp.name) / "invalid.toml"
        bad_path.write_text(bad_config)
        result = subprocess.run([str(BINARY)], cwd=ROOT, env={**self.env, "SLUICE_CONFIG": str(bad_path)},
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=5)
        self.assertNotEqual(result.returncode, 0, result.stdout.decode(errors="replace"))
        self.assertEqual(self.calls(), [])


if __name__ == "__main__":
    unittest.main()
