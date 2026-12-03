"""Persistent Responses context acceptance. Build first: python3 tests/response_context.py"""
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

CALLER_A = "context-caller-a"
CALLER_B = "context-caller-b"
KEYS = {"Bearer context-account-a", "Bearer context-account-b"}


class Upstream(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        auth = self.headers.get("Authorization")
        with self.server.lock:
            self.server.calls.append((self.path, auth, body))
            provider_id = "resp_provider_" + str(len(self.server.calls))
            unavailable = auth in self.server.unavailable
        if unavailable:
            data = b'{"error":"unavailable"}'
            self.send_response(429)
            self.send_header("x-ratelimit-scope", "account")
            self.send_header("Retry-After", "60")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        response = {"id": provider_id, "object": "response", "model": body["model"],
                    "status": "completed", "output": [],
                    "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}}
        with self.server.lock:
            self.server.responses[provider_id] = response
        if body.get("stream"):
            created = {"type": "response.created", "response": {**response, "status": "in_progress"}}
            completed = {"type": "response.completed", "response": response}
            data = ("event: response.created\ndata: " + json.dumps(created) + "\n\n" +
                    "event: response.completed\ndata: " + json.dumps(completed) + "\n\n").encode()
            content_type = "text/event-stream"
        else:
            data = json.dumps(response).encode()
            content_type = "application/json"
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def resource_request(self, method):
        identifier = self.path.rsplit("/", 1)[-1]
        auth = self.headers.get("Authorization")
        with self.server.lock:
            self.server.calls.append((self.path, auth, None))
            response = self.server.responses.get(identifier)
            if method == "DELETE" and response is not None:
                del self.server.responses[identifier]
        if response is None:
            status, result = 404, {"error": "not found"}
        elif method == "DELETE":
            status, result = 200, {"id": identifier, "object": "response.deleted", "deleted": True}
        else:
            status, result = 200, response
        data = json.dumps(result).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self.resource_request("GET")

    def do_DELETE(self):
        self.resource_request("DELETE")


class PersistentResponses(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
        self.server.daemon_threads = True
        self.server.lock = threading.Lock()
        self.server.calls = []
        self.server.responses = {}
        self.server.unavailable = set()
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        db_path = str(Path(self.temp.name) / "responses.sqlite")
        self.config_path = Path(self.temp.name) / "config.toml"
        self.config_path.write_text(f'''listen = "127.0.0.1:{self.port}"
[response_store]
path = {json.dumps(db_path)}
[models]
chat = [{{ upstream = "first", model = "real" }}, {{ upstream = "second", model = "backup", priority = 1 }}]
other = [{{ upstream = "first", model = "real" }}]
[upstreams.first]
base_url = "http://127.0.0.1:{self.server.server_address[1]}/v1"
[upstreams.first.accounts]
a = "CONTEXT_ACCOUNT_A"
b = "CONTEXT_ACCOUNT_B"
[upstreams.first.models.real]
protocols = ["responses"]
inputs = ["text"]
tools = true
streaming = true
[upstreams.second]
base_url = "http://127.0.0.1:{self.server.server_address[1]}/v1"
[upstreams.second.accounts]
a = "CONTEXT_ACCOUNT_A"
[upstreams.second.models.backup]
protocols = ["responses"]
inputs = ["text"]
tools = true
streaming = true
[callers.a]
key_env = "CONTEXT_CALLER_A"
models = ["chat", "other"]
[callers.b]
key_env = "CONTEXT_CALLER_B"
models = ["chat", "other"]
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
        env = dict(os.environ, SLUICE_CONFIG=str(self.config_path), CONTEXT_CALLER_A=CALLER_A,
                   CONTEXT_CALLER_B=CALLER_B, CONTEXT_ACCOUNT_A="context-account-a",
                   CONTEXT_ACCOUNT_B="context-account-b")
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

    def create(self, *, key=CALLER_A, **fields):
        body = {"model": "chat", "input": "hello", **fields}
        return self.request("POST", "/v1/responses", body, key)

    def calls(self):
        with self.server.lock:
            return list(self.server.calls)

    @staticmethod
    def events(raw):
        result = []
        for block in raw.decode().strip().split("\n\n"):
            for line in block.splitlines():
                if line.startswith("data:"):
                    result.append(json.loads(line[5:].strip()))
        return result

    def test_context_persists_across_restart_and_is_bound_to_account(self):
        status, raw = self.create(store=True)
        self.assertEqual(status, 200, raw)
        public_id = json.loads(raw)["id"]
        self.assertTrue(public_id.startswith("resp_sluice_"), public_id)
        first = self.calls()[0]
        self.assertEqual(first[0], "/v1/responses")
        self.assertIn(first[1], KEYS)
        self.assertNotEqual(public_id, "resp_provider_1")
        self.stop_process()
        self.start_process()
        status, raw = self.create(store=True, previous_response_id=public_id)
        self.assertEqual(status, 200, raw)
        self.assertTrue(json.loads(raw)["id"].startswith("resp_sluice_"))
        second = self.calls()[1]
        self.assertEqual(second[0], "/v1/responses")
        self.assertEqual(second[1], first[1])
        self.assertEqual(second[2]["model"], first[2]["model"])
        self.assertEqual(second[2]["previous_response_id"], "resp_provider_1")
        self.assertNotIn(public_id, json.dumps(second[2]))
        self.assertEqual(len(self.calls()), 2)

    def test_ids_are_scoped_by_caller_and_alias_and_provider_ids_are_not_accepted(self):
        status, raw = self.create(store=True)
        self.assertEqual(status, 200, raw)
        public_id = json.loads(raw)["id"]
        for key, model, identifier in [(CALLER_B, "chat", public_id), (CALLER_A, "other", public_id),
                                       (CALLER_A, "chat", "resp_provider_1"),
                                       (CALLER_A, "chat", "resp_sluice_missing")]:
            with self.subTest(key=key, model=model, identifier=identifier):
                before = len(self.calls())
                status, _ = self.create(key=key, model=model, store=True, previous_response_id=identifier)
                self.assertEqual(status, 404)
                self.assertEqual(len(self.calls()), before)

    def test_bound_context_never_falls_back_to_another_account(self):
        status, raw = self.create(store=True)
        self.assertEqual(status, 200, raw)
        public_id = json.loads(raw)["id"]
        first = self.calls()[0]
        with self.server.lock:
            self.server.unavailable.add(first[1])
        status, _ = self.create(store=True, previous_response_id=public_id)
        self.assertNotEqual(status, 200)
        self.assertEqual(len(self.calls()), 2)
        self.assertEqual(self.calls()[1][1], first[1])
        self.assertEqual(self.calls()[1][2]["previous_response_id"], "resp_provider_1")

    def test_store_false_remains_unmanaged_and_cannot_be_resumed(self):
        status, raw = self.create(store=False)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["id"], "resp_provider_1")
        self.assertFalse(self.calls()[0][2]["store"])
        before = len(self.calls())
        status, _ = self.create(store=True, previous_response_id="resp_provider_1")
        self.assertEqual(status, 404)
        self.assertEqual(len(self.calls()), before)

    def test_stream_publishes_one_resumable_public_id(self):
        status, raw = self.create(store=True, stream=True)
        self.assertEqual(status, 200, raw)
        events = self.events(raw)
        self.assertEqual([event["type"] for event in events], ["response.created", "response.completed"])
        created_id = events[0]["response"]["id"]
        self.assertTrue(created_id.startswith("resp_sluice_"), created_id)
        self.assertEqual(events[1]["response"]["id"], created_id)
        self.assertNotIn(b"resp_provider_1", raw)
        status, raw = self.create(store=True, previous_response_id=created_id)
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.calls()[1][1], self.calls()[0][1])
        self.assertEqual(self.calls()[1][2]["previous_response_id"], "resp_provider_1")

    def test_get_and_delete_are_scoped_and_use_bound_account_after_restart(self):
        status, raw = self.create(store=True)
        self.assertEqual(status, 200, raw)
        public_id = json.loads(raw)["id"]
        first = self.calls()[0]
        path = "/v1/responses/" + public_id
        for method in ("GET", "DELETE"):
            before = len(self.calls())
            status, _ = self.request(method, path, key=CALLER_B)
            self.assertEqual(status, 404)
            self.assertEqual(len(self.calls()), before)
        self.stop_process()
        self.start_process()
        status, raw = self.request("GET", path)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["id"], public_id)
        self.assertEqual(self.calls()[-1][:2], ("/v1/responses/resp_provider_1", first[1]))
        status, raw = self.request("DELETE", path)
        self.assertEqual(status, 200, raw)
        result = json.loads(raw)
        self.assertEqual(result["id"], public_id)
        self.assertTrue(result["deleted"])
        self.assertEqual(self.calls()[-1][:2], ("/v1/responses/resp_provider_1", first[1]))
        before = len(self.calls())
        self.assertEqual(self.request("GET", path)[0], 404)
        self.assertEqual(self.create(store=True, previous_response_id=public_id)[0], 404)
        self.assertEqual(len(self.calls()), before)

    def test_background_and_conversation_rejected_without_outbound(self):
        for fields in ({"background": True}, {"conversation": "conv_private"}):
            with self.subTest(fields=fields):
                status, _ = self.create(store=True, **fields)
                self.assertEqual(status, 400)
                self.assertEqual(self.calls(), [])


if __name__ == "__main__":
    unittest.main()
