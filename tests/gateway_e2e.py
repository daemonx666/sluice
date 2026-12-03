"""Local HTTP acceptance tests. Build first, then: python3 tests/gateway_e2e.py"""
import concurrent.futures
import http.client
import json
import os
import select
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = Path(__file__).resolve().parents[1]
BINARY = ROOT / "target/debug/sluice"
CALLER = "local-caller-secret"
OTHER_CALLER = "local-other-secret"
SECRETS = {"Bearer local-upstream-a": "a", "Bearer local-upstream-b": "b", "Bearer local-upstream-c": "c"}
PROMPT = "private-prompt-must-not-be-logged"


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class MockHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        account = SECRETS.get(self.headers.get("Authorization"), "unknown")
        state = self.server.state
        with state["lock"]:
            state["calls"].append((account, self.path, body))
            action = state["actions"].get(account, "ok")
        if action in ("account429", "upstream429", "unauthorized", "error"):
            status = {"account429": 429, "upstream429": 429, "unauthorized": 401, "error": 500}[action]
            content = b'{"error":"private-upstream-error"}'
            self.send_response(status)
            self.send_header("Content-Length", str(len(content)))
            if status == 429:
                self.send_header("Retry-After", str(state["retry_after"]))
                if action == "account429":
                    self.send_header("x-ratelimit-scope", "account")
            self.end_headers()
            self.wfile.write(content)
            return
        if body.get("stream"):
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Connection", "close")
            self.end_headers()
            if state["stream_end"] == "delay":
                state["release"].wait(15)
                self.close_connection = True
                return
            event = {"model": body["model"], "choices": [{"delta": {"tool_calls": [{"index": 0, "function": {"arguments": "{"}}]}}]}
            try:
                self.wfile.write(("data: " + json.dumps(event) + "\n\n").encode())
                self.wfile.flush()
                state["first_sent"].set()
                if state["stream_end"] == "observe_cancel":
                    readable, _, _ = select.select([self.connection], [], [], 5)
                    if readable:
                        try:
                            if not self.connection.recv(1, socket.MSG_PEEK):
                                state["disconnected"].set()
                        except ConnectionResetError:
                            state["disconnected"].set()
                else:
                    state["release"].wait(8)
                if state["stream_end"] == "done":
                    self.wfile.write(b"data: [DONE]\n\n")
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                pass
            self.close_connection = True
            return
        result = {"id": "mock", "object": "chat.completion", "model": body["model"],
                  "choices": [{"message": {"role": "assistant", "content": "ok"}}],
                  "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}}
        encoded = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


class GatewayE2E(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.state = {"lock": threading.Lock(), "calls": [], "actions": {},
                      "first_sent": threading.Event(), "release": threading.Event(), "disconnected": threading.Event(),
                      "stream_end": "done", "retry_after": 60}
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), MockHandler)
        self.server.daemon_threads = True
        self.server.state = self.state
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        upstream = self.server.server_address[1]
        example = (ROOT / "sluice.example.toml").read_text()
        config = example.replace('127.0.0.1:8787', f'127.0.0.1:{self.port}')
        config = config.replace('team-chat = [{ upstream = "primary", model = "example-chat" }]',
            'team-chat = [{ upstream = "primary", model = "example-chat" }, { upstream = "backup", model = "backup-chat" }]\n'
            'private-chat = [{ upstream = "backup", model = "private-model" }]')
        config = config.replace('https://example.com/v1', f'http://127.0.0.1:{upstream}/v1')
        config = config.replace('team-a = "SLUICE_PRIMARY_KEY"',
            'a = "TEST_UPSTREAM_A"\nb = "TEST_UPSTREAM_B"')
        config += f'''\n[upstreams.backup]\nbase_url = "http://127.0.0.1:{upstream}/v1"\n[upstreams.backup.accounts]\nc = "TEST_UPSTREAM_C"\n[callers.team-b]\nkey_env = "TEST_OTHER_CALLER"\nmodels = ["private-chat"]\n'''
        path = Path(self.temp.name) / "config.toml"
        path.write_text(config)
        self.log = open(Path(self.temp.name) / "server.log", "w+")
        self.addCleanup(self.log.close)
        env = dict(os.environ, SLUICE_CONFIG=str(path), SLUICE_CALLER_KEY=CALLER,
                   TEST_OTHER_CALLER=OTHER_CALLER, TEST_UPSTREAM_A="local-upstream-a",
                   TEST_UPSTREAM_B="local-upstream-b", TEST_UPSTREAM_C="local-upstream-c")
        self.proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=self.log, stderr=self.log)
        self.addCleanup(self.stop_process)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                self.log.flush()
                self.log.seek(0)
                self.fail("gateway exited during startup: " + self.log.read())
            try:
                status, _, _ = self.request("GET", "/healthz", key=None)
                if status == 200:
                    break
            except OSError:
                time.sleep(0.05)
        else:
            self.fail("gateway startup timed out")

    def stop_server(self):
        self.state["release"].set()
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

    def request(self, method, path, body=None, key=CALLER, timeout=10):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        headers = {}
        if key is not None:
            headers["Authorization"] = "Bearer " + key
        payload = None if body is None else json.dumps(body).encode()
        if payload is not None:
            headers["Content-Type"] = "application/json"
        try:
            conn.request(method, path, body=payload, headers=headers)
            response = conn.getresponse()
            return response.status, dict(response.getheaders()), response.read()
        finally:
            conn.close()

    def chat(self, model="team-chat", **extra):
        return self.request("POST", "/v1/chat/completions", {"model": model, "messages": [{"role": "user", "content": PROMPT}], **extra})

    def calls(self):
        with self.state["lock"]:
            return list(self.state["calls"])

    def test_auth_permissions_and_models(self):
        body = {"model": "team-chat", "messages": []}
        self.assertEqual(self.request("POST", "/v1/chat/completions", body, None)[0], 401)
        self.assertEqual(self.request("POST", "/v1/chat/completions", body, "wrong")[0], 401)
        self.assertEqual(self.chat("unknown-model")[0], 404)
        self.assertEqual(self.chat("private-chat")[0], 404)
        self.assertEqual(self.calls(), [])
        status, _, raw = self.request("GET", "/v1/models")
        self.assertEqual(status, 200)
        self.assertEqual({item["id"] for item in json.loads(raw)["data"]}, {"team-chat"})
        status, _, raw = self.request("GET", "/v1/models", key=OTHER_CALLER)
        self.assertEqual(status, 200)
        self.assertEqual({item["id"] for item in json.loads(raw)["data"]}, {"private-chat"})

    def test_mapping_tools_round_robin_and_concurrency(self):
        tools = [{"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}}]
        status, _, raw = self.chat(tools=tools, tool_choice="auto", temperature=0.2)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)["model"], "team-chat")
        account, path, body = self.calls()[0]
        self.assertEqual((account, path, body["model"]), ("a", "/v1/chat/completions", "example-chat"))
        self.assertEqual((body["tools"], body["tool_choice"], body["temperature"]), (tools, "auto", 0.2))
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual(self.calls()[1][0], "b")
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            statuses = list(pool.map(lambda _: self.chat()[0], range(16)))
        self.assertEqual(statuses, [200] * 16)
        accounts = [call[0] for call in self.calls()[2:]]
        self.assertEqual((accounts.count("a"), accounts.count("b")), (8, 8))

    def test_account_429_and_401_do_not_stop_other_accounts(self):
        self.state["actions"]["a"] = "account429"
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual([x[0] for x in self.calls()], ["a", "b"])
        self.state["actions"]["b"] = "unauthorized"
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual([x[0] for x in self.calls()], ["a", "b", "b", "c"])
        self.state["actions"]["b"] = "ok"
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual(self.calls()[-1][0], "c")

    def test_upstream_429_falls_back_and_5xx_is_not_replayed(self):
        self.state["actions"]["a"] = "upstream429"
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual([x[0] for x in self.calls()], ["a", "c"])
        self.state["actions"]["c"] = "error"
        self.assertEqual(self.chat()[0], 502)
        self.assertEqual([x[0] for x in self.calls()], ["a", "c", "c"])

    def test_retry_after_recovers_account(self):
        self.state["retry_after"] = 1
        self.state["actions"]["a"] = "account429"
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual([x[0] for x in self.calls()], ["a", "b"])
        self.state["actions"]["a"] = "ok"
        time.sleep(1.2)
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual(self.calls()[-1][0], "a")

    def test_no_available_candidates_remains_503_without_more_outbound(self):
        self.state["actions"].update({"a": "unauthorized", "b": "unauthorized", "c": "unauthorized"})
        self.assertEqual(self.chat()[0], 503)
        self.assertEqual([x[0] for x in self.calls()], ["a", "b", "c"])
        self.assertEqual(self.chat()[0], 503)
        self.assertEqual(len(self.calls()), 3)

    def test_retry_attempts_and_completion_share_request_id(self):
        self.state["actions"]["a"] = "account429"
        status, headers, _ = self.chat()
        self.assertEqual(status, 200)
        request_id = next((v for k, v in headers.items() if k.lower() == "x-request-id"), None)
        self.assertTrue(request_id)
        self.log.flush()
        self.log.seek(0)
        records = [json.loads(line)["fields"] for line in self.log.read().splitlines() if line.startswith("{")]
        related = [r for r in records if r.get("request_id") == request_id]
        attempts = [r for r in related if r.get("event") == "upstream_attempt"]
        completed = [r for r in related if r.get("event") == "request_completed"]
        self.assertEqual([(r["account"], r["status"]) for r in attempts], [("a", 429), ("b", 200)])
        self.assertEqual(len(completed), 1)
        self.assertEqual(completed[0]["attempts"], 2)
        self.assertEqual(completed[0]["total_tokens"], 5)

    def test_sse_first_event_timeout_returns_504_without_retry(self):
        self.state["stream_end"] = "delay"
        start = time.monotonic()
        status, _, _ = self.request("POST", "/v1/chat/completions",
                                    {"model": "team-chat", "messages": [], "stream": True}, timeout=15)
        self.assertEqual(status, 504)
        self.assertGreaterEqual(time.monotonic() - start, 9)
        self.assertEqual(len(self.calls()), 1)

    def test_sse_client_close_releases_upstream_without_retry(self):
        self.state["stream_end"] = "observe_cancel"
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        self.addCleanup(conn.close)
        payload = json.dumps({"model": "team-chat", "messages": [], "stream": True})
        conn.request("POST", "/v1/chat/completions", payload,
                     {"Authorization": "Bearer " + CALLER, "Content-Type": "application/json"})
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        self.assertTrue(response.readline().startswith(b"data: "))
        self.assertTrue(self.state["first_sent"].wait(1))
        response.close()
        conn.close()
        self.assertTrue(self.state["disconnected"].wait(5), "upstream socket was not closed after client cancellation")
        self.assertEqual(len(self.calls()), 1)

    def test_log_request_id_usage_and_redaction(self):
        status, headers, _ = self.chat()
        self.assertEqual(status, 200)
        request_id = next((v for k, v in headers.items() if k.lower() == "x-request-id"), None)
        self.assertTrue(request_id)
        deadline = time.monotonic() + 3
        records = []
        while time.monotonic() < deadline:
            self.log.flush()
            self.log.seek(0)
            text = self.log.read()
            records = [json.loads(line) for line in text.splitlines() if line.startswith("{")]
            if any(r.get("fields", {}).get("event") == "request_completed" for r in records):
                break
            time.sleep(0.02)
        completed = [r["fields"] for r in records if r.get("fields", {}).get("event") == "request_completed"]
        self.assertEqual(len(completed), 1)
        self.assertEqual(completed[0]["request_id"], request_id)
        self.assertEqual(completed[0]["total_tokens"], 5)
        for secret in [CALLER, OTHER_CALLER, PROMPT, *[x.removeprefix("Bearer ") for x in SECRETS]]:
            self.assertNotIn(secret, text)

    def test_sse_tool_increment_arrives_before_completion_and_interrupt_is_not_replayed(self):
        self.state["stream_end"] = "interrupt"
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        self.addCleanup(conn.close)
        payload = json.dumps({"model": "team-chat", "messages": [], "stream": True})
        conn.request("POST", "/v1/chat/completions", payload, {"Authorization": "Bearer " + CALLER, "Content-Type": "application/json"})
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        first = response.readline().decode()
        self.assertTrue(first.startswith("data: "))
        delta = json.loads(first[6:])
        self.assertEqual(delta["model"], "team-chat")
        self.assertEqual(delta["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"], "{")
        self.assertFalse(self.state["release"].is_set())
        self.state["release"].set()
        try:
            remainder = response.read()
        except (http.client.IncompleteRead, ConnectionError):
            remainder = b""
        self.assertNotIn(b"[DONE]", remainder)
        self.assertEqual(len(self.calls()), 1)


def setUpModule():
    if hasattr(signal, "SIGALRM"):
        def timeout(*_):
            raise TimeoutError("gateway acceptance suite exceeded 90 seconds")
        signal.signal(signal.SIGALRM, timeout)
        signal.alarm(90)


def tearDownModule():
    if hasattr(signal, "SIGALRM"):
        signal.alarm(0)


if __name__ == "__main__":
    unittest.main()
