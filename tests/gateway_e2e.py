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


class MockServer(ThreadingHTTPServer):
    # Burst tests must measure the gateway, not the stdlib default backlog of five.
    request_queue_size = 64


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
            state["headers"].append(dict(self.headers))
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
            if state["stream_end"] == "observe_pre_first_cancel":
                state["received"].set()
                readable, _, _ = select.select([self.connection], [], [], 5)
                if readable:
                    try:
                        if not self.connection.recv(1, socket.MSG_PEEK):
                            state["disconnected"].set()
                    except ConnectionResetError:
                        state["disconnected"].set()
                self.close_connection = True
                return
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


class GatewayFixture(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.state = {"lock": threading.Lock(), "calls": [], "headers": [], "actions": {},
                      "first_sent": threading.Event(), "release": threading.Event(), "disconnected": threading.Event(),
                      "received": threading.Event(),
                      "stream_end": "done", "retry_after": 60}
        self.server = MockServer(("127.0.0.1", 0), MockHandler)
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
        if hasattr(self, "configure"):
            config = self.configure(config, upstream)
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

    def request(self, method, path, body=None, key=CALLER, timeout=10, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        headers = dict(headers or {})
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



class GatewayE2E(GatewayFixture):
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


class RoutingP0Acceptance(GatewayFixture):

    def configure(self, _config, upstream):
        return f'''listen = "127.0.0.1:{self.port}"
[models]
weighted = [{{ upstream = "primary", model = "basic", priority = 0, weight = 1 }}, {{ upstream = "backup", model = "capable", priority = 0, weight = 3 }}]
priority = [{{ upstream = "primary", model = "basic", priority = 0, weight = 1 }}, {{ upstream = "backup", model = "capable", priority = 1, weight = 3 }}]
sticky = [{{ upstream = "primary", model = "basic", priority = 0, weight = 1 }}, {{ upstream = "backup", model = "capable", priority = 1, weight = 1 }}]
shared = [{{ upstream = "primary", model = "basic", priority = 0, weight = 1, context_group = "shared" }}, {{ upstream = "backup", model = "capable", priority = 1, weight = 1, context_group = "shared" }}]
other = [{{ upstream = "primary", model = "basic", priority = 0, weight = 1 }}]
only-basic = [{{ upstream = "primary", model = "basic", priority = 0, weight = 1 }}]
directory = [{{ upstream = "primary", model = "basic", priority = 0, weight = 1 }}, {{ upstream = "primary", model = "basic-copy", priority = 0, weight = 1 }}, {{ upstream = "backup", model = "capable", priority = 0, weight = 1 }}]
responses-only = [{{ upstream = "backup", model = "responses-model", priority = 0, weight = 1 }}]
[upstreams.primary]
base_url = "http://127.0.0.1:{upstream}/v1"
[upstreams.primary.accounts]
a = "TEST_UPSTREAM_A"
b = "TEST_UPSTREAM_B"
[upstreams.primary.models."basic"]
protocols = ["chat_completions"]
inputs = ["text"]
tools = false
streaming = false
[upstreams.primary.models."basic-copy"]
protocols = ["chat_completions"]
inputs = ["text"]
tools = false
streaming = false
[upstreams.backup]
base_url = "http://127.0.0.1:{upstream}/v1"
[upstreams.backup.accounts]
c = "TEST_UPSTREAM_C"
[upstreams.backup.models."capable"]
protocols = ["chat_completions"]
inputs = ["text", "image"]
tools = true
streaming = true
[upstreams.backup.models."responses-model"]
protocols = ["responses"]
inputs = ["text"]
tools = false
streaming = false
[callers.team-a]
key_env = "SLUICE_CALLER_KEY"
models = ["weighted", "priority", "sticky", "shared", "other", "only-basic", "directory", "responses-only"]
[callers.team-b]
key_env = "TEST_OTHER_CALLER"
models = ["weighted", "priority", "sticky", "shared", "other", "only-basic", "directory", "responses-only"]
'''

    def chat(self, model, *, key=CALLER, headers=None, **extra):
        body = {"model": model, "messages": [{"role": "user", "content": PROMPT}], **extra}
        return self.request("POST", "/v1/chat/completions", body, key=key, headers=headers)

    def test_models_directory_deduplicates_profiles_without_internal_names(self):
        status, _, raw = self.request("GET", "/v1/models")
        self.assertEqual(status, 200)
        rows = {row["id"]: row for row in json.loads(raw)["data"]}
        profiles = rows["directory"]["sluice"]["upstream_profiles"]
        self.assertEqual(len(profiles), 2)
        expected = [
            {"protocols": ["chat_completions"], "inputs": ["text"], "tools": False, "streaming": False},
            {"protocols": ["chat_completions"], "inputs": ["text", "image"], "tools": True, "streaming": True},
        ]
        normalize = lambda profile: {**profile, "protocols": sorted(profile["protocols"]), "inputs": sorted(profile["inputs"])}
        self.assertCountEqual([normalize(p) for p in profiles], [normalize(p) for p in expected])
        serialized = json.dumps(profiles)
        for name in ("primary", "backup", "basic", "basic-copy", "capable"):
            self.assertNotIn(name, serialized)

    def test_protocol_and_unrecognized_input_rejected_without_outbound(self):
        self.assertEqual(self.chat("responses-only")[0], 400)
        for part in (
            {"type": "input_audio", "input_audio": {"data": "AA==", "format": "wav"}},
            {"type": "file", "file": {"file_id": "file-local"}},
            {"type": "unknown_kind", "text": "unrecognized"},
        ):
            messages = [{"role": "user", "content": [part]}]
            self.assertEqual(self.chat("priority", messages=messages)[0], 400)
        self.assertEqual(self.calls(), [])

    def test_cooling_bound_target_cannot_migrate_without_shared_context(self):
        session = {"X-Sluice-Session": "cooldown-session-secret"}
        self.assertEqual(self.chat("sticky", headers=session)[0], 200)
        bound = self.calls()[-1][0]
        self.state["actions"][bound] = "upstream429"
        self.assertEqual(self.chat("sticky", headers=session)[0], 503)
        self.assertEqual([c[0] for c in self.calls()], [bound, bound])
        self.assertEqual(self.chat("sticky", headers=session)[0], 503)
        self.assertEqual(len(self.calls()), 2)

    def test_priority_and_exact_weighted_distribution(self):
        for _ in range(8):
            self.assertEqual(self.chat("priority")[0], 200)
        self.assertTrue(all(call[2]["model"] == "basic" for call in self.calls()))
        before = len(self.calls())
        for _ in range(40):
            self.assertEqual(self.chat("weighted")[0], 200)
        models = [call[2]["model"] for call in self.calls()[before:]]
        self.assertEqual((models.count("basic"), models.count("capable")), (10, 30))

    def test_capability_filters_and_no_match(self):
        tools = [{"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}}]
        image = [{"role": "user", "content": [{"type": "text", "text": PROMPT},
                  {"type": "image_url", "image_url": {"url": "https://example.test/image.png"}}]}]
        self.state["release"].set()
        for extra in ({"tools": tools}, {"stream": True}, {"messages": image}):
            before = len(self.calls())
            self.assertEqual(self.chat("priority", **extra)[0], 200)
            self.assertEqual([c[2]["model"] for c in self.calls()[before:]], ["capable"])
            before = len(self.calls())
            self.assertEqual(self.chat("only-basic", **extra)[0], 400)
            self.assertEqual(len(self.calls()), before)

    def test_auth_rejected_without_outbound(self):
        self.assertEqual(self.chat("priority", key=None)[0], 401)
        self.assertEqual(self.chat("priority", key="invalid")[0], 401)
        self.assertEqual(self.calls(), [])

    def test_session_persists_account_and_is_scoped_to_caller_and_alias(self):
        session = {"X-Sluice-Session": "session-secret-unique"}
        self.assertEqual(self.chat("sticky", headers=session)[0], 200)
        first = self.calls()[-1][0]
        self.assertEqual(self.chat("sticky", key=OTHER_CALLER, headers=session)[0], 200)
        second = self.calls()[-1][0]
        self.assertNotEqual(first, second)
        self.assertEqual(self.chat("sticky", headers=session)[0], 200)
        self.assertEqual(self.calls()[-1][0], first)
        self.assertEqual(self.chat("sticky", key=OTHER_CALLER, headers=session)[0], 200)
        self.assertEqual(self.calls()[-1][0], second)
        self.assertEqual(self.chat("sticky")[0], 200)
        self.assertEqual(self.chat("other", headers=session)[0], 200)
        other = self.calls()[-1][0]
        self.assertNotEqual(first, other)
        self.assertEqual(self.chat("other", headers=session)[0], 200)
        self.assertEqual(self.calls()[-1][0], other)
        self.assertTrue(all("x-sluice-session" not in {k.lower() for k in h} for h in self.state["headers"]))

    def test_concurrent_new_session_uses_one_account(self):
        session = {"X-Sluice-Session": "parallel-first-use"}
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            statuses = list(pool.map(lambda _: self.chat("sticky", headers=session)[0], range(16)))
        self.assertEqual(statuses, [200] * 16)
        self.assertEqual(len({call[0] for call in self.calls()}), 1)

    def test_invalid_session_id_never_reaches_upstream(self):
        for value in ("bad id", "s" * 129):
            self.assertEqual(self.chat("weighted", headers={"X-Sluice-Session": value})[0], 400)
        self.assertEqual(self.calls(), [])

    def test_incompatible_session_is_409_and_shared_context_can_migrate(self):
        tools = [{"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}}]
        session = {"X-Sluice-Session": "session-incompatible-secret"}
        self.assertEqual(self.chat("sticky", headers=session)[0], 200)
        before = len(self.calls())
        self.assertEqual(self.chat("sticky", headers=session, tools=tools)[0], 409)
        self.assertEqual(len(self.calls()), before)
        shared = {"X-Sluice-Session": "session-shared-secret"}
        self.assertEqual(self.chat("shared", headers=shared)[0], 200)
        self.assertEqual(self.calls()[-1][2]["model"], "basic")
        self.assertEqual(self.chat("shared", headers=shared, tools=tools)[0], 200)
        self.assertEqual(self.calls()[-1][2]["model"], "capable")
        self.assertEqual(self.chat("shared", headers=shared)[0], 200)
        self.assertEqual(self.calls()[-1][2]["model"], "capable")

    def test_backoff_selects_compatible_alternative_and_exhaustion_is_503(self):
        self.state["actions"].update({"a": "account429", "b": "account429"})
        self.assertEqual(self.chat("priority")[0], 200)
        self.assertEqual([c[0] for c in self.calls()], ["a", "b", "c"])
        before = len(self.calls())
        self.assertEqual(self.chat("only-basic")[0], 503)
        self.assertEqual(len(self.calls()), before)

    def test_exclusion_logs_include_request_id_and_no_secrets(self):
        session = "session-log-secret"
        tools = [{"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}}]
        status, headers, _ = self.chat("priority", headers={"X-Sluice-Session": session}, tools=tools)
        self.assertEqual(status, 200)
        request_id = next(v for k, v in headers.items() if k.lower() == "x-request-id")
        self.log.flush()
        self.log.seek(0)
        text = self.log.read()
        records = [json.loads(line)["fields"] for line in text.splitlines() if line.startswith("{")]
        exclusions = [r for r in records if r.get("event") == "route_excluded" and r.get("request_id") == request_id]
        self.assertTrue(exclusions)
        self.assertTrue(any(r.get("upstream") == "primary" and r.get("model") == "basic" for r in exclusions))
        for record in exclusions:
            for field in ("reason", "upstream", "model", "request_id"):
                self.assertTrue(record.get(field), record)
        for secret in [session, CALLER, OTHER_CALLER, PROMPT, *[x.removeprefix("Bearer ") for x in SECRETS]]:
            self.assertNotIn(secret, text)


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
