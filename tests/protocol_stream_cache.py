"""Local native JSON and SSE cache acceptance. Build the gateway before running."""
import json
import http.client
import os
from pathlib import Path
import signal
import shutil
import socket
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import ThreadingHTTPServer

from gateway_e2e import BINARY, ROOT, free_port
import native_protocols
from admin_api import OPERATOR, VIEWER
import oidc_login
import postgres_usage
import shared_usage
import usage_persistence

CALLER = "protocol-cache-caller"
OTHER = "protocol-cache-other"


def frame(value, event=None):
    prefix = f"event: {event}\n" if event else ""
    return (prefix + "data: " + json.dumps(value, separators=(",", ":")) + "\n\n").encode()


def events(raw):
    return [json.loads(line[6:]) for line in raw.decode().splitlines()
            if line.startswith("data: ") and line != "data: [DONE]"]


def responses_events():
    msg = {"id": "item_old", "type": "message", "role": "assistant", "status": "completed",
           "content": [{"type": "output_text", "text": "hello", "annotations": []}]}
    response = {"id": "resp_old", "object": "response", "model": "response-real", "status": "completed",
                "output": [msg], "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}}
    start = {"id": "resp_old", "object": "response", "model": "response-real", "status": "in_progress", "output": []}
    position = {"item_id": "item_old", "output_index": 0, "content_index": 0}
    data = [
        ("response.created", {"response": start}),
        ("response.output_item.added", {"output_index": 0, "item": {**msg, "status": "in_progress", "content": []}}),
        ("response.content_part.added", {**position, "part": {"type": "output_text", "text": "", "annotations": []}}),
        ("response.output_text.delta", {**position, "delta": "hello", "logprobs": []}),
        ("response.output_text.done", {**position, "text": "hello", "logprobs": []}),
        ("response.content_part.done", {**position, "part": msg["content"][0]}),
        ("response.output_item.done", {"output_index": 0, "item": msg}),
        ("response.completed", {"response": response}),
    ]
    return b"".join(frame({"type": kind, "sequence_number": i, **data}, kind)
                    for i, (kind, data) in enumerate(data))


def messages_events():
    message = {"id": "msg_old", "type": "message", "role": "assistant", "model": "message-real",
               "content": [], "stop_reason": None,
               "usage": {"input_tokens": 3, "output_tokens": 0, "cache_read_input_tokens": 4,
                         "cache_creation_input_tokens": 5}}
    data = [
        ("message_start", {"message": message}),
        ("content_block_start", {"index": 0, "content_block": {"type": "text", "text": ""}}),
        ("content_block_delta", {"index": 0, "delta": {"type": "text_delta", "text": "hello"}}),
        ("content_block_stop", {"index": 0}),
        ("message_delta", {"delta": {"stop_reason": "end_turn", "stop_sequence": None}, "usage": {"output_tokens": 2}}),
        ("message_stop", {}),
    ]
    return b"".join(frame({"type": kind, **value}, kind) for kind, value in data)


def chat_events(include_usage=True):
    base = {"id": "chat_old", "object": "chat.completion.chunk", "model": "chat-real"}
    first = {**base, "choices": [{"index": 0, "delta": {"role": "assistant", "content": "hello"}, "finish_reason": None}]}
    last = {**base, "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}
    if include_usage:
        last["usage"] = {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}
    return frame(first) + frame(last) + b"data: [DONE]\n\n"


def large_chat_events():
    base = {"id": "large_old", "object": "chat.completion.chunk", "model": "real-model"}
    part = frame({**base, "choices": [{"index": 0, "delta": {"content": "x" * 16384}, "finish_reason": None}]})
    end = frame({**base, "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                 "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}})
    return part * 380 + end + b"data: [DONE]\n\n"


def gemini_events():
    value = {"responseId": "gemini_old", "modelVersion": "gemini-real", "candidates": [
        {"index": 0, "content": {"role": "model", "parts": [{"text": "hello"}]}, "finishReason": "STOP"}],
        "usageMetadata": {"promptTokenCount": 3, "candidatesTokenCount": 2, "totalTokenCount": 5,
                          "cachedContentTokenCount": 1}}
    return frame(value)


class ProtocolStreamCache(unittest.TestCase):
    stop_server = native_protocols.NativeProtocols.stop_server
    stop_process = native_protocols.NativeProtocols.stop_process
    request = native_protocols.NativeProtocols.request
    reply = native_protocols.NativeProtocols.reply
    calls = native_protocols.NativeProtocols.calls
    completed = native_protocols.NativeProtocols.completed

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), native_protocols.NativeHandler)
        self.server.daemon_threads = True
        self.server.lock = threading.Lock()
        self.server.calls = []
        self.server.reply = (200, {}, "application/json")
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        upstream_port = self.server.server_address[1]
        self.credential_path = Path(self.temp.name) / "cache-upstream.key"
        self.credential_path.write_text("protocol-cache-upstream")
        slow = self._testMethodName.startswith("test_local_slow_replay")
        config = f'''listen = "127.0.0.1:{self.port}"
[usage]
path = {json.dumps(str(Path(self.temp.name) / "usage.sqlite"))}
[response_store]
path = {json.dumps(str(Path(self.temp.name) / "responses.sqlite"))}
[models]
chat-alias = [{{ upstream = "chat", model = "chat-real" }}]
response-alias = [{{ upstream = "responses", model = "response-real" }}]
message-alias = [{{ upstream = "messages", model = "message-real" }}]
gemini-alias = [{{ upstream = "gemini", model = "gemini-real" }}]
converted-alias = [{{ upstream = "responses", model = "response-real", convert_from = "chat_completions" }}]
[management.admins.reader]
role = "viewer"
key_env = "CACHE_VIEWER"
[management.admins.writer]
role = "operator"
key_env = "CACHE_OPERATOR"
[response_cache]
callers = ["team", "other"]
ttl_secs = {1 if self._testMethodName == "test_ttl_expiry_dispatches_again" else 30}
max_entries = 20
max_total_bytes = {536870912 if slow else 4194304}
max_entry_bytes = {8388608 if slow else 32768}
[callers.team]
key_env = "CACHE_CALLER"
models = ["chat-alias", "response-alias", "message-alias", "gemini-alias", "converted-alias"]
[callers.other]
key_env = "CACHE_OTHER"
models = ["chat-alias", "response-alias", "message-alias", "gemini-alias", "converted-alias"]
'''
        for upstream, model, protocol, prefix in [("chat", "chat-real", "chat_completions", "v1"),
                                                   ("responses", "response-real", "responses", "v1"),
                                                   ("messages", "message-real", "messages", "v1"),
                                                   ("gemini", "gemini-real", "gemini", "v1beta")]:
            account = ("{ key_file = " + json.dumps(str(self.credential_path)) + " }") if upstream == "chat" else '"CACHE_UPSTREAM"'
            config += f'''\n[upstreams.{upstream}]
base_url = "http://127.0.0.1:{upstream_port}/{prefix}"
[upstreams.{upstream}.accounts]
a = {account}
[upstreams.{upstream}.models.{model}]
protocols = ["{protocol}"]
inputs = ["text"]
tools = true
streaming = true
'''
        if slow:
            config += '\n[traffic.callers.team]\nmax_concurrent = 1\n'
        if self._testMethodName == "test_cached_stream_still_checks_current_client_ip":
            config += '''
[network]
trusted_proxies = ["127.0.0.1/32"]
[[network.policies]]
caller = "team"
allow = ["192.0.2.0/24"]
deny = ["192.0.2.128/25"]
'''
        self.path = Path(self.temp.name) / "config.toml"
        self.path.write_text(config)
        self.log = open(Path(self.temp.name) / "gateway.log", "w+")
        self.addCleanup(self.log.close)
        env = dict(os.environ, SLUICE_CONFIG=str(self.path), CACHE_CALLER=CALLER, CACHE_OTHER=OTHER,
                   CACHE_UPSTREAM="protocol-cache-upstream", CACHE_VIEWER=VIEWER, CACHE_OPERATOR=OPERATOR)
        self.proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=self.log, stderr=self.log)
        self.addCleanup(self.stop_process)
        until = time.monotonic() + 10
        while time.monotonic() < until:
            if self.proc.poll() is not None:
                self.log.flush()
                self.log.seek(0)
                self.fail(self.log.read())
            try:
                if self.request("/healthz", method="GET", key=None)[0] == 200:
                    return
            except OSError:
                time.sleep(0.05)
        self.fail("gateway startup timed out")

    def cases(self, streaming):
        return [
            ("chat", "/v1/chat/completions", {"model": "chat-alias", "messages": [{"role": "user", "content": "hello"}], "stream": streaming}, {},
             {"id": "chat_old", "object": "chat.completion", "model": "chat-real", "choices": [{"index": 0, "message": {"role": "assistant", "content": "hello"}, "finish_reason": "stop"}], "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}}, chat_events()),
            ("responses", "/v1/responses", {"model": "response-alias", "input": [{"role": "user", "content": [{"type": "input_text", "text": "hello"}]}], "store": False, "stream": streaming}, {},
             {"id": "resp_old", "object": "response", "model": "response-real", "status": "completed", "output": [{"id": "item_old", "type": "message", "role": "assistant", "status": "completed", "content": [{"type": "output_text", "text": "hello", "annotations": []}]}], "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}}, responses_events()),
            ("messages", "/v1/messages", {"model": "message-alias", "max_tokens": 30, "messages": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}], "stream": streaming}, {"anthropic-version": "2023-06-01"},
             {"id": "msg_old", "type": "message", "role": "assistant", "model": "message-real", "content": [{"type": "text", "text": "hello"}], "stop_reason": "end_turn", "usage": {"input_tokens": 3, "output_tokens": 2, "cache_read_input_tokens": 4, "cache_creation_input_tokens": 5}}, messages_events()),
            ("gemini", "/v1beta/models/gemini-alias:" + ("streamGenerateContent?alt=sse" if streaming else "generateContent"), {"contents": [{"role": "user", "parts": [{"text": "hello"}]}]}, {},
             {"responseId": "gemini_old", "modelVersion": "gemini-real", "candidates": [{"index": 0, "content": {"role": "model", "parts": [{"text": "hello"}]}, "finishReason": "STOP"}], "usageMetadata": {"promptTokenCount": 3, "candidatesTokenCount": 2, "totalTokenCount": 5, "cachedContentTokenCount": 1}}, gemini_events()),
        ]

    def test_four_protocols_json_and_stream(self):
        for streaming in (False, True):
            for name, path, body, headers, reply, sse in self.cases(streaming):
                with self.subTest(protocol=name, streaming=streaming):
                    self.reply(sse if streaming else reply, content_type="text/event-stream" if streaming else "application/json")
                    before = len(self.calls())
                    first = self.request(path, body, key=CALLER, headers=headers)
                    second = self.request(path, body, key=CALLER, headers=headers)
                    self.assertEqual(first[0], 200, first[2])
                    self.assertEqual(second[0], 200, second[2])
                    self.assertEqual(second[1].get("x-sluice-response-cache"), "hit")
                    self.assertEqual(len(self.calls()), before + 1)
                    status, _, raw_usage = self.request("/v1/usage?request_id=" + second[1]["x-request-id"], method="GET", key=CALLER)
                    self.assertEqual(status, 200, raw_usage)
                    row = json.loads(raw_usage)["data"][0]
                    self.assertEqual(row["outcome"], "response_cache_hit")
                    self.assertEqual(row["charge"]["amount_micros"], 0)
                    self.assertEqual(row["upstream_cost_micros"], 0)
                    self.assertEqual(row["attempts"], [])
                    self.assertEqual(row["prompt_tokens"], 12 if name == "messages" else 3)
                    original = events(first[2]) if streaming else [json.loads(first[2])]
                    replay = events(second[2]) if streaming else [json.loads(second[2])]
                    if name == "responses":
                        old = original[-1].get("response", original[-1])
                        new = replay[-1].get("response", replay[-1])
                        self.assertNotEqual(old["id"], new["id"])
                        self.assertNotEqual(old["output"][0]["id"], new["output"][0]["id"])
                        self.assertEqual(self.request("/v1/responses/" + new["id"], method="GET", key=CALLER)[0], 404)
                        if streaming:
                            self.assertTrue(all(v["item_id"] == new["output"][0]["id"] for v in replay if "item_id" in v))
                    elif name == "messages":
                        old = original[0].get("message", original[0])
                        new = replay[0].get("message", replay[0])
                        self.assertNotEqual(old["id"], new["id"])
                        self.assertEqual(new["usage"]["input_tokens"], 12)
                        self.assertEqual(new["usage"]["cache_read_input_tokens"], 0)
                    elif name == "gemini":
                        self.assertNotEqual(original[0]["responseId"], replay[0]["responseId"])
                        self.assertEqual(replay[0]["usageMetadata"]["promptTokenCount"], 3)
                        self.assertEqual(replay[0]["usageMetadata"]["cachedContentTokenCount"], 0)
                    else:
                        self.assertNotEqual(original[0]["id"], replay[0]["id"])

    def test_missing_usage_and_tool_requests_bypass(self):
        name, path, body, headers, _, _ = self.cases(True)[0]
        self.reply(chat_events(False), content_type="text/event-stream")
        for _ in range(2):
            status, response_headers, raw = self.request(path, body, key=CALLER, headers=headers)
            self.assertEqual(status, 200, raw)
            self.assertNotIn("x-sluice-response-cache", response_headers)
        self.assertEqual(len(self.calls()), 2)
        body = {**body, "tools": []}
        self.reply(chat_events(), content_type="text/event-stream")
        for _ in range(2):
            self.assertNotIn("x-sluice-response-cache", self.request(path, body, key=CALLER)[1])
        self.assertEqual(len(self.calls()), 4)

    def test_caller_and_anthropic_version_isolation(self):
        _, path, body, headers, reply, _ = self.cases(False)[2]
        self.reply(reply)
        self.assertEqual(self.request(path, body, key=CALLER, headers=headers)[0], 200)
        self.assertNotIn("x-sluice-response-cache", self.request(path, body, key=OTHER, headers=headers)[1])
        self.assertNotIn("x-sluice-response-cache", self.request(path, body, key=CALLER, headers={"anthropic-version": "2024-01-01"})[1])
        self.assertEqual(len(self.calls()), 3)

    def test_beta_unknown_and_unsafe_response_bypass(self):
        _, path, body, headers, reply, _ = self.cases(False)[2]
        self.reply(reply)
        beta = {**headers, "anthropic-beta": "example-beta"}
        for _ in range(2):
            self.assertNotIn("x-sluice-response-cache", self.request(path, body, key=CALLER, headers=beta)[1])
        self.assertEqual(len(self.calls()), 2)
        for _ in range(2):
            self.assertNotIn("x-sluice-response-cache", self.request(path, {**body, "vendor_extension": True}, key=CALLER, headers=headers)[1])
        self.assertEqual(len(self.calls()), 4)
        unsafe = {**reply, "content": [{"type": "thinking", "thinking": "hidden", "signature": "sig"}]}
        self.reply(unsafe)
        for _ in range(2):
            self.assertNotIn("x-sluice-response-cache", self.request(path, body, key=CALLER, headers=headers)[1])
        self.assertEqual(len(self.calls()), 6)

    def test_provider_prompt_cache_key_is_forwarded_without_local_cache(self):
        _, path, body, _, reply, _ = self.cases(False)[0]
        self.reply(reply)
        body = {**body, "prompt_cache_key": "fixture-key"}
        for _ in range(2):
            self.assertNotIn("x-sluice-response-cache", self.request(path, body, key=CALLER)[1])
        self.assertEqual(len(self.calls()), 2)
        first = self.calls()[0][2]["prompt_cache_key"]
        second = self.calls()[1][2]["prompt_cache_key"]
        self.assertEqual(first, second)
        self.assertNotEqual(first, "fixture-key")

    def test_stream_hit_never_emits_success_when_sqlite_commit_fails(self):
        _, path, body, headers, _, sse = self.cases(True)[0]
        self.reply(sse, content_type="text/event-stream")
        self.assertEqual(self.request(path, body, key=CALLER, headers=headers)[0], 200)
        connection = sqlite3.connect(str(Path(self.temp.name) / "usage.sqlite"), timeout=5)
        try:
            connection.execute("BEGIN IMMEDIATE")
            status, response_headers, raw = self.request(path, body, key=CALLER, headers=headers)
            self.assertEqual(status, 503, raw)
            self.assertNotIn("x-sluice-response-cache", response_headers)
            self.assertNotIn(b"data: ", raw)
        finally:
            connection.rollback()
            connection.close()
        self.assertEqual(len(self.calls()), 1)

    def test_ttl_expiry_dispatches_again(self):
        _, path, body, headers, _, sse = self.cases(True)[0]
        self.reply(sse, content_type="text/event-stream")
        self.assertEqual(self.request(path, body, key=CALLER, headers=headers)[0], 200)
        self.assertEqual(self.request(path, body, key=CALLER, headers=headers)[1].get("x-sluice-response-cache"), "hit")
        time.sleep(1.1)
        status, response_headers, raw = self.request(path, body, key=CALLER, headers=headers)
        self.assertEqual(status, 200, raw)
        self.assertNotIn("x-sluice-response-cache", response_headers)
        self.assertEqual(len(self.calls()), 2)

    def test_same_account_credential_file_rotation_invalidates_stream_cache(self):
        _, path, body, headers, _, sse = self.cases(True)[0]
        self.reply(sse, content_type="text/event-stream")
        self.assertEqual(self.request(path, body, key=CALLER, headers=headers)[0], 200)
        self.assertEqual(self.request(path, body, key=CALLER, headers=headers)[1].get("x-sluice-response-cache"), "hit")
        before = json.loads(self.request("/admin/v1/status", method="GET", key=VIEWER)[2])["active_revision"]
        self.log.flush()
        self.log.seek(0)
        prior = self.log.read().count('"accounts_reloaded"')
        self.credential_path.write_text("protocol-cache-rotated")
        os.kill(self.proc.pid, signal.SIGHUP)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            self.log.flush()
            self.log.seek(0)
            if self.log.read().count('"accounts_reloaded"') > prior:
                break
            time.sleep(0.05)
        else:
            self.fail("credential reload was not observed")
        after = json.loads(self.request("/admin/v1/status", method="GET", key=VIEWER)[2])["active_revision"]
        self.assertEqual(before, after)
        status, headers, raw = self.request(path, body, key=CALLER)
        self.assertEqual(status, 200, raw)
        self.assertNotIn("x-sluice-response-cache", headers)
        self.assertEqual(len(self.calls()), 2)
        self.assertNotEqual(self.calls()[0][1].get("authorization"), self.calls()[1][1].get("authorization"))
        self.assertEqual(self.request(path, body, key=CALLER)[1].get("x-sluice-response-cache"), "hit")

    def test_converted_requests_bypass_exact_cache_and_keep_provider_key(self):
        _, _, _, _, response, _ = self.cases(False)[1]
        self.reply({**response, "created_at": 1})
        path = "/v1/chat/completions"
        body = {"model": "converted-alias", "messages": [{"role": "user", "content": "hello"}]}
        for _ in range(2):
            status, headers, raw = self.request(path, body, key=CALLER)
            self.assertEqual(status, 200, raw)
            self.assertNotIn("x-sluice-response-cache", headers)
        self.assertEqual(len(self.calls()), 2)
        self.assertTrue(all(call[0].endswith("/responses") for call in self.calls()))
        keyed = {**body, "prompt_cache_key": "local-converted-key"}
        for _ in range(2):
            status, headers, raw = self.request(path, keyed, key=CALLER)
            self.assertEqual(status, 200, raw)
            self.assertNotIn("x-sluice-response-cache", headers)
        first, second = (call[2]["prompt_cache_key"] for call in self.calls()[-2:])
        self.assertEqual(first, second)
        self.assertNotEqual(first, "local-converted-key")

    def test_unknown_sse_metadata_and_done_ids_bypass_cache(self):
        _, path, body, headers, _, _ = self.cases(True)[0]
        for payload in (b"vendor-field: opaque\n" + chat_events(),
                        chat_events().replace(b"data: [DONE]", b"id: upstream-id\ndata: [DONE]"),
                        chat_events().replace(b"data: [DONE]", b"retry: 1000\ndata: [DONE]")):
            self.reply(payload, content_type="text/event-stream")
            before = len(self.calls())
            for _ in range(2):
                status, response_headers, raw = self.request(path, body, key=CALLER, headers=headers)
                self.assertEqual(status, 200, raw)
                self.assertNotIn("x-sluice-response-cache", response_headers)
            self.assertEqual(len(self.calls()), before + 2)

    def test_cached_stream_still_checks_current_client_ip(self):
        _, path, body, _, _, sse = self.cases(True)[0]
        self.reply(sse, content_type="text/event-stream")
        allowed = {"X-Forwarded-For": "192.0.2.3"}
        denied = {"X-Forwarded-For": "192.0.2.130"}
        self.assertEqual(self.request(path, body, key=CALLER, headers=allowed)[0], 200)
        self.assertEqual(self.request(path, body, key=CALLER, headers=allowed)[1].get("x-sluice-response-cache"), "hit")
        before = len(self.calls())
        status, headers, raw = self.request(path, body, key=CALLER, headers=denied)
        self.assertEqual(status, 403, raw)
        self.assertNotIn("x-sluice-response-cache", headers)
        self.assertEqual(len(self.calls()), before)

    def test_local_slow_replay_cancel_releases_concurrency_and_memory(self):
        _, path, body, headers, _, _ = self.cases(True)[0]
        self.reply(large_chat_events(), content_type="text/event-stream")
        self.assertEqual(self.request(path, body, key=CALLER, headers=headers)[0], 200)
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        conn.connect()
        conn.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        conn.request("POST", path, json.dumps(body), {"Authorization": "Bearer " + CALLER, "Content-Type": "application/json"})
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        self.assertEqual(response.getheader("x-sluice-response-cache"), "hit")
        try:
            self.assertEqual(self.request(path, body, key=CALLER, headers=headers)[0], 429)
            self.assertEqual(len(self.calls()), 1)
        finally:
            response.close()
            conn.close()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            status = json.loads(self.request("/admin/v1/status", method="GET", key=VIEWER)[2])
            if status["response_cache"]["pending_bytes"] == 0:
                code, _, _ = self.request(path, body, key=CALLER, headers=headers)
                if code == 200:
                    break
                self.assertEqual(code, 429)
            time.sleep(0.05)
        else:
            self.fail("local replay concurrency or memory reservation was not released")


@unittest.skipIf(oidc_login.rsa is None, "cryptography is required for the local synthetic OIDC issuer")
class ManagedKeyCache(unittest.TestCase):
    setUp = oidc_login.OIDCLogin.setUp
    stop_issuer = oidc_login.OIDCLogin.stop_issuer
    stop_server = oidc_login.OIDCLogin.stop_server
    stop_process = oidc_login.OIDCLogin.stop_process
    request = oidc_login.OIDCLogin.request
    chat = oidc_login.OIDCLogin.chat
    http = oidc_login.OIDCLogin.http
    cookie = staticmethod(oidc_login.OIDCLogin.cookie)
    invitation = oidc_login.OIDCLogin.invitation
    start = oidc_login.OIDCLogin.start
    complete = oidc_login.OIDCLogin.complete
    bind_caller = oidc_login.OIDCLogin.bind_caller
    issue_key = oidc_login.OIDCLogin.issue_key

    def start_process(self):
        if not hasattr(self, "exact_cache_configured"):
            self.path.write_text(self.path.read_text() + '''
[response_cache]
callers = ["a"]
ttl_secs = 60
max_entries = 10
max_total_bytes = 2097152
max_entry_bytes = 32768
''')
            self.exact_cache_configured = True
        oidc_login.OIDCLogin.start_process(self)

    def test_two_managed_keys_of_one_caller_have_separate_entries(self):
        session, _ = self.complete()
        self.bind_caller("alpha", "alice", "a")
        first, first_record = self.issue_key(session, label="cache-first")
        sibling, _ = self.issue_key(session, label="cache-sibling")
        status, _, raw = self.chat(first)
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.chat(first)[1].get("x-sluice-response-cache"), "hit")
        status, headers, raw = self.chat(sibling)
        self.assertEqual(status, 200, raw)
        self.assertNotIn("x-sluice-response-cache", headers)
        self.assertEqual(len(self.server.calls), 2)
        self.assertEqual(self.chat(sibling)[1].get("x-sluice-response-cache"), "hit")
        self.assertEqual(self.http("POST", "/v1/auth/keys/" + first_record["id"] + "/revoke", cookie=session)[0], 204)
        self.assertEqual(self.chat(first)[0], 401)
        self.assertEqual(self.chat(sibling)[1].get("x-sluice-response-cache"), "hit")
        self.assertEqual(len(self.server.calls), 2)


class SharedCacheUpstream(usage_persistence.Upstream):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with self.server.lock:
            self.server.calls.append((self.path, self.headers.get("Authorization"), body))
        data = large_chat_events() if getattr(self.server, "large", False) else chat_events()
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass


class SharedCacheHarness:
    stop_server = shared_usage.SharedUsage.stop_server
    stop_processes = shared_usage.SharedUsage.stop_processes
    start_redis = shared_usage.SharedUsage.start_redis
    stop_redis = shared_usage.SharedUsage.stop_redis
    request = shared_usage.SharedUsage.request
    calls = shared_usage.SharedUsage.calls
    wallet = shared_usage.SharedUsage.wallet
    wait_balance = shared_usage.SharedUsage.wait_balance

    def start_gateway(self, db, namespace, **_):
        port = free_port()
        path = self.root / f"cache-gateway-{port}.toml"
        is_pg = hasattr(self, "pg_dsn")
        usage = 'backend = "postgres"\npostgres_url_env = "TEST_PG_DSN"' if is_pg else f'path = {json.dumps(str(db))}\nshared_local = true'
        finance = '''
[usage.pricing]
currency = "USD"
[usage.pricing.sales.chat]
version = "cache-test-price"
tiers = [{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }]
[usage.budget]
admin_key_env = "LOCAL_SHARED_BUDGET_ADMIN"
[usage.budget.callers.a]
daily_limit_micros = 1000000
reservation_micros = 20
[usage.wallet]
callers = ["a"]
[usage.subscriptions]
required_callers = ["a"]
[usage.subscriptions.plans.basic]
price_micros = 10
duration_secs = 3600
model_aliases = ["chat"]
max_requests = 6
''' if is_pg else ""
        path.write_text(f'''listen = "127.0.0.1:{port}"
[distributed_traffic]
url_env = "LOCAL_SHARED_REDIS"
namespace = "{namespace}"
node_id = "cache-node-{port}"
[usage]
{usage}
{finance}
[response_cache]
callers = ["a"]
ttl_secs = 180
max_entries = 10
max_total_bytes = 536870912
max_entry_bytes = 8388608
[management.admins.viewer]
role = "viewer"
key_env = "LOCAL_SHARED_VIEWER"
[management.admins.operator]
role = "operator"
key_env = "LOCAL_SHARED_OPERATOR"
[models]
chat = [{{ upstream = "provider", model = "real-model" }}]
[upstreams.provider]
base_url = "http://127.0.0.1:{self.server.server_address[1]}/v1"
[upstreams.provider.accounts]
a = "LOCAL_SHARED_ACCOUNT"
[upstreams.provider.models.real-model]
protocols = ["chat_completions"]
inputs = ["text"]
streaming = true
[callers.a]
key_env = "LOCAL_SHARED_CALLER_A"
models = ["chat"]
[callers.b]
key_env = "LOCAL_SHARED_CALLER_B"
models = ["chat"]
[traffic.callers.a]
max_concurrent = 1
''')
        env = dict(os.environ, SLUICE_CONFIG=str(path), LOCAL_SHARED_REDIS=f"redis://127.0.0.1:{self.redis_port}/0",
                   LOCAL_SHARED_ACCOUNT=shared_usage.ACCOUNT, LOCAL_SHARED_CALLER_A=shared_usage.CALLER_A,
                   LOCAL_SHARED_CALLER_B=shared_usage.CALLER_B, LOCAL_SHARED_VIEWER=shared_usage.VIEWER,
                   LOCAL_SHARED_OPERATOR=shared_usage.OPERATOR, LOCAL_SHARED_BUDGET_ADMIN="cache-test-budget")
        if is_pg:
            env["TEST_PG_DSN"] = self.pg_dsn
        log = open(self.root / f"cache-gateway-{port}.log", "w+")
        self.logs.append(log)
        process = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=log, stderr=log)
        self.procs.append(process)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if process.poll() is not None:
                log.flush()
                log.seek(0)
                self.fail("gateway exited: " + log.read())
            try:
                if self.request(port, "GET", "/readyz", key=None)[0] == 200:
                    return port
            except OSError:
                time.sleep(0.05)
        self.fail("shared gateway startup timed out")

    def stream_chat(self, port):
        return self.request(port, "POST", "/v1/chat/completions",
                            {"model": "chat", "messages": [{"role": "user", "content": "local"}], "stream": True})

    def cache_status(self, port):
        status, _, raw = self.request(port, "GET", "/admin/v1/status", key=shared_usage.VIEWER)
        self.assertEqual(status, 200, raw)
        return json.loads(raw)

    def wait_pending(self, port, predicate, timeout=5):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            status = self.cache_status(port)
            if predicate(status["response_cache"]["pending_bytes"]):
                return status
            time.sleep(0.05)
        self.fail("cache replay reservation did not reach expected state")

    def open_slow_replay(self, port):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        conn.connect()
        conn.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        body = json.dumps({"model": "chat", "messages": [{"role": "user", "content": "local"}], "stream": True})
        conn.request("POST", "/v1/chat/completions", body,
                     {"Authorization": "Bearer " + shared_usage.CALLER_A, "Content-Type": "application/json"})
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        self.assertEqual(response.getheader("x-sluice-response-cache"), "hit")
        return conn, response


class RedisCache(SharedCacheHarness, unittest.TestCase):
    def setUp(self):
        shared_usage.SharedUsage.setUp(self)
        self.server.RequestHandlerClass = SharedCacheUpstream
        self.server.large = False

    def test_redis_rejection_precedes_cached_hit_and_upstream(self):
        first, _ = self.ports
        self.assertEqual(self.stream_chat(first)[0], 200)
        self.wait_pending(first, lambda n: n == 0)
        self.assertEqual(self.stream_chat(first)[1].get("x-sluice-response-cache"), "hit")
        self.wait_pending(first, lambda n: n == 0)
        self.stop_redis()
        before = len(self.calls())
        status, headers, raw = self.stream_chat(first)
        self.assertEqual(status, 503, raw)
        self.assertNotIn("x-sluice-response-cache", headers)
        self.assertEqual(len(self.calls()), before)

    def test_slow_cached_stream_holds_shared_concurrency_until_cancel(self):
        first, second = self.ports
        self.server.large = True
        self.assertEqual(self.stream_chat(first)[0], 200)
        self.wait_pending(first, lambda n: n == 0)
        before = self.cache_status(first)["scheduler"]["valid_samples"]
        conn, response = self.open_slow_replay(first)
        try:
            self.wait_pending(first, lambda n: n > 0)
            status, _, raw = self.stream_chat(second)
            self.assertEqual(status, 429, raw)
            self.assertEqual(len(self.calls()), 1)
        finally:
            response.close()
            conn.close()
        self.wait_pending(first, lambda n: n == 0)
        self.assertEqual(self.cache_status(first)["scheduler"]["valid_samples"], before)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            status, _, raw = self.stream_chat(second)
            if status == 200:
                break
            self.assertEqual(status, 429, raw)
            time.sleep(0.05)
        else:
            self.fail("shared concurrency was not released")

    def test_slow_cached_stream_deadline_releases_shared_concurrency(self):
        first, second = self.ports
        self.server.large = True
        self.assertEqual(self.stream_chat(first)[0], 200)
        self.wait_pending(first, lambda n: n == 0)
        conn, response = self.open_slow_replay(first)
        try:
            self.wait_pending(first, lambda n: n > 0)
            self.assertEqual(self.stream_chat(second)[0], 429)
            deadline = time.monotonic() + 100
            while time.monotonic() < deadline:
                status, _, raw = self.stream_chat(second)
                if status == 200:
                    break
                self.assertEqual(status, 429, raw)
                time.sleep(0.2)
            else:
                self.fail("shared concurrency outlived the cache replay deadline")
            cache = self.cache_status(first)["response_cache"]
            self.assertLessEqual(cache["bytes"] + cache["pending_bytes"], cache["config"]["max_total_bytes"])
        finally:
            response.close()
            conn.close()
        self.wait_pending(first, lambda n: n == 0)


class PostgresCache(SharedCacheHarness, unittest.TestCase):
    stop_stripe = postgres_usage.PostgresUsage.stop_stripe

    def setUp(self):
        postgres_usage.PostgresUsage.setUp(self)
        self.server.RequestHandlerClass = SharedCacheUpstream
        self.server.large = False

    def fund_and_purchase(self):
        first = self.ports[0]
        credit = {"caller": "a", "reference": "cache-stream-credit", "delta_micros": 100}
        self.assertEqual(self.request(first, "POST", "/admin/v1/wallet/adjustments", credit, shared_usage.OPERATOR)[0], 200)
        conn = http.client.HTTPConnection("127.0.0.1", first, timeout=10)
        try:
            conn.request("POST", "/v1/subscriptions", json.dumps({"plan": "basic"}),
                         {"Authorization": "Bearer " + shared_usage.CALLER_A, "Content-Type": "application/json", "Idempotency-Key": "cache-stream-plan"})
            response = conn.getresponse()
            self.assertEqual(response.status, 200, response.read())
        finally:
            conn.close()

    def test_stream_hits_settle_wallet_and_count_subscription_on_both_nodes(self):
        first, second = self.ports
        self.fund_and_purchase()
        for port in (first, second):
            status, _, raw = self.stream_chat(port)
            self.assertEqual(status, 200, raw)
            self.wait_pending(port, lambda n: n == 0)
        balance = self.wallet(second)["balance_micros"]
        for port, reader in ((first, second), (second, first)):
            status, headers, raw = self.stream_chat(port)
            self.assertEqual(status, 200, raw)
            self.assertEqual(headers.get("x-sluice-response-cache"), "hit")
            self.assertEqual(self.wallet(reader)["balance_micros"], balance)
            self.assertEqual(self.wallet(reader)["held_micros"], 0)
            status, _, raw = self.request(reader, "GET", "/v1/usage?request_id=" + headers["x-request-id"])
            self.assertEqual(status, 200, raw)
            row = json.loads(raw)["data"][0]
            self.assertEqual((row["outcome"], row["charge"]["amount_micros"], row["upstream_cost_micros"]), ("response_cache_hit", 0, 0))
            self.assertEqual(row["attempts"], [])
            self.wait_pending(port, lambda n: n == 0)
        self.assertEqual(len(self.calls()), 2)
        status, _, raw = self.request(second, "GET", "/v1/subscriptions")
        self.assertEqual(status, 200, raw)
        active = next(item for item in json.loads(raw)["subscriptions"] if item["status"] == "active")
        self.assertEqual(active["used_requests"], 4)
        remaining = self.wallet(first)["balance_micros"]
        if remaining:
            debit = {"caller": "a", "reference": "cache-test-exhaust", "delta_micros": -remaining}
            self.assertEqual(self.request(second, "POST", "/admin/v1/wallet/adjustments", debit, shared_usage.OPERATOR)[0], 200)
        before = len(self.calls())
        status, _, raw = self.stream_chat(first)
        self.assertEqual(status, 402, raw)
        self.assertEqual(len(self.calls()), before)

    def test_postgres_commit_failure_never_emits_cached_success(self):
        first, _ = self.ports
        self.fund_and_purchase()
        self.assertEqual(self.stream_chat(first)[0], 200)
        self.wait_pending(first, lambda n: n == 0)
        sql = '''CREATE FUNCTION fail_cached_usage() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.outcome = 'response_cache_hit' THEN RAISE EXCEPTION 'local cache failure'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER fail_cached_usage BEFORE INSERT ON usage_requests
FOR EACH ROW EXECUTE FUNCTION fail_cached_usage();'''
        created = subprocess.run([shutil.which("psql"), self.pg_dsn, "-X", "-v", "ON_ERROR_STOP=1", "-c", sql],
                                 capture_output=True, text=True, timeout=10)
        self.assertEqual(created.returncode, 0, created.stderr)
        before = len(self.calls())
        status, headers, raw = self.stream_chat(first)
        self.assertEqual(status, 503, raw)
        self.assertNotIn("x-sluice-response-cache", headers)
        self.assertNotIn(b"data: ", raw)
        self.assertEqual(len(self.calls()), before)
        self.assertEqual(self.request(first, "GET", "/healthz", key=None)[0], 200)
        status, _, raw = self.request(first, "GET", "/readyz", key=None)
        self.assertEqual(status, 503, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "shared_usage_unavailable")


if __name__ == "__main__":
    unittest.main()
