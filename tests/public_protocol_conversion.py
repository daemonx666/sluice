"""Local acceptance for opt-in public protocol conversions. Build first."""
import http.client
import json
import os
import select
import signal
import socket
import sqlite3
from pathlib import Path
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from gateway_e2e import BINARY, ROOT, free_port

CALLER = "public-conversion-caller"
ACCOUNT = "public-conversion-account"
PROTOCOLS = ("chat_completions", "responses", "messages", "gemini")


class Upstream(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with self.server.lock:
            self.server.calls.append((self.path, dict(self.headers), body))
            status, result, content_type = self.server.script.pop(0) if self.server.script else self.server.reply
            hold = self.server.hold
            self.server.hold = None
        if hold is not None:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(hold)
            self.wfile.flush()
            self.server.first_sent.set()
            while not self.server.release.is_set():
                readable, _, _ = select.select([self.connection], [], [], 0.1)
                if readable:
                    try:
                        if not self.connection.recv(1, socket.MSG_PEEK):
                            self.server.disconnected.set()
                            break
                    except OSError:
                        self.server.disconnected.set()
                        break
            self.close_connection = True
            return
        payload = result if isinstance(result, bytes) else json.dumps(result).encode()
        lock_connection = None
        if self.server.lock_db is not None:
            lock_connection = sqlite3.connect(self.server.lock_db, timeout=5)
            lock_connection.execute("BEGIN IMMEDIATE")
            self.server.lock_acquired.set()
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        try:
            self.wfile.write(payload)
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            if lock_connection is not None:
                self.server.release.wait(15)
                lock_connection.rollback()
                lock_connection.close()


def source_request(protocol, alias, stream=False):
    if protocol == "chat_completions":
        return "/v1/chat/completions", {"model": alias, "messages": [{"role": "user", "content": "hello"}], "max_completion_tokens": 64, "stream": stream}
    if protocol == "responses":
        return "/v1/responses", {"model": alias, "input": "hello", "max_output_tokens": 64, "store": False, "stream": stream}
    if protocol == "messages":
        return "/v1/messages", {"model": alias, "messages": [{"role": "user", "content": "hello"}], "max_tokens": 64, "stream": stream}
    action = "streamGenerateContent?alt=sse" if stream else "generateContent"
    return f"/v1beta/models/{alias}:{action}", {"contents": [{"role": "user", "parts": [{"text": "hello"}]}], "generationConfig": {"maxOutputTokens": 64}}


def upstream_reply(protocol):
    if protocol == "chat_completions":
        return {"id": "chat_up", "object": "chat.completion", "created": 1, "model": "real", "choices": [{"index": 0, "message": {"role": "assistant", "content": "answer"}, "finish_reason": "stop"}], "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5, "prompt_tokens_details": {"cached_tokens": 0}}}
    if protocol == "responses":
        return {"id": "resp_up", "object": "response", "created_at": 1, "model": "real", "status": "completed", "error": None, "output": [{"type": "message", "role": "assistant", "status": "completed", "content": [{"type": "output_text", "text": "answer", "annotations": []}]}], "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5, "input_tokens_details": {"cached_tokens": 0}}}
    if protocol == "messages":
        return {"id": "msg_up", "type": "message", "model": "real", "role": "assistant", "content": [{"type": "text", "text": "answer"}], "stop_reason": "end_turn", "stop_sequence": None, "usage": {"input_tokens": 3, "output_tokens": 2}}
    return {"responseId": "gemini_up", "modelVersion": "real", "candidates": [{"index": 0, "content": {"role": "model", "parts": [{"text": "answer"}]}, "finishReason": "STOP"}], "usageMetadata": {"promptTokenCount": 3, "candidatesTokenCount": 2, "totalTokenCount": 5, "cachedContentTokenCount": 0}}


def tool_request(protocol, alias):
    path, body = source_request(protocol, alias)
    schema = {"type": "object", "properties": {"q": {"type": "string"}}}
    if protocol == "chat_completions":
        body["tools"] = [{"type": "function", "function": {"name": "lookup", "parameters": schema}}]
        body["messages"] = [{"role": "assistant", "content": None, "tool_calls": [{"id": name, "type": "function", "function": {"name": "lookup", "arguments": "{}"}} for name in ("one", "two")]}, *[{"role": "tool", "tool_call_id": name, "content": name + " result"} for name in ("one", "two")]]
    elif protocol == "responses":
        body["tools"] = [{"type": "function", "name": "lookup", "parameters": schema}]
        body["input"] = [{"type": "function_call", "name": "lookup", "call_id": name, "arguments": "{}"} for name in ("one", "two")] + [{"type": "function_call_output", "call_id": name, "output": name + " result"} for name in ("one", "two")]
    elif protocol == "messages":
        body["tools"] = [{"name": "lookup", "input_schema": schema}]
        body["messages"] = [{"role": "assistant", "content": [{"type": "tool_use", "id": name, "name": "lookup", "input": {}} for name in ("one", "two")]}, {"role": "user", "content": [{"type": "tool_result", "tool_use_id": name, "content": name + " result"} for name in ("one", "two")]}]
    else:
        body["tools"] = [{"functionDeclarations": [{"name": "lookup", "parameters": schema}]}]
        body["contents"] = [{"role": "model", "parts": [{"functionCall": {"id": name, "name": "lookup", "args": {}}} for name in ("one", "two")]}, {"role": "user", "parts": [{"functionResponse": {"id": name, "name": "lookup", "response": {"result": name + " result"}}} for name in ("one", "two")]}]
    return path, body


def tool_reply(protocol):
    reply = upstream_reply(protocol)
    if protocol == "chat_completions":
        reply["choices"][0]["message"] = {"role": "assistant", "content": None, "tool_calls": [{"id": "new_call", "type": "function", "function": {"name": "lookup", "arguments": '{"q":"x"}'}}]}
        reply["choices"][0]["finish_reason"] = "tool_calls"
    elif protocol == "responses":
        reply["output"] = [{"type": "function_call", "call_id": "new_call", "name": "lookup", "arguments": '{"q":"x"}', "status": "completed"}]
    elif protocol == "messages":
        reply["content"] = [{"type": "tool_use", "id": "new_call", "name": "lookup", "input": {"q": "x"}}]
        reply["stop_reason"] = "tool_use"
    else:
        reply["candidates"][0]["content"]["parts"] = [{"functionCall": {"id": "new_call", "name": "lookup", "args": {"q": "x"}}}]
    return reply


def frame(value):
    return ("data: " + json.dumps(value, separators=(",", ":")) + "\n\n").encode()


def stream_reply(protocol, truncated=False):
    if protocol == "chat_completions":
        chunk = lambda delta, finish=None: {"id": "chat_stream", "created": 1, "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
        first = frame(chunk({"role": "assistant", "content": "answer"}))
        return first if truncated else first + frame(chunk({}, "stop")) + b"data: [DONE]\n\n"
    if protocol == "messages":
        events = [
            {"type": "message_start", "message": {"id": "msg_stream", "type": "message", "role": "assistant", "content": [], "model": "real", "stop_reason": None, "stop_sequence": None, "usage": {"input_tokens": 3, "output_tokens": 1}}},
            {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
            {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "answer"}},
            {"type": "content_block_stop", "index": 0},
            {"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": None}, "usage": {"output_tokens": 2}},
            {"type": "message_stop"},
        ]
        return b"".join(frame(event) for event in (events[:3] if truncated else events))
    if protocol == "gemini":
        first = frame({"responseId": "gemini_stream", "candidates": [{"index": 0, "content": {"role": "model", "parts": [{"text": "answer"}]}}], "usageMetadata": {"promptTokenCount": 3, "candidatesTokenCount": 1, "cachedContentTokenCount": 0}})
        return first if truncated else first + frame({"responseId": "gemini_stream", "candidates": [{"index": 0, "finishReason": "STOP"}], "usageMetadata": {"promptTokenCount": 3, "candidatesTokenCount": 2, "totalTokenCount": 5}})
    content = {"type": "output_text", "text": "answer", "annotations": []}
    message = {"id": "msg_1", "type": "message", "role": "assistant", "status": "completed", "content": [content]}
    response = {"id": "resp_stream", "created_at": 1, "model": "real", "status": "in_progress", "error": None, "output": []}
    events = [
        {"type": "response.created", "response": response},
        {"type": "response.output_item.added", "output_index": 0, "item": {"id": "msg_1", "type": "message", "role": "assistant", "status": "in_progress", "content": []}},
        {"type": "response.content_part.added", "item_id": "msg_1", "output_index": 0, "content_index": 0, "part": {"type": "output_text", "text": "", "annotations": []}},
        {"type": "response.output_text.delta", "item_id": "msg_1", "output_index": 0, "content_index": 0, "delta": "answer"},
        {"type": "response.output_text.done", "item_id": "msg_1", "output_index": 0, "content_index": 0, "text": "answer"},
        {"type": "response.content_part.done", "item_id": "msg_1", "output_index": 0, "content_index": 0, "part": content},
        {"type": "response.output_item.done", "output_index": 0, "item": message},
        {"type": "response.completed", "response": {**response, "status": "completed", "output": [message], "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}}},
    ]
    return b"".join(frame(event) for event in (events[:4] if truncated else events))


def stream_tool_reply(protocol, bad_args=False):
    args = "[]" if bad_args else '{"q":"x"}'
    if protocol == "chat_completions":
        chunk = lambda delta, finish=None: {"id": "chat_tool", "created": 1, "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
        events = [chunk({"tool_calls": [{"index": 0, "id": "new_call", "type": "function", "function": {"name": "lookup", "arguments": args[:3]}}]}), chunk({"tool_calls": [{"index": 0, "function": {"arguments": args[3:]}}]}), chunk({}, "tool_calls")]
        return b"".join(frame(event) for event in events) + b"data: [DONE]\n\n"
    if protocol == "messages":
        events = [
            {"type": "message_start", "message": {"id": "msg_tool", "type": "message", "role": "assistant", "content": [], "model": "real", "usage": {"input_tokens": 3, "output_tokens": 1}}},
            {"type": "content_block_start", "index": 0, "content_block": {"type": "tool_use", "id": "new_call", "name": "lookup", "input": {}}},
            {"type": "content_block_delta", "index": 0, "delta": {"type": "input_json_delta", "partial_json": args[:3]}},
            {"type": "content_block_delta", "index": 0, "delta": {"type": "input_json_delta", "partial_json": args[3:]}},
            {"type": "content_block_stop", "index": 0},
            {"type": "message_delta", "delta": {"stop_reason": "tool_use", "stop_sequence": None}, "usage": {"output_tokens": 2}},
            {"type": "message_stop"},
        ]
        return b"".join(frame(event) for event in events)
    if protocol == "gemini":
        argument = [] if bad_args else {"q": "x"}
        return frame({"responseId": "gemini_tool", "candidates": [{"index": 0, "content": {"role": "model", "parts": [{"functionCall": {"id": "new_call", "name": "lookup", "args": argument}}]}, "finishReason": "STOP"}], "usageMetadata": {"promptTokenCount": 3, "candidatesTokenCount": 2, "totalTokenCount": 5, "cachedContentTokenCount": 0}})
    call = {"id": "fc_1", "type": "function_call", "call_id": "new_call", "name": "lookup", "arguments": args, "status": "completed"}
    response = {"id": "resp_tool", "created_at": 1, "status": "in_progress", "error": None, "output": []}
    events = [
        {"type": "response.created", "response": response},
        {"type": "response.output_item.added", "output_index": 0, "item": {**call, "arguments": "", "status": "in_progress"}},
        {"type": "response.function_call_arguments.delta", "item_id": "fc_1", "output_index": 0, "delta": args[:3]},
        {"type": "response.function_call_arguments.delta", "item_id": "fc_1", "output_index": 0, "delta": args[3:]},
        {"type": "response.function_call_arguments.done", "item_id": "fc_1", "output_index": 0, "name": "lookup", "arguments": args},
        {"type": "response.output_item.done", "output_index": 0, "item": call},
        {"type": "response.completed", "response": {**response, "status": "completed", "output": [call], "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}}},
    ]
    return b"".join(frame(event) for event in events)


def filtered_chat_stream(usage_id="chat_filter", done=True):
    chunk = lambda delta, finish=None: {"id": "chat_filter", "created": 1, "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
    usage = {"id": usage_id, "created": 1, "choices": [], "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}}
    return frame(chunk({"role": "assistant", "content": "partial"})) + frame(chunk({}, "content_filter")) + frame(usage) + (b"data: [DONE]\n\n" if done else b"")


class PublicProtocolConversion(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
        self.server.daemon_threads = True
        self.server.lock = threading.Lock()
        self.server.calls = []
        self.server.reply = (200, {}, "application/json")
        self.server.script = []
        self.server.hold = None
        self.server.first_sent = threading.Event()
        self.server.release = threading.Event()
        self.server.disconnected = threading.Event()
        self.server.lock_db = None
        self.server.lock_acquired = threading.Event()
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        aliases = [f"{source}-via-{target}" for source in PROTOCOLS for target in PROTOCOLS if source != target] + ["retry-multi", "retry-cache", "retry-cache-same", "native-preferred", "multi-entry"]
        self.aliases = aliases
        config = f'listen = "127.0.0.1:{self.port}"\n[models]\n'
        for source in PROTOCOLS:
            for target in PROTOCOLS:
                if source != target:
                    config += f'{source}-via-{target} = [{{ upstream = "provider", model = "{target}", convert_from = "{source}", convert_to = "{target}" }}]\n'
        config += 'retry-multi = [{ upstream = "provider", model = "messages", convert_from = "chat_completions", convert_to = "messages", priority = 0 }, { upstream = "backup", model = "gemini", convert_from = "chat_completions", convert_to = "gemini", priority = 1 }]\n'
        config += 'retry-cache = [{ upstream = "provider", model = "responses", convert_from = "chat_completions", convert_to = "responses", priority = 0 }, { upstream = "backup", model = "gemini", convert_from = "chat_completions", convert_to = "gemini", priority = 1 }]\n'
        config += 'retry-cache-same = [{ upstream = "provider", model = "responses", convert_from = "chat_completions", convert_to = "responses", priority = 0 }, { upstream = "backup", model = "responses", convert_from = "chat_completions", convert_to = "responses", priority = 1 }]\n'
        config += 'native-preferred = [{ upstream = "provider", model = "messages", convert_from = "chat_completions", convert_to = "messages" }, { upstream = "provider", model = "chat_completions" }]\n'
        config += 'multi-entry = [{ upstream = "provider", model = "messages" }, { upstream = "provider", model = "messages", convert_from = "chat_completions", convert_to = "messages" }, { upstream = "provider", model = "messages", convert_from = "responses", convert_to = "messages" }]\n'
        config += f'[upstreams.provider]\nbase_url = "http://127.0.0.1:{self.server.server_address[1]}/v1"\n[upstreams.provider.accounts]\na = "PUBLIC_CONVERSION_ACCOUNT"\n'
        for protocol in PROTOCOLS:
            config += f'[upstreams.provider.models.{protocol}]\nprotocols = ["{protocol}"]\ninputs = ["text"]\ntools = true\nstreaming = true\n'
        config += f'[upstreams.backup]\nbase_url = "http://127.0.0.1:{self.server.server_address[1]}/v1"\n[upstreams.backup.accounts]\na = "PUBLIC_CONVERSION_ACCOUNT"\n[upstreams.backup.models.gemini]\nprotocols = ["gemini"]\ninputs = ["text"]\ntools = true\nstreaming = true\n'
        config += '[upstreams.backup.models.responses]\nprotocols = ["responses"]\ninputs = ["text"]\ntools = true\nstreaming = true\n'
        config += '[response_cache]\ncallers = ["team"]\nttl_secs = 60\nmax_entries = 10\nmax_total_bytes = 20000\nmax_entry_bytes = 10000\n'
        config += '[traffic.models.chat_completions-via-messages]\nmax_concurrent = 1\n'
        config += '[management.admins.viewer]\nrole = "viewer"\nkey_env = "PUBLIC_VIEWER"\n'
        config += '[callers.team]\nkey_env = "PUBLIC_CONVERSION_CALLER"\nmodels = ' + json.dumps(aliases) + '\n'
        self.path = Path(self.temp.name) / "config.toml"
        self.db = Path(self.temp.name) / "usage.sqlite"
        if self._testMethodName.startswith("test_accounting"):
            priced_aliases = ["chat_completions-via-messages", "chat_completions-via-responses", "messages-via-gemini", "responses-via-chat_completions", "responses-via-messages"]
            config = config.replace("models = " + json.dumps(aliases), "models = " + json.dumps(priced_aliases))
            config += f'''[usage]
path = {json.dumps(str(self.db))}
[usage.pricing]
currency = "USD"
[usage.pricing.sales.chat_completions-via-messages]
version = "public1"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000, cached_input_micros_per_million = 1000000, cache_write_input_micros_per_million = 1000000 }}]
[usage.pricing.sales.chat_completions-via-responses]
version = "public1"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }}]
[usage.pricing.sales.messages-via-gemini]
version = "public1"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }}]
[usage.pricing.sales.responses-via-chat_completions]
version = "public1"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }}]
[usage.pricing.sales.responses-via-messages]
version = "public1"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }}]
[usage.pricing.costs.provider.responses]
version = "upstream1"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }}]
[usage.pricing.costs.provider.gemini]
version = "upstream1"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }}]
[usage.pricing.costs.provider.chat_completions]
version = "upstream1"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }}]
[usage.pricing.costs.provider.messages]
version = "upstream1"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000, cache_write_input_micros_per_million = 1000000 }}]
[usage.budget]
admin_key_env = "PUBLIC_BUDGET_ADMIN"
[usage.budget.callers.team]
daily_limit_micros = 100
reservation_micros = 20
'''
            if self._testMethodName in ("test_accounting_failed_stream_terminal_retains_raw_usage", "test_accounting_json_conversion_failure_uses_actual_cost", "test_accounting_truncated_stream_keeps_token_reservation", "test_accounting_completed_stream_conversion_failure", "test_accounting_wrong_failed_id_keeps_reservation", "test_accounting_chat_terminal_safety", "test_accounting_chat_terminal_wrong_id_or_truncated", "test_accounting_claude_split_usage", "test_accounting_claude_missing_final_usage"):
                config += '[[traffic.rules]]\nid="terminal-proof"\ntokens={input_per_minute=3,output_per_minute=10,total_per_minute=20,reserve_input=1,reserve_output=1}\n'
        self.path.write_text(config)
        self.log = open(Path(self.temp.name) / "gateway.log", "w+")
        self.addCleanup(self.log.close)
        env = dict(os.environ, SLUICE_CONFIG=str(self.path), PUBLIC_CONVERSION_CALLER=CALLER, PUBLIC_CONVERSION_ACCOUNT=ACCOUNT, PUBLIC_BUDGET_ADMIN="public-budget-admin", PUBLIC_VIEWER="public-viewer")
        self.proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=self.log, stderr=self.log)
        self.addCleanup(self.stop_process)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                self.log.flush()
                self.log.seek(0)
                self.fail("gateway exited: " + self.log.read())
            try:
                if self.request("GET", "/healthz", None)[0] == 200:
                    return
            except OSError:
                time.sleep(0.05)
        self.fail("gateway startup timed out")

    def stop_server(self):
        self.server.release.set()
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

    def request(self, method, path, body, headers=None, *, allow_stream_abort=False):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        outgoing = {"Authorization": "Bearer " + CALLER, "Content-Type": "application/json"}
        outgoing.update(headers or {})
        try:
            conn.request(method, path, None if body is None else json.dumps(body).encode(), outgoing)
            try:
                response = conn.getresponse()
            except http.client.RemoteDisconnected:
                if not allow_stream_abort:
                    raise
                return None, b""
            try:
                raw = response.read()
            except http.client.IncompleteRead as exc:
                if not allow_stream_abort:
                    raise
                raw = exc.partial
            return response.status, raw
        finally:
            conn.close()

    def assert_stream_failure(self, status, raw, *success_markers):
        self.assertIn(status, (None, 200, 502), raw)
        for marker in success_markers:
            self.assertNotIn(marker, raw)
        self.assertIsNone(self.proc.poll(), "gateway exited after the stream failure")
        health, health_raw = self.request("GET", "/healthz", None)
        self.assertEqual(health, 200, health_raw)

    def set_reply(self, value, kind="application/json"):
        with self.server.lock:
            self.server.reply = (200, value, kind)

    def calls(self):
        with self.server.lock:
            return list(self.server.calls)

    def accounting_rows(self, count):
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            with sqlite3.connect(self.db) as connection:
                rows = connection.execute("SELECT prompt_tokens, completion_tokens, cached_input_tokens, cache_write_input_tokens, charge_json, outcome, upstream_cost_micros FROM usage_requests ORDER BY rowid").fetchall()
            if len(rows) >= count:
                return rows
            time.sleep(0.05)
        self.fail("usage rows were not committed")

    def test_all_json_text_pairs_and_target_authentication(self):
        for source in PROTOCOLS:
            for target in PROTOCOLS:
                if source == target:
                    continue
                with self.subTest(source=source, target=target):
                    alias = f"{source}-via-{target}"
                    path, body = source_request(source, alias)
                    self.set_reply(upstream_reply(target))
                    status, raw = self.request("POST", path, body)
                    self.assertEqual(status, 200, raw)
                    self.assertIn("answer", raw.decode())
                    outgoing_path, headers, forwarded = self.calls()[-1]
                    lower = {key.lower(): value for key, value in headers.items()}
                    if target == "messages":
                        self.assertEqual(lower.get("x-api-key"), ACCOUNT)
                        self.assertEqual(lower.get("anthropic-version"), "2023-06-01")
                        self.assertNotIn("authorization", lower)
                    elif target == "gemini":
                        self.assertEqual(lower.get("x-goog-api-key"), ACCOUNT)
                        self.assertNotIn("authorization", lower)
                        self.assertIn(":generateContent", outgoing_path)
                        self.assertNotIn("model", forwarded)
                    else:
                        self.assertEqual(lower.get("authorization"), "Bearer " + ACCOUNT)
                        self.assertNotIn("x-api-key", lower)
                        self.assertNotIn("x-goog-api-key", lower)
                    self.assertNotIn("anthropic-beta", lower)

    def test_rejects_unsupported_and_missing_claude_max_before_dispatch(self):
        path, body = source_request("chat_completions", "chat_completions-via-messages")
        body.pop("max_completion_tokens")
        before = len(self.calls())
        self.assertNotEqual(self.request("POST", path, body)[0], 200)
        self.assertEqual(len(self.calls()), before)
        path, body = source_request("gemini", "gemini-via-chat_completions")
        body["contents"][0]["parts"][0]["thoughtSignature"] = "signed"
        self.assertNotEqual(self.request("POST", path, body)[0], 200)
        self.assertEqual(len(self.calls()), before)

    def test_all_json_tool_pairs_and_parallel_results(self):
        for source in PROTOCOLS:
            for target in PROTOCOLS:
                if source == target:
                    continue
                with self.subTest(source=source, target=target):
                    path, body = tool_request(source, f"{source}-via-{target}")
                    self.set_reply(tool_reply(target))
                    status, raw = self.request("POST", path, body)
                    self.assertEqual(status, 200, raw)
                    self.assertIn("new_call", raw.decode())
                    forwarded = json.dumps(self.calls()[-1][2])
                    for value in ("one", "two", "one result", "two result", "lookup"):
                        self.assertIn(value, forwarded)

    def test_stream_text_pairs_and_truncated_streams(self):
        for source in PROTOCOLS:
            for target in PROTOCOLS:
                if source == target or (source == "messages" and target in ("chat_completions", "responses")):
                    continue
                with self.subTest(source=source, target=target):
                    path, body = source_request(source, f"{source}-via-{target}", True)
                    self.set_reply(stream_reply(target), "text/event-stream")
                    status, raw = self.request("POST", path, body)
                    self.assertEqual(status, 200, raw)
                    self.assertIn(b"answer", raw)
                    terminal = {"chat_completions": b"[DONE]", "responses": b"response.completed", "messages": b"message_stop", "gemini": b'"STOP"'}[source]
                    self.assertIn(terminal, raw)
                    self.set_reply(stream_reply(target, truncated=True), "text/event-stream")
                    status, raw = self.request("POST", path, body, allow_stream_abort=True)
                    self.assert_stream_failure(status, raw, terminal)

    def test_bad_tool_arguments_never_complete(self):
        path, body = tool_request("chat_completions", "chat_completions-via-messages")
        body["messages"][0]["tool_calls"][0]["function"]["arguments"] = "[]"
        before = len(self.calls())
        self.assertNotEqual(self.request("POST", path, body)[0], 200)
        self.assertEqual(len(self.calls()), before)

    def test_stream_tool_fragments_and_invalid_arguments(self):
        for source in PROTOCOLS:
            for target in PROTOCOLS:
                if source == target or (source == "messages" and target in ("chat_completions", "responses")):
                    continue
                with self.subTest(source=source, target=target):
                    path, body = tool_request(source, f"{source}-via-{target}")
                    if source == "gemini":
                        path = path.replace(":generateContent", ":streamGenerateContent?alt=sse")
                    else:
                        body["stream"] = True
                    self.set_reply(stream_tool_reply(target), "text/event-stream")
                    status, raw = self.request("POST", path, body)
                    self.assertEqual(status, 200, raw)
                    self.assertIn(b"new_call", raw)
                    self.assertIn(b"lookup", raw)
                    self.set_reply(stream_tool_reply(target, bad_args=True), "text/event-stream")
                    status, raw = self.request("POST", path, body, allow_stream_abort=True)
                    self.assert_stream_failure(status, raw, b"[DONE]", b"response.completed", b"message_stop", b'"finishReason":"STOP"')
    def test_messages_stream_from_late_usage_upstreams_is_not_dispatched(self):
        for target in ("chat_completions", "responses"):
            path, body = source_request("messages", f"messages-via-{target}", True)
            before = len(self.calls())
            self.assertNotEqual(self.request("POST", path, body)[0], 200)
            self.assertEqual(len(self.calls()), before)

    def test_claude_reply_rejects_unknown_cached_input(self):
        for target in ("chat_completions", "responses", "gemini"):
            with self.subTest(target=target):
                path, body = source_request("messages", f"messages-via-{target}")
                reply = upstream_reply(target)
                if target == "chat_completions":
                    reply["usage"].pop("prompt_tokens_details")
                elif target == "responses":
                    reply["usage"].pop("input_tokens_details")
                else:
                    reply["usageMetadata"].pop("cachedContentTokenCount")
                self.set_reply(reply)
                self.assertNotEqual(self.request("POST", path, body)[0], 200)

    def test_claude_stream_rejects_unknown_initial_cache_before_headers(self):
        path, body = source_request("messages", "messages-via-gemini", True)
        first = {"candidates": [{"index": 0, "content": {"role": "model", "parts": [{"text": "answer"}]}}], "usageMetadata": {"promptTokenCount": 3, "candidatesTokenCount": 1}}
        self.set_reply(frame(first), "text/event-stream")
        status, raw = self.request("POST", path, body, allow_stream_abort=True)
        self.assertNotEqual(status, 200, raw)
        self.assert_stream_failure(status, raw, b"message_stop")

    def test_safety_and_unrepresentable_stop_are_not_success(self):
        path, body = source_request("chat_completions", "chat_completions-via-gemini")
        reply = upstream_reply("gemini")
        reply["candidates"][0]["finishReason"] = "SAFETY"
        reply["candidates"][0].pop("content")
        self.set_reply(reply)
        status, raw = self.request("POST", path, body)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["choices"][0]["finish_reason"], "content_filter")
        path, body = source_request("messages", "messages-via-gemini")
        self.assertNotEqual(self.request("POST", path, body)[0], 200)
        body["stop_sequences"] = ["END"]
        self.set_reply(upstream_reply("gemini"))
        self.assertNotEqual(self.request("POST", path, body)[0], 200)

    def test_gemini_missing_call_id_is_unique_and_explicit_bad_id_rejected(self):
        path, body = source_request("chat_completions", "chat_completions-via-gemini")
        reply = tool_reply("gemini")
        call = reply["candidates"][0]["content"]["parts"][0]["functionCall"]
        call.pop("id")
        self.set_reply(reply)
        first_status, first = self.request("POST", path, body)
        second_status, second = self.request("POST", path, body)
        self.assertEqual((first_status, second_status), (200, 200))
        first_id = json.loads(first)["choices"][0]["message"]["tool_calls"][0]["id"]
        second_id = json.loads(second)["choices"][0]["message"]["tool_calls"][0]["id"]
        self.assertNotEqual(first_id, second_id)
        call["id"] = ""
        self.set_reply(reply)
        self.assertNotEqual(self.request("POST", path, body)[0], 200)

    def test_gemini_stream_rejects_mismatched_and_invalid_response_ids(self):
        path, body = source_request("chat_completions", "chat_completions-via-gemini", True)
        first = {"responseId": "a", "candidates": [{"index": 0, "content": {"role": "model", "parts": [{"text": "answer"}]}}]}
        end = {"responseId": "b", "candidates": [{"index": 0, "finishReason": "STOP"}], "usageMetadata": {"promptTokenCount": 3, "candidatesTokenCount": 2, "totalTokenCount": 5}}
        self.set_reply(frame(first) + frame(end), "text/event-stream")
        status, raw = self.request("POST", path, body, allow_stream_abort=True)
        self.assert_stream_failure(status, raw, b"[DONE]")
        first["responseId"] = 7
        self.set_reply(frame(first), "text/event-stream")
        status, raw = self.request("POST", path, body, allow_stream_abort=True)
        self.assertNotEqual(status, 200, raw)
        self.assert_stream_failure(status, raw, b"[DONE]")
        first["responseId"] = "a"
        self.set_reply(frame(first), "text/event-stream")
        status, raw = self.request("POST", path, body, allow_stream_abort=True)
        self.assert_stream_failure(status, raw, b"[DONE]")

    def test_retry_switches_actual_target_and_auth(self):
        path, body = source_request("chat_completions", "retry-multi")
        with self.server.lock:
            self.server.script = [(429, {"error": "temporary"}, "application/json"), (200, upstream_reply("gemini"), "application/json")]
        status, raw = self.request("POST", path, body)
        self.assertEqual(status, 200, raw)
        calls = self.calls()
        self.assertEqual(len(calls), 2)
        first = {key.lower(): value for key, value in calls[0][1].items()}
        second = {key.lower(): value for key, value in calls[1][1].items()}
        self.assertEqual(first.get("x-api-key"), ACCOUNT)
        self.assertEqual(second.get("x-goog-api-key"), ACCOUNT)
        self.assertIn(":generateContent", calls[1][0])

    def test_retry_recalculates_prompt_key_and_omits_it_for_gemini(self):
        path, body = source_request("chat_completions", "retry-cache")
        body["prompt_cache_key"] = "customer-cache"
        with self.server.lock:
            self.server.script = [(429, {"error": "temporary"}, "application/json"), (200, upstream_reply("gemini"), "application/json")]
        status, raw = self.request("POST", path, body)
        self.assertEqual(status, 200, raw)
        calls = self.calls()
        self.assertEqual(len(calls), 2)
        self.assertRegex(calls[0][2]["prompt_cache_key"], r"^[0-9a-f]{64}$")
        self.assertNotEqual(calls[0][2]["prompt_cache_key"], "customer-cache")
        self.assertNotIn("prompt_cache_key", calls[1][2])

    def test_retry_recalculates_prompt_key_for_new_upstream(self):
        path, body = source_request("chat_completions", "retry-cache-same")
        body["prompt_cache_key"] = "customer-cache"
        with self.server.lock:
            self.server.script = [(429, {"error": "temporary"}, "application/json"), (200, upstream_reply("responses"), "application/json")]
        status, raw = self.request("POST", path, body)
        self.assertEqual(status, 200, raw)
        calls = self.calls()
        self.assertEqual(len(calls), 2)
        first, second = (call[2]["prompt_cache_key"] for call in calls)
        self.assertRegex(first, r"^[0-9a-f]{64}$")
        self.assertRegex(second, r"^[0-9a-f]{64}$")
        self.assertNotEqual(first, second)
        self.assertNotEqual(first, "customer-cache")
        self.assertNotEqual(second, "customer-cache")

    def test_conversion_bypasses_exact_cache_and_messages_omit_prompt_key(self):
        path, body = source_request("chat_completions", "chat_completions-via-messages")
        self.set_reply(upstream_reply("messages"))
        for _ in range(2):
            status, raw = self.request("POST", path, body)
            self.assertEqual(status, 200, raw)
        self.assertEqual(len(self.calls()), 2)
        body["prompt_cache_key"] = "customer-cache"
        status, raw = self.request("POST", path, body)
        self.assertEqual(status, 200, raw)
        self.assertEqual(len(self.calls()), 3)
        self.assertNotIn("prompt_cache_key", self.calls()[-1][2])

    def test_native_is_preferred_to_converted_candidate(self):
        path, body = source_request("chat_completions", "native-preferred")
        self.set_reply(upstream_reply("chat_completions"))
        for _ in range(3):
            status, raw = self.request("POST", path, body)
            self.assertEqual(status, 200, raw)
        self.assertTrue(all(path.endswith("/chat/completions") for path, _, _ in self.calls()))

    def test_same_physical_model_serves_native_and_multiple_conversions(self):
        self.set_reply(upstream_reply("messages"))
        for source in ("messages", "chat_completions", "responses"):
            with self.subTest(source=source):
                path, body = source_request(source, "multi-entry")
                status, raw = self.request("POST", path, body)
                self.assertEqual(status, 200, raw)
                self.assertIn(b"answer", raw)
                outgoing, headers, _ = self.calls()[-1]
                self.assertTrue(outgoing.endswith("/messages"))
                self.assertEqual({key.lower(): value for key, value in headers.items()}.get("x-api-key"), ACCOUNT)

    def test_first_content_samples_actual_target_not_wrapper(self):
        def count():
            status, raw = self.request("GET", "/admin/v1/metrics", None, {"Authorization": "Bearer public-viewer"})
            self.assertEqual(status, 200, raw)
            prefix = 'sluice_first_content_seconds_count{protocol="all"} '
            return int(next(line[len(prefix):] for line in raw.decode().splitlines() if line.startswith(prefix)))
        path, body = source_request("chat_completions", "chat_completions-via-messages", True)
        before = count()
        start = {"type": "message_start", "message": {"id": "msg_metadata", "type": "message", "role": "assistant", "content": [], "model": "real", "usage": {"input_tokens": 3, "output_tokens": 1}}}
        self.set_reply(frame(start), "text/event-stream")
        status, raw = self.request("POST", path, body, allow_stream_abort=True)
        self.assertNotEqual(status, 200, raw)
        self.assert_stream_failure(status, raw, b"[DONE]")
        self.assertEqual(count(), before)
        self.set_reply(stream_reply("messages"), "text/event-stream")
        self.assertEqual(self.request("POST", path, body)[0], 200)
        self.assertEqual(count(), before + 1)

    def test_hot_reload_revocation_blocks_new_converted_dispatch(self):
        alias = "chat_completions-via-messages"
        path, body = source_request("chat_completions", alias, True)
        with self.server.lock:
            self.server.hold = stream_reply("messages", truncated=True)
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        self.addCleanup(conn.close)
        conn.request("POST", path, json.dumps(body), {"Authorization": "Bearer " + CALLER, "Content-Type": "application/json"})
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        self.assertTrue(self.server.first_sent.wait(3))
        self.assertIn(b"data:", response.readline())
        config = self.path.read_text()
        config = config.replace("models = " + json.dumps(self.aliases), "models = " + json.dumps([item for item in self.aliases if item != alias]))
        self.path.write_text(config)
        os.kill(self.proc.pid, signal.SIGHUP)
        before = len(self.calls())
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            status, _ = self.request("POST", path, {**body, "stream": False})
            if status == 404:
                break
            time.sleep(0.05)
        self.assertEqual(status, 404)
        self.assertEqual(len(self.calls()), before)
        self.server.release.set()
        response.close()

    def test_official_sdks_parse_converted_json_and_streams(self):
        import anthropic
        from openai import OpenAI
        from google import genai
        from google.genai import types

        openai = OpenAI(api_key=CALLER, base_url=f"http://127.0.0.1:{self.port}/v1", max_retries=0)
        claude = anthropic.Anthropic(api_key=CALLER, base_url=f"http://127.0.0.1:{self.port}", max_retries=0)
        gemini = genai.Client(api_key=CALLER, http_options=types.HttpOptions(base_url=f"http://127.0.0.1:{self.port}", api_version="v1beta"))
        for source in PROTOCOLS:
            for target in PROTOCOLS:
                if source == target:
                    continue
                alias = f"{source}-via-{target}"
                with self.subTest(source=source, target=target, stream=False):
                    self.set_reply(upstream_reply(target))
                    if source == "chat_completions":
                        result = openai.chat.completions.create(model=alias, messages=[{"role": "user", "content": "hello"}], max_completion_tokens=64)
                        self.assertEqual(result.choices[0].message.content, "answer")
                    elif source == "responses":
                        result = openai.responses.create(model=alias, input="hello", max_output_tokens=64, store=False)
                        self.assertEqual(result.output_text, "answer")
                    elif source == "messages":
                        result = claude.messages.create(model=alias, max_tokens=64, messages=[{"role": "user", "content": "hello"}])
                        self.assertEqual(result.content[0].text, "answer")
                        self.assertIsInstance(result.usage.input_tokens, int)
                    else:
                        result = gemini.models.generate_content(model=alias, contents="hello", config=types.GenerateContentConfig(max_output_tokens=64))
                        self.assertEqual(result.text, "answer")
                if source == "messages" and target in ("chat_completions", "responses"):
                    continue
                with self.subTest(source=source, target=target, stream=True):
                    self.set_reply(stream_reply(target), "text/event-stream")
                    if source == "chat_completions":
                        events = openai.chat.completions.create(model=alias, messages=[{"role": "user", "content": "hello"}], max_completion_tokens=64, stream=True)
                        self.assertEqual("".join(event.choices[0].delta.content or "" for event in events if event.choices), "answer")
                    elif source == "responses":
                        events = list(openai.responses.create(model=alias, input="hello", max_output_tokens=64, store=False, stream=True))
                        self.assertTrue(any(event.type == "response.completed" for event in events))
                        self.assertEqual("".join(event.delta for event in events if event.type == "response.output_text.delta"), "answer")
                    elif source == "messages":
                        events = list(claude.messages.create(model=alias, max_tokens=64, messages=[{"role": "user", "content": "hello"}], stream=True))
                        self.assertTrue(any(event.type == "message_stop" for event in events))
                        self.assertEqual("".join(event.delta.text for event in events if event.type == "content_block_delta" and event.delta.type == "text_delta"), "answer")
                    else:
                        events = list(gemini.models.generate_content_stream(model=alias, contents="hello", config=types.GenerateContentConfig(max_output_tokens=64)))
                        self.assertEqual("".join(event.text or "" for event in events), "answer")

    def test_cancel_releases_admission_and_oversize_never_dispatches(self):
        path, body = source_request("chat_completions", "chat_completions-via-messages", True)
        head = stream_reply("messages", truncated=True)
        with self.server.lock:
            self.server.hold = head
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        conn.request("POST", path, json.dumps(body), {"Authorization": "Bearer " + CALLER, "Content-Type": "application/json"})
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        self.assertTrue(self.server.first_sent.wait(3))
        self.assertIn(b"data:", response.readline())
        response.close()
        conn.close()
        self.assertTrue(self.server.disconnected.wait(5))
        self.server.release.set()
        self.set_reply(upstream_reply("messages"))
        body["stream"] = False
        deadline = time.monotonic() + 5
        while True:
            status, raw = self.request("POST", path, body)
            if status == 200:
                break
            self.assertLess(time.monotonic(), deadline, raw)
            time.sleep(0.05)
        before = len(self.calls())
        body["messages"][0]["content"] = "x" * (9 * 1024 * 1024)
        self.assertNotEqual(self.request("POST", path, body)[0], 200)
        self.assertEqual(len(self.calls()), before)

    def test_official_sdks_parse_tool_calls_and_fragments(self):
        import anthropic
        from openai import OpenAI
        from google import genai
        from google.genai import types

        openai = OpenAI(api_key=CALLER, base_url=f"http://127.0.0.1:{self.port}/v1", max_retries=0)
        claude = anthropic.Anthropic(api_key=CALLER, base_url=f"http://127.0.0.1:{self.port}", max_retries=0)
        gemini = genai.Client(api_key=CALLER, http_options=types.HttpOptions(base_url=f"http://127.0.0.1:{self.port}", api_version="v1beta"))
        for source, target in (("chat_completions", "messages"), ("responses", "messages"), ("messages", "gemini"), ("gemini", "messages")):
            alias = f"{source}-via-{target}"
            with self.subTest(source=source, stream=False):
                self.set_reply(tool_reply(target))
                if source == "chat_completions":
                    result = openai.chat.completions.create(model=alias, messages=[{"role": "user", "content": "hello"}], max_completion_tokens=64)
                    self.assertEqual(result.choices[0].message.tool_calls[0].function.name, "lookup")
                elif source == "responses":
                    result = openai.responses.create(model=alias, input="hello", max_output_tokens=64, store=False)
                    self.assertEqual(result.output[0].name, "lookup")
                elif source == "messages":
                    result = claude.messages.create(model=alias, max_tokens=64, messages=[{"role": "user", "content": "hello"}])
                    self.assertEqual(result.content[0].name, "lookup")
                else:
                    result = gemini.models.generate_content(model=alias, contents="hello", config=types.GenerateContentConfig(max_output_tokens=64))
                    self.assertEqual(result.function_calls[0].name, "lookup")
            with self.subTest(source=source, stream=True):
                self.set_reply(stream_tool_reply(target), "text/event-stream")
                if source == "chat_completions":
                    events = list(openai.chat.completions.create(model=alias, messages=[{"role": "user", "content": "hello"}], max_completion_tokens=64, stream=True))
                    self.assertTrue(any(choice.delta.tool_calls for event in events for choice in event.choices))
                elif source == "responses":
                    events = list(openai.responses.create(model=alias, input="hello", max_output_tokens=64, store=False, stream=True))
                    self.assertTrue(any(event.type == "response.function_call_arguments.delta" for event in events))
                elif source == "messages":
                    events = list(claude.messages.create(model=alias, max_tokens=64, messages=[{"role": "user", "content": "hello"}], stream=True))
                    self.assertTrue(any(event.type == "content_block_delta" and event.delta.type == "input_json_delta" for event in events))
                else:
                    events = list(gemini.models.generate_content_stream(model=alias, contents="hello", config=types.GenerateContentConfig(max_output_tokens=64)))
                    self.assertTrue(any(event.function_calls for event in events))

    def test_accounting_raw_claude_cache_and_budget_once(self):
        path, body = source_request("chat_completions", "chat_completions-via-messages")
        reply = upstream_reply("messages")
        reply["usage"] = {"input_tokens": 4, "output_tokens": 2, "cache_read_input_tokens": 3, "cache_creation_input_tokens": 1}
        self.set_reply(reply)
        status, raw = self.request("POST", path, body)
        self.assertEqual(status, 200, raw)
        row = self.accounting_rows(1)[0]
        self.assertEqual(row[:4], (8, 2, 3, 1))
        self.assertIsNotNone(row[4])
        self.assertEqual(len(self.accounting_rows(1)), 1)
        status, raw = self.request("GET", "/v1/usage/budget", None)
        self.assertEqual(status, 200, raw)
        budget = json.loads(raw)
        self.assertEqual(budget["settled_micros"], 10)
        self.assertEqual(budget["held_micros"], 0)

    def test_accounting_invalid_cache_component_stays_unknown(self):
        path, body = source_request("chat_completions", "chat_completions-via-messages")
        reply = upstream_reply("messages")
        reply["usage"] = {"input_tokens": 4, "output_tokens": 2, "cache_creation_input_tokens": "bad"}
        self.set_reply(reply)
        self.assertNotEqual(self.request("POST", path, body)[0], 200)
        row = self.accounting_rows(1)[0]
        self.assertIsNone(row[0])
        self.assertEqual(row[1], 2)
        self.assertIsNone(row[3])
        status, raw = self.request("GET", "/v1/usage/budget", None)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["unsettled_count"], 1)

    def test_accounting_failed_stream_terminal_retains_raw_usage(self):
        path, body = source_request("chat_completions", "chat_completions-via-responses", True)
        created = {"type": "response.created", "response": {"id": "resp_fail", "created_at": 1, "status": "in_progress", "output": []}}
        failed = {"type": "response.failed", "response": {"id": "resp_fail", "status": "failed", "error": {"code": "failure", "message": "failed"}, "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}}}
        self.set_reply(frame(created) + frame(failed), "text/event-stream")
        status, raw = self.request("POST", path, body, allow_stream_abort=True)
        self.assert_stream_failure(status, raw, b"[DONE]")
        row = self.accounting_rows(1)[0]
        self.assertEqual(row[:2], (3, 2))
        self.assertNotEqual(row[5], "success")
        self.assertIsNone(row[4])
        self.assertEqual(row[6], 5)
        before = len(self.calls())
        self.assertEqual(self.request("POST", path, body)[0], 429)
        self.assertEqual(len(self.calls()), before)
        status, budget = self.request("GET", "/v1/usage/budget", None)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(budget)["unsettled_count"], 1)

    def test_accounting_json_conversion_failure_uses_actual_cost(self):
        path, body = source_request("messages", "messages-via-gemini")
        reply = upstream_reply("gemini")
        reply["candidates"][0]["finishReason"] = "SAFETY"
        reply["candidates"][0].pop("content")
        self.set_reply(reply)
        self.assertEqual(self.request("POST", path, body)[0], 502)
        row = self.accounting_rows(1)[0]
        self.assertEqual(row[:2], (3, 2))
        self.assertIsNone(row[4])
        self.assertEqual(row[6], 5)
        before = len(self.calls())
        self.assertEqual(self.request("POST", path, body)[0], 429)
        self.assertEqual(len(self.calls()), before)
        status, budget = self.request("GET", "/v1/usage/budget", None)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(budget)["unsettled_count"], 1)

    def test_accounting_truncated_stream_keeps_token_reservation(self):
        path, body = source_request("chat_completions", "chat_completions-via-responses", True)
        self.set_reply(stream_reply("responses", truncated=True), "text/event-stream")
        status, raw = self.request("POST", path, body, allow_stream_abort=True)
        self.assert_stream_failure(status, raw, b"[DONE]")
        row = self.accounting_rows(1)[0]
        self.assertIsNone(row[6])
        self.set_reply(upstream_reply("responses"))
        body["stream"] = False
        self.assertEqual(self.request("POST", path, body)[0], 200)

    def test_accounting_completed_stream_conversion_failure(self):
        path, body = source_request("messages", "messages-via-gemini", True)
        body["stop_sequences"] = ["END"]
        self.set_reply(stream_reply("gemini"), "text/event-stream")
        status, raw = self.request("POST", path, body, allow_stream_abort=True)
        self.assert_stream_failure(status, raw, b"message_stop")
        row = self.accounting_rows(1)[0]
        self.assertEqual(row[:2], (3, 2))
        self.assertIsNone(row[4])
        self.assertEqual(row[6], 5)
        before = len(self.calls())
        self.assertEqual(self.request("POST", path, body)[0], 429)
        self.assertEqual(len(self.calls()), before)

    def test_accounting_wrong_failed_id_keeps_reservation(self):
        path, body = source_request("chat_completions", "chat_completions-via-responses", True)
        start = {"type": "response.created", "response": {"id": "r1", "created_at": 1, "status": "in_progress", "output": []}}
        failure = {"type": "response.failed", "response": {"id": "other", "status": "failed", "error": {"code": "failed", "message": "failed"}, "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}}}
        self.set_reply(frame(start) + frame(failure), "text/event-stream")
        status, raw = self.request("POST", path, body, allow_stream_abort=True)
        self.assert_stream_failure(status, raw, b"[DONE]")
        row = self.accounting_rows(1)[0]
        self.assertIsNone(row[6])
        self.set_reply(upstream_reply("responses"))
        body["stream"] = False
        self.assertEqual(self.request("POST", path, body)[0], 200)

    def test_accounting_chat_terminal_safety(self):
        path, body = source_request("responses", "responses-via-chat_completions", True)
        self.set_reply(filtered_chat_stream(), "text/event-stream")
        status, raw = self.request("POST", path, body, allow_stream_abort=True)
        self.assert_stream_failure(status, raw, b"response.completed")
        row = self.accounting_rows(1)[0]
        self.assertEqual(row[:2], (3, 2))
        self.assertIsNone(row[4])
        self.assertEqual(row[6], 5)
        before = len(self.calls())
        self.assertEqual(self.request("POST", path, body)[0], 429)
        self.assertEqual(len(self.calls()), before)

    def test_accounting_chat_terminal_wrong_id_or_truncated(self):
        path, body = source_request("responses", "responses-via-chat_completions", True)
        for wire in (filtered_chat_stream(done=False), filtered_chat_stream(usage_id="other")):
            self.set_reply(wire, "text/event-stream")
            status, raw = self.request("POST", path, body, allow_stream_abort=True)
            self.assert_stream_failure(status, raw, b"response.completed")
        rows = self.accounting_rows(2)
        self.assertTrue(all(row[6] is None for row in rows))
        self.set_reply(upstream_reply("chat_completions"))
        body["stream"] = False
        self.assertEqual(self.request("POST", path, body)[0], 200)

    def test_accounting_claude_split_usage(self):
        path, body = source_request("responses", "responses-via-messages", True)
        fake = {"input_tokens": 999, "output_tokens": 0, "cache_read_input_tokens": "bad", "server_tool_use": {"x": 1}}
        events = [
            {"type": "message_start", "usage": fake, "message": {"id": "m", "type": "message", "role": "assistant", "model": "real", "content": [], "usage": {"input_tokens": 3, "output_tokens": 0, "cache_read_input_tokens": 1}}},
            {"type": "ping", "usage": fake},
            {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}, "usage": fake},
            {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "partial"}, "usage": fake},
            {"type": "content_block_stop", "index": 0, "usage": fake},
            {"type": "message_delta", "delta": {"stop_reason": "refusal", "stop_sequence": None}, "usage": {"input_tokens": 5, "output_tokens": 2, "cache_read_input_tokens": 2, "cache_creation_input_tokens": 1}},
            {"type": "message_stop", "usage": fake},
        ]
        self.set_reply(b"".join(frame(event) for event in events), "text/event-stream")
        status, raw = self.request("POST", path, body, allow_stream_abort=True)
        self.assert_stream_failure(status, raw, b"response.completed")
        row = self.accounting_rows(1)[0]
        self.assertEqual(row[:4], (8, 2, 2, 1))
        self.assertEqual(row[6], 10)
        self.assertIsNone(row[4])
        before = len(self.calls())
        self.assertEqual(self.request("POST", path, body)[0], 429)
        self.assertEqual(len(self.calls()), before)

    def test_accounting_claude_missing_final_usage(self):
        path, body = source_request("responses", "responses-via-messages", True)
        events = [
            {"type": "message_start", "message": {"id": "m", "type": "message", "role": "assistant", "content": [], "usage": {"input_tokens": 3, "output_tokens": 0}}},
            {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
            {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "partial"}},
            {"type": "content_block_stop", "index": 0},
            {"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": None}},
            {"type": "message_stop"},
        ]
        self.set_reply(b"".join(frame(event) for event in events), "text/event-stream")
        status, raw = self.request("POST", path, body, allow_stream_abort=True)
        self.assert_stream_failure(status, raw, b"response.completed")
        row = self.accounting_rows(1)[0]
        self.assertIsNone(row[6])
        self.assertIsNone(row[4])
        self.assertIsNone(row[1])
        self.set_reply(upstream_reply("messages"))
        body["stream"] = False
        self.assertEqual(self.request("POST", path, body)[0], 200)

    def test_claude_stream_valid_empty_output(self):
        path, body = source_request("chat_completions", "chat_completions-via-messages", True)
        events = [
            {"type": "message_start", "message": {"id": "empty", "type": "message", "role": "assistant", "content": [], "usage": {"input_tokens": 3, "output_tokens": 0}}},
            {"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": None}, "usage": {"output_tokens": 0}},
            {"type": "message_stop"},
        ]
        self.set_reply(b"".join(frame(event) for event in events), "text/event-stream")
        status, raw = self.request("POST", path, body)
        self.assertEqual(status, 200, raw)
        self.assertIn(b"[DONE]", raw)

    def test_accounting_writer_failure_blocks_later_dispatch(self):
        path, body = source_request("chat_completions", "chat_completions-via-messages")
        self.set_reply(upstream_reply("messages"))
        self.server.lock_db = str(self.db)
        status, raw = self.request("POST", path, body)
        self.assertEqual(status, 200, raw)
        self.assertTrue(self.server.lock_acquired.is_set())
        before = len(self.calls())
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            status, _ = self.request("POST", path, body)
            if status == 503:
                break
            time.sleep(0.1)
        self.assertEqual(status, 503)
        self.assertEqual(len(self.calls()), before)
        self.server.release.set()


if __name__ == "__main__":
    unittest.main()
