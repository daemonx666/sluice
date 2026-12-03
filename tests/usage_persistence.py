"""Local usage persistence acceptance. Build first: python3 tests/usage_persistence.py"""
import csv
import http.client
import io
import json
import os
from pathlib import Path
import select
import socket
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlencode

from gateway_e2e import BINARY, ROOT, free_port

CALLER_A = "usage-private-caller-a"
CALLER_B = "usage-private-caller-b"
ACCOUNT_A = "usage-private-account-a"
ACCOUNT_B = "usage-private-account-b"
PROMPT = "usage-private-request-payload"


class Upstream(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        auth = self.headers.get("Authorization")
        with self.server.lock:
            self.server.calls.append((self.path, auth, body))
            fail = self.server.fail_first and auth == "Bearer " + ACCOUNT_A
            omit_usage = self.server.omit_usage
            usage = self.server.usage
        if fail:
            data = b'{"error":"account limited"}'
            self.send_response(429)
            self.send_header("x-ratelimit-scope", "account")
            self.send_header("Retry-After", "60")
        elif body.get("stream"):
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Connection", "close")
            self.end_headers()
            try:
                self.wfile.write(b'data: {"id":"chat_stream","object":"chat.completion.chunk","model":"real-model","choices":[{"index":0,"delta":{"content":"hello"},"finish_reason":null}]}\n\n')
                self.wfile.flush()
                self.server.first_sent.set()
                readable, _, _ = select.select([self.connection], [], [], 5)
                if readable and not self.connection.recv(1, socket.MSG_PEEK):
                    self.server.disconnected.set()
            except (BrokenPipeError, ConnectionResetError):
                self.server.disconnected.set()
            self.close_connection = True
            return
        else:
            response = {"id": "chat_local", "object": "chat.completion", "model": body["model"],
                        "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}]}
            if not omit_usage:
                response["usage"] = usage
            data = json.dumps(response).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class UsagePersistence(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
        self.server.daemon_threads = True
        self.server.lock = threading.Lock()
        self.server.calls = []
        self.server.fail_first = False
        self.server.omit_usage = False
        self.server.usage = {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}
        self.server.first_sent = threading.Event()
        self.server.disconnected = threading.Event()
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        self.db = Path(self.temp.name) / "usage.sqlite"
        self.path = Path(self.temp.name) / "config.toml"
        self.path.write_text(f'''listen = "127.0.0.1:{self.port}"
[usage]
path = {json.dumps(str(self.db))}
[usage.pricing]
currency = "USD"
[usage.pricing.sales.chat]
version = "retail1"
tiers = [
  {{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 2000000, cached_input_micros_per_million = 0 }},
  {{ min_input_tokens = 3, input_micros_per_million = 3000000, output_micros_per_million = 5000000, cached_input_micros_per_million = 1000000 }},
]
[usage.pricing.costs.provider.real-model]
version = "cost1"
tiers = [
  {{ min_input_tokens = 0, input_micros_per_million = 500000, output_micros_per_million = 1000000, cached_input_micros_per_million = 0 }},
  {{ min_input_tokens = 3, input_micros_per_million = 2000000, output_micros_per_million = 3000000, cached_input_micros_per_million = 500000 }},
]
[models]
chat = [{{ upstream = "provider", model = "real-model" }}]
[upstreams.provider]
base_url = "http://127.0.0.1:{self.server.server_address[1]}/v1"
[upstreams.provider.accounts]
a = "USAGE_ACCOUNT_A"
b = "USAGE_ACCOUNT_B"
[upstreams.provider.models.real-model]
protocols = ["chat_completions"]
inputs = ["text"]
tools = true
streaming = true
[callers.a]
key_env = "USAGE_CALLER_A"
models = ["chat"]
[callers.b]
key_env = "USAGE_CALLER_B"
models = ["chat"]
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
        env = dict(os.environ, SLUICE_CONFIG=str(self.path), USAGE_CALLER_A=CALLER_A,
                   USAGE_CALLER_B=CALLER_B, USAGE_ACCOUNT_A=ACCOUNT_A, USAGE_ACCOUNT_B=ACCOUNT_B)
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
            return response.status, {k.lower(): v for k, v in response.getheaders()}, response.read()
        finally:
            conn.close()

    def chat(self, key=CALLER_A):
        return self.request("POST", "/v1/chat/completions", {"model": "chat", "messages": [{"role": "user", "content": PROMPT}]}, key)

    def usage(self, key=CALLER_A, **filters):
        path = "/v1/usage" + ("?" + urlencode(filters) if filters else "")
        status, _, raw = self.request("GET", path, key=key)
        self.assertEqual(status, 200, raw)
        result = json.loads(raw)
        self.assertEqual(result["object"], "list")
        return result["data"]

    def wait_row(self, request_id, key=CALLER_A):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            rows = self.usage(key, request_id=request_id)
            if rows:
                self.assertEqual(len(rows), 1)
                return rows[0]
            time.sleep(0.02)
        self.fail("usage not persisted: " + request_id)

    def test_billing_circuit_blocks_dispatch_until_configuration_is_restored(self):
        self.stop_process()
        original = self.path.read_text()
        self.path.write_text(original.replace("[usage]", "[usage]\npause_billable = true", 1))
        self.start_process()
        self.assertEqual(self.request("GET", "/v1/models", key=CALLER_A)[0], 200)
        status, _, raw = self.chat()
        self.assertEqual(status, 503, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "billing_circuit_open")
        with self.server.lock:
            self.assertEqual(self.server.calls, [])
        self.stop_process()
        self.path.write_text(original)
        self.start_process()
        self.assertEqual(self.chat()[0], 200)
        with self.server.lock:
            self.assertEqual(len(self.server.calls), 1)

    def test_failover_records_one_request_two_attempts_and_survives_restart(self):
        self.server.fail_first = True
        status, headers, raw = self.chat()
        self.assertEqual(status, 200, raw)
        request_id = headers["x-request-id"]
        row = self.wait_row(request_id)
        self.assertEqual((row["request_id"], row["caller"], row["alias"], row["protocol"], row["status"]),
                         (request_id, "a", "chat", "chat_completions", 200))
        self.assertEqual((row["upstream"], row["account"], row["model"]), ("provider", "b", "real-model"))
        self.assertTrue(row["outcome"])
        self.assertIsNotNone(row["started_at"])
        self.assertGreaterEqual(row["duration_ms"], 0)
        self.assertGreaterEqual(row["first_byte_ms"], 0)
        self.assertEqual((row["prompt_tokens"], row["completion_tokens"], row["total_tokens"]), (3, 2, 5))
        attempts = row["attempts"]
        self.assertEqual(len(attempts), 2)
        self.assertEqual([(a["index"], a["upstream"], a["account"], a["model"], a["status"], a["dispatched"]) for a in attempts],
                         [(1, "provider", "a", "real-model", 429, True), (2, "provider", "b", "real-model", 200, True)])
        self.assertTrue(all(a["reason"] for a in attempts))
        self.assertEqual(len(self.server.calls), 2)
        self.stop_process()
        self.start_process()
        self.assertEqual(self.usage(request_id=request_id), [row])
        self.assertEqual(len([x for x in self.usage() if x["request_id"] == request_id]), 1)

    def test_owner_isolation_filters_csv_and_redaction(self):
        status_a, headers_a, _ = self.chat()
        status_b, headers_b, _ = self.chat(CALLER_B)
        self.assertEqual((status_a, status_b), (200, 200))
        id_a, id_b = headers_a["x-request-id"], headers_b["x-request-id"]
        row_a = self.wait_row(id_a)
        self.wait_row(id_b, CALLER_B)
        self.assertEqual(self.usage(CALLER_B, request_id=id_a), [])
        self.assertEqual(self.usage(CALLER_A, request_id=id_b), [])
        self.assertEqual(self.usage(request_id=id_a, after=0, before=4102444800, limit=1), [row_a])
        self.assertEqual(self.usage(request_id=id_a, after=4102444800), [])
        self.assertEqual(self.usage(request_id=id_a, before=1), [])
        self.assertLessEqual(len(self.usage(limit=1)), 1)
        self.assertEqual(self.request("GET", "/v1/usage", key=None)[0], 401)
        query = urlencode({"request_id": id_a})
        status, headers, raw = self.request("GET", "/v1/usage/export?" + query)
        self.assertEqual(status, 200, raw)
        self.assertIn("text/csv", headers.get("content-type", ""))
        rows = list(csv.DictReader(io.StringIO(raw.decode())))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["request_id"], id_a)
        self.assertEqual(self.request("GET", "/v1/usage/export?" + query, key=CALLER_B)[0], 200)
        status, _, other_csv = self.request("GET", "/v1/usage/export?" + query, key=CALLER_B)
        self.assertNotIn(id_a, other_csv.decode())
        self.log.flush()
        self.log.seek(0)
        serialized = json.dumps(self.usage()) + raw.decode() + self.log.read()
        for secret in (CALLER_A, CALLER_B, ACCOUNT_A, ACCOUNT_B, PROMPT):
            self.assertNotIn(secret, serialized)
        self.assertEqual(status, 200)

    def test_cached_token_tiers_and_pricing_snapshot_survive_rate_change(self):
        self.server.usage = {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5,
                             "prompt_tokens_details": {"cached_tokens": 2}}
        status, headers, raw = self.chat()
        self.assertEqual(status, 200, raw)
        first_id = headers["x-request-id"]
        row = self.wait_row(first_id)
        self.assertEqual((row["cached_input_tokens"], row["currency"]), (2, "USD"))
        charge, cost = row["charge"], row["attempts"][0]["cost"]
        for quote, expected in ((charge, ("retail1", 15, 3, 3000000, 1000000, 5000000)),
                                (cost, ("cost1", 9, 3, 2000000, 500000, 3000000))):
            self.assertEqual(tuple(quote[key] for key in ("version", "amount_micros", "tier_min_input_tokens",
                             "input_micros_per_million", "cached_input_micros_per_million", "output_micros_per_million")), expected)
        self.assertEqual(row["upstream_cost_micros"], 9)
        self.stop_process()
        config = self.path.read_text().replace('version = "retail1"', 'version = "retail2"').replace(
            'input_micros_per_million = 3000000, output_micros_per_million = 5000000',
            'input_micros_per_million = 4000000, output_micros_per_million = 5000000')
        self.path.write_text(config)
        self.start_process()
        self.assertEqual(self.usage(request_id=first_id), [row])
        status, headers, raw = self.chat()
        self.assertEqual(status, 200, raw)
        updated = self.wait_row(headers["x-request-id"])
        self.assertEqual((updated["charge"]["version"], updated["charge"]["amount_micros"]), ("retail2", 16))
        self.assertEqual(updated["attempts"][0]["cost"], cost)

    def test_lower_tier_and_no_cache_discount_without_cache_metadata(self):
        self.server.usage = {"prompt_tokens": 2, "completion_tokens": 2, "total_tokens": 4,
                             "prompt_tokens_details": {"cached_tokens": 1}}
        status, headers, raw = self.chat()
        self.assertEqual(status, 200, raw)
        row = self.wait_row(headers["x-request-id"])
        self.assertEqual((row["charge"]["tier_min_input_tokens"], row["charge"]["amount_micros"]), (0, 5))
        self.stop_process()
        config = self.path.read_text()
        for rate in (0, 1000000, 500000):
            config = config.replace(f", cached_input_micros_per_million = {rate} }}", " }")
        self.path.write_text(config)
        self.server.usage = {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}
        self.start_process()
        status, headers, raw = self.chat()
        self.assertEqual(status, 200, raw)
        row = self.wait_row(headers["x-request-id"])
        self.assertIsNone(row["cached_input_tokens"])
        self.assertEqual(row["charge"]["amount_micros"], 19)
        self.assertEqual(row["upstream_cost_micros"], 12)

    def test_failover_cost_of_unreported_attempt_is_unknown(self):
        self.server.fail_first = True
        self.server.usage = {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5,
                             "prompt_tokens_details": {"cached_tokens": 2}}
        status, headers, raw = self.chat()
        self.assertEqual(status, 200, raw)
        row = self.wait_row(headers["x-request-id"])
        self.assertEqual(row["charge"]["amount_micros"], 15)
        self.assertEqual(len(row["attempts"]), 2)
        self.assertIsNone(row["attempts"][0]["cost"]["amount_micros"])
        self.assertTrue(row["attempts"][0]["cost"]["reason"])
        self.assertEqual(row["attempts"][1]["cost"]["amount_micros"], 9)
        self.assertIsNone(row["upstream_cost_micros"])

    def test_cache_count_missing_with_discount_makes_prices_unknown(self):
        status, headers, raw = self.chat()
        self.assertEqual(status, 200, raw)
        row = self.wait_row(headers["x-request-id"])
        self.assertIsNone(row["cached_input_tokens"])
        self.assertIsNone(row["charge"]["amount_micros"])
        self.assertTrue(row["charge"]["reason"])
        self.assertIsNone(row["attempts"][0]["cost"]["amount_micros"])
        self.assertIsNone(row["upstream_cost_micros"])

    def test_previous_database_migrates_without_repricing_existing_rows(self):
        self.stop_process()
        old_path = Path(self.temp.name) / "usage-v1.sqlite3"
        with sqlite3.connect(old_path) as db:
            db.executescript("""
                CREATE TABLE usage_requests (
                    request_id TEXT PRIMARY KEY NOT NULL, caller TEXT NOT NULL, alias TEXT NOT NULL,
                    protocol TEXT NOT NULL, outcome TEXT NOT NULL, upstream TEXT NOT NULL, account TEXT NOT NULL,
                    model TEXT NOT NULL, status INTEGER NOT NULL, started_at INTEGER NOT NULL,
                    duration_ms INTEGER NOT NULL, first_byte_ms INTEGER, prompt_tokens INTEGER,
                    completion_tokens INTEGER, total_tokens INTEGER
                );
                CREATE INDEX usage_caller_time ON usage_requests(caller, started_at DESC, request_id DESC);
                CREATE TABLE usage_attempts (
                    request_id TEXT NOT NULL REFERENCES usage_requests(request_id), attempt_index INTEGER NOT NULL,
                    upstream TEXT NOT NULL, account TEXT NOT NULL, model TEXT NOT NULL, reason TEXT NOT NULL,
                    status INTEGER, dispatched INTEGER NOT NULL, PRIMARY KEY(request_id, attempt_index)
                );
                INSERT INTO usage_requests VALUES (
                    '11111111-1111-4111-8111-111111111111','a','chat','chat_completions','success',
                    'provider','a','real-model',200,1,1,1,3,2,5);
                INSERT INTO usage_attempts VALUES (
                    '11111111-1111-4111-8111-111111111111',1,'provider','a','real-model','accepted',200,1);
                PRAGMA user_version = 1;
            """)
        config = self.path.read_text().replace(str(self.db), str(old_path))
        self.path.write_text(config)
        self.start_process()
        row = self.usage(request_id="11111111-1111-4111-8111-111111111111")[0]
        self.assertEqual(row["total_tokens"], 5)
        self.assertIsNone(row["charge"])
        self.assertIsNone(row["attempts"][0]["cost"])
        with sqlite3.connect(old_path) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone(), (19,))
            self.assertEqual(db.execute("SELECT COUNT(*) FROM user_announcement_reads").fetchone(), (0,))

    def test_missing_usage_remains_unknown(self):
        self.server.omit_usage = True
        status, headers, raw = self.chat()
        self.assertEqual(status, 200, raw)
        row = self.wait_row(headers["x-request-id"])
        self.assertEqual((row["prompt_tokens"], row["completion_tokens"], row["total_tokens"]), (None, None, None))
        self.assertIsNone(row["charge"]["amount_micros"])
        self.assertIsNone(row["upstream_cost_micros"])

    def test_canceled_stream_is_persisted_and_upstream_is_released(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        self.addCleanup(conn.close)
        body = json.dumps({"model": "chat", "messages": [{"role": "user", "content": PROMPT}], "stream": True})
        conn.request("POST", "/v1/chat/completions", body, {"Authorization": "Bearer " + CALLER_A, "Content-Type": "application/json"})
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        request_id = response.getheader("x-request-id")
        self.assertTrue(response.readline().startswith(b"data:"))
        self.assertTrue(self.server.first_sent.wait(1))
        response.close()
        conn.close()
        self.assertTrue(self.server.disconnected.wait(5))
        row = self.wait_row(request_id)
        self.assertEqual((row["status"], row["outcome"]), (499, "cancelled"))
        self.assertEqual((row["prompt_tokens"], row["completion_tokens"], row["total_tokens"]), (None, None, None))
        self.stop_process()
        self.start_process()
        self.assertEqual(self.usage(request_id=request_id), [row])


if __name__ == "__main__":
    unittest.main()
