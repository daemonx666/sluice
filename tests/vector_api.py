"""Local vector/rerank HTTP acceptance; build first. SDK tests skip without openai."""
import base64
import http.client
import json
import os
from pathlib import Path
import struct
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlencode

from gateway_e2e import BINARY, ROOT, free_port

CALLER = "vector-caller"
LIMITED = "vector-limited-caller"
BUDGET = "vector-budget-caller"
SECRET = "vector-upstream-secret"
VECTOR = [0.25, -0.5, 1.0]


class MockUpstream(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with self.server.lock:
            self.server.calls.append((self.path, self.headers.get("Authorization"), body))
            legacy = self.server.legacy_usage
        if self.path == "/v1/embeddings":
            vector = base64.b64encode(struct.pack("<3f", *VECTOR)).decode() if body.get("encoding_format") == "base64" else VECTOR
            result = {"object": "list", "data": [{"object": "embedding", "index": 0, "embedding": vector}],
                      "model": body["model"], "usage": {"prompt_tokens": 5, "total_tokens": 5}}
        elif self.path == "/v2/rerank":
            result = {"id": "rerank-local", "model": body["model"], "results": [
                {"index": 1, "relevance_score": 0.9}, {"index": 0, "relevance_score": 0.1}],
                "meta": {"api_version": {"version": "2"}, "billed_units":
                         {"search_units": 1} if legacy else {"input_tokens": 5}}}
        else:
            self.send_error(404)
            return
        data = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class VectorAPI(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), MockUpstream)
        self.server.daemon_threads = True
        self.server.calls = []
        self.server.lock = threading.Lock()
        self.server.legacy_usage = False
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        upstream = self.server.server_address[1]
        self.path = Path(self.temp.name) / "config.toml"
        db = json.dumps(str(Path(self.temp.name) / "usage.sqlite"))
        self.path.write_text(f'''listen = "127.0.0.1:{self.port}"
[models]
embed = [{{ upstream = "openai", model = "embed-real" }}]
rank = [{{ upstream = "cohere", model = "rank-real" }}]
embed-model-limit = [{{ upstream = "openai", model = "embed-real" }}]
embed-account-limit = [{{ upstream = "limited", model = "embed-real" }}]
embed-budget = [{{ upstream = "openai", model = "embed-real" }}]
rank-budget = [{{ upstream = "cohere", model = "rank-real" }}]
[upstreams.openai]
base_url = "http://127.0.0.1:{upstream}/v1"
[upstreams.openai.accounts]
a = "VECTOR_UPSTREAM_KEY"
[upstreams.openai.models.embed-real]
protocols = ["embeddings"]
inputs = ["text"]
tools = false
streaming = false
[upstreams.cohere]
base_url = "http://127.0.0.1:{upstream}/v2"
[upstreams.cohere.accounts]
a = "VECTOR_UPSTREAM_KEY"
[upstreams.cohere.models.rank-real]
protocols = ["rerank"]
inputs = ["text"]
tools = false
streaming = false
[upstreams.limited]
base_url = "http://127.0.0.1:{upstream}/v1"
[upstreams.limited.accounts]
a = "VECTOR_UPSTREAM_KEY"
[upstreams.limited.models.embed-real]
protocols = ["embeddings"]
inputs = ["text"]
tools = false
streaming = false
[callers.a]
key_env = "VECTOR_CALLER"
models = ["embed", "rank", "embed-model-limit", "embed-account-limit"]
[callers.limited]
key_env = "VECTOR_LIMITED"
models = ["embed", "rank"]
[callers.budget]
key_env = "VECTOR_BUDGET"
models = ["embed-budget", "rank-budget"]
[traffic.callers.limited]
requests_per_minute = 1
[traffic.models.embed-model-limit]
requests_per_minute = 1
[traffic.accounts.limited.a]
requests_per_minute = 1
[usage]
path = {db}
[usage.pricing]
currency = "USD"
[usage.pricing.sales.embed-budget]
version = "sale1"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 0 }}]
[usage.pricing.sales.rank-budget]
version = "sale1"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 0 }}]
[usage.budget]
admin_key_env = "VECTOR_ADMIN"
[usage.budget.callers.budget]
daily_limit_micros = 5
reservation_micros = 5
''')
        self.log = open(Path(self.temp.name) / "gateway.log", "w+")
        self.addCleanup(self.log.close)
        env = dict(os.environ, SLUICE_CONFIG=str(self.path), VECTOR_UPSTREAM_KEY=SECRET,
                   VECTOR_CALLER=CALLER, VECTOR_LIMITED=LIMITED, VECTOR_BUDGET=BUDGET, VECTOR_ADMIN="vector-admin")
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

    def calls(self):
        with self.server.lock:
            return list(self.server.calls)

    def row(self, request_id, key=CALLER):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            status, _, raw = self.request("GET", "/v1/usage?" + urlencode({"request_id": request_id}), key=key)
            self.assertEqual(status, 200, raw)
            rows = json.loads(raw)["data"]
            if rows:
                self.assertEqual(len(rows), 1)
                return rows[0]
            time.sleep(0.02)
        self.fail("usage row not persisted")

    def test_embedding_array_and_tokens_are_forwarded_with_alias_and_usage(self):
        body = {"model": "embed", "input": [[1, 2, 3]], "encoding_format": "float", "dimensions": 3}
        status, headers, raw = self.request("POST", "/v1/embeddings", body)
        self.assertEqual(status, 200, raw)
        result = json.loads(raw)
        self.assertEqual(result["model"], "embed")
        self.assertEqual(result["data"][0]["embedding"], VECTOR)
        self.assertEqual(result["usage"], {"prompt_tokens": 5, "total_tokens": 5})
        self.assertEqual(self.calls()[0], ("/v1/embeddings", "Bearer " + SECRET, {**body, "model": "embed-real"}))
        row = self.row(headers["x-request-id"])
        self.assertEqual((row["protocol"], row["prompt_tokens"], row["total_tokens"]), ("embeddings", 5, 5))

    def test_rerank_both_routes_preserve_results_billed_units_and_v2_base(self):
        body = {"model": "rank", "query": "hello", "documents": ["first", "second"], "top_n": 2}
        for path in ("/v1/rerank", "/v2/rerank"):
            with self.subTest(path=path):
                status, headers, raw = self.request("POST", path, body)
                self.assertEqual(status, 200, raw)
                result = json.loads(raw)
                self.assertEqual(result["model"], "rank")
                self.assertEqual(result["results"], [{"index": 1, "relevance_score": 0.9}, {"index": 0, "relevance_score": 0.1}])
                self.assertEqual(result["meta"]["billed_units"], {"input_tokens": 5})
                self.assertEqual(self.calls()[-1], ("/v2/rerank", "Bearer " + SECRET, {**body, "model": "rank-real"}))
                row = self.row(headers["x-request-id"])
                self.assertEqual((row["protocol"], row["prompt_tokens"]), ("rerank", 5))

    def test_bad_inputs_invisible_alias_and_protocol_mismatch_are_local(self):
        cases = [("/v1/embeddings", {"model": "embed", "input": []}, CALLER),
                 ("/v1/embeddings", {"model": "missing", "input": "hi"}, CALLER),
                 ("/v1/embeddings", {"model": "rank", "input": "hi"}, CALLER),
                 ("/v1/embeddings", {"model": "embed-budget", "input": "hi"}, CALLER),
                 ("/v1/rerank", {"model": "rank", "query": "hi", "documents": []}, CALLER),
                 ("/v2/rerank", {"model": "embed", "query": "hi", "documents": ["a"]}, CALLER),
                 ("/v1/rerank", {"model": "rank", "query": "hi", "documents": ["a"]}, None)]
        for path, body, key in cases:
            with self.subTest(path=path, body=body):
                before = len(self.calls())
                status, _, _ = self.request("POST", path, body, key)
                self.assertTrue(400 <= status < 500, status)
                self.assertEqual(len(self.calls()), before)

    def test_local_caller_model_and_account_limits(self):
        cases = [("embed", LIMITED, "caller"), ("embed-model-limit", CALLER, "model"),
                 ("embed-account-limit", CALLER, "account")]
        for model, key, scope in cases:
            with self.subTest(scope=scope):
                body = {"model": model, "input": "hi"}
                self.assertEqual(self.request("POST", "/v1/embeddings", body, key)[0], 200)
                before = len(self.calls())
                status, _, raw = self.request("POST", "/v1/embeddings", body, key)
                self.assertEqual(status, 429, raw)
                self.assertEqual(json.loads(raw)["error"]["scope"], scope)
                self.assertEqual(len(self.calls()), before)

    def test_embedding_tokens_settle_budget(self):
        body = {"model": "embed-budget", "input": "hi"}
        status, headers, raw = self.request("POST", "/v1/embeddings", body, BUDGET)
        self.assertEqual(status, 200, raw)
        row = self.row(headers["x-request-id"], BUDGET)
        self.assertEqual(row["charge"]["amount_micros"], 5)
        before = len(self.calls())
        status, _, raw = self.request("POST", "/v1/embeddings", body, BUDGET)
        self.assertEqual(status, 402, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "budget_exhausted")
        self.assertEqual(len(self.calls()), before)

    def test_rerank_billed_tokens_settle_budget(self):
        body = {"model": "rank-budget", "query": "hi", "documents": ["a"]}
        status, headers, raw = self.request("POST", "/v2/rerank", body, BUDGET)
        self.assertEqual(status, 200, raw)
        row = self.row(headers["x-request-id"], BUDGET)
        self.assertEqual((row["prompt_tokens"], row["charge"]["amount_micros"]), (5, 5))
        before = len(self.calls())
        self.assertEqual(self.request("POST", "/v2/rerank", body, BUDGET)[0], 402)
        self.assertEqual(len(self.calls()), before)

    def test_legacy_search_units_are_preserved_but_cost_is_unknown(self):
        self.server.legacy_usage = True
        body = {"model": "rank-budget", "query": "hi", "documents": ["a"]}
        status, headers, raw = self.request("POST", "/v2/rerank", body, BUDGET)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["meta"]["billed_units"], {"search_units": 1})
        row = self.row(headers["x-request-id"], BUDGET)
        self.assertIsNone(row["prompt_tokens"])
        self.assertIsNone(row["charge"]["amount_micros"])
        before = len(self.calls())
        self.assertEqual(self.request("POST", "/v2/rerank", body, BUDGET)[0], 402)
        self.assertEqual(len(self.calls()), before)

    def test_optional_openai_sdk_embeddings_base64(self):
        try:
            from openai import OpenAI
        except ImportError:
            self.skipTest("install openai to exercise the official SDK")
        client = OpenAI(api_key=CALLER, base_url=f"http://127.0.0.1:{self.port}/v1", max_retries=0)
        self.addCleanup(client.close)
        result = client.embeddings.create(model="embed", input="hello")
        self.assertEqual(result.model, "embed")
        self.assertEqual(result.data[0].embedding, VECTOR)
        self.assertEqual(self.calls()[0][2]["encoding_format"], "base64")
        self.assertEqual(self.calls()[0][2]["model"], "embed-real")


if __name__ == "__main__":
    unittest.main()
