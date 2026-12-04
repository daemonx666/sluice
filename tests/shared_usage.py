"""Local Redis plus two gateways sharing one SQLite usage/wallet/identity database."""
import concurrent.futures
import http.client
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import ThreadingHTTPServer

from distributed_traffic import LocalRedis
from gateway_e2e import BINARY, ROOT, free_port
from usage_persistence import Upstream

CALLER_A = "shared-local-caller-a"
CALLER_B = "shared-local-caller-b"
ACCOUNT = "shared-local-upstream-key"
VIEWER = "shared-local-viewer"
OPERATOR = "shared-local-operator"


class SharedUsage(LocalRedis, unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.db = self.root / "shared-usage.sqlite"
        self.start_redis()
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
        self.procs = []
        self.logs = []
        self.addCleanup(self.stop_processes)
        self.ports = [self.start_gateway(self.db, "shared-cluster"), self.start_gateway(self.db, "shared-cluster")]

    def stop_server(self):
        self.server.shutdown()
        self.server.server_close()

    def stop_processes(self):
        for proc in self.procs:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=3)
        for log in self.logs:
            log.close()

    def start_gateway(self, db, namespace, *, shared=True, must_fail=False):
        port = free_port()
        path = self.root / f"config-{port}.toml"
        shared_config = "shared_local = true\n" if shared else ""
        path.write_text(f'''listen = "127.0.0.1:{port}"
[distributed_traffic]
url_env = "LOCAL_SHARED_REDIS"
namespace = "{namespace}"
node_id = "node-{port}"
[usage]
path = {json.dumps(str(db))}
{shared_config}[usage.pricing]
currency = "USD"
[usage.pricing.sales.chat]
version = "synthetic-price"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }}]
[usage.budget]
admin_key_env = "LOCAL_SHARED_BUDGET_ADMIN"
[usage.budget.callers.a]
daily_limit_micros = 100
reservation_micros = 20
[usage.wallet]
callers = ["a"]
[management]
identity = {"true" if shared else "false"}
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
tools = false
streaming = true
[callers.a]
key_env = "LOCAL_SHARED_CALLER_A"
models = ["chat"]
[callers.b]
key_env = "LOCAL_SHARED_CALLER_B"
models = ["chat"]
''')
        log = open(self.root / f"gateway-{port}.log", "w+")
        self.logs.append(log)
        env = dict(os.environ, SLUICE_CONFIG=str(path), LOCAL_SHARED_REDIS=f"redis://127.0.0.1:{self.redis_port}/0",
                   LOCAL_SHARED_ACCOUNT=ACCOUNT, LOCAL_SHARED_CALLER_A=CALLER_A, LOCAL_SHARED_CALLER_B=CALLER_B,
                   LOCAL_SHARED_VIEWER=VIEWER, LOCAL_SHARED_OPERATOR=OPERATOR, LOCAL_SHARED_BUDGET_ADMIN="shared-local-budget-admin")
        proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=log, stderr=log)
        self.procs.append(proc)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                if must_fail:
                    return None
                log.flush()
                log.seek(0)
                self.fail("gateway exited: " + log.read())
            try:
                if self.request(port, "GET", "/readyz", key=None)[0] == 200:
                    if must_fail:
                        self.fail("gateway accepted a different shared database")
                    return port
            except OSError:
                time.sleep(0.05)
        self.fail("gateway readiness timed out")

    def request(self, port, method, path, body=None, key=CALLER_A):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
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

    def chat(self, port, key=CALLER_A):
        return self.request(port, "POST", "/v1/chat/completions",
                            {"model": "chat", "messages": [{"role": "user", "content": "local"}]}, key)

    def calls(self):
        with self.server.lock:
            return list(self.server.calls)

    def wallet(self, port):
        status, _, raw = self.request(port, "GET", "/v1/wallet")
        self.assertEqual(status, 200, raw)
        return json.loads(raw)

    def wait_balance(self, port, balance):
        deadline = time.monotonic() + 3
        while True:
            row = self.wallet(port)
            if row["balance_micros"] == balance and row["held_micros"] == 0:
                return row
            if time.monotonic() >= deadline:
                self.fail("wallet settlement did not converge: " + json.dumps(row))
            time.sleep(0.02)

    def test_wallet_settlement_and_identity_revocation_are_shared(self):
        first, second = self.ports
        for port in self.ports:
            self.assertEqual(self.request(port, "GET", "/healthz", key=None)[0], 200)
            self.assertEqual(self.request(port, "GET", "/readyz", key=None)[0], 200)
            self.assertEqual(self.wallet(port)["balance_micros"], 0)
        status, _, raw = self.request(first, "POST", "/admin/v1/wallet/adjustments",
                                      {"caller": "a", "reference": "shared-credit", "delta_micros": 30}, OPERATOR)
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.wait_balance(second, 30)["available_micros"], 30)
        for port, expected in ((first, 25), (second, 20)):
            status, _, raw = self.chat(port)
            self.assertEqual(status, 200, raw)
            self.wait_balance(first, expected)
            self.wait_balance(second, expected)
        self.assertEqual(len(self.calls()), 2)
        for port in self.ports:
            row = self.wallet(port)
            self.assertEqual((row["currency"], row["balance_micros"], row["held_micros"], row["available_micros"]), ("USD", 20, 0, 20))
        before = len(self.calls())
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(self.chat, self.ports))
        self.assertEqual(sorted(status for status, _, _ in results), [200, 402])
        self.assertEqual(len(self.calls()), before + 1)
        for port in self.ports:
            self.wait_balance(port, 15)
        base = "/admin/v1/identity/teams/alpha"
        for path in (base, base + "/members/alice", base + "/members/alice/keys/a"):
            self.assertEqual(self.request(first, "PUT", path, key=OPERATOR)[0], 204)
        status, _, raw = self.request(second, "GET", "/v1/identity")
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["ownership"], {"team": "alpha", "member": "alice"})
        self.assertEqual(self.request(first, "POST", base + "/members/alice/keys/a/revoke", key=OPERATOR)[0], 204)
        before = len(self.calls())
        self.assertEqual(self.chat(second)[0], 401)
        self.assertEqual(len(self.calls()), before)
        self.assertEqual(self.chat(second, CALLER_B)[0], 200)

    def test_same_namespace_rejects_another_shared_sqlite_file(self):
        before = len(self.calls())
        self.assertIsNone(self.start_gateway(self.root / "different.sqlite", "shared-cluster", must_fail=True))
        self.assertEqual(len(self.calls()), before)
        for port in self.ports:
            self.assertEqual(self.request(port, "GET", "/readyz", key=None)[0], 200)

    def test_shared_authority_loss_leaves_liveness_and_denies_requests(self):
        self.stop_redis()
        for port in self.ports:
            self.assertEqual(self.request(port, "GET", "/healthz", key=None)[0], 200)
            self.assertEqual(self.request(port, "GET", "/readyz", key=None)[0], 503)
            self.assertEqual(self.request(port, "GET", "/v1/wallet")[0], 503)
        self.assertEqual(self.calls(), [])

    def test_shared_authority_loss_preserves_trace_on_rejection(self):
        self.stop_redis()
        trace_id = "12345678901234567890123456789012"
        conn = http.client.HTTPConnection("127.0.0.1", self.ports[0], timeout=10)
        conn.request("GET", "/v1/wallet", headers={"Authorization": "Bearer " + CALLER_A,
            "traceparent": f"00-{trace_id}-1234567890123456-01"})
        response = conn.getresponse()
        self.assertEqual(response.status, 503)
        self.assertEqual(response.getheader("x-trace-id"), trace_id)
        response.read()
        conn.close()
        self.logs[0].flush()
        self.logs[0].seek(0)
        rows = [json.loads(line)["fields"] for line in self.logs[0].read().splitlines()]
        completed = [row for row in rows if row.get("outcome") == "shared_usage_unavailable"]
        self.assertEqual(completed[-1]["trace_id"], trace_id)

    def test_distributed_mode_without_shared_flag_still_accepts_distinct_databases(self):
        first = self.start_gateway(self.root / "unshared-a.sqlite", "nonshared-cluster", shared=False)
        second = self.start_gateway(self.root / "unshared-b.sqlite", "nonshared-cluster", shared=False)
        self.assertEqual(self.request(first, "GET", "/readyz", key=None)[0], 200)
        self.assertEqual(self.request(second, "GET", "/readyz", key=None)[0], 200)


if __name__ == "__main__":
    unittest.main()
