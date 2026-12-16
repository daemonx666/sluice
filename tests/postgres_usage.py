"""Opt-in local PostgreSQL/Redis acceptance; TEST_PG_DSN must name a disposable local DB.

Each test creates a unique schema and intentionally leaves it in place. Run only
against a dedicated test instance. No production endpoints or credentials are used.
"""
import hashlib
import hmac
import http.client
import json
import os
import signal
from pathlib import Path
import shutil
import sqlite3
import subprocess
import threading
import time
import unittest
import uuid
from http.server import ThreadingHTTPServer
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from gateway_e2e import BINARY, ROOT, free_port
import shared_usage as shared_fixture
from shared_usage import CALLER_A, CALLER_B, ACCOUNT, VIEWER, OPERATOR
import stripe_checkout as stripe_fixture
from stripe_checkout import StripeMock, STRIPE_KEY, WEBHOOK_SECRET


class PostgresUsage(unittest.TestCase):
    stop_server = shared_fixture.SharedUsage.stop_server
    stop_processes = shared_fixture.SharedUsage.stop_processes
    start_redis = shared_fixture.SharedUsage.start_redis
    stop_redis = shared_fixture.SharedUsage.stop_redis
    request = shared_fixture.SharedUsage.request
    chat = shared_fixture.SharedUsage.chat
    calls = shared_fixture.SharedUsage.calls
    wallet = shared_fixture.SharedUsage.wallet
    wait_balance = shared_fixture.SharedUsage.wait_balance

    def setUp(self):
        dsn = os.environ.get("TEST_PG_DSN")
        psql = shutil.which("psql")
        if not dsn or not psql:
            self.skipTest("TEST_PG_DSN and psql are required for local PostgreSQL acceptance")
        parsed = urlsplit(dsn)
        if parsed.scheme not in ("postgres", "postgresql") or parsed.hostname not in ("127.0.0.1", "localhost", "::1"):
            self.skipTest("TEST_PG_DSN must be a loopback PostgreSQL URL")
        params = parse_qsl(parsed.query, keep_blank_values=True)
        if any(k in ("options", "host", "hostaddr", "service") for k, _ in params):
            self.skipTest("TEST_PG_DSN must not override host or search_path")
        schema = "sluice_test_" + uuid.uuid4().hex
        # CREATE only: never drop schemas or modify any existing schema.
        created = subprocess.run([psql, dsn, "-X", "-v", "ON_ERROR_STOP=1", "-c", f'CREATE SCHEMA "{schema}"'],
                                 capture_output=True, text=True, timeout=10)
        self.assertEqual(created.returncode, 0, "could not create isolated test schema")
        params = [(key, value) for key, value in params if key != "sslmode"]
        params.append(("sslmode", "disable"))
        params.append(("options", "-csearch_path=" + schema))
        self.pg_dsn = urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urlencode(params), parsed.fragment))
        self.event_created = int(time.time())
        self.stripe = ThreadingHTTPServer(("127.0.0.1", 0), StripeMock)
        self.stripe.daemon_threads = True
        self.stripe.lock = threading.Lock()
        self.stripe.calls = []
        self.stripe.hold = False
        self.stripe.received = threading.Event()
        self.stripe.release = threading.Event()
        threading.Thread(target=self.stripe.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_stripe)
        self.legacy_binary = os.environ.get("TEST_LEGACY_SLUICE_BINARY")
        self.boot_old_postgres = self._testMethodName == "test_sqlite_snapshot_migration_and_replayed_payment"
        shared_fixture.SharedUsage.setUp(self)
        self.boot_old_postgres = False

    def stop_stripe(self):
        self.stripe.release.set()
        self.stripe.shutdown()
        self.stripe.server_close()

    def environment(self, path):
        return dict(os.environ, SLUICE_CONFIG=str(path), TEST_PG_DSN=self.pg_dsn,
                    LOCAL_SHARED_REDIS=f"redis://127.0.0.1:{self.redis_port}/0",
                    LOCAL_SHARED_ACCOUNT=ACCOUNT, LOCAL_SHARED_CALLER_A=CALLER_A,
                    LOCAL_SHARED_CALLER_B=CALLER_B, LOCAL_SHARED_VIEWER=VIEWER,
                    LOCAL_SHARED_OPERATOR=OPERATOR, LOCAL_SHARED_BUDGET_ADMIN="shared-local-budget-admin",
                    TEST_STRIPE_KEY=STRIPE_KEY, TEST_STRIPE_WEBHOOK=WEBHOOK_SECRET,
                    **self.extra_environment())

    def extra_config(self, port):
        """TOML appended to every gateway's config; subclasses add sections here."""
        return ""

    def extra_environment(self):
        return {}

    def start_gateway(self, db, namespace, *, sqlite=False, must_fail=False, binary=None):
        port = free_port()
        path = self.root / f"pg-config-{port}.toml"
        usage = f'path = {json.dumps(str(db))}\nshared_local = true' if sqlite else 'backend = "postgres"\npostgres_url_env = "TEST_PG_DSN"'
        path.write_text(f'''listen = "127.0.0.1:{port}"
[distributed_traffic]
url_env = "LOCAL_SHARED_REDIS"
namespace = "{namespace}"
node_id = "node-{port}"
[usage]
{usage}
[usage.pricing]
currency = "USD"
[usage.pricing.sales.chat]
version = "synthetic-price"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }}]
[usage.budget]
admin_key_env = "LOCAL_SHARED_BUDGET_ADMIN"
[usage.budget.callers.a]
daily_limit_micros = 5000000
reservation_micros = 20
[usage.wallet]
callers = ["a"]
[management]
identity = true
[management.admins.viewer]
role = "viewer"
key_env = "LOCAL_SHARED_VIEWER"
[management.admins.operator]
role = "operator"
key_env = "LOCAL_SHARED_OPERATOR"
[stripe]
api_key_env = "TEST_STRIPE_KEY"
webhook_secret_env = "TEST_STRIPE_WEBHOOK"
success_url = "https://example.invalid/success"
cancel_url = "https://example.invalid/cancel"
topups_micros = [1000000]
api_base_url = "http://127.0.0.1:{self.stripe.server_address[1]}/v1"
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
        path.write_text(path.read_text() + self.extra_config(port))
        if self._testMethodName == "test_team_traffic_aggregates_members_across_nodes":
            path.write_text(path.read_text() + '\n[[traffic.rules]]\nid="team"\nteam="alpha"\nlimits={requests_per_minute=1}\n')
        if self._testMethodName == "test_response_cache_settles_zero_cost_in_postgres":
            path.write_text(path.read_text() + '''
[response_cache]
callers = ["a"]
ttl_secs = 60
max_entries = 10
max_total_bytes = 20000
max_entry_bytes = 10000
''')
        log = open(self.root / f"pg-gateway-{port}.log", "w+")
        self.logs.append(log)
        if binary is None:
            binary = self.legacy_binary if self.boot_old_postgres and self.legacy_binary else BINARY
        proc = subprocess.Popen([str(binary)], cwd=ROOT, env=self.environment(path), stdout=log, stderr=log)
        self.procs.append(proc)
        if not sqlite:
            self.pg_config = path
        deadline = time.monotonic() + 15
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
                        self.fail("gateway accepted a different PostgreSQL schema in the same namespace")
                    return port
            except OSError:
                time.sleep(0.05)
        if must_fail:
            self.assertEqual(self.request(port, "GET", "/v1/wallet")[0], 503)
            return None
        self.fail("gateway readiness timed out")

    def raw(self, port, method, path, body, headers):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        try:
            conn.request(method, path, body, headers)
            response = conn.getresponse()
            return response.status, response.read()
        finally:
            conn.close()

    def create_order(self, port):
        body = json.dumps({"amount_micros": 1000000}).encode()
        status, raw = self.raw(port, "POST", "/v1/wallet/orders", body,
                               {"Authorization": "Bearer " + CALLER_A, "Content-Type": "application/json",
                                "Idempotency-Key": "local-migration-order"})
        self.assertEqual(status, 200, raw)
        return json.loads(raw)["id"]

    def webhook(self, port, order_id):
        event = stripe_fixture.StripeCheckout.event(order_id)
        event["created"] = self.event_created
        body = json.dumps(event, separators=(",", ":")).encode()
        timestamp = str(int(time.time()))
        signature = hmac.new(WEBHOOK_SECRET.encode(), timestamp.encode() + b"." + body, hashlib.sha256).hexdigest()
        return self.raw(port, "POST", "/webhooks/stripe", body,
                        {"Content-Type": "application/json", "Stripe-Signature": f"t={timestamp},v1={signature}"})

    def bind(self, port):
        base = "/admin/v1/identity/teams/alpha"
        for path in (base, base + "/members/alice", base + "/members/alice/keys/a"):
            self.assertEqual(self.request(port, "PUT", path, key=OPERATOR)[0], 204)
        return base

    def test_response_cache_settles_zero_cost_in_postgres(self):
        first, second = self.ports
        credit = {"caller": "a", "reference": "cache-credit", "delta_micros": 100}
        self.assertEqual(self.request(first, "POST", "/admin/v1/wallet/adjustments", credit, OPERATOR)[0], 200)
        self.assertEqual(self.chat(first)[0], 200)
        balance = self.wallet(second)["balance_micros"]
        status, headers, raw = self.chat(first)
        self.assertEqual(status, 200, raw)
        self.assertEqual(headers.get("x-sluice-response-cache"), "hit")
        self.assertEqual(len(self.calls()), 1)
        wallet = self.wallet(second)
        self.assertEqual(wallet["balance_micros"], balance)
        self.assertEqual(wallet["held_micros"], 0)
        status, _, raw = self.request(second, "GET", "/v1/usage?request_id=" + headers["x-request-id"])
        self.assertEqual(status, 200, raw)
        row = json.loads(raw)["data"][0]
        self.assertEqual(row["outcome"], "response_cache_hit")
        self.assertEqual(row["charge"]["amount_micros"], 0)
        self.assertEqual(row["upstream_cost_micros"], 0)
        self.assertEqual(row["attempts"], [])

    def test_team_traffic_aggregates_members_across_nodes(self):
        first, second = self.ports
        base = self.bind(first)
        for path in (base + "/members/bob", base + "/members/bob/keys/b"):
            self.assertEqual(self.request(first, "PUT", path, key=OPERATOR)[0], 204)
        credit = {"caller": "a", "reference": "traffic-credit", "delta_micros": 20}
        self.assertEqual(self.request(first, "POST", "/admin/v1/wallet/adjustments", credit, OPERATOR)[0], 200)
        self.assertEqual(self.chat(first)[0], 200)
        before = len(self.calls())
        status, _, raw = self.chat(second, CALLER_B)
        self.assertEqual(status, 429, raw)
        self.assertEqual(json.loads(raw)["error"]["scope"], "team")
        self.assertEqual(len(self.calls()), before)

    def test_shared_reservation_reconciliation_and_revocation(self):
        first, second = self.ports
        credit = {"caller": "a", "reference": "shared-credit", "delta_micros": 20}
        self.assertEqual(self.request(first, "POST", "/admin/v1/wallet/adjustments", credit, OPERATOR)[0], 200)
        self.assertEqual(self.request(second, "POST", "/admin/v1/wallet/adjustments", credit, OPERATOR)[0], 200)
        self.assertEqual(self.wallet(second)["balance_micros"], 20)
        conn = http.client.HTTPConnection("127.0.0.1", first, timeout=10)
        self.addCleanup(conn.close)
        body = json.dumps({"model": "chat", "messages": [{"role": "user", "content": "local"}], "stream": True})
        conn.request("POST", "/v1/chat/completions", body,
                     {"Authorization": "Bearer " + CALLER_A, "Content-Type": "application/json"})
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        request_id = response.getheader("x-request-id")
        self.assertTrue(response.readline().startswith(b"data:"))
        self.assertTrue(self.server.first_sent.wait(3))
        self.assertEqual(self.wallet(second)["held_micros"], 20)
        before = len(self.calls())
        status, _, raw = self.chat(second)
        self.assertEqual(status, 402, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "wallet_insufficient")
        self.assertEqual(len(self.calls()), before)
        response.close()
        conn.close()
        self.assertTrue(self.server.disconnected.wait(5))
        # Wait for the cancelled request to be persisted before reconciling.
        deadline = time.monotonic() + 5
        while True:
            status, _, raw = self.request(second, "GET", "/v1/usage?request_id=" + request_id)
            if status == 200 and json.loads(raw)["data"]:
                break
            if time.monotonic() > deadline:
                self.fail("cancelled usage did not persist")
            time.sleep(0.05)
        reconcile = {"request_id": request_id, "reference": "once", "currency": "USD", "amount_micros": 5}
        for port in (first, second):
            self.assertEqual(self.request(port, "POST", "/admin/usage/reconciliations", reconcile,
                                          "shared-local-budget-admin")[0], 200)
        for port in self.ports:
            self.wait_balance(port, 15)
        base = self.bind(first)
        self.assertEqual(self.request(first, "POST", base + "/members/alice/keys/a/revoke", key=OPERATOR)[0], 204)
        before = len(self.calls())
        self.assertEqual(self.chat(second)[0], 401)
        self.assertEqual(len(self.calls()), before)
        self.assertEqual(self.chat(second, CALLER_B)[0], 200)

    def test_killed_stream_node_preserves_hold_and_blocks_dispatch(self):
        first, second = self.ports
        credit = {"caller": "a", "reference": "kill-credit", "delta_micros": 20}
        self.assertEqual(self.request(first, "POST", "/admin/v1/wallet/adjustments", credit, OPERATOR)[0], 200)
        conn = http.client.HTTPConnection("127.0.0.1", first, timeout=10)
        self.addCleanup(conn.close)
        body = json.dumps({"model": "chat", "messages": [{"role": "user", "content": "local"}], "stream": True})
        conn.request("POST", "/v1/chat/completions", body,
                     {"Authorization": "Bearer " + CALLER_A, "Content-Type": "application/json"})
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        request_id = response.getheader("x-request-id")
        self.assertTrue(response.readline().startswith(b"data:"))
        self.assertTrue(self.server.first_sent.wait(3))
        self.assertEqual(self.wallet(second)["held_micros"], 20)
        self.procs[0].kill()
        self.procs[0].wait(timeout=5)
        response.close()
        conn.close()
        self.assertTrue(self.server.disconnected.wait(5))
        status, _, history = self.request(second, "GET", "/admin/v1/usage/pending?caller=a", key=VIEWER)
        self.assertEqual(status, 200, history)
        pending = json.loads(history)["data"]
        self.assertEqual([entry["request_id"] for entry in pending], [request_id])
        self.assertEqual(pending[0]["held_micros"], 20)
        before = len(self.calls())
        status, _, raw = self.chat(second)
        self.assertEqual(status, 402, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "wallet_insufficient")
        self.assertEqual(len(self.calls()), before)
        wallet = self.wallet(second)
        self.assertEqual((wallet["balance_micros"], wallet["held_micros"], wallet["available_micros"]), (20, 20, 0))
        self.assertEqual(self.request(second, "POST", "/admin/v1/wallet/adjustments", credit, OPERATOR)[0], 200)
        wallet = self.wallet(second)
        self.assertEqual((wallet["balance_micros"], wallet["held_micros"]), (20, 20))

    def test_revoked_account_after_dispatch_intent_releases_hold(self):
        first, second = self.ports
        credit = {"caller": "a", "reference": "intent-abort-credit", "delta_micros": 20}
        self.assertEqual(self.request(first, "POST", "/admin/v1/wallet/adjustments", credit, OPERATOR)[0], 200)
        psql = shutil.which("psql")
        locker = subprocess.Popen([psql, self.pg_dsn, "-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1"],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                  text=True, bufsize=1)
        def stop_locker():
            if locker.poll() is None:
                locker.terminate()
                locker.wait(timeout=5)
            for pipe in (locker.stdin, locker.stdout, locker.stderr):
                pipe.close()
        self.addCleanup(stop_locker)
        locker.stdin.write("BEGIN; LOCK TABLE sluice_dispatch IN SHARE MODE; SELECT 'lock_ready';\n")
        locker.stdin.flush()
        self.assertEqual(locker.stdout.readline().strip(), "lock_ready")
        result = []
        thread = threading.Thread(target=lambda: result.append(self.chat(first)), daemon=True)
        thread.start()
        deadline = time.monotonic() + 5
        query = "SELECT count(*) FROM pg_locks WHERE relation='sluice_dispatch'::regclass AND mode='RowExclusiveLock' AND NOT granted"
        while time.monotonic() < deadline:
            check = subprocess.run([psql, self.pg_dsn, "-XAt", "-c", query], capture_output=True, text=True, timeout=3)
            self.assertEqual(check.returncode, 0, check.stderr)
            if int(check.stdout.strip()) > 0:
                break
            time.sleep(0.03)
        else:
            self.fail("dispatch intent did not wait for PostgreSQL lock")

        path = self.root / f"pg-config-{first}.toml"
        original = path.read_text()
        changed = original.replace('a = "LOCAL_SHARED_ACCOUNT"', 'a = { enabled = false, key_env = "LOCAL_SHARED_ACCOUNT" }', 1)
        self.assertNotEqual(changed, original)
        path.write_text(changed)
        os.kill(self.procs[0].pid, signal.SIGHUP)
        deadline = time.monotonic() + 3
        log_path = self.root / f"pg-gateway-{first}.log"
        while time.monotonic() < deadline:
            if '"event":"accounts_reloaded"' in log_path.read_text():
                break
            time.sleep(0.02)
        else:
            self.fail("account reload did not complete while intent was blocked")
        locker.stdin.write("COMMIT; SELECT 'lock_released';\n")
        locker.stdin.flush()
        self.assertEqual(locker.stdout.readline().strip(), "lock_released")
        thread.join(timeout=8)
        self.assertFalse(thread.is_alive())
        self.assertEqual(result[0][0], 503, result)
        request_id = result[0][1]["x-request-id"]
        self.assertEqual(len(self.calls()), 0)

        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            status, _, raw = self.request(second, "GET", "/v1/usage?request_id=" + request_id)
            rows = json.loads(raw)["data"] if status == 200 else []
            if rows:
                break
            time.sleep(0.05)
        else:
            self.fail("aborted usage did not persist")
        self.assertFalse(rows[0]["attempts"][0]["dispatched"])
        self.assertNotIn("confirmed_not_dispatched", rows[0]["attempts"][0])
        self.assertEqual(self.wallet(second)["held_micros"], 0)
        status, _, raw = self.request(second, "GET", "/admin/v1/usage/pending?caller=a", key=VIEWER)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["data"], [])

    def test_other_schema_cannot_join_same_namespace(self):
        schema = "sluice_test_" + uuid.uuid4().hex
        result = subprocess.run([shutil.which("psql"), self.pg_dsn, "-X", "-v", "ON_ERROR_STOP=1",
                                 "-c", f'CREATE SCHEMA "{schema}"'], capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 0, "could not create isolated test schema")
        original = self.pg_dsn
        parsed = urlsplit(original)
        params = [(key, value) for key, value in parse_qsl(parsed.query, keep_blank_values=True) if key != "options"]
        params.append(("options", "-csearch_path=" + schema))
        self.pg_dsn = urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urlencode(params), parsed.fragment))
        before = len(self.calls())
        try:
            self.assertIsNone(self.start_gateway(self.db, "shared-cluster", must_fail=True))
        finally:
            self.pg_dsn = original
        self.assertEqual(len(self.calls()), before)
        for port in self.ports:
            self.assertEqual(self.request(port, "GET", "/readyz", key=None)[0], 200)

    def test_sqlite_snapshot_migration_and_replayed_payment(self):
        self.stop_processes()
        sqlite_db = self.root / "historic.sqlite"
        if self.legacy_binary:
            before = subprocess.check_output(
                ["psql", self.pg_dsn, "-XAtc", "SELECT to_regclass('user_announcement_reads') IS NULL"],
                text=True, timeout=10)
            self.assertEqual(before.strip(), "t")
        source = self.start_gateway(sqlite_db, "migration-source", sqlite=True,
                                    binary=self.legacy_binary)
        base = self.bind(source)
        order_id = self.create_order(source)
        self.assertEqual(self.webhook(source, order_id)[0], 204)
        status, headers, raw = self.chat(source)
        self.assertEqual(status, 200, raw)
        self.wait_balance(source, 999995)
        request_id = headers["x-request-id"]
        self.stop_processes()
        snapshot = self.root / "historic-snapshot.sqlite"
        with sqlite3.connect(sqlite_db) as src, sqlite3.connect(snapshot) as dst:
            if self.legacy_binary:
                self.assertEqual(src.execute("PRAGMA user_version").fetchone()[0], 18)
            src.backup(dst)
        snapshot_digest = hashlib.sha256(snapshot.read_bytes()).digest()
        result = subprocess.run([str(BINARY), "migrate-usage-postgres", str(snapshot)], cwd=ROOT,
                                env=self.environment(self.pg_config), capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr.decode(errors="replace"))
        replay = subprocess.run([str(BINARY), "migrate-usage-postgres", str(snapshot)], cwd=ROOT,
                                env=self.environment(self.pg_config), capture_output=True, timeout=30)
        self.assertEqual(replay.returncode, 0, replay.stderr.decode(errors="replace"))
        self.assertEqual(hashlib.sha256(snapshot.read_bytes()).digest(), snapshot_digest)
        if self.legacy_binary:
            after = subprocess.check_output(
                ["psql", self.pg_dsn, "-XAtc", "SELECT COUNT(*) FROM user_announcement_reads"],
                text=True, timeout=10)
            self.assertEqual(after.strip(), "0")
        first = self.start_gateway(self.db, "migration-target")
        second = self.start_gateway(self.db, "migration-target")
        for port in (first, second):
            self.wait_balance(port, 999995)
            status, _, raw = self.request(port, "GET", "/v1/identity")
            self.assertEqual(status, 200, raw)
            self.assertEqual(json.loads(raw)["ownership"], {"team": "alpha", "member": "alice"})
            status, _, raw = self.request(port, "GET", "/v1/usage?request_id=" + request_id)
            self.assertEqual(status, 200, raw)
            self.assertEqual(len(json.loads(raw)["data"]), 1)
            status, _, raw = self.request(port, "GET", "/v1/wallet/orders/" + order_id)
            self.assertEqual(status, 200, raw)
            self.assertEqual(json.loads(raw)["state"], "paid")
            self.assertEqual(self.webhook(port, order_id)[0], 204)
            self.wait_balance(port, 999995)
        self.assertEqual(self.request(first, "POST", base + "/members/alice/keys/a/revoke", key=OPERATOR)[0], 204)
        before = len(self.calls())
        self.assertEqual(self.chat(second)[0], 401)
        self.assertEqual(len(self.calls()), before)


if __name__ == "__main__":
    unittest.main()
