"""Local authentication migration drills against real SQLite, PostgreSQL and Redis.

Build first. SQLite drills need TEST_LOCAL_AUTH_LEGACY_BINARY (the release before local
authentication). PostgreSQL drills also need TEST_PG_DSN pointing at a disposable loopback
database, psql in PATH and redis-server. Each test uses its own schema and Redis instance;
nothing is dropped. All identities, keys and secrets are synthetic.
"""
import hashlib
import http.client
import json
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest
import uuid
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import local_authentication as local
import usage_persistence as usage
from gateway_e2e import BINARY, ROOT, free_port

LEGACY = os.environ.get("TEST_LOCAL_AUTH_LEGACY_BINARY")
REDIS = os.environ.get("SLUICE_TEST_REDIS_SERVER") or shutil.which("redis-server")
CALLER = "migration-private-caller"
ACCOUNT = "migration-private-account"
VIEWER = "migration-private-viewer"
OPERATOR = "migration-private-operator"
OIDC_SECRET = "migration-private-oidc-secret"
LEGACY_OIDC_SESSION = "a" * 64


class Drill(unittest.TestCase):
    """Process, config and HTTP helpers shared by the drills."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.upstream = ThreadingHTTPServer(("127.0.0.1", 0), usage.Upstream)
        self.upstream.daemon_threads = True
        self.upstream.lock = threading.Lock()
        self.upstream.calls = []
        self.upstream.fail_first = self.upstream.omit_usage = False
        self.upstream.usage = {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}
        self.upstream.first_sent, self.upstream.disconnected = threading.Event(), threading.Event()
        threading.Thread(target=self.upstream.serve_forever, daemon=True).start()
        self.addCleanup(self.upstream.server_close)
        self.addCleanup(self.upstream.shutdown)
        self.processes = []
        self.addCleanup(self.stop_all)
        self.clock = local.TotpClock()
        self.pg_dsn = None
        self.redis_url = None

    def stop_all(self):
        for process, _ in self.processes:
            self.stop(process)
        self.processes = []

    @staticmethod
    def stop(process):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)

    def config(self, port, *, db=None, namespace=None, local_auth=True, oidc=False, limits=(1000, 10000)):
        if db is None:
            usage_block = 'backend = "postgres"\npostgres_url_env = "TEST_PG_DSN"'
        else:
            usage_block = "path = " + json.dumps(str(db))
        text = f'''listen = "127.0.0.1:{port}"
[usage]
{usage_block}
[usage.pricing]
currency = "USD"
[usage.pricing.sales.chat]
version = "synthetic-price"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }}]
[management]
identity = true
[management.admins.viewer]
role = "viewer"
key_env = "MIG_VIEWER"
[management.admins.operator]
role = "operator"
key_env = "MIG_OPERATOR"
[models]
chat = [{{ upstream = "provider", model = "real-model" }}]
[upstreams.provider]
base_url = "http://127.0.0.1:{self.upstream.server_address[1]}/v1"
[upstreams.provider.accounts]
a = "MIG_ACCOUNT"
[upstreams.provider.models.real-model]
protocols = ["chat_completions"]
inputs = ["text"]
tools = false
streaming = true
[callers.a]
key_env = "MIG_CALLER"
models = ["chat"]
'''
        if namespace:
            text += f'[distributed_traffic]\nurl_env = "MIG_REDIS"\nnamespace = "{namespace}"\nnode_id = "node-{port}"\n'
        if oidc:
            text += f'''[egress]
allowed_hosts = ["127.0.0.1"]
allow_private = true
allow_http = true
[oidc]
issuer = "http://127.0.0.1:{free_port()}"
client_id = "migration-client"
client_secret_env = "MIG_OIDC_SECRET"
redirect_uri = "http://127.0.0.1:{port}/v1/auth/oidc/callback"
'''
        if local_auth:
            text += f'''[local_auth]
origin = "http://localhost:{port}"
rp_id = "localhost"
development_loopback = true
keyring_env = "LOCAL_AUTH_TEST_KEYRING"
active_key_id = "first"
account_attempts_per_minute = {limits[0]}
address_attempts_per_minute = {limits[1]}
'''
        return text

    def environment(self, path):
        env = dict(os.environ, SLUICE_CONFIG=str(path), MIG_ACCOUNT=ACCOUNT, MIG_CALLER=CALLER, MIG_VIEWER=VIEWER,
                   MIG_OPERATOR=OPERATOR, MIG_OIDC_SECRET=OIDC_SECRET,
                   LOCAL_AUTH_TEST_KEYRING=json.dumps({"first": local.FIRST_KEY}))
        if self.pg_dsn:
            env["TEST_PG_DSN"] = self.pg_dsn
        if self.redis_url:
            env["MIG_REDIS"] = self.redis_url
        return env

    def launch(self, binary, **options):
        port = free_port()
        path = self.root / f"config-{port}.toml"
        path.write_text(self.config(port, **options))
        log = open(self.root / f"node-{port}.log", "w+")
        self.addCleanup(log.close)
        process = subprocess.Popen([str(binary)], cwd=ROOT, env=self.environment(path), stdout=log, stderr=log)
        self.processes.append((process, port))
        return process, port, log, path

    def wait_ready(self, process, port, log, timeout=20):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if process.poll() is not None:
                return False
            try:
                if self.call(port, "GET", "/healthz", origin=False)[0] == 200:
                    return True
            except OSError:
                pass
            time.sleep(0.05)
        log.flush()
        log.seek(0)
        self.fail("node did not become ready: " + log.read()[-2000:])

    def start(self, binary, **options):
        process, port, log, path = self.launch(binary, **options)
        if not self.wait_ready(process, port, log):
            log.flush()
            log.seek(0)
            self.fail("node exited: " + log.read()[-2000:])
        return process, port

    def start_many(self, count, binary, **options):
        launched = [self.launch(binary, **options) for _ in range(count)]
        for process, port, log, _ in launched:
            if not self.wait_ready(process, port, log):
                log.flush()
                log.seek(0)
                self.fail("concurrent node exited: " + log.read()[-2000:])
        return [(process, port) for process, port, _, _ in launched]

    def call(self, port, method, path, body=None, cookie=None, origin=True, key=None):
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=20)
        headers = {}
        if origin:
            headers["Origin"] = f"http://localhost:{port}" if origin is True else origin
        if cookie:
            headers["Cookie"] = cookie
        if key:
            headers["Authorization"] = "Bearer " + key
        payload = None if body is None else json.dumps(body).encode()
        if payload is not None:
            headers["Content-Type"] = "application/json"
        try:
            connection.request(method, path, payload, headers)
            response = connection.getresponse()
            return response.status, response.getheaders(), response.read()
        finally:
            connection.close()

    cookie = staticmethod(local.LocalFixture.cookie)
    jar = staticmethod(local.LocalFixture.jar)

    def chat(self, port):
        return self.call(port, "POST", "/v1/chat/completions", {"model": "chat", "messages": [{"role": "user", "content": "hi"}]},
                         origin=False, key=CALLER)

    def seed_identity(self, port):
        for path in ("/admin/v1/identity/teams/alpha", "/admin/v1/identity/teams/alpha/members/alice",
                     "/admin/v1/identity/teams/alpha/members/alice/keys/a", "/admin/v1/identity/teams/alpha/members/bob"):
            status, _, raw = self.call(port, "PUT", path, origin=False, key=OPERATOR)
            self.assertEqual(status, 204, raw)
        status, _, raw = self.chat(port)
        self.assertEqual(status, 200, raw)
        status, _, raw = self.call(port, "POST", "/admin/v1/identity/teams/alpha/members/bob/invitation", origin=False, key=OPERATOR)
        self.assertEqual(status, 201, raw)
        return json.loads(raw)["invitation"]

    def ownership(self, port):
        status, _, raw = self.call(port, "GET", "/v1/identity", origin=False, key=CALLER)
        self.assertEqual(status, 200, raw)
        return json.loads(raw)["ownership"]

    def usage_count(self, port, at_least=0):
        deadline = time.monotonic() + 5
        while True:
            status, _, raw = self.call(port, "GET", "/admin/v1/usage?caller=a", origin=False, key=VIEWER)
            self.assertEqual(status, 200, raw)
            count = len(json.loads(raw)["data"])
            if count >= at_least or time.monotonic() > deadline:
                return count
            time.sleep(0.05)

    def register(self, port, invitation, password=local.PASSWORD):
        status, headers, raw = self.call(port, "POST", "/v1/auth/local/register", {"invitation": invitation, "password": password})
        self.assertEqual(status, 200, raw)
        return self.cookie(headers, "sluice_local_pending")

    def setup_totp(self, port, pending):
        status, _, raw = self.call(port, "POST", "/v1/auth/local/totp/setup", cookie=pending)
        self.assertEqual(status, 200, raw)
        return json.loads(raw)["secret"]

    def verify(self, port, pending, secret, expect=200):
        status, headers, raw = self.call(port, "POST", "/v1/auth/local/totp/verify", {"code": self.clock.code(secret)}, pending)
        if status != 200:
            self.clock.rollback(secret)
        self.assertEqual(status, expect, raw)
        return self.cookie(headers, "sluice_session")

    def login(self, port, member="bob", password=local.PASSWORD, expect=200):
        status, headers, raw = self.call(port, "POST", "/v1/auth/local/login", {"team": "alpha", "member": member, "password": password})
        self.assertEqual(status, expect, raw)
        return self.cookie(headers, "sluice_local_pending")

    def session_status(self, port, session):
        return self.call(port, "GET", "/v1/auth/session", cookie=session, origin=False)[0]

    def race(self, calls):
        barrier = threading.Barrier(len(calls))
        results = [None] * len(calls)

        def run(index, call):
            barrier.wait()
            results[index] = call()
        threads = [threading.Thread(target=run, args=item) for item in enumerate(calls)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(30)
        return results


@unittest.skipUnless(LEGACY, "set TEST_LOCAL_AUTH_LEGACY_BINARY to the release before local authentication")
class LocalAuthSqliteMigration(Drill):
    def test_upgrade_old_binary_refusal_backup_rollback_and_disabled_entry(self):
        db = self.root / "usage.sqlite"
        # The previous release issues invitations only with OIDC configured.
        legacy, port = self.start(LEGACY, db=db, local_auth=False, oidc=True)
        invitation = self.seed_identity(port)
        self.assertEqual(self.ownership(port), {"team": "alpha", "member": "alice"})
        before_usage = self.usage_count(port, 1)
        self.assertEqual(before_usage, 1)
        self.stop(legacy)
        with sqlite3.connect(db) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 19)
            self.assertIsNone(connection.execute("SELECT name FROM sqlite_master WHERE name='identity_local_credentials'").fetchone())
            # A session row written under the previous schema, as the OIDC callback stores it.
            connection.execute("INSERT INTO identity_login_sessions(digest,team_id,member_id,expires_at,assurance) VALUES(?,?,?,?,NULL)",
                               (local.digest(LEGACY_OIDC_SESSION), "alpha", "alice", int(time.time()) + 3600))
        backup = self.root / "pre-upgrade"
        legacy_config = self.root / f"config-{port}.toml"
        result = subprocess.run([LEGACY, "backup", str(backup)], cwd=ROOT, env=self.environment(legacy_config),
                                capture_output=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr.decode(errors="replace"))
        current, port = self.start(BINARY, db=db, oidc=True)
        with sqlite3.connect(db) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 21)
            checks = connection.execute("SELECT COUNT(*) FROM sqlite_master WHERE (name LIKE 'identity_local_%' OR name='identity_oidc_reauth') "
                                        "AND type='table' AND upper(sql) NOT LIKE '%CHECK%'").fetchone()[0]
            self.assertEqual(checks, 8)
        self.assertEqual(self.chat(port)[0], 200)
        self.assertEqual(self.ownership(port), {"team": "alpha", "member": "alice"})
        self.assertEqual(self.usage_count(port, before_usage + 1), before_usage + 1)
        legacy_session = "sluice_session=" + LEGACY_OIDC_SESSION
        self.assertEqual(self.session_status(port, legacy_session), 200)
        pending = self.register(port, invitation)
        secret = self.setup_totp(port, pending)
        session = self.verify(port, pending, secret)
        self.assertEqual(self.session_status(port, session), 200)
        self.stop(current)
        snapshot = sqlite3.connect(db)
        counts = snapshot.execute("SELECT (SELECT COUNT(*) FROM identity_local_credentials),(SELECT COUNT(*) FROM usage_requests)").fetchone()
        snapshot.close()
        process, port, log, _ = self.launch(LEGACY, db=db, local_auth=False, oidc=True)
        self.assertFalse(self.wait_ready(process, port, log), "the previous release opened an upgraded database")
        self.assertNotEqual(process.returncode, 0)
        with sqlite3.connect(db) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 21)
            self.assertEqual(connection.execute("SELECT (SELECT COUNT(*) FROM identity_local_credentials),(SELECT COUNT(*) FROM usage_requests)").fetchone(), counts)
        restored = self.root / "restored"
        result = subprocess.run([LEGACY, "restore", str(backup), str(restored)], cwd=ROOT, env=self.environment(legacy_config),
                                capture_output=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr.decode(errors="replace"))
        rollback, port = self.start(LEGACY, db=restored / "usage.sqlite", local_auth=False, oidc=True)
        self.assertEqual(self.chat(port)[0], 200)
        self.assertEqual(self.ownership(port), {"team": "alpha", "member": "alice"})
        self.stop(rollback)
        again, port = self.start(BINARY, db=restored / "usage.sqlite", oidc=True)
        pending = self.register(port, invitation)
        self.assertIsNotNone(self.verify(port, pending, self.setup_totp(port, pending)))
        self.stop(again)
        disabled, port = self.start(BINARY, db=db, oidc=True, local_auth=False)
        self.assertEqual(self.session_status(port, session), 401)
        self.assertEqual(self.session_status(port, legacy_session), 200)
        self.assertEqual(self.call(port, "POST", "/v1/auth/local/login", {"team": "alpha", "member": "bob", "password": local.PASSWORD})[0], 404)
        self.assertEqual(self.call(port, "GET", "/v1/auth/local/status", origin=False)[0], 404)
        self.assertEqual(self.chat(port)[0], 200)
        self.stop(disabled)
        enabled, port = self.start(BINARY, db=db, oidc=True)
        self.assertEqual(self.session_status(port, session), 200)
        self.assertIsNotNone(self.verify(port, self.login(port), secret))


class PostgresDrill(Drill):
    def setUp(self):
        super().setUp()
        dsn = os.environ.get("TEST_PG_DSN")
        psql = shutil.which("psql")
        if not dsn or not psql or not REDIS:
            self.skipTest("TEST_PG_DSN, psql and redis-server are required")
        parsed = urlsplit(dsn)
        if parsed.hostname not in ("127.0.0.1", "::1", "localhost"):
            self.skipTest("TEST_PG_DSN must be a loopback PostgreSQL URL")
        self.base_dsn = dsn
        self.pg_dsn = self.schema_dsn()
        self.redis_port = free_port()
        self.redis_url = f"redis://127.0.0.1:{self.redis_port}/0"
        self.start_redis()
        self.addCleanup(lambda: self.stop(self.redis))
        self.namespace = "local-auth-" + uuid.uuid4().hex[:8]

    def start_redis(self):
        self.redis = subprocess.Popen([REDIS, "--bind", "127.0.0.1", "--port", str(self.redis_port), "--save", "",
                                       "--appendonly", "no"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            try:
                socket.create_connection(("127.0.0.1", self.redis_port), timeout=1).close()
                return
            except OSError:
                time.sleep(0.05)
        self.fail("redis-server did not start")

    def schema_dsn(self):
        schema = "local_auth_" + uuid.uuid4().hex[:12]
        created = subprocess.run(["psql", self.base_dsn, "-X", "-v", "ON_ERROR_STOP=1", "-c", f'CREATE SCHEMA "{schema}"'],
                                 capture_output=True, text=True, timeout=15)
        self.assertEqual(created.returncode, 0, created.stderr)
        parsed = urlsplit(self.base_dsn)
        params = [(k, v) for k, v in parse_qsl(parsed.query) if k not in ("sslmode", "options")]
        params += [("sslmode", "disable"), ("options", "-csearch_path=" + schema)]
        return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urlencode(params), parsed.fragment))

    def sql(self, query, dsn=None):
        result = subprocess.run(["psql", dsn or self.pg_dsn, "-XAt", "-v", "ON_ERROR_STOP=1", "-c", query],
                                capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout.strip()

    def assert_local_schema(self):
        self.assertEqual(self.sql("SELECT string_agg(version::text, ',') FROM sluice_local_auth_schema"), "1")
        tables = self.sql("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=current_schema() "
                          "AND (table_name LIKE 'identity_local_%' OR table_name='identity_oidc_reauth')")
        self.assertEqual(tables, "8")
        checks = self.sql("SELECT COUNT(*) FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid "
                          "JOIN pg_namespace n ON n.oid=t.relnamespace WHERE n.nspname=current_schema() AND c.contype='c' "
                          "AND (t.relname LIKE 'identity_local_%' OR t.relname='identity_oidc_reauth')")
        self.assertEqual(checks, "0")
        unique = self.sql("SELECT COUNT(*) FROM pg_indexes WHERE schemaname=current_schema() AND indexname='identity_login_session_owner'")
        self.assertEqual(unique, "1")


class LocalAuthPostgresMigration(PostgresDrill):
    @unittest.skipUnless(LEGACY, "set TEST_LOCAL_AUTH_LEGACY_BINARY to the release before local authentication")
    def test_incremental_upgrade_concurrent_nodes_and_cross_node_factors(self):
        legacy, port = self.start(LEGACY, namespace=self.namespace, local_auth=False, oidc=True)
        invitation = self.seed_identity(port)
        self.stop(legacy)
        self.assertEqual(self.sql("SELECT to_regclass('sluice_local_auth_schema') IS NULL AND to_regclass('identity_local_credentials') IS NULL"), "t")
        (first, a), (second, b) = self.start_many(2, BINARY, namespace=self.namespace, limits=(20, 1000))
        self.assert_local_schema()
        for port in (a, b):
            self.assertEqual(self.chat(port)[0], 200)
            self.assertEqual(self.ownership(port), {"team": "alpha", "member": "alice"})
        pending = self.register(a, invitation)
        secret = self.setup_totp(b, pending)
        session = self.verify(a, pending, secret)
        self.assertEqual(self.session_status(b, session), 200)
        first_pending, second_pending = self.login(a), self.login(b)
        code = self.clock.code(secret)
        results = self.race([
            lambda: self.call(a, "POST", "/v1/auth/local/totp/verify", {"code": code}, first_pending)[0],
            lambda: self.call(b, "POST", "/v1/auth/local/totp/verify", {"code": code}, second_pending)[0],
        ])
        self.assertEqual(sorted(results), [200, 401])
        session = self.verify(b, self.login(b), secret)
        status, _, raw = self.call(a, "POST", "/v1/auth/local/recovery-codes/reset", cookie=session)
        self.assertEqual(status, 200, raw)
        codes = json.loads(raw)["codes"]
        self.assertEqual(self.session_status(b, session), 401)
        first_pending, second_pending = self.login(a), self.login(b)
        results = self.race([
            lambda: self.call(a, "POST", "/v1/auth/local/recovery-codes/verify", {"code": codes[0]}, first_pending),
            lambda: self.call(b, "POST", "/v1/auth/local/recovery-codes/verify", {"code": codes[0]}, second_pending),
        ])
        self.assertEqual(sorted(result[0] for result in results), [200, 401])
        session = next(self.cookie(result[1], "sluice_session") for result in results if result[0] == 200)
        wrong = {"team": "alpha", "member": "carol", "password": "wrong-password-example"}
        for index in range(20):
            self.assertEqual(self.call((a, b)[index % 2], "POST", "/v1/auth/local/login", wrong)[0], 401)
        for port in (a, b):
            status, _, raw = self.call(port, "POST", "/v1/auth/local/login", wrong)
            self.assertEqual((status, local.LocalFixture.code(raw)), (429, "identity_rate_limited"))
        self.assertEqual(self.session_status(b, session), 200)
        self.stop(first)
        self.stop(second)
        marker = self.sql("SELECT string_agg(version::text, ',') FROM sluice_local_auth_schema")
        process, port, log, _ = self.launch(LEGACY, namespace=self.namespace, local_auth=False, oidc=True)
        if self.wait_ready(process, port, log):
            # The previous release may share the upgraded schema; it must still refuse a live local session.
            self.legacy_shared_schema = True
            self.assertEqual(self.chat(port)[0], 200)
            self.assertEqual(self.session_status(port, session), 401)
            self.stop(process)
        else:
            self.legacy_shared_schema = False
            self.assertNotEqual(process.returncode, 0)
        self.assertEqual(self.sql("SELECT string_agg(version::text, ',') FROM sluice_local_auth_schema"), marker)
        print("previous release on upgraded PostgreSQL schema:", "starts" if self.legacy_shared_schema else "refuses")
        (third, c), (fourth, d) = self.start_many(2, BINARY, namespace=self.namespace, limits=(20, 1000))
        self.assertEqual(self.session_status(d, session), 200)
        status, _, raw = self.call(c, "POST", "/admin/v1/identity/teams/alpha/members/bob/revoke", origin=False, key=OPERATOR)
        self.assertEqual(status, 204, raw)
        self.assertEqual(self.session_status(d, session), 401)
        self.assertEqual(self.session_status(c, session), 401)

    def test_fresh_schema_concurrent_start_and_sqlite_snapshot_import(self):
        nodes = self.start_many(2, BINARY, namespace=self.namespace)
        self.assert_local_schema()
        self.assertEqual(self.sql("SELECT COUNT(*) FROM sluice_usage_backend"), "1")
        for process, _ in nodes:
            self.stop(process)
        db = self.root / "source.sqlite"
        source, port = self.start(BINARY, db=db)
        invitation = self.seed_identity(port)
        pending = self.register(port, invitation)
        secret = self.setup_totp(port, pending)
        session = self.verify(port, pending, secret)
        status, _, raw = self.call(port, "POST", "/v1/auth/local/recovery-codes/reset", cookie=session)
        self.assertEqual(status, 200, raw)
        codes = json.loads(raw)["codes"]
        status, headers, raw = self.call(port, "POST", "/v1/auth/local/recovery-codes/verify", {"code": codes[0]}, self.login(port))
        self.assertEqual(status, 200, raw)
        live = self.cookie(headers, "sluice_session")
        self.login(port)
        status, _, raw = self.call(port, "POST", "/admin/v1/identity/teams/alpha/members/bob/recovery", origin=False, key=OPERATOR)
        self.assertEqual(status, 201, raw)
        recovery_token = json.loads(raw)["recovery_token"]
        self.stop(source)
        with sqlite3.connect(db) as connection:
            source_counts = {table: connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] for table in (
                "identity_local_credentials", "identity_local_session_state", "identity_local_totp",
                "identity_local_challenges", "identity_local_recovery_codes", "identity_local_recovery_tokens")}
        self.assertEqual(source_counts["identity_local_session_state"], 1)
        self.assertGreaterEqual(source_counts["identity_local_challenges"], 1)
        snapshot = self.root / "snapshot.sqlite"
        with sqlite3.connect(db) as src, sqlite3.connect(snapshot) as dst:
            src.backup(dst)
        self.pg_dsn = self.schema_dsn()
        # A Redis namespace belongs to one usage authority, so the new schema gets its own.
        self.namespace = "local-auth-import-" + uuid.uuid4().hex[:8]
        path = self.root / "import.toml"
        path.write_text(self.config(free_port(), namespace=self.namespace))
        result = subprocess.run([str(BINARY), "migrate-usage-postgres", str(snapshot)], cwd=ROOT,
                                env=self.environment(path), capture_output=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr.decode(errors="replace"))
        self.assert_local_schema()
        for table, count in source_counts.items():
            self.assertEqual(self.sql(f"SELECT COUNT(*) FROM {table}"), str(count), table)
        imported = self.sql("SELECT encode(digest,'hex') FROM identity_local_recovery_codes ORDER BY 1").split()
        self.assertEqual(imported, sorted(hashlib.sha256(code.encode()).hexdigest() for code in codes[1:]))
        target, port = self.start(BINARY, namespace=self.namespace)
        self.assertEqual(self.session_status(port, live), 200)
        status, headers, raw = self.call(port, "POST", "/v1/auth/local/recovery-codes/verify", {"code": codes[0]}, self.login(port))
        self.assertEqual(status, 401, raw)
        status, headers, raw = self.call(port, "POST", "/v1/auth/local/recovery-codes/verify", {"code": codes[1]}, self.login(port))
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.session_status(port, self.cookie(headers, "sluice_session")), 200)
        self.assertIsNotNone(self.verify(port, self.login(port), secret))
        self.assertEqual(self.ownership(port), {"team": "alpha", "member": "alice"})
        # A paused Redis is a transient outage that keeps data; a wiped Redis instead makes
        # shared-usage nodes refuse service until restart, by the existing authority design.
        self.redis.send_signal(signal.SIGSTOP)
        status, _, raw = self.call(port, "POST", "/v1/auth/local/login", {"team": "alpha", "member": "bob", "password": local.PASSWORD})
        # Either the shared-usage guard or the login limiter fails closed; neither admits the attempt.
        self.assertEqual(status, 503, raw)
        self.redis.send_signal(signal.SIGCONT)
        deadline = time.monotonic() + 20
        while self.call(port, "POST", "/v1/auth/local/login", {"team": "alpha", "member": "bob", "password": local.PASSWORD})[0] != 200:
            self.assertLess(time.monotonic(), deadline, "login did not recover after Redis returned")
            time.sleep(0.2)
        status, _, raw = self.call(port, "POST", "/v1/auth/local/recovery",
                                   {"recovery_token": recovery_token, "password": local.NEW_PASSWORD})
        self.assertEqual(status, 204, raw)
        self.assertEqual(self.session_status(port, live), 401)
        self.assertEqual(self.sql("SELECT COUNT(*) FROM identity_local_totp"), "0")


if __name__ == "__main__":
    unittest.main()
