"""Relay acceptance on two gateways sharing PostgreSQL (opt-in, needs TEST_PG_DSN,
psql and redis-server, like postgres_usage.py):

- settings and the user directory written on one node reach the other within
  seconds, and a disabled user's key stops on the other node at once;
- the ledger writer survives a PostgreSQL outage: billable requests are refused
  without reaching the upstream while the store is down, service resumes
  without a restart, and the record that was being written lands exactly once.

Build first. Every credential, key, identity and database here is a synthetic test value.
"""
import json
import os
import socket
import subprocess
import threading
import time
import unittest
from urllib.parse import parse_qsl, urlsplit

import postgres_usage
from local_authentication import FIRST_KEY, PASSWORD, LocalFixture, TotpClock
from shared_usage import OPERATOR, VIEWER
from usage_persistence import Upstream

RELAY_KEYRING = json.dumps({"relay-1": FIRST_KEY})
LOCAL_KEYRING = json.dumps({"local-1": FIRST_KEY})
TURNSTILE_SECRET = "turnstile-local-secret-9876"


class PgProxy:
    """TCP relay to PostgreSQL that the test can cut and restore."""

    def __init__(self, host, port):
        self.target = (host, port)
        self.listener = socket.socket()
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(64)
        self.listener.settimeout(0.2)
        self.port = self.listener.getsockname()[1]
        self.lock = threading.Lock()
        self.sockets = []
        self.open = True
        self.running = True
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while self.running:
            try:
                client, _ = self.listener.accept()
            except (socket.timeout, OSError):
                continue
            with self.lock:
                if not self.open:
                    client.close()
                    continue
                try:
                    server = socket.create_connection(self.target, timeout=5)
                except OSError:
                    client.close()
                    continue
                server.settimeout(None)
                self.sockets += [client, server]
            for a, b in ((client, server), (server, client)):
                threading.Thread(target=self.pump, args=(a, b), daemon=True).start()

    @staticmethod
    def pump(source, sink):
        try:
            while data := source.recv(65536):
                sink.sendall(data)
        except OSError:
            pass
        for sock in (source, sink):
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def cut(self):
        with self.lock:
            self.open = False
            sockets, self.sockets = self.sockets, []
        for sock in sockets:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            sock.close()

    def restore(self):
        with self.lock:
            self.open = True

    def close(self):
        self.running = False
        self.cut()
        self.listener.close()


def hold_upstream(test):
    """Make the mock upstream answer only after the test releases it, so the
    store can fail mid-request. Patched on the class: the gateway keeps its
    upstream connection alive, so an existing handler serves the request."""
    original = Upstream.do_POST
    held, release = threading.Event(), threading.Event()

    def do_post(handler):
        held.set()
        release.wait(20)
        original(handler)

    Upstream.do_POST = do_post
    test.addCleanup(setattr, Upstream, "do_POST", original)
    return held, release, lambda: setattr(Upstream, "do_POST", original)


class RelayPostgres(postgres_usage.PostgresUsage):
    def extra_config(self, port):
        return f'''
[local_auth]
origin = "http://localhost:{port}"
rp_id = "localhost"
development_loopback = true
keyring_env = "RELAY_PG_LOCAL_KEYRING"
active_key_id = "local-1"
[relay]
keyring_env = "RELAY_PG_KEYRING"
active_key_id = "relay-1"
settings_poll_seconds = 1
'''

    def extra_environment(self):
        return {"RELAY_PG_KEYRING": RELAY_KEYRING, "RELAY_PG_LOCAL_KEYRING": LOCAL_KEYRING}

    def setUp(self):
        super().setUp()
        self.clock = TotpClock()

    # Raw HTTP with optional key, cookie and browser origin.
    def http(self, port, method, path, body=None, key=None, cookie=None, origin=False):
        import http.client
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=20)
        headers = {}
        if origin:
            headers["Origin"] = f"http://localhost:{port}"
        if cookie:
            headers["Cookie"] = cookie
        if key:
            headers["Authorization"] = "Bearer " + key
        payload = None if body is None else json.dumps(body).encode()
        if payload is not None:
            headers["Content-Type"] = "application/json"
        try:
            connection.request(method, path, payload, headers)
            result = connection.getresponse()
            return result.status, dict((k.lower(), v) for k, v in result.getheaders()), result.read(), result.getheaders()
        finally:
            connection.close()

    def admin(self, port, method, path, body=None, expect=200, key=OPERATOR):
        status, _, raw, _ = self.http(port, method, path, body, key=key)
        self.assertEqual(status, expect, raw)
        return json.loads(raw) if raw else None

    def psql(self, sql):
        result = subprocess.run(["psql", os.environ["TEST_PG_DSN"], "-X", "-At", "-v", "ON_ERROR_STOP=1", "-c",
                                 f"SET search_path TO {self.pg_schema}; {sql}"],
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout.strip().splitlines()[-1] if result.stdout.strip() else ""

    @property
    def pg_schema(self):
        # The fixture pins each test to its own schema with "-csearch_path=<schema>".
        return dict(parse_qsl(urlsplit(self.pg_dsn).query))["options"].split("=", 1)[1]

    def until(self, check, seconds, message):
        deadline = time.monotonic() + seconds
        while True:
            value = check()
            if value:
                return value
            if time.monotonic() >= deadline:
                self.fail(message)
            time.sleep(0.1)

    def logs_text(self):
        text = ""
        for log in self.logs:
            log.flush()
            log.seek(0)
            text += log.read()
        return text

    def sign_up(self, port, caller):
        invitation = self.admin(port, "POST", f"/admin/v1/identity/teams/public/members/{caller}/invitation",
                                expect=201)["invitation"]
        status, _, raw, headers = self.http(port, "POST", "/v1/auth/local/register",
                                            {"invitation": invitation, "password": PASSWORD}, origin=True)
        self.assertEqual(status, 200, raw)
        pending = LocalFixture.cookie(headers, "sluice_local_pending")
        status, _, raw, _ = self.http(port, "POST", "/v1/auth/local/totp/setup", cookie=pending, origin=True)
        self.assertEqual(status, 200, raw)
        secret = json.loads(raw)["secret"]
        status, _, raw, headers = self.http(port, "POST", "/v1/auth/local/totp/verify",
                                            {"code": self.clock.code(secret)}, cookie=pending, origin=True)
        self.assertEqual(status, 200, raw)
        session = LocalFixture.cookie(headers, "sluice_session")
        status, _, raw, _ = self.http(port, "POST", "/v1/auth/keys", {"caller": caller, "label": "pg"},
                                      cookie=session, origin=True)
        self.assertEqual(status, 201, raw)
        return json.loads(raw)["key"]

    def relay_chat(self, port, key):
        return self.http(port, "POST", "/v1/chat/completions",
                         {"model": "chat", "messages": [{"role": "user", "content": "local"}]}, key=key)

    def test_relay_settings_and_directory_converge_across_nodes(self):
        first, second = self.ports

        # Settings written on one node reach the other within ten seconds.
        current = self.admin(first, "GET", "/admin/v1/settings")
        self.admin(first, "PUT", "/admin/v1/settings", {
            "expected_revision": current["revision"], "values": {"registration.mode": "open"},
            "secrets": {"turnstile.secret_key": TURNSTILE_SECRET}})
        self.until(lambda: json.loads(self.http(second, "GET", "/v1/site")[2])["settings"]["registration.mode"] == "open",
                   10, "the second node did not pick up the settings change")
        view = self.admin(second, "GET", "/admin/v1/settings", key=VIEWER)["settings"]["turnstile.secret_key"]
        self.assertEqual((view["configured"], view["last4"]), (True, "9876"))
        stored = self.psql("SELECT encode(secret_ciphertext,'hex') FROM site_settings WHERE key='turnstile.secret_key'")
        self.assertTrue(stored)
        self.assertNotIn(TURNSTILE_SECRET.encode().hex(), stored)
        self.assertEqual(self.psql("SELECT count(*) FROM site_settings WHERE value_json LIKE '%turnstile-local%'"), "0")

        # Users and groups written on one node serve requests on the other.
        self.admin(first, "POST", "/admin/v1/groups", {"id": "basic", "name": "Basic", "models": ["chat"]}, expect=201)
        user = self.admin(first, "POST", "/admin/v1/users", {"username": "pgalice", "group_id": "basic"}, expect=201)
        caller = user["caller"]
        self.until(lambda: self.admin(second, "GET", "/admin/v1/status", key=VIEWER)["relay"]["directory_revision"]
                   >= user["revision"], 10, "the second node did not pick up the new user")
        key = self.sign_up(first, caller)
        self.admin(first, "POST", "/admin/v1/wallet/adjustments",
                   {"caller": caller, "reference": "pg-relay-topup", "delta_micros": 1_000_000})
        status, _, raw, _ = self.relay_chat(second, key)
        self.assertEqual(status, 200, raw)

        # Disabling on the first node stops the key on the second at once.
        calls = len(self.calls())
        current = self.admin(first, "GET", f"/admin/v1/users/{caller}", key=VIEWER)
        self.admin(first, "PATCH", f"/admin/v1/users/{caller}",
                   {"expected_revision": current["revision"], "status": "disabled"})
        self.assertEqual(self.relay_chat(second, key)[0], 401)
        self.assertEqual(len(self.calls()), calls)
        self.assertNotIn(TURNSTILE_SECRET, self.logs_text())

    def test_ledger_writer_recovers_after_postgres_outage(self):
        target = urlsplit(os.environ["TEST_PG_DSN"])
        proxy = PgProxy(target.hostname, target.port or 5432)
        self.addCleanup(proxy.close)
        direct = self.pg_dsn
        self.pg_dsn = direct.replace(f"@{target.hostname}:{target.port or 5432}/", f"@127.0.0.1:{proxy.port}/", 1)
        self.assertNotEqual(self.pg_dsn, direct, "the DSN must name host and port explicitly")
        port = self.start_gateway(self.db, "shared-cluster")
        self.pg_dsn = direct

        self.admin(port, "POST", "/admin/v1/wallet/adjustments",
                   {"caller": "a", "reference": "pg-outage-topup", "delta_micros": 1_000_000})
        self.assertEqual(self.chat(port)[0], 200)

        # Cut the database while a request is waiting on the upstream.
        held, release, unhold = hold_upstream(self)
        result = {}

        def held_request():
            status, headers, _ = self.chat(port)
            result["status"] = status
            result["request_id"] = headers.get("x-request-id")

        worker = threading.Thread(target=held_request)
        worker.start()
        self.assertTrue(held.wait(10))
        proxy.cut()
        unhold()
        release.set()
        worker.join(30)
        self.assertIn("request_id", result)
        held_id = result["request_id"]

        # While the store is down: not ready, and billable requests never reach the upstream.
        self.until(lambda: self.request(port, "GET", "/readyz", key=None)[0] == 503, 10,
                   "the gateway stayed ready during the outage")
        recovery = self.admin(port, "GET", "/admin/v1/status", key=VIEWER)["usage_store"]
        self.assertEqual(recovery["state"], "recovering")
        self.assertEqual(recovery["write_recovery"]["request_id"], held_id)
        calls = len(self.calls())
        for _ in range(3):
            self.assertNotEqual(self.chat(port)[0], 200)
        self.assertEqual(len(self.calls()), calls, "a request reached the upstream while the ledger was down")

        # Back without a restart within a minute; the held record lands exactly once.
        proxy.restore()
        restored = time.monotonic()
        self.until(lambda: self.chat(port)[0] == 200, 60, "the gateway did not recover within 60 seconds")
        self.assertLess(time.monotonic() - restored, 60)
        self.assertEqual(self.request(port, "GET", "/readyz", key=None)[0], 200)
        self.assertEqual(self.psql(f"SELECT count(*) FROM usage_requests WHERE request_id='{held_id}'"), "1")
        charged = int(self.psql("SELECT count(*) FROM usage_requests WHERE caller='a' AND charge_json IS NOT NULL"))
        self.wait_balance(port, 1_000_000 - 5 * charged)


# The inherited PostgreSQL cases run in postgres_usage.py; run only the relay ones here.
for _name in dir(postgres_usage.PostgresUsage):
    if _name.startswith("test_") and _name not in RelayPostgres.__dict__:
        setattr(RelayPostgres, _name, None)


if __name__ == "__main__":
    unittest.main()
