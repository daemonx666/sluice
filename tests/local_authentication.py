"""Local password, TOTP, passkey, recovery and admin scope acceptance on one SQLite node.

Build first. Every credential, key, identity and database here is a synthetic test value.
"""
import base64
import hashlib
import hmac
import http.client
import json
import os
import sqlite3
import struct
import subprocess
import threading
import time
import unittest
from http.cookies import SimpleCookie
from http.server import ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

import admin_api as fixture
from gateway_e2e import BINARY, ROOT

try:
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import ec, rsa
except ImportError:
    hashes = ec = rsa = None

PASSWORD = "local-example-password-2468"
NEW_PASSWORD = "replacement-password-2468"
FIRST_KEY = base64.b64encode(bytes(range(32))).decode()
SECOND_KEY = base64.b64encode(bytes(range(32, 64))).decode()
RECOVERY_ADMIN = "management-private-recovery-scope"
TEAMS_ADMIN = "management-private-teams-scope"
UMBRELLA_ADMIN = "management-private-identity-scope"
READONLY_ADMIN = "management-private-empty-scope"
ADMIN_TOML = '''
[management]
identity = true
[management.admins.reader]
role = "viewer"
key_env = "MANAGEMENT_VIEWER_KEY"
[management.admins.writer]
role = "operator"
key_env = "MANAGEMENT_OPERATOR_KEY"
[management.admins.recovery]
role = "operator"
key_env = "LOCAL_TEST_RECOVERY_ADMIN"
write_scopes = ["identity_recovery"]
[management.admins.teams]
role = "operator"
key_env = "LOCAL_TEST_TEAMS_ADMIN"
write_scopes = ["identity_teams"]
[management.admins.umbrella]
role = "operator"
key_env = "LOCAL_TEST_IDENTITY_ADMIN"
write_scopes = ["identity"]
[management.admins.readonly]
role = "operator"
key_env = "LOCAL_TEST_READONLY_ADMIN"
write_scopes = []
'''


def b64url(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def unb64url(value):
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


def digest(value):
    return hashlib.sha256(value.encode()).digest()


def totp_at(secret, step):
    raw = base64.b32decode(secret + "=" * (-len(secret) % 8))
    mac = hmac.new(raw, struct.pack(">Q", step), hashlib.sha1).digest()
    offset = mac[-1] & 15
    return "%06d" % ((struct.unpack(">I", mac[offset:offset + 4])[0] & 0x7fffffff) % 1000000)


def totp(secret, now=None):
    return totp_at(secret, int(now or time.time()) // 30)


class TotpClock:
    """Hands out codes for strictly increasing steps inside the server's +/-1 window."""

    def __init__(self):
        self.steps = {}
        self.previous = {}

    def code(self, secret):
        last = self.steps.get(secret, -1)
        while True:
            current = int(time.time()) // 30
            step = max(last + 1, current)
            if step <= current + 1:
                break
            time.sleep(30 - time.time() % 30 + 0.3)
        self.previous[secret] = last
        self.steps[secret] = step
        return totp_at(secret, step)

    def rollback(self, secret):
        """Forget a code the server rejected before consuming its step."""
        self.steps[secret] = self.previous[secret]


def cbor(value):
    def head(major, length):
        if length < 24:
            return bytes([major << 5 | length])
        for size, code in ((1, 24), (2, 25), (4, 26), (8, 27)):
            if length < 1 << (8 * size):
                return bytes([major << 5 | code]) + length.to_bytes(size, "big")
        raise ValueError("value too large")
    if isinstance(value, bool):
        return bytes([0xf5 if value else 0xf4])
    if isinstance(value, int):
        return head(0, value) if value >= 0 else head(1, -1 - value)
    if isinstance(value, bytes):
        return head(2, len(value)) + value
    if isinstance(value, str):
        encoded = value.encode()
        return head(3, len(encoded)) + encoded
    if isinstance(value, list):
        return head(4, len(value)) + b"".join(cbor(item) for item in value)
    if isinstance(value, dict):
        return head(5, len(value)) + b"".join(cbor(k) + cbor(v) for k, v in value.items())
    raise TypeError(type(value))


class SoftAuthenticator:
    """A minimal ES256 authenticator that signs exactly what a test asks for."""

    def __init__(self, credential_id=None, backup_eligible=False):
        self.key = ec.generate_private_key(ec.SECP256R1())
        self.credential_id = credential_id or os.urandom(32)
        self.counter = 0
        self.backup_eligible = backup_eligible

    @staticmethod
    def client_data(kind, options, origin):
        return json.dumps({"type": kind, "challenge": options["publicKey"]["challenge"], "origin": origin,
                           "crossOrigin": False}, separators=(",", ":")).encode()

    def flags(self, uv, backup_eligible=None, backup_state=False, attested=False):
        eligible = self.backup_eligible if backup_eligible is None else backup_eligible
        return 0x01 | (0x04 if uv else 0) | (0x08 if eligible else 0) | (0x10 if backup_state else 0) | (0x40 if attested else 0)

    def register(self, options, origin, uv=True, rp_id="localhost"):
        numbers = self.key.public_key().public_numbers()
        cose = {1: 2, 3: -7, -1: 1, -2: numbers.x.to_bytes(32, "big"), -3: numbers.y.to_bytes(32, "big")}
        auth = (hashlib.sha256(rp_id.encode()).digest() + bytes([self.flags(uv, attested=True)]) +
                self.counter.to_bytes(4, "big") + bytes(16) + len(self.credential_id).to_bytes(2, "big") +
                self.credential_id + cbor(cose))
        attestation = cbor({"fmt": "none", "attStmt": {}, "authData": auth})
        return {"id": b64url(self.credential_id), "rawId": b64url(self.credential_id), "type": "public-key",
                "response": {"clientDataJSON": b64url(self.client_data("webauthn.create", options, origin)),
                             "attestationObject": b64url(attestation), "transports": ["internal"]},
                "clientExtensionResults": {}}

    def assertion(self, options, origin, uv=True, counter=None, backup_eligible=None, backup_state=False,
                  rp_id="localhost"):
        self.counter = self.counter + 1 if counter is None else counter
        auth = (hashlib.sha256(rp_id.encode()).digest() + bytes([self.flags(uv, backup_eligible, backup_state)]) +
                self.counter.to_bytes(4, "big"))
        client = self.client_data("webauthn.get", options, origin)
        signature = self.key.sign(auth + hashlib.sha256(client).digest(), ec.ECDSA(hashes.SHA256()))
        return {"id": b64url(self.credential_id), "rawId": b64url(self.credential_id), "type": "public-key",
                "response": {"clientDataJSON": b64url(client), "authenticatorData": b64url(auth),
                             "signature": b64url(signature)},
                "clientExtensionResults": {}}


class LocalFixture:
    """Shared configuration and HTTP helpers. Not a test case by itself."""

    keyring = {"first": FIRST_KEY}
    active_key = "first"
    local_enabled = True
    attempt_limits = (1000, 10000)

    def extra_config(self):
        return ""

    def local_section(self):
        if not self.local_enabled:
            return ""
        limits = "" if self.attempt_limits is None else (
            f"account_attempts_per_minute = {self.attempt_limits[0]}\n"
            f"address_attempts_per_minute = {self.attempt_limits[1]}\n")
        return f'''
[local_auth]
origin = "http://localhost:{self.port}"
rp_id = "localhost"
development_loopback = true
keyring_env = "LOCAL_AUTH_TEST_KEYRING"
active_key_id = "{self.active_key}"
{limits}'''

    def environment_values(self):
        return {"LOCAL_AUTH_TEST_KEYRING": json.dumps(self.keyring), "LOCAL_TEST_RECOVERY_ADMIN": RECOVERY_ADMIN,
                "LOCAL_TEST_TEAMS_ADMIN": TEAMS_ADMIN, "LOCAL_TEST_IDENTITY_ADMIN": UMBRELLA_ADMIN,
                "LOCAL_TEST_READONLY_ADMIN": READONLY_ADMIN}

    def start_process(self):
        if not hasattr(self, "base_config"):
            self.base_config = self.path.read_text().replace('b = "USAGE_ACCOUNT_B"\n', '') + ADMIN_TOML
            self.management_configured = True
            self.clock = TotpClock()
        self.path.write_text(self.base_config + self.local_section() + self.extra_config())
        values = self.environment_values()
        previous = {key: os.environ.get(key) for key in values}
        os.environ.update(values)
        try:
            fixture.AdminAPI.start_process(self)
        finally:
            for key, value in previous.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value

    def restart(self):
        self.stop_process()
        self.start_process()

    def origin(self):
        return f"http://localhost:{self.port}"

    def http(self, method, path, body=None, cookie=None, origin=True, key=None, port=None, extra=None):
        connection = http.client.HTTPConnection("127.0.0.1", port or self.port, timeout=20)
        headers = dict(extra or {})
        if origin:
            headers["Origin"] = self.origin() if origin is True else origin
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
            return result.status, result.getheaders(), result.read()
        finally:
            connection.close()

    @staticmethod
    def cookie(headers, name):
        for key, value in headers:
            if key.lower() == "set-cookie":
                parsed = SimpleCookie()
                parsed.load(value)
                if name in parsed and parsed[name].value:
                    return name + "=" + parsed[name].value
        return None

    @staticmethod
    def set_cookie(headers, name):
        return [value for key, value in headers if key.lower() == "set-cookie" and value.startswith(name + "=")]

    @staticmethod
    def jar(*cookies):
        return "; ".join(cookie for cookie in cookies if cookie)

    @staticmethod
    def code(raw):
        return json.loads(raw)["error"]["code"]

    def ensure_member(self, team, member):
        base = "/admin/v1/identity/teams/" + team
        self.assertIn(self.http("PUT", base, key=fixture.OPERATOR)[0], (204, 409))
        self.assertIn(self.http("PUT", base + "/members/" + member, key=fixture.OPERATOR)[0], (204, 409))

    def invite(self, team="alpha", member="alice"):
        self.ensure_member(team, member)
        status, _, raw = self.http("POST", f"/admin/v1/identity/teams/{team}/members/{member}/invitation",
                                   key=fixture.OPERATOR)
        self.assertEqual(status, 201, raw)
        return json.loads(raw)["invitation"]

    def register(self, team="alpha", member="alice", password=PASSWORD, port=None):
        invitation = self.invite(team, member)
        status, headers, raw = self.http("POST", "/v1/auth/local/register",
                                         {"invitation": invitation, "password": password}, port=port)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw), {"mfa_required": True})
        pending = self.cookie(headers, "sluice_local_pending")
        self.assertIsNotNone(pending)
        return pending

    def setup_totp(self, pending, cookie=None, port=None):
        status, _, raw = self.http("POST", "/v1/auth/local/totp/setup", cookie=self.jar(pending, cookie), port=port)
        self.assertEqual(status, 200, raw)
        result = json.loads(raw)
        self.assertTrue(result["otpauth_uri"].startswith("otpauth://totp/Sluice:"))
        self.assertEqual(parse_qs(urlsplit(result["otpauth_uri"]).query)["secret"], [result["secret"]])
        return result["secret"]

    def verify_totp(self, pending, secret, cookie=None, expect=200, port=None):
        code = self.clock.code(secret)
        status, headers, raw = self.http("POST", "/v1/auth/local/totp/verify", {"code": code},
                                         self.jar(pending, cookie), port=port)
        if status != 200:
            self.clock.rollback(secret)
        self.assertEqual(status, expect, raw)
        return self.cookie(headers, "sluice_session")

    def enroll(self, pending, port=None):
        secret = self.setup_totp(pending, port=port)
        return secret, self.verify_totp(pending, secret, port=port)

    def password_login(self, team="alpha", member="alice", password=PASSWORD, expect=200, port=None):
        status, headers, raw = self.http("POST", "/v1/auth/local/login",
                                         {"team": team, "member": member, "password": password}, port=port)
        self.assertEqual(status, expect, raw)
        return self.cookie(headers, "sluice_local_pending")

    def totp_login(self, secret, team="alpha", member="alice", password=PASSWORD, port=None):
        return self.verify_totp(self.password_login(team, member, password, port=port), secret, port=port)

    def member(self, team="alpha", member="alice", password=PASSWORD):
        return self.enroll(self.register(team, member, password))

    def session_status(self, session, port=None):
        return self.http("GET", "/v1/auth/session", cookie=session, origin=False, port=port)[0]

    def database(self):
        connection = sqlite3.connect(self.db, timeout=10)
        self.addCleanup(connection.close)
        return connection

    def age_session(self, session, seconds=301):
        value = session.split("=", 1)[1]
        with self.database() as db:
            changed = db.execute("UPDATE identity_local_session_state SET authenticated_at=authenticated_at-? "
                                 "WHERE digest=?", (seconds, digest(value))).rowcount
        self.assertEqual(changed, 1)

    def log_text(self):
        self.log.flush()
        self.log.seek(0)
        return self.log.read()

    def concurrently(self, calls):
        barrier = threading.Barrier(len(calls))
        results = [None] * len(calls)

        def run(index, call):
            barrier.wait()
            results[index] = call()
        threads = [threading.Thread(target=run, args=(index, call)) for index, call in enumerate(calls)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(30)
        return results

    def reset_codes(self, session):
        status, headers, raw = self.http("POST", "/v1/auth/local/recovery-codes/reset", cookie=session)
        self.assertEqual(status, 200, raw)
        codes = json.loads(raw)["codes"]
        self.assertEqual(len(codes), 10)
        self.assertEqual(len(set(codes)), 10)
        self.assertTrue(any("Max-Age=0" in value for value in self.set_cookie(headers, "sluice_session")))
        return codes

    def recovery_code_login(self, code, team="alpha", member="alice", password=PASSWORD, expect=200):
        pending = self.password_login(team, member, password)
        status, headers, raw = self.http("POST", "/v1/auth/local/recovery-codes/verify", {"code": code}, pending)
        self.assertEqual(status, expect, raw)
        return self.cookie(headers, "sluice_session")

    def passkey_start(self, team="alpha", member="alice"):
        status, headers, raw = self.http("POST", "/v1/auth/local/passkey/login/start",
                                         {"team": team, "member": member})
        self.assertEqual(status, 200, raw)
        return json.loads(raw), self.cookie(headers, "sluice_local_pending")

    def passkey_finish(self, pending, credential, origin=True):
        status, headers, raw = self.http("POST", "/v1/auth/local/passkey/login/finish", credential, pending,
                                         origin=origin)
        return status, self.cookie(headers, "sluice_session"), raw

    def registration_start(self, session):
        status, headers, raw = self.http("POST", "/v1/auth/local/passkey/register/start", cookie=session)
        self.assertEqual(status, 200, raw)
        return json.loads(raw), self.cookie(headers, "sluice_local_pending")

    def add_soft_passkey(self, session, authenticator, origin=None, uv=True):
        options, pending = self.registration_start(session)
        credential = authenticator.register(options, origin or self.origin(), uv=uv)
        status, headers, raw = self.http("POST", "/v1/auth/local/passkey/register/finish", credential,
                                         self.jar(session, pending))
        return status, options, pending, raw


class LocalAuthentication(LocalFixture, unittest.TestCase):
    setUp = fixture.AdminAPI.setUp
    stop_server = fixture.AdminAPI.stop_server
    stop_process = fixture.AdminAPI.stop_process
    request = fixture.AdminAPI.request
    chat = fixture.AdminAPI.chat

    def test_invitation_mfa_session_keys_and_replay(self):
        status, _, raw = self.http("GET", "/v1/auth/local/status", origin=False)
        self.assertEqual((status, json.loads(raw)), (200, {"oidc": False}))
        invitation = self.invite()
        status, headers, raw = self.http("POST", "/v1/auth/local/register", {"invitation": invitation, "password": PASSWORD})
        self.assertEqual(status, 200, raw)
        pending = self.cookie(headers, "sluice_local_pending")
        attributes = self.set_cookie(headers, "sluice_local_pending")[0]
        for part in ("HttpOnly", "SameSite=Lax", "Path=/v1/auth/local", "Max-Age=600"):
            self.assertIn(part, attributes)
        self.assertNotIn("Secure", attributes)
        self.assertEqual(self.http("POST", "/v1/auth/local/register", {"invitation": invitation, "password": PASSWORD})[0], 401)
        forged = "sluice_session=" + pending.split("=", 1)[1]
        for path in ("/v1/auth/session", "/v1/auth/keys", "/v1/auth/local/factors"):
            self.assertEqual(self.http("GET", path, cookie=pending)[0], 401, path)
            self.assertEqual(self.http("GET", path, cookie=forged)[0], 401, path)
        self.assertEqual(self.http("POST", "/v1/auth/keys", {"caller": "a", "label": "pending"}, forged)[0], 401)
        secret = self.setup_totp(pending)
        code = self.clock.code(secret)
        status, headers, raw = self.http("POST", "/v1/auth/local/totp/verify", {"code": code}, pending)
        self.assertEqual(status, 200, raw)
        self.assertEqual({k: json.loads(raw)[k] for k in ("team", "member", "role")},
                         {"team": "alpha", "member": "alice", "role": "member"})
        session = self.cookie(headers, "sluice_session")
        self.assertIn("HttpOnly", self.set_cookie(headers, "sluice_session")[0])
        self.assertTrue(any("Max-Age=0" in value for value in self.set_cookie(headers, "sluice_local_pending")))
        self.assertEqual(self.session_status(session), 200)
        self.assertEqual(self.http("POST", "/v1/auth/local/totp/verify", {"code": code}, pending)[0], 401)
        self.assertEqual(self.http("POST", "/admin/v1/identity/teams/alpha/members/alice/invitation",
                                   key=fixture.OPERATOR)[0], 409)
        status, _, raw = self.http("GET", "/v1/auth/local/factors", cookie=session)
        self.assertEqual((status, json.loads(raw)), (200, {"password": True, "totp": True, "passkeys": []}))
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/alpha/members/alice/keys/a", key=fixture.OPERATOR)[0], 204)
        status, _, raw = self.http("POST", "/v1/auth/keys", {"caller": "a", "label": "local"}, session)
        self.assertEqual(status, 201, raw)
        issued = json.loads(raw)["key"]
        self.assertEqual(self.chat(issued)[0], 200)
        self.assertEqual(self.chat(fixture.CALLER_A)[0], 200)
        self.assertEqual(self.http("POST", "/v1/auth/logout", cookie=session, origin=False)[0], 403)
        self.assertEqual(self.http("POST", "/v1/auth/logout", cookie=session)[0], 204)
        self.assertEqual(self.session_status(session), 401)
        self.assertEqual(self.chat(issued)[0], 200)

    def test_unknown_password_and_csrf_fail_closed(self):
        secret, session = self.member()
        pending = self.password_login()
        jar = self.jar(session, pending)
        paths = ["register", "login", "totp/setup", "totp/add/start", "totp/verify", "totp/remove",
                 "recovery-codes/reset", "recovery-codes/verify", "password", "password/add", "passkey/remove",
                 "recovery", "passkey/register/start", "passkey/register/finish", "passkey/login/start",
                 "passkey/login/finish"]
        origins = (False, "http://evil.example", f"http://127.0.0.1:{self.port}", self.origin() + "/",
                   f"http://localhost:{self.port + 1}")
        for path in paths:
            for origin in origins:
                with self.subTest(path=path, origin=origin):
                    status, _, raw = self.http("POST", "/v1/auth/local/" + path, {}, jar, origin=origin)
                    self.assertEqual((status, self.code(raw)), (403, "invalid_login_origin"))
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            connection.putrequest("POST", "/v1/auth/local/login")
            connection.putheader("Origin", self.origin())
            connection.putheader("Origin", self.origin())
            connection.putheader("Content-Type", "application/json")
            body = json.dumps({"team": "alpha", "member": "alice", "password": PASSWORD}).encode()
            connection.putheader("Content-Length", str(len(body)))
            connection.endheaders(body)
            self.assertEqual(connection.getresponse().status, 403)
        finally:
            connection.close()
        self.assertEqual(self.session_status(session), 200)
        unknown = self.http("POST", "/v1/auth/local/login", {"team": "unknown", "member": "alice", "password": PASSWORD})
        wrong = self.http("POST", "/v1/auth/local/login", {"team": "alpha", "member": "alice", "password": "wrong-password-example"})
        self.assertEqual((unknown[0], wrong[0]), (401, 401))
        self.assertEqual(json.loads(unknown[2]), json.loads(wrong[2]))
        self.assertIsNone(self.cookie(unknown[1], "sluice_local_pending"))
        self.assertIsNone(self.cookie(wrong[1], "sluice_local_pending"))
        for body in ({"team": "alpha", "member": "alice"}, {"team": "alpha", "member": "alice", "password": PASSWORD, "extra": 1},
                     {"team": "../x", "member": "alice", "password": PASSWORD}):
            self.assertEqual(self.http("POST", "/v1/auth/local/login", body)[0], 401)
        self.assertEqual(self.verify_totp(pending, secret) is not None, True)

    def test_totp_concurrent_consumption_is_single_use_across_pending_logins(self):
        pending = self.register()
        secret = self.setup_totp(pending)
        code = self.clock.code(secret)
        results = self.concurrently([lambda: self.http("POST", "/v1/auth/local/totp/verify", {"code": code}, pending)[0]] * 2)
        self.assertEqual(sorted(results), [200, 401])
        first, second = self.password_login(), self.password_login()
        code = self.clock.code(secret)
        results = self.concurrently([
            lambda: self.http("POST", "/v1/auth/local/totp/verify", {"code": code}, first)[0],
            lambda: self.http("POST", "/v1/auth/local/totp/verify", {"code": code}, second)[0],
        ])
        self.assertEqual(sorted(results), [200, 401])
        with self.database() as db:
            step = db.execute("SELECT last_step FROM identity_local_totp").fetchone()[0]
        self.assertEqual(totp_at(secret, step), code)

    def test_operator_recovery_is_single_use_and_revokes_everything(self):
        secret, session = self.member()
        codes = self.reset_codes(session)
        session = self.recovery_code_login(codes[0])
        authenticator = SoftAuthenticator() if ec else None
        if authenticator:
            self.assertEqual(self.add_soft_passkey(session, authenticator)[0], 204)
            options, passkey_pending = self.passkey_start()
            status, session, raw = self.passkey_finish(passkey_pending, authenticator.assertion(options, self.origin()))
            self.assertEqual(status, 200, raw)
        self.assertEqual(self.session_status(session), 200)
        path = "/admin/v1/identity/teams/alpha/members/alice/recovery"
        self.assertEqual(self.http("POST", path, origin=False)[0], 401)
        self.assertEqual(self.http("POST", path, key=fixture.VIEWER, origin=False)[0], 403)
        self.assertEqual(self.http("POST", "/admin/v1/identity/teams/alpha/members/nobody/recovery",
                                   key=fixture.OPERATOR, origin=False)[0], 404)
        status, headers, raw = self.http("POST", path, key=fixture.OPERATOR, origin=False)
        self.assertEqual(status, 201, raw)
        result = json.loads(raw)
        self.assertLessEqual(result["expires_at"], int(time.time()) + 900)
        token = result["recovery_token"]
        self.assertNotIn(token, json.dumps(headers))
        passwords = ["replacement-password-0001", "replacement-password-0002"]
        results = self.concurrently([
            lambda password=password: self.http("POST", "/v1/auth/local/recovery", {"recovery_token": token, "password": password})[0]
            for password in passwords])
        self.assertEqual(sorted(results), [204, 401])
        winner = passwords[results.index(204)]
        self.assertEqual(self.http("POST", "/v1/auth/local/recovery", {"recovery_token": token, "password": winner})[0], 401)
        self.assertEqual(self.session_status(session), 401)
        self.password_login(expect=401)
        for password in passwords:
            if password != winner:
                self.password_login(password=password, expect=401)
        pending = self.password_login(password=winner)
        code = totp(secret)
        self.assertEqual(self.http("POST", "/v1/auth/local/totp/verify", {"code": code}, pending)[0], 401)
        self.assertEqual(self.http("POST", "/v1/auth/local/recovery-codes/verify", {"code": codes[1]}, pending)[0], 401)
        if authenticator:
            options, passkey_pending = self.passkey_start()
            self.assertEqual(self.passkey_finish(passkey_pending, authenticator.assertion(options, self.origin()))[0], 401)
        with self.database() as db:
            for table in ("identity_local_totp", "identity_local_passkeys", "identity_local_recovery_codes",
                          "identity_local_recovery_tokens"):
                self.assertEqual(db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0, table)
        new_secret, session = self.enroll(pending)
        self.assertNotEqual(new_secret, secret)
        self.assertEqual(self.session_status(session), 200)

    def test_corrupt_persisted_values_fail_closed_and_retry(self):
        secret, _ = self.member()
        with self.database() as db:
            key_id, nonce, ciphertext = db.execute("SELECT key_id,nonce,ciphertext FROM identity_local_totp").fetchone()
            self.assertEqual(key_id, "first")
            self.assertEqual(len(nonce), 12)
            self.assertNotIn(base64.b32decode(secret + "=" * (-len(secret) % 8)), ciphertext)
            db.execute("UPDATE identity_local_totp SET ciphertext=?", (b"broken",))
        pending = self.password_login()
        self.assertEqual(self.http("POST", "/v1/auth/local/totp/verify", {"code": totp(secret)}, pending)[0], 503)
        with self.database() as db:
            db.execute("UPDATE identity_local_totp SET ciphertext=?", (ciphertext,))
        self.verify_totp(pending, secret)
        with self.database() as db:
            db.execute("UPDATE identity_local_totp SET nonce=x'00'")
        pending = self.password_login()
        self.assertEqual(self.http("POST", "/v1/auth/local/totp/verify", {"code": totp(secret)}, pending)[0], 503)
        with self.database() as db:
            db.execute("UPDATE identity_local_totp SET nonce=?", (nonce,))
        _, session = self.member("alpha", "bob")
        with self.database() as db:
            db.execute("UPDATE identity_local_session_state SET method='legacy_password' WHERE member_id='bob'")
        self.assertEqual(self.session_status(session), 401)
        with self.database() as db:
            stored = db.execute("SELECT password_hash FROM identity_local_credentials WHERE member_id='bob'").fetchone()[0]
            self.assertTrue(stored.startswith("$argon2id$v=19$m=19456,t=2,p=1$"))
            self.assertNotIn(PASSWORD, stored)
            db.execute("UPDATE identity_local_credentials SET password_hash=? WHERE member_id='bob'",
                       (stored.replace("m=19456", "m=4194304"),))
        self.assertEqual(self.http("POST", "/v1/auth/local/login", {"team": "alpha", "member": "bob", "password": PASSWORD})[0], 503)
        with self.database() as db:
            db.execute("UPDATE identity_local_credentials SET password_hash=? WHERE member_id='bob'", (stored,))
            db.execute("INSERT INTO identity_local_passkeys(credential_id,team_id,member_id,credential_json,credential_version) "
                       "VALUES(x'0102','alpha','bob','{broken',1)")
        self.assertEqual(self.http("POST", "/v1/auth/local/passkey/login/start", {"team": "alpha", "member": "bob"})[0], 503)
        self.password_login("alpha", "bob")

    def test_recovery_codes_are_single_use_under_concurrency(self):
        secret, session = self.member()
        self.age_session(session)
        status, _, raw = self.http("POST", "/v1/auth/local/recovery-codes/reset", cookie=session)
        self.assertEqual((status, self.code(raw)), (403, "recent_authentication_required"))
        session = self.totp_login(secret)
        codes = self.reset_codes(session)
        self.assertEqual(self.session_status(session), 401)
        with self.database() as db:
            stored = [row[0] for row in db.execute("SELECT digest FROM identity_local_recovery_codes")]
        self.assertEqual(sorted(stored), sorted(digest(code) for code in codes))
        first, second = self.password_login(), self.password_login()
        results = self.concurrently([
            lambda: self.http("POST", "/v1/auth/local/recovery-codes/verify", {"code": codes[0]}, first)[0],
            lambda: self.http("POST", "/v1/auth/local/recovery-codes/verify", {"code": codes[0]}, second)[0],
        ])
        self.assertEqual(sorted(results), [200, 401])
        self.recovery_code_login(codes[0], expect=401)
        self.assertIsNotNone(self.recovery_code_login(codes[1]))
        _, beta_session = self.member("beta", "alice")
        beta_codes = self.reset_codes(beta_session)
        self.recovery_code_login(codes[2], "beta", "alice", expect=401)
        self.recovery_code_login(beta_codes[0], "alpha", "alice", expect=401)
        self.assertIsNotNone(self.recovery_code_login(beta_codes[0], "beta", "alice"))

    def test_recent_authentication_and_security_changes(self):
        secret, first = self.member()
        second = self.totp_login(secret)
        self.age_session(first)
        for path, body in (("password", {"password": NEW_PASSWORD}), ("totp/remove", None),
                           ("passkey/register/start", None), ("totp/add/start", None),
                           ("passkey/remove", {"credential_id": "AQID"})):
            status, _, raw = self.http("POST", "/v1/auth/local/" + path, body, first)
            self.assertEqual((status, self.code(raw)), (403, "recent_authentication_required"), path)
        self.assertEqual(self.session_status(first), 200)
        status, _, raw = self.http("POST", "/v1/auth/local/totp/remove", cookie=second)
        self.assertEqual((status, self.code(raw)), (409, "identity_factor_required"))
        status, _, raw = self.http("POST", "/v1/auth/local/password", {"password": "short"}, second)
        self.assertEqual((status, self.code(raw)), (400, "invalid_password"))
        status, headers, _ = self.http("POST", "/v1/auth/local/password", {"password": NEW_PASSWORD}, second)
        self.assertEqual(status, 204)
        self.assertTrue(any("Max-Age=0" in value for value in self.set_cookie(headers, "sluice_session")))
        self.assertEqual((self.session_status(first), self.session_status(second)), (401, 401))
        self.password_login(expect=401)
        third = self.totp_login(secret, password=NEW_PASSWORD)
        status, headers, _ = self.http("POST", "/v1/auth/local/totp/add/start", cookie=third)
        self.assertEqual(status, 200)
        enroll = self.cookie(headers, "sluice_local_pending")
        self.assertEqual(self.http("POST", "/v1/auth/local/totp/setup", cookie=self.jar(enroll, third))[0], 401)
        self.assertEqual(self.session_status(third), 200)

    def test_password_change_races_with_pending_login_and_parallel_change(self):
        _, session = self.member()
        codes = self.reset_codes(session)
        stale = self.password_login()
        first = self.recovery_code_login(codes[0])
        second = self.recovery_code_login(codes[1])
        passwords = ["parallel-password-0001", "parallel-password-0002"]
        results = self.concurrently([
            lambda: self.http("POST", "/v1/auth/local/password", {"password": passwords[0]}, first),
            lambda: self.http("POST", "/v1/auth/local/password", {"password": passwords[1]}, second),
        ])
        statuses = sorted(result[0] for result in results)
        self.assertEqual(statuses, [204, 403])
        winner = passwords[[result[0] for result in results].index(204)]
        loser = passwords[1 - passwords.index(winner)]
        self.assertEqual(self.http("POST", "/v1/auth/local/recovery-codes/verify", {"code": codes[2]}, stale)[0], 401)
        self.password_login(password=loser, expect=401)
        self.password_login(expect=401)
        self.assertIsNotNone(self.recovery_code_login(codes[2], password=winner))
        self.assertEqual((self.session_status(first), self.session_status(second)), (401, 401))

    def test_revocation_downgrade_manager_and_cross_team_isolation(self):
        alpha_secret, alpha = self.member("alpha", "alice")
        beta_secret, beta = self.member("beta", "alice", NEW_PASSWORD)
        self.password_login("beta", "alice", PASSWORD, expect=401)
        self.password_login("alpha", "alice", NEW_PASSWORD, expect=401)
        pending = self.password_login("alpha", "alice")
        self.assertEqual(self.http("POST", "/v1/auth/local/totp/verify", {"code": totp(beta_secret)}, pending)[0], 401)
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/alpha/members/alice/role", {"role": "manager"},
                                   key=fixture.OPERATOR, origin=False)[0], 204)
        status, _, raw = self.http("PUT", "/v1/auth/team/members/bob", cookie=alpha)
        self.assertEqual(status, 204, raw)
        status, _, raw = self.http("GET", "/v1/auth/team/members", cookie=alpha, origin=False)
        self.assertEqual(status, 200, raw)
        self.assertEqual(sorted(member["id"] for member in json.loads(raw)["data"]), ["alice", "bob"])
        self.assertEqual(self.http("GET", "/v1/auth/team/members", cookie=beta, origin=False)[0], 403)
        self.assertEqual(self.http("PUT", "/v1/auth/team/members/carol", cookie=alpha, origin=False)[0], 403)
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/beta/members/alice/role", {"role": "manager"},
                                   key=fixture.OPERATOR, origin=False)[0], 204)
        self.assertEqual(self.http("POST", "/v1/auth/team/members/bob/revoke", cookie=beta)[0], 404)
        self.assertEqual(self.http("POST", "/v1/auth/team/members/bob/invitation", cookie=beta)[0], 404)
        status, _, raw = self.http("GET", "/v1/auth/team/members", cookie=alpha, origin=False)
        self.assertIsNone(next(member for member in json.loads(raw)["data"] if member["id"] == "bob")["revoked_at"])
        self.assertIn(self.http("POST", "/admin/v1/identity/teams/alpha/members/bob/recovery", cookie=alpha)[0], (401, 403))
        self.assertEqual(self.http("POST", "/admin/v1/identity/teams/alpha/members/alice/revoke",
                                   key=fixture.OPERATOR, origin=False)[0], 204)
        self.assertEqual(self.session_status(alpha), 401)
        self.assertEqual(self.http("POST", "/v1/auth/local/totp/verify", {"code": self.clock.code(alpha_secret)}, pending)[0], 401)
        self.password_login("alpha", "alice", expect=401)
        self.assertEqual(self.session_status(beta), 200)
        gamma_secret, gamma = self.member("gamma", "alice")
        with self.database() as db:
            db.execute("DELETE FROM identity_local_totp WHERE team_id='gamma'")
        self.assertEqual(self.session_status(gamma), 401)
        self.assertEqual(self.http("POST", "/admin/v1/identity/teams/beta/revoke", key=fixture.OPERATOR, origin=False)[0], 204)
        self.assertEqual(self.session_status(beta), 401)
        self.password_login("beta", "alice", NEW_PASSWORD, expect=401)
        self.assertIsNotNone(gamma_secret)

    def test_rate_limits_account_address_and_configuration(self):
        self.attempt_limits = None
        self.restart()
        self.register()
        wrong = {"team": "alpha", "member": "alice", "password": "wrong-password-example"}
        for _ in range(10):
            self.assertEqual(self.http("POST", "/v1/auth/local/login", wrong)[0], 401)
        status, _, raw = self.http("POST", "/v1/auth/local/login", {"team": "alpha", "member": "alice", "password": PASSWORD})
        self.assertEqual((status, self.code(raw)), (429, "identity_rate_limited"))
        for index in range(19):
            # Untrusted forwarding headers must neither reset nor spread the address limit.
            forwarded = {"X-Forwarded-For": f"198.51.100.{index}", "X-Real-IP": f"203.0.113.{index}"}
            self.assertEqual(self.http("POST", "/v1/auth/local/login",
                                       {"team": "alpha", "member": f"m{index}", "password": PASSWORD}, extra=forwarded)[0], 401)
        status, _, raw = self.http("POST", "/v1/auth/local/passkey/login/start", {"team": "alpha", "member": "fresh"})
        self.assertEqual((status, self.code(raw)), (429, "identity_rate_limited"))
        self.attempt_limits = (2, 100)
        self.restart()
        for _ in range(2):
            self.assertEqual(self.http("POST", "/v1/auth/local/login", wrong)[0], 401)
        self.assertEqual(self.http("POST", "/v1/auth/local/login", wrong)[0], 429)
        self.password_login("alpha", "other", expect=401)

    def test_keyring_rotation_reencrypts_and_fails_closed(self):
        secret, _ = self.member()
        with self.database() as db:
            original = db.execute("SELECT key_id,ciphertext FROM identity_local_totp").fetchone()
        self.assertEqual(original[0], "first")
        self.keyring, self.active_key = {"first": FIRST_KEY, "second": SECOND_KEY}, "second"
        self.restart()
        self.totp_login(secret)
        with self.database() as db:
            rotated = db.execute("SELECT key_id,ciphertext FROM identity_local_totp WHERE member_id='alice'").fetchone()
        self.assertEqual(rotated[0], "second")
        self.assertNotEqual(rotated[1], original[1])
        bob_secret, _ = self.member("alpha", "bob")
        self.keyring = {"second": SECOND_KEY}
        self.restart()
        self.totp_login(bob_secret, "alpha", "bob")
        self.keyring, self.active_key = {"first": FIRST_KEY}, "first"
        self.restart()
        pending = self.password_login()
        self.verify_totp(pending, secret, expect=503)
        self.keyring, self.active_key = {"second": SECOND_KEY}, "second"
        self.restart()
        self.assertIsNotNone(self.verify_totp(pending, secret))
        for keyring, active in (({"second": "not-base64"}, "second"), ({"second": SECOND_KEY}, "missing"),
                                ({"bad id": SECOND_KEY}, "bad id")):
            self.stop_process()
            self.keyring, self.active_key = keyring, active
            self.path.write_text(self.base_config + self.local_section())
            env = dict(os.environ, SLUICE_CONFIG=str(self.path), **self.environment_values(),
                       USAGE_CALLER_A=fixture.CALLER_A, USAGE_CALLER_B=fixture.CALLER_B,
                       USAGE_ACCOUNT_A=fixture.ACCOUNT_A, MANAGEMENT_VIEWER_KEY=fixture.VIEWER,
                       MANAGEMENT_OPERATOR_KEY=fixture.OPERATOR)
            result = subprocess.run([str(BINARY)], cwd=ROOT, env=env, capture_output=True, timeout=20)
            self.assertNotEqual(result.returncode, 0)
            self.assertNotIn(SECOND_KEY.encode(), result.stdout + result.stderr)
        self.keyring, self.active_key = {"second": SECOND_KEY}, "second"
        self.start_process()

    def test_static_operator_scopes_status_and_log_hygiene(self):
        invitation = self.invite()
        status, headers, _ = self.http("POST", "/v1/auth/local/register", {"invitation": invitation, "password": PASSWORD})
        pending = self.cookie(headers, "sluice_local_pending")
        secret = self.setup_totp(pending)
        code = self.clock.code(secret)
        status, headers, _ = self.http("POST", "/v1/auth/local/totp/verify", {"code": code}, pending)
        session = self.cookie(headers, "sluice_session")
        codes = self.reset_codes(session)
        recovery = "/admin/v1/identity/teams/alpha/members/alice/recovery"
        tokens = []
        for key, expected in ((RECOVERY_ADMIN, 201), (UMBRELLA_ADMIN, 201), (fixture.OPERATOR, 201),
                              (TEAMS_ADMIN, 403), (READONLY_ADMIN, 403), (fixture.VIEWER, 403)):
            status, _, raw = self.http("POST", recovery, key=key, origin=False)
            self.assertEqual(status, expected, key)
            if status == 201:
                tokens.append(json.loads(raw)["recovery_token"])
            elif key != fixture.VIEWER:
                self.assertEqual(self.code(raw), "insufficient_admin_scope")
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/gamma", key=RECOVERY_ADMIN, origin=False)[0], 403)
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/gamma", key=TEAMS_ADMIN, origin=False)[0], 204)
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/gamma/members/dan", key=TEAMS_ADMIN, origin=False)[0], 403)
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/alpha/members/alice/role", {"role": "manager"},
                                   key=UMBRELLA_ADMIN, origin=False)[0], 204)
        self.assertEqual(self.http("GET", "/admin/v1/identity/teams/alpha", key=READONLY_ADMIN, origin=False)[0], 200)
        status, _, raw = self.http("GET", "/admin/v1/status", key=RECOVERY_ADMIN, origin=False)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["admin"]["write_scopes"], ["identity_recovery"])
        snapshot = self.http("GET", "/admin/v1/status", key=fixture.OPERATOR, origin=False)
        revision = json.loads(snapshot[2])["revision"]
        original = self.path.read_text()
        candidate = original.replace('write_scopes = ["identity_recovery"]', 'write_scopes = ["identity_everything"]')
        self.assertNotEqual(candidate, original)
        status, _, _ = self.http("POST", "/admin/v1/config/preview", {"revision": revision, "toml": candidate},
                                 key=fixture.OPERATOR, origin=False)
        self.assertEqual(status, 400)
        self.assertEqual(self.path.read_text(), original)
        self.assertEqual(self.http("POST", "/v1/auth/local/recovery", {"recovery_token": tokens[-1], "password": NEW_PASSWORD})[0], 204)
        for token in tokens[:-1]:
            self.assertEqual(self.http("POST", "/v1/auth/local/recovery", {"recovery_token": token, "password": NEW_PASSWORD})[0], 401)
        log = self.log_text()
        self.assertIn("operator_key", log)
        self.assertIn("identity_recovery_issue", log)
        # Six-digit TOTP codes are omitted: unrelated numbers in logs could match them by chance.
        self.assertTrue(code.isdigit())
        secrets = [PASSWORD, NEW_PASSWORD, invitation, secret, pending.split("=", 1)[1],
                   session.split("=", 1)[1], *codes, *tokens]
        for value in secrets:
            self.assertNotIn(value, log)

    @unittest.skipIf(ec is None, "install cryptography to exercise software authenticators")
    def test_passkey_registration_rules(self):
        _, session = self.member()
        authenticator = SoftAuthenticator(backup_eligible=True)
        status, options, pending, raw = self.add_soft_passkey(session, authenticator, uv=False)
        self.assertEqual(status, 401, raw)
        selection = options["publicKey"]["authenticatorSelection"]
        self.assertEqual(selection["userVerification"], "required")
        self.assertEqual(options["publicKey"]["rp"]["id"], "localhost")
        self.assertEqual(self.session_status(session), 200)
        # A failed ceremony consumes its challenge, even for a later valid response.
        credential = authenticator.register(options, self.origin())
        self.assertEqual(self.http("POST", "/v1/auth/local/passkey/register/finish", credential, self.jar(session, pending))[0], 401)
        options, pending = self.registration_start(session)
        credential = authenticator.register(options, f"http://localhost:{self.port + 1}")
        self.assertEqual(self.http("POST", "/v1/auth/local/passkey/register/finish", credential, self.jar(session, pending))[0], 401)
        options, pending = self.registration_start(session)
        credential = authenticator.register(options, self.origin())
        self.assertEqual(self.http("POST", "/v1/auth/local/passkey/register/finish", credential,
                                   self.jar(session, pending), origin=False)[0], 403)
        status, headers, raw = self.http("POST", "/v1/auth/local/passkey/register/finish", credential, self.jar(session, pending))
        self.assertEqual(status, 204, raw)
        self.assertEqual(self.session_status(session), 401)
        self.assertEqual(self.http("POST", "/v1/auth/local/passkey/register/finish", credential, self.jar(session, pending))[0], 401)
        options, pending = self.passkey_start()
        status, session, raw = self.passkey_finish(pending, authenticator.assertion(options, self.origin()))
        self.assertEqual(status, 200, raw)
        status, _, raw = self.http("POST", "/v1/auth/local/passkey/register/start", cookie=session)
        self.assertEqual(status, 200, raw)
        excluded = [item["id"] for item in json.loads(raw)["publicKey"]["excludeCredentials"]]
        self.assertEqual(excluded, [b64url(authenticator.credential_id)])
        _, beta = self.member("beta", "bob")
        duplicate = SoftAuthenticator(credential_id=authenticator.credential_id)
        status, _, _, _ = self.add_soft_passkey(beta, duplicate)
        self.assertEqual(status, 401)
        with self.database() as db:
            rows = db.execute("SELECT team_id,member_id FROM identity_local_passkeys").fetchall()
        self.assertEqual(rows, [("alpha", "alice")])
        status, _, raw = self.http("GET", "/v1/auth/local/factors", cookie=session)
        self.assertEqual(json.loads(raw)["passkeys"], [b64url(authenticator.credential_id)])

    @unittest.skipIf(ec is None, "install cryptography to exercise software authenticators")
    def test_passkey_assertion_rules(self):
        _, session = self.member()
        authenticator = SoftAuthenticator(backup_eligible=True)
        self.assertEqual(self.add_soft_passkey(session, authenticator)[0], 204)
        options, pending = self.passkey_start()
        self.assertEqual(options["publicKey"]["userVerification"], "required")
        self.assertEqual([item["id"] for item in options["publicKey"]["allowCredentials"]], [b64url(authenticator.credential_id)])
        valid = authenticator.assertion(options, self.origin())
        self.assertEqual(self.passkey_finish(pending, valid, origin=False)[0], 403)
        self.assertEqual(self.passkey_finish(pending, valid, origin="http://evil.example")[0], 403)
        status, session, raw = self.passkey_finish(pending, valid)
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.session_status(session), 200)
        with self.database() as db:
            stored = json.loads(db.execute("SELECT credential_json FROM identity_local_passkeys").fetchone()[0])
        self.assertEqual(stored["cred"]["counter"], authenticator.counter)
        self.assertEqual(self.passkey_finish(pending, valid)[0], 401)
        options, pending = self.passkey_start()
        self.assertEqual(self.passkey_finish(pending, valid)[0], 401)
        cases = {
            "user_verification": lambda: authenticator.assertion(options, self.origin(), uv=False),
            "signed_origin": lambda: authenticator.assertion(options, f"http://localhost:{self.port + 1}"),
            "rp_id": lambda: authenticator.assertion(options, self.origin(), rp_id="example.com"),
            "counter_regression": lambda: authenticator.assertion(options, self.origin(), counter=1),
            "backup_eligibility_lost": lambda: authenticator.assertion(options, self.origin(), backup_eligible=False),
            "foreign_key": lambda: SoftAuthenticator(authenticator.credential_id, True).assertion(options, self.origin(), counter=50),
        }
        for name, build in cases.items():
            with self.subTest(case=name):
                options, pending = self.passkey_start()
                self.assertEqual(self.passkey_finish(pending, build())[0], 401)
        options, pending = self.passkey_start()
        status, session, raw = self.passkey_finish(pending, authenticator.assertion(options, self.origin(), counter=authenticator.counter + 5))
        self.assertEqual(status, 200, raw)
        status, _, raw = self.http("POST", "/v1/auth/local/passkey/remove", {"credential_id": b64url(authenticator.credential_id)}, session)
        self.assertEqual(status, 204, raw)
        self.assertEqual(self.session_status(session), 401)
        options, pending = self.passkey_start()
        last = authenticator.assertion(options, self.origin())
        self.assertEqual(self.passkey_finish(pending, last)[0], 401)
        log = self.log_text()
        for payload in (valid, last):
            for field in ("clientDataJSON", "authenticatorData", "signature"):
                self.assertNotIn(payload["response"][field], log)
        self.assertNotIn(options["publicKey"]["challenge"], log)

    @unittest.skipIf(ec is None, "install cryptography to exercise software authenticators")
    def test_passkey_concurrent_finish_sync_counter_and_backup_state(self):
        _, alpha = self.member()
        synced = SoftAuthenticator(backup_eligible=True)
        self.assertEqual(self.add_soft_passkey(alpha, synced)[0], 204)
        options, pending = self.passkey_start()
        assertion = synced.assertion(options, self.origin(), counter=0, backup_state=True)
        results = self.concurrently([lambda: self.passkey_finish(pending, assertion)[0]] * 2)
        self.assertEqual(sorted(results), [200, 401])
        options, pending = self.passkey_start()
        status, session, raw = self.passkey_finish(pending, synced.assertion(options, self.origin(), counter=0, backup_state=True))
        self.assertEqual(status, 200, raw)
        with self.database() as db:
            stored = json.loads(db.execute("SELECT credential_json FROM identity_local_passkeys").fetchone()[0])
        self.assertEqual(stored["cred"]["counter"], 0)
        self.assertTrue(stored["cred"]["backup_state"])
        self.assertTrue(stored["cred"]["backup_eligible"])
        options, pending = self.passkey_start()
        self.assertEqual(self.passkey_finish(pending, synced.assertion(options, self.origin(), counter=7))[0], 200)
        options, pending = self.passkey_start()
        self.assertEqual(self.passkey_finish(pending, synced.assertion(options, self.origin(), counter=0))[0], 401)
        _, beta = self.member("beta", "bob")
        _, gamma = self.member("gamma", "carol")
        shared = SoftAuthenticator()
        starts = [self.registration_start(beta), self.registration_start(gamma)]
        bodies = [(shared.register(options, self.origin()), self.jar(cookie, pending))
                  for (options, pending), cookie in zip(starts, (beta, gamma))]
        results = self.concurrently([
            lambda body=body, jar=jar: self.http("POST", "/v1/auth/local/passkey/register/finish", body, jar)[0]
            for body, jar in bodies])
        self.assertEqual(sorted(results), [204, 401])
        with self.database() as db:
            owners = db.execute("SELECT team_id FROM identity_local_passkeys WHERE credential_id=?", (shared.credential_id,)).fetchall()
        self.assertEqual(len(owners), 1)

    @unittest.skipIf(ec is None, "install cryptography to exercise software authenticators")
    def test_passkey_start_does_not_reveal_members(self):
        self.register("alpha", "carol")
        _, session = self.member("alpha", "bob")
        authenticator = SoftAuthenticator()
        self.assertEqual(self.add_soft_passkey(session, authenticator)[0], 204)
        shapes = {}
        for member in ("ghost", "carol", "bob"):
            options, pending = self.passkey_start("alpha", member)
            self.assertIsNotNone(pending)
            public = options["publicKey"]
            descriptors = public["allowCredentials"]
            self.assertIn(len(descriptors), (1, 2, 3))
            shapes[member] = (sorted(options), sorted(public), public["rpId"], public["userVerification"],
                              public["timeout"], sorted({tuple(sorted(item)) for item in descriptors}),
                              {len(unb64url(item["id"])) > 0 for item in descriptors},
                              len(unb64url(public["challenge"])))
            self.assertNotIn("transports", json.dumps(options))
        self.assertEqual(shapes["ghost"], shapes["carol"])
        self.assertEqual(shapes["ghost"], shapes["bob"])
        first, pending = self.passkey_start("alpha", "ghost")
        second, _ = self.passkey_start("alpha", "ghost")
        self.assertEqual(first["publicKey"]["allowCredentials"], second["publicKey"]["allowCredentials"])
        self.assertNotEqual(first["publicKey"]["challenge"], second["publicKey"]["challenge"])
        self.assertEqual(self.passkey_finish(pending, authenticator.assertion(first, self.origin()))[0], 401)
        with self.database() as db:
            members = [row[0] for row in db.execute("SELECT member_id FROM identity_local_challenges WHERE purpose='webauthn_authentication'")]
        self.assertNotIn("ghost", members)
        self.assertNotIn("carol", members)
        for _ in range(12):
            self.passkey_start("alpha", "bob")
        with self.database() as db:
            pending_count = db.execute("SELECT COUNT(*) FROM identity_local_challenges WHERE member_id='bob'").fetchone()[0]
        self.assertLessEqual(pending_count, 8)


@unittest.skipIf(rsa is None, "install cryptography to sign synthetic OIDC tokens")
class LocalOidcCoexistence(LocalFixture, unittest.TestCase):
    stop_server = fixture.AdminAPI.stop_server
    stop_process = fixture.AdminAPI.stop_process
    request = fixture.AdminAPI.request
    chat = fixture.AdminAPI.chat

    def setUp(self):
        import oidc_login
        self.oidc = oidc_login
        self.issuer = ThreadingHTTPServer(("127.0.0.1", 0), oidc_login.Issuer)
        self.issuer.daemon_threads = True
        self.issuer.lock = threading.Lock()
        self.issuer.private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        self.issuer.issuer = f"http://127.0.0.1:{self.issuer.server_address[1]}"
        self.issuer.codes, self.issuer.authorizations, self.issuer.token_requests = {}, [], []
        self.issuer.token_mode, self.issuer.subject = "ok", "local-subject"
        self.issuer.acr = self.issuer.amr = self.issuer.auth_time = None
        threading.Thread(target=self.issuer.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_issuer)
        fixture.AdminAPI.setUp(self)

    def stop_issuer(self):
        self.issuer.shutdown()
        self.issuer.server_close()

    def extra_config(self):
        return f'''
[egress]
allowed_hosts = ["127.0.0.1"]
allow_private = true
allow_http = true
[oidc]
issuer = "{self.issuer.issuer}"
client_id = "{self.oidc.CLIENT}"
client_secret_env = "OIDC_TEST_SECRET"
redirect_uri = "http://127.0.0.1:{self.port}/v1/auth/oidc/callback"
'''

    def environment_values(self):
        return dict(LocalFixture.environment_values(self), OIDC_TEST_SECRET=self.oidc.CLIENT_SECRET)

    def oidc_round_trip(self, body, cookie=None, origin=False):
        status, headers, raw = self.http("POST", "/v1/auth/oidc/start", body, cookie, origin=origin)
        self.assertEqual(status, 200, raw)
        state = self.cookie(headers, "sluice_oidc_state")
        url = urlsplit(json.loads(raw)["authorization_url"])
        connection = http.client.HTTPConnection("127.0.0.1", self.issuer.server_address[1], timeout=10)
        try:
            connection.request("GET", url.path + "?" + url.query)
            response = connection.getresponse()
            response.read()
            callback = urlsplit(response.getheader("Location"))
        finally:
            connection.close()
        status, headers, raw = self.http("GET", callback.path + "?" + callback.query, cookie=self.jar(state, cookie), origin=False)
        return status, self.cookie(headers, "sluice_session"), parse_qs(url.query)

    def test_oidc_sessions_recent_reauth_and_local_password(self):
        status, _, raw = self.http("GET", "/v1/auth/local/status", origin=False)
        self.assertEqual(json.loads(raw), {"oidc": True})
        invitation = self.invite()
        self.issuer.auth_time = int(time.time())
        status, session, query = self.oidc_round_trip({"team": "alpha", "invitation": invitation})
        self.assertEqual(status, 303)
        self.assertNotIn("max_age", query)
        self.assertEqual(self.session_status(session), 200)
        status, _, raw = self.http("POST", "/v1/auth/local/password/add", {"password": PASSWORD}, session)
        self.assertEqual((status, self.code(raw)), (403, "recent_authentication_required"))
        status, _, raw = self.http("GET", "/v1/auth/local/factors", cookie=session)
        self.assertEqual(json.loads(raw), {"password": False, "totp": False, "passkeys": []})
        self.assertEqual(self.http("POST", "/v1/auth/oidc/start", {"team": "alpha", "reauthenticate": True}, origin=False)[0], 401)
        self.assertEqual(self.http("POST", "/v1/auth/oidc/start", {"team": "alpha", "reauthenticate": True}, session,
                                   origin="http://evil.example")[0], 403)
        for auth_time, amr in ((None, None), (int(time.time()) - 1000, ["mfa", "hwk"])):
            self.issuer.auth_time, self.issuer.amr = auth_time, amr
            status, stale, query = self.oidc_round_trip({"team": "alpha", "reauthenticate": True}, session, origin=True)
            self.assertEqual(query["max_age"], ["0"])
            self.assertNotEqual(status, 303)
            self.assertIsNone(stale)
        self.issuer.amr = None
        self.assertEqual(self.session_status(session), 200)
        self.issuer.auth_time = int(time.time())
        status, fresh, query = self.oidc_round_trip({"team": "alpha", "reauthenticate": True}, session, origin=True)
        self.assertEqual((status, query["max_age"]), (303, ["0"]))
        self.assertEqual(self.session_status(session), 401)
        self.assertEqual(self.session_status(fresh), 200)
        status, headers, raw = self.http("POST", "/v1/auth/local/password/add", {"password": PASSWORD}, fresh)
        self.assertEqual(status, 200, raw)
        pending = self.cookie(headers, "sluice_local_pending")
        self.assertEqual(self.session_status(fresh), 401)
        secret, local = self.enroll(pending)
        self.assertEqual(self.session_status(local), 200)
        status, _, raw = self.http("GET", "/v1/auth/local/factors", cookie=local)
        self.assertEqual(json.loads(raw)["password"], True)
        status, oidc_session, _ = self.oidc_round_trip({"team": "alpha"})
        self.assertEqual(status, 303)
        self.assertEqual(self.session_status(oidc_session), 200)
        self.assertEqual(self.http("POST", "/v1/auth/local/password/add", {"password": NEW_PASSWORD}, oidc_session)[0], 403)
        self.assertIsNotNone(self.totp_login(secret))
        bob = self.invite("alpha", "bob")
        self.register_member_with_local_then_oidc_conflict(bob)

    def register_member_with_local_then_oidc_conflict(self, invitation):
        status, _, _ = self.http("POST", "/v1/auth/local/register", {"invitation": invitation, "password": PASSWORD})
        self.assertEqual(status, 200)
        self.assertEqual(self.http("POST", "/admin/v1/identity/teams/alpha/members/bob/invitation",
                                   key=fixture.OPERATOR, origin=False)[0], 409)
        self.issuer.subject = "local-subject-bob"
        status, session, _ = self.oidc_round_trip({"team": "alpha"})
        self.assertNotEqual(status, 303)
        self.assertIsNone(session)


if __name__ == "__main__":
    unittest.main()
