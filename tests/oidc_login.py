"""Local OIDC authorization-code/PKCE acceptance with a synthetic signed issuer."""
import base64
import hashlib
import http.client
from http.cookies import SimpleCookie
import json
import os
from pathlib import Path
import threading
import time
import unittest
import uuid
from urllib.parse import parse_qs, urlencode, urlsplit
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

try:
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import padding, rsa
except ImportError:
    hashes = padding = rsa = None

import admin_api as fixture
import usage_persistence as usage_fixture

OPERATOR = fixture.OPERATOR
CALLER = fixture.CALLER_A
CLIENT = "sluice-local-oidc-client"
CLIENT_SECRET = "sluice-local-oidc-secret"


def b64(value):
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode()


def integer(value):
    return b64(value.to_bytes((value.bit_length() + 7) // 8, "big"))


class Issuer(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def reply(self, status, result=None, headers=None):
        body = b"" if result is None else json.dumps(result).encode()
        self.send_response(status)
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urlsplit(self.path)
        if parsed.path == "/.well-known/openid-configuration":
            base = self.server.issuer
            self.reply(200, {"issuer": base, "authorization_endpoint": base + "/authorize", "token_endpoint": base + "/token",
                             "jwks_uri": base + "/jwks", "response_types_supported": ["code"],
                             "subject_types_supported": ["public"], "id_token_signing_alg_values_supported": ["RS256"],
                             "token_endpoint_auth_methods_supported": ["client_secret_basic", "client_secret_post"],
                             "grant_types_supported": ["authorization_code"], "code_challenge_methods_supported": ["S256"]})
        elif parsed.path == "/jwks":
            public = self.server.private_key.public_key().public_numbers()
            self.reply(200, {"keys": [{"kty": "RSA", "kid": "local-key", "use": "sig", "alg": "RS256",
                                       "n": integer(public.n), "e": integer(public.e)}]})
        elif parsed.path == "/authorize":
            params = parse_qs(parsed.query)
            needed = ("client_id", "redirect_uri", "state", "nonce", "code_challenge", "code_challenge_method")
            if any(len(params.get(name, [])) != 1 for name in needed) or params["code_challenge_method"] != ["S256"]:
                self.reply(400, {"error": "invalid_authorization"})
                return
            code = "localcode-" + uuid.uuid4().hex
            with self.server.lock:
                self.server.codes[code] = {name: params[name][0] for name in needed}
                self.server.authorizations.append(params)
            location = params["redirect_uri"][0] + "?" + urlencode({"code": code, "state": params["state"][0]})
            self.reply(302, headers={"Location": location})
        else:
            self.reply(404, {"error": "not_found"})

    def do_POST(self):
        if self.path != "/token":
            self.reply(404, {"error": "not_found"})
            return
        params = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
        code = params.get("code", [""])[0]
        with self.server.lock:
            authorization = self.server.codes.get(code)
            mode = self.server.token_mode
            self.server.token_requests.append(params)
        basic = "Basic " + base64.b64encode((CLIENT + ":" + CLIENT_SECRET).encode()).decode()
        form_auth = params.get("client_id") == [CLIENT] and params.get("client_secret") == [CLIENT_SECRET]
        if self.headers.get("Authorization") != basic and not form_auth:
            self.reply(401, {"error": "invalid_client"})
            return
        verifier = params.get("code_verifier", [""])[0]
        if not authorization or not verifier or b64(hashlib.sha256(verifier.encode()).digest()) != authorization["code_challenge"]:
            self.reply(400, {"error": "invalid_grant"})
            return
        if params.get("redirect_uri", [""])[0] != authorization["redirect_uri"]:
            self.reply(400, {"error": "redirect_mismatch"})
            return
        now = int(time.time())
        claims = {"iss": self.server.issuer, "sub": self.server.subject, "aud": CLIENT, "iat": now, "exp": now + 300,
                  "nonce": "wrong-nonce" if mode == "bad_nonce" else authorization["nonce"],
                  "email": "local@example.invalid", "email_verified": True}
        if self.server.acr is not None:
            claims["acr"] = self.server.acr
        if self.server.amr is not None:
            claims["amr"] = self.server.amr
        if getattr(self.server, "auth_time", None) is not None:
            claims["auth_time"] = self.server.auth_time
        header = {"alg": "none" if mode == "unsigned" else "RS256", "kid": "local-key", "typ": "JWT"}
        signing = (b64(json.dumps(header, separators=(",", ":")).encode()) + "." +
                   b64(json.dumps(claims, separators=(",", ":")).encode())).encode()
        signature = b"" if mode == "unsigned" else self.server.private_key.sign(signing, padding.PKCS1v15(), hashes.SHA256())
        if mode == "bad_signature":
            signature = bytes([signature[0] ^ 1]) + signature[1:]
        token = signing.decode() + "." + b64(signature)
        self.reply(200, {"access_token": "local-oidc-access", "token_type": "Bearer", "expires_in": 300, "id_token": token})


class NativeMessages(usage_fixture.Upstream):
    def do_POST(self):
        if self.path != "/v1/messages":
            return super().do_POST()
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with self.server.lock:
            self.server.calls.append((self.path, self.headers.get("x-api-key"), body))
        result = {"id": "msg_local", "type": "message", "role": "assistant", "model": body["model"],
                  "content": [{"type": "text", "text": "ok"}], "stop_reason": "end_turn",
                  "usage": {"input_tokens": 1, "output_tokens": 1}}
        payload = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


@unittest.skipIf(rsa is None, "install cryptography to generate local synthetic OIDC signatures")
class OIDCLogin(unittest.TestCase):
    stop_server = fixture.AdminAPI.stop_server
    stop_process = fixture.AdminAPI.stop_process
    request = fixture.AdminAPI.request
    chat = fixture.AdminAPI.chat
    usage = fixture.AdminAPI.usage
    wait_row = fixture.AdminAPI.wait_row

    def setUp(self):
        self.issuer = ThreadingHTTPServer(("127.0.0.1", 0), Issuer)
        self.issuer.daemon_threads = True
        self.issuer.lock = threading.Lock()
        self.issuer.private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        self.issuer.issuer = f"http://127.0.0.1:{self.issuer.server_address[1]}"
        self.issuer.codes = {}
        self.issuer.authorizations = []
        self.issuer.token_requests = []
        self.issuer.token_mode = "ok"
        self.issuer.subject = "local-subject"
        self.issuer.acr = None
        self.issuer.amr = None
        threading.Thread(target=self.issuer.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_issuer)
        fixture.AdminAPI.setUp(self)

    def stop_issuer(self):
        self.issuer.shutdown()
        self.issuer.server_close()

    def start_process(self):
        if not hasattr(self, "oidc_configured"):
            config = self.path.read_text() + f'''
[management]
identity = true
[egress]
allowed_hosts = ["127.0.0.1"]
allow_private = true
allow_http = true
[oidc]
issuer = "{self.issuer.issuer}"
client_id = "{CLIENT}"
client_secret_env = "OIDC_TEST_SECRET"
redirect_uri = "http://127.0.0.1:{self.port}/v1/auth/oidc/callback"
'''
            self.path.write_text(config)
            self.oidc_configured = True
        previous = os.environ.get("OIDC_TEST_SECRET")
        os.environ["OIDC_TEST_SECRET"] = CLIENT_SECRET
        try:
            fixture.AdminAPI.start_process(self)
        finally:
            if previous is None:
                os.environ.pop("OIDC_TEST_SECRET", None)
            else:
                os.environ["OIDC_TEST_SECRET"] = previous

    def http(self, method, path, body=None, *, key=None, cookie=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = {}
        if key is not None:
            headers["Authorization"] = "Bearer " + key
        if cookie is not None:
            headers["Cookie"] = cookie
        payload = None if body is None else json.dumps(body).encode()
        if payload is not None:
            headers["Content-Type"] = "application/json"
        try:
            conn.request(method, path, payload, headers)
            response = conn.getresponse()
            raw = response.read()
            return response.status, response.getheaders(), raw
        finally:
            conn.close()

    @staticmethod
    def cookie(headers, name):
        for key, value in headers:
            if key.lower() == "set-cookie":
                parsed = SimpleCookie()
                parsed.load(value)
                if name in parsed:
                    return name + "=" + parsed[name].value, value
        return None, None

    def invitation(self, team="alpha", member="alice"):
        self.assertEqual(self.http("PUT", f"/admin/v1/identity/teams/{team}", key=OPERATOR)[0], 204)
        self.assertEqual(self.http("PUT", f"/admin/v1/identity/teams/{team}/members/{member}", key=OPERATOR)[0], 204)
        status, _, raw = self.http("POST", f"/admin/v1/identity/teams/{team}/members/{member}/invitation", key=OPERATOR)
        self.assertEqual(status, 201, raw)
        result = json.loads(raw)
        self.assertTrue(result["invitation"])
        self.assertGreater(result["expires_at"], int(time.time()))
        return result["invitation"]

    def start(self, team, invitation=None):
        body = {"team": team}
        if invitation is not None:
            body["invitation"] = invitation
        status, headers, raw = self.http("POST", "/v1/auth/oidc/start", body)
        self.assertEqual(status, 200, raw)
        state_cookie, _ = self.cookie(headers, "sluice_oidc_state")
        self.assertIsNotNone(state_cookie)
        url = json.loads(raw)["authorization_url"]
        parsed = urlsplit(url)
        self.assertEqual((parsed.scheme, parsed.hostname, parsed.port, parsed.path),
                         ("http", "127.0.0.1", self.issuer.server_address[1], "/authorize"))
        query = parse_qs(parsed.query)
        self.assertEqual(query["client_id"], [CLIENT])
        self.assertEqual(query["code_challenge_method"], ["S256"])
        self.assertIn("openid", query["scope"][0].split())
        conn = http.client.HTTPConnection("127.0.0.1", self.issuer.server_address[1], timeout=5)
        try:
            conn.request("GET", parsed.path + "?" + parsed.query)
            response = conn.getresponse()
            response.read()
            self.assertEqual(response.status, 302)
            callback = urlsplit(response.getheader("Location"))
            self.assertEqual(callback.path, "/v1/auth/oidc/callback")
            return callback.path + "?" + callback.query, state_cookie
        finally:
            conn.close()

    def complete(self, team="alpha", member="alice"):
        invitation = self.invitation(team, member)
        callback, cookie = self.start(team, invitation)
        status, headers, raw = self.http("GET", callback, cookie=cookie)
        self.assertEqual(status, 303, raw)
        self.assertEqual(next(value for key, value in headers if key.lower() == "location"), "/portal")
        session, set_cookie = self.cookie(headers, "sluice_session")
        self.assertIsNotNone(session)
        self.assertIn("httponly", set_cookie.lower())
        return session, invitation

    def test_invited_login_pkce_session_restart_logout_and_legacy(self):
        session, _ = self.complete()
        self.assertTrue(self.issuer.token_requests)
        self.assertTrue(self.issuer.token_requests[-1]["code_verifier"][0])
        status, _, raw = self.http("GET", "/v1/auth/session", cookie=session)
        self.assertEqual(status, 200, raw)
        identity = json.loads(raw)
        self.assertEqual((identity["team"], identity["member"]), ("alpha", "alice"))
        self.assertGreater(identity["expires_at"], int(time.time()))
        self.assertEqual(self.http("GET", "/v1/models", cookie=session)[0], 401)
        self.assertEqual(self.chat(CALLER)[0], 200)
        self.stop_process()
        self.start_process()
        status, _, raw = self.http("GET", "/v1/auth/session", cookie=session)
        self.assertEqual(status, 200, raw)
        self.assertEqual((json.loads(raw)["team"], json.loads(raw)["member"]), ("alpha", "alice"))
        self.assertEqual(self.http("POST", "/v1/auth/logout", cookie=session)[0], 204)
        self.assertEqual(self.http("GET", "/v1/auth/session", cookie=session)[0], 401)
        self.assertEqual(self.chat(CALLER)[0], 200)

    def test_bad_signed_nonce_and_unsigned_tokens_never_mint_session(self):
        for index, mode in enumerate(("bad_nonce", "bad_signature", "unsigned")):
            with self.subTest(mode=mode):
                invitation = self.invitation("alpha", "member" + str(index))
                callback, state_cookie = self.start("alpha", invitation)
                self.issuer.token_mode = mode
                status, headers, _ = self.http("GET", callback, cookie=state_cookie)
                self.assertGreaterEqual(status, 400)
                self.assertIsNone(self.cookie(headers, "sluice_session")[0])
                self.issuer.token_mode = "ok"

    def test_state_and_browser_cookie_mismatch_are_rejected_before_token(self):
        first = self.invitation("alpha", "alice")
        second = self.invitation("alpha", "bob")
        callback_a, cookie_a = self.start("alpha", first)
        _, cookie_b = self.start("alpha", second)
        before = len(self.issuer.token_requests)
        status, headers, _ = self.http("GET", callback_a, cookie=cookie_b)
        self.assertGreaterEqual(status, 400)
        self.assertIsNone(self.cookie(headers, "sluice_session")[0])
        self.assertEqual(len(self.issuer.token_requests), before)
        parsed = urlsplit(callback_a)
        query = parse_qs(parsed.query)
        bad = parsed.path + "?" + urlencode({"code": query["code"][0], "state": "invalid-state"})
        status, headers, _ = self.http("GET", bad, cookie=cookie_a)
        self.assertGreaterEqual(status, 400)
        self.assertIsNone(self.cookie(headers, "sluice_session")[0])
        self.assertEqual(len(self.issuer.token_requests), before)

    def test_wrong_team_and_spent_invitation_cannot_create_session(self):
        invitation = self.invitation("alpha", "alice")
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/beta", key=OPERATOR)[0], 204)
        status, headers, raw = self.http("POST", "/v1/auth/oidc/start", {"team": "beta", "invitation": invitation})
        if status == 200:
            # If checked after the issuer exchange, reuse the start helper for that route.
            wrong_cookie, _ = self.cookie(headers, "sluice_oidc_state")
            url = urlsplit(json.loads(raw)["authorization_url"])
            conn = http.client.HTTPConnection("127.0.0.1", self.issuer.server_address[1], timeout=5)
            try:
                conn.request("GET", url.path + "?" + url.query)
                response = conn.getresponse()
                response.read()
                callback = urlsplit(response.getheader("Location"))
            finally:
                conn.close()
            status, headers, _ = self.http("GET", callback.path + "?" + callback.query, cookie=wrong_cookie)
        self.assertGreaterEqual(status, 400)
        self.assertIsNone(self.cookie(headers, "sluice_session")[0])
        callback, state_cookie = self.start("alpha", invitation)
        status, _, raw = self.http("GET", callback, cookie=state_cookie)
        self.assertEqual(status, 303, raw)
        status, headers, raw = self.http("POST", "/v1/auth/oidc/start", {"team": "alpha", "invitation": invitation})
        if status == 200:
            wrong_cookie, _ = self.cookie(headers, "sluice_oidc_state")
            url = urlsplit(json.loads(raw)["authorization_url"])
            conn = http.client.HTTPConnection("127.0.0.1", self.issuer.server_address[1], timeout=5)
            try:
                conn.request("GET", url.path + "?" + url.query)
                response = conn.getresponse()
                response.read()
                callback = urlsplit(response.getheader("Location"))
            finally:
                conn.close()
            status, headers, _ = self.http("GET", callback.path + "?" + callback.query, cookie=wrong_cookie)
        self.assertGreaterEqual(status, 400)
        self.assertIsNone(self.cookie(headers, "sluice_session")[0])

    def bind_caller(self, team, member, caller):
        path = f"/admin/v1/identity/teams/{team}/members/{member}/keys/{caller}"
        self.assertEqual(self.http("PUT", path, key=OPERATOR)[0], 204)

    def issue_key(self, session, caller="a", label="local-key", ttl_days=None):
        body = {"caller": caller, "label": label}
        if ttl_days is not None:
            body["ttl_days"] = ttl_days
        status, _, raw = self.http("POST", "/v1/auth/keys", body, cookie=session)
        self.assertEqual(status, 201, raw)
        result = json.loads(raw)
        self.assertTrue(result["key"].startswith("sluice_sk_"))
        self.assertEqual((result["record"]["caller"], result["record"]["label"]), (caller, label))
        self.assertGreater(result["record"]["expires_at"], result["record"]["created_at"])
        self.assertIsNone(result["record"]["revoked_at"])
        return result["key"], result["record"]

    def key_list(self, session):
        status, _, raw = self.http("GET", "/v1/auth/keys", cookie=session)
        self.assertEqual(status, 200, raw)
        return json.loads(raw), raw.decode()

    def deny_dynamic_key(self, key):
        before = len(self.server.calls)
        status, _, _ = self.chat(key)
        self.assertEqual(status, 401)
        self.assertEqual(len(self.server.calls), before)

    def native_message(self, key):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            payload = json.dumps({"model": "chat", "max_tokens": 5, "messages": [{"role": "user", "content": "hi"}]})
            conn.request("POST", "/v1/messages", payload, {"x-api-key": key, "anthropic-version": "2023-06-01", "Content-Type": "application/json"})
            response = conn.getresponse()
            data = response.read()
            return response.status, data
        finally:
            conn.close()

    def test_canary_team_and_managed_key_audiences(self):
        self.stop_process()
        config = self.path.read_text().replace(
            'chat = [{ upstream = "provider", model = "real-model" }]',
            'chat = [{ upstream = "provider", model = "real-model" }, { upstream = "provider", model = "canary-model" }]')
        config = config.replace('[callers.a]', '[upstreams.provider.models.canary-model]\n'
                                'protocols = ["chat_completions"]\ninputs = ["text"]\n'
                                'tools = true\nstreaming = true\n[callers.a]')
        self.path.write_text(config)
        self.start_process()
        session, _ = self.complete()
        self.bind_caller("alpha", "alice", "a")
        key, _ = self.issue_key(session)
        sibling, _ = self.issue_key(session, label="sibling")
        status, _, raw = self.http("GET", "/admin/v1/status", key=OPERATOR)
        self.assertEqual(status, 200, raw)
        revision = json.loads(raw)["revision"]
        team_config = config.replace('model = "canary-model" }',
            'model = "canary-model", canary = { percent = 100, teams = ["alpha"] } }')
        status, _, raw = self.http("POST", "/admin/v1/config/apply", {"revision": revision, "toml": team_config}, key=OPERATOR)
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.chat(key)[0], 200)
        self.assertEqual(self.server.calls[-1][2]["model"], "canary-model")
        status, _, raw = self.http("GET", "/admin/v1/status", key=OPERATOR)
        self.assertEqual(status, 200, raw)
        digest = hashlib.sha256(key.encode()).hexdigest()
        key_config = config.replace('model = "canary-model" }',
            'model = "canary-model", canary = { percent = 100, keys = ["' + digest + '"] } }')
        status, _, raw = self.http("POST", "/admin/v1/config/apply", {"revision": json.loads(raw)["revision"], "toml": key_config}, key=OPERATOR)
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.chat(key)[0], 200)
        self.assertEqual(self.server.calls[-1][2]["model"], "canary-model")
        self.assertEqual(self.chat(sibling)[0], 200)
        self.assertEqual(self.server.calls[-1][2]["model"], "real-model")

    def test_managed_key_network_policy_and_revocation(self):
        session, _ = self.complete()
        self.bind_caller("alpha", "alice", "a")
        first, first_record = self.issue_key(session, label="first")
        sibling, _ = self.issue_key(session, label="second")
        self.stop_process()
        digest = hashlib.sha256(first.encode()).hexdigest()
        with self.path.open("a") as config:
            config.write('\n[[network.policies]]\nkey = "' + digest + '"\ndeny = ["127.0.0.1/32"]\n')
        self.start_process()
        before = len(self.server.calls)
        self.assertEqual(self.chat(first)[0], 403)
        self.assertEqual(len(self.server.calls), before)
        self.assertEqual(self.chat(sibling)[0], 200)
        self.assertEqual(self.http("POST", "/v1/auth/keys/" + first_record["id"] + "/revoke", cookie=session)[0], 204)
        self.assertEqual(self.chat(first)[0], 401)

    def test_self_service_key_bearer_native_independent_revoke_and_restart(self):
        self.stop_process()
        config = self.path.read_text().replace('protocols = ["chat_completions"]', 'protocols = ["chat_completions", "messages"]')
        self.path.write_text(config)
        self.server.RequestHandlerClass = NativeMessages
        self.start_process()
        session, _ = self.complete()
        self.bind_caller("alpha", "alice", "a")
        first, first_record = self.issue_key(session, label="first", ttl_days=1)
        sibling, sibling_record = self.issue_key(session, label="second", ttl_days=90)
        listing, raw = self.key_list(session)
        self.assertIn("a", listing["callers"])
        self.assertEqual({item["id"] for item in listing["data"]}, {first_record["id"], sibling_record["id"]})
        self.assertNotIn(first, raw)
        self.assertNotIn(sibling, raw)
        self.assertEqual(self.chat(first)[0], 200)
        status, raw = self.native_message(first)
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.server.calls[-1][0], "/v1/messages")
        self.assertEqual(self.chat(sibling)[0], 200)
        for invalid in (0, 91):
            status, _, _ = self.http("POST", "/v1/auth/keys", {"caller": "a", "label": "bad", "ttl_days": invalid}, cookie=session)
            self.assertEqual(status, 400)
        path = "/v1/auth/keys/" + first_record["id"] + "/revoke"
        self.assertEqual(self.http("POST", path, cookie=session)[0], 204)
        self.deny_dynamic_key(first)
        self.assertEqual(self.chat(sibling)[0], 200)
        self.assertEqual(self.chat(CALLER)[0], 200)
        self.stop_process()
        self.start_process()
        self.deny_dynamic_key(first)
        self.assertEqual(self.chat(sibling)[0], 200)
        self.assertEqual(self.chat(CALLER)[0], 200)
        listing, raw = self.key_list(session)
        self.assertNotIn(first, raw)
        self.assertNotIn(sibling, raw)
        self.assertIsNotNone(next(item for item in listing["data"] if item["id"] == first_record["id"])["revoked_at"])

    def test_self_service_keys_cannot_cross_members_or_teams(self):
        alice, _ = self.complete("alpha", "alice")
        self.bind_caller("alpha", "alice", "a")
        first, first_record = self.issue_key(alice)
        self.issuer.subject = "local-subject-bob"
        bob, _ = self.complete("beta", "bob")
        self.bind_caller("beta", "bob", "b")
        second, _ = self.issue_key(bob, caller="b")
        listing, raw = self.key_list(bob)
        self.assertNotIn("a", listing["callers"])
        self.assertNotIn(first_record["id"], raw)
        self.assertNotIn(first, raw)
        self.assertNotIn(second, raw)
        status, _, _ = self.http("POST", "/v1/auth/keys", {"caller": "a", "label": "foreign"}, cookie=bob)
        self.assertIn(status, (403, 404))
        status, _, _ = self.http("POST", "/v1/auth/keys/" + first_record["id"] + "/revoke", cookie=bob)
        self.assertIn(status, (403, 404))
        self.assertEqual(self.chat(first)[0], 200)
        self.assertEqual(self.chat(second)[0], 200)

    def test_parent_caller_and_member_revocations_disable_issued_children(self):
        alice, _ = self.complete("alpha", "alice")
        self.bind_caller("alpha", "alice", "a")
        first, _ = self.issue_key(alice, label="first")
        sibling, _ = self.issue_key(alice, label="second")
        self.assertEqual(self.chat(first)[0], 200)
        self.assertEqual(self.http("POST", "/admin/v1/identity/teams/alpha/members/alice/keys/a/revoke", key=OPERATOR)[0], 204)
        self.deny_dynamic_key(first)
        self.deny_dynamic_key(sibling)
        self.deny_dynamic_key(CALLER)
        self.issuer.subject = "local-subject-bob"
        bob, _ = self.complete("alpha", "bob")
        self.bind_caller("alpha", "bob", "b")
        bob_key, _ = self.issue_key(bob, caller="b")
        self.assertEqual(self.chat(bob_key)[0], 200)
        self.assertEqual(self.http("POST", "/admin/v1/identity/teams/alpha/members/bob/revoke", key=OPERATOR)[0], 204)
        self.deny_dynamic_key(bob_key)
        self.stop_process()
        self.start_process()
        self.deny_dynamic_key(first)
        self.deny_dynamic_key(bob_key)

    def test_team_revocation_disables_issued_children(self):
        session, _ = self.complete()
        self.bind_caller("alpha", "alice", "a")
        key, _ = self.issue_key(session)
        self.assertEqual(self.chat(key)[0], 200)
        self.assertEqual(self.http("POST", "/admin/v1/identity/teams/alpha/revoke", key=OPERATOR)[0], 204)
        self.deny_dynamic_key(key)
        self.stop_process()
        self.start_process()
        self.deny_dynamic_key(key)

    def test_manager_team_scope_and_ordinary_member_permissions(self):
        manager, _ = self.complete("alpha", "manager")
        role_path = "/admin/v1/identity/teams/alpha/members/manager/role"
        self.assertEqual(self.http("PUT", role_path, {"role": "manager"}, key=OPERATOR)[0], 204)
        status, _, raw = self.http("GET", "/v1/auth/session", cookie=manager)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["role"], "manager")
        path = "/v1/auth/team/members"
        self.assertEqual(self.http("GET", path)[0], 401)
        self.assertEqual(self.http("PUT", path + "/newbie", cookie=manager)[0], 204)
        status, _, raw = self.http("GET", path, cookie=manager)
        self.assertEqual(status, 200, raw)
        members = {member["id"]: member for member in json.loads(raw)["data"]}
        self.assertEqual((members["manager"]["role"], members["newbie"]["role"]), ("manager", "member"))
        self.assertEqual(self.http("POST", path + "/newbie/invitation", cookie=manager)[0], 201)
        # A team manager cannot use the global role assignment API.
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/alpha/members/newbie/role",
                                   {"role": "manager"}, cookie=manager)[0], 401)
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/alpha/members/chief2", key=OPERATOR)[0], 204)
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/alpha/members/chief2/role",
                                   {"role": "manager"}, key=OPERATOR)[0], 204)
        self.assertIn(self.http("POST", path + "/chief2/revoke", cookie=manager)[0], (403, 409))
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/beta", key=OPERATOR)[0], 204)
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/beta/members/external", key=OPERATOR)[0], 204)
        self.assertEqual(self.http("POST", path + "/external/invitation", cookie=manager)[0], 404)
        self.assertEqual(self.http("POST", path + "/external/revoke", cookie=manager)[0], 404)
        self.assertNotIn("external", {member["id"] for member in json.loads(self.http("GET", path, cookie=manager)[2])["data"]})
        self.issuer.subject = "local-subject-ordinary"
        member, _ = self.complete("alpha", "ordinary")
        status, _, raw = self.http("GET", "/v1/auth/session", cookie=member)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["role"], "member")
        for method, target in (("GET", path), ("PUT", path + "/other"),
                               ("POST", path + "/newbie/invitation"), ("POST", path + "/newbie/revoke")):
            self.assertEqual(self.http(method, target, cookie=member)[0], 403)
        self.assertEqual(self.http("POST", path + "/newbie/revoke", cookie=manager)[0], 204)

    def test_acr_amr_policy_invalidates_old_session_and_requires_matching_claims(self):
        old_session, _ = self.complete("alpha", "weak")
        self.assertEqual(self.http("GET", "/v1/auth/session", cookie=old_session)[0], 200)
        self.stop_process()
        original = self.path.read_text()
        marker = 'client_secret_env = "OIDC_TEST_SECRET"'
        self.assertIn(marker, original)
        self.path.write_text(original.replace(marker, marker + '\nrequired_acr = "urn:local:strong"\nrequired_amr = ["pwd", "mfa"]'))
        self.start_process()
        self.assertEqual(self.http("GET", "/v1/auth/session", cookie=old_session)[0], 401)
        self.assertEqual(self.chat(CALLER)[0], 200)
        for index, (acr, amr) in enumerate((("urn:local:weak", ["pwd", "mfa"]),
                                             ("urn:local:strong", ["pwd"]))):
            with self.subTest(acr=acr, amr=amr):
                self.issuer.subject = "policy-bad-" + str(index)
                self.issuer.acr, self.issuer.amr = acr, amr
                invitation = self.invitation("alpha", "policybad" + str(index))
                callback, state_cookie = self.start("alpha", invitation)
                status, headers, _ = self.http("GET", callback, cookie=state_cookie)
                self.assertGreaterEqual(status, 400)
                self.assertIsNone(self.cookie(headers, "sluice_session")[0])
        self.issuer.subject = "policy-good"
        self.issuer.acr, self.issuer.amr = "urn:local:strong", ["pwd", "mfa"]
        strong_session, _ = self.complete("alpha", "strong")
        status, _, raw = self.http("GET", "/v1/auth/session", cookie=strong_session)
        self.assertEqual(status, 200, raw)
        self.assertEqual((json.loads(raw)["team"], json.loads(raw)["member"]), ("alpha", "strong"))
        self.assertEqual(self.chat(CALLER)[0], 200)

    def test_revoked_team_invalidates_existing_session(self):
        session, _ = self.complete()
        self.assertEqual(self.http("POST", "/admin/v1/identity/teams/alpha/revoke", key=OPERATOR)[0], 204)
        self.assertEqual(self.http("GET", "/v1/auth/session", cookie=session)[0], 401)
        self.stop_process()
        self.start_process()
        self.assertEqual(self.http("GET", "/v1/auth/session", cookie=session)[0], 401)
        self.assertEqual(self.chat(CALLER)[0], 200)


if __name__ == "__main__":
    unittest.main()
