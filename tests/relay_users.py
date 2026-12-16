"""Relay users and groups acceptance on one SQLite node: an operator creates a
group and a user in the admin API, the user signs up from an invitation, issues
an API key and calls only the models of their group, within the group's limits
and their wallet. Disabling the user stops keys and sessions at once.

Build first. Every credential, key, identity and database here is a synthetic test value.
"""
import json
import unittest

import admin_api as fixture
from local_authentication import FIRST_KEY, PASSWORD, LocalFixture

RELAY_KEYRING = json.dumps({"relay-1": FIRST_KEY})


class RelayUsers(LocalFixture, unittest.TestCase):
    setUp = fixture.AdminAPI.setUp
    stop_server = fixture.AdminAPI.stop_server
    stop_process = fixture.AdminAPI.stop_process
    request = fixture.AdminAPI.request

    def start_process(self):
        if not hasattr(self, "base_config"):
            # A second alias on the same upstream, outside the user's group.
            text = self.path.read_text()
            self.path.write_text(text.replace(
                'chat = [{ upstream = "provider", model = "real-model" }]\n',
                'chat = [{ upstream = "provider", model = "real-model" }]\n'
                'other = [{ upstream = "provider", model = "real-model" }]\n', 1))
        LocalFixture.start_process(self)

    def extra_config(self):
        return '''
[usage.wallet]
[usage.pricing.sales.other]
version = "retail1"
tiers = [{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }]
[relay]
keyring_env = "RELAY_TEST_KEYRING"
active_key_id = "relay-1"
settings_poll_seconds = 1
'''

    def environment_values(self):
        return dict(LocalFixture.environment_values(self), RELAY_TEST_KEYRING=RELAY_KEYRING)

    def admin(self, method, path, body=None, expect=200, key=fixture.OPERATOR):
        status, _, raw = self.http(method, path, body, key=key, origin=False)
        self.assertEqual(status, expect, raw)
        return json.loads(raw) if raw else None

    def call(self, key, model="chat"):
        status, _, raw = self.http("POST", "/v1/chat/completions",
                                   {"model": model, "messages": [{"role": "user", "content": "hi"}]},
                                   key=key, origin=False)
        return status, (json.loads(raw) if raw else None)

    def signup(self, caller):
        status, _, raw = self.http("POST", f"/admin/v1/identity/teams/public/members/{caller}/invitation",
                                   key=fixture.OPERATOR)
        self.assertEqual(status, 201, raw)
        invitation = json.loads(raw)["invitation"]
        status, headers, raw = self.http("POST", "/v1/auth/local/register",
                                         {"invitation": invitation, "password": PASSWORD})
        self.assertEqual(status, 200, raw)
        _, session = self.enroll(self.cookie(headers, "sluice_local_pending"))
        return session

    def test_operator_created_user_calls_within_group_wallet_and_limits(self):
        groups = self.admin("GET", "/admin/v1/groups", key=fixture.VIEWER)["data"]
        self.assertEqual([(g["id"], g["models"], g["is_default"]) for g in groups], [("default", ["*"], True)])
        basic = self.admin("POST", "/admin/v1/groups", {
            "id": "basic", "name": "Basic", "models": ["chat"], "requests_per_minute": 100,
            "daily_limit_micros": 50_000_000}, expect=201)
        self.admin("POST", "/admin/v1/groups", {"id": "basic", "name": "Again", "models": ["chat"]}, expect=409)
        self.admin("POST", "/admin/v1/groups", {"id": "bad", "name": "Bad", "models": ["*", "chat"]}, expect=400)
        self.admin("POST", "/admin/v1/groups", {"id": "x", "name": "X", "models": ["chat"]}, expect=403,
                   key=fixture.VIEWER)

        user = self.admin("POST", "/admin/v1/users", {
            "username": "Alice", "email": "Alice@Example.com", "group_id": "basic"}, expect=201)
        caller = user["caller"]
        self.assertRegex(caller, r"^u_[a-z2-7]{20}$")
        self.assertEqual((user["username"], user["email"], user["group_id"], user["status"]),
                         ("alice", "alice@example.com", "basic", "active"))
        self.admin("POST", "/admin/v1/users", {"username": "alice"}, expect=409)
        self.admin("POST", "/admin/v1/users", {"username": "bob", "email": "ALICE@example.com"}, expect=409)
        self.admin("POST", "/admin/v1/users", {"username": "x y"}, expect=400)
        # The relay's team is managed here, not through the generic identity API.
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/public", key=fixture.OPERATOR)[0], 409)
        listed = self.admin("GET", "/admin/v1/users?search=ALI", key=fixture.VIEWER)
        self.assertEqual([u["caller"] for u in listed["data"]], [caller])
        self.assertEqual(self.admin("GET", "/admin/v1/users?search=nobody", key=fixture.VIEWER)["data"], [])
        self.admin("GET", "/admin/v1/users?bogus=1", expect=400, key=fixture.VIEWER)

        session = self.signup(caller)
        status, _, raw = self.http("POST", "/v1/auth/keys", {"caller": caller, "label": "relay"}, session)
        self.assertEqual(status, 201, raw)
        key = json.loads(raw)["key"]
        status, _, raw = self.http("GET", "/v1/auth/keys", cookie=session)
        self.assertEqual((status, json.loads(raw)["callers"]), (200, [caller]), raw)

        # A new relay user has an empty wallet; nothing reaches the upstream.
        calls = len(self.server.calls)
        status, body = self.call(key)
        self.assertEqual((status, body["error"]["code"]), (402, "wallet_insufficient"))
        self.admin("POST", "/admin/v1/wallet/adjustments",
                   {"caller": caller, "reference": "relay-topup-1", "delta_micros": 5_000_000})
        self.assertEqual(self.call(key)[0], 200)
        self.assertEqual(len(self.server.calls), calls + 1)
        status, body = self.call(key, "other")
        self.assertEqual((status, body["error"]["code"]), (404, "model_not_found"))
        self.assertEqual(len(self.server.calls), calls + 1, "a model outside the group never reaches the upstream")
        status, _, raw = self.http("GET", "/v1/models", key=key, origin=False)
        self.assertEqual([m["id"] for m in json.loads(raw)["data"]], ["chat"])
        # The request held the site's default reservation from the user's wallet.
        # (The shared fixture's price needs cached-token counts the mock omits,
        # so the hold stays open for reconciliation instead of settling.)
        status, _, raw = self.http("GET", "/v1/wallet", key=key, origin=False)
        self.assertEqual(status, 200, raw)
        wallet = json.loads(raw)
        self.assertEqual((wallet["balance_micros"], wallet["held_micros"]), (5_000_000, 10_000))

        # Group limits apply at once on this node, from the group, not the config.
        # Two requests were admitted so far (the wallet refusal is decided after
        # admission, as for configured callers), so a limit of 3 leaves one.
        basic = self.admin("PUT", "/admin/v1/groups/basic", {
            "expected_revision": basic["revision"], "name": "Basic", "models": ["chat", "other"],
            "requests_per_minute": 3})
        self.admin("PUT", "/admin/v1/groups/basic", {
            "expected_revision": 0, "name": "Stale", "models": ["chat"]}, expect=409)
        self.assertEqual(self.call(key, "other")[0], 200)
        status, body = self.call(key)
        self.assertEqual((status, body["error"]["code"]), (429, "local_rate_limit"))
        self.admin("DELETE", f"/admin/v1/groups/basic?expected_revision={basic['revision']}", expect=409)

        # Disabling the user stops its key and its session immediately.
        current = self.admin("GET", f"/admin/v1/users/{caller}", key=fixture.VIEWER)
        disabled = self.admin("PATCH", f"/admin/v1/users/{caller}",
                              {"expected_revision": current["revision"], "status": "disabled"})
        calls = len(self.server.calls)
        self.assertEqual(self.call(key)[0], 401)
        self.assertEqual(self.session_status(session), 401)
        self.assertEqual(len(self.server.calls), calls)
        self.admin("PATCH", f"/admin/v1/users/{caller}",
                   {"expected_revision": current["revision"], "status": "active"}, expect=409)
        moved = self.admin("PATCH", f"/admin/v1/users/{caller}", {
            "expected_revision": disabled["revision"], "status": "active", "group_id": "default"})
        self.assertEqual(moved["group_id"], "default")
        self.assertEqual(self.call(key, "other")[0], 200)

        status = self.admin("GET", "/admin/v1/status", key=fixture.VIEWER)["relay"]
        self.assertEqual(status["users"], 1)
        self.assertGreaterEqual(status["directory_revision"], moved["revision"])
        # Basic is now empty and can go.
        basic = next(g for g in self.admin("GET", "/admin/v1/groups", key=fixture.VIEWER)["data"] if g["id"] == "basic")
        self.assertEqual(basic["user_count"], 0)
        self.admin("DELETE", f"/admin/v1/groups/basic?expected_revision={basic['revision']}")
        # Writes are audited without the user's email.
        self.log.flush()
        self.log.seek(0)
        text = self.log.read()
        self.assertIn("relay_user_update", text)
        self.assertNotIn("alice@example.com", text)


if __name__ == "__main__":
    unittest.main()
