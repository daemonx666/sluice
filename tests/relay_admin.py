"""Relay site accounts in the admin console on one SQLite node: the first root
is created through the one-time setup wizard, signs in with a username and a
TOTP code, and uses the admin API with its session. Writes need the site's
origin and a recent sign-in; an `admin` role cannot touch settings or roles,
and a revoked role stops working at once. Setup closes for good afterwards.

Build first. Every credential, key, identity and database here is a synthetic test value.
"""
import json
import unittest

import admin_api as fixture
from local_authentication import PASSWORD
import relay_users


class RelayAdmin(relay_users.RelayUsers):
    # Shares the relay fixture; the user/group flow runs in relay_users.py.
    test_operator_created_user_calls_within_group_wallet_and_limits = None

    def setup_token(self):
        tokens = []
        for line in self.log_text().splitlines():
            if line.startswith("{"):
                fields = json.loads(line).get("fields", {})
                if fields.get("event") == "relay_setup_token":
                    tokens.append(fields["token"])
        self.assertEqual(len(tokens), 1)
        return tokens[0]

    def console(self, method, path, session, body=None, origin=True, expect=200):
        status, _, raw = self.http(method, path, body, cookie=session, origin=origin)
        self.assertEqual(status, expect, raw)
        return json.loads(raw) if raw else None

    def login(self, login, secret, password=PASSWORD):
        status, headers, raw = self.http("POST", "/v1/auth/local/login", {"login": login, "password": password})
        self.assertEqual(status, 200, raw)
        return self.verify_totp(self.cookie(headers, "sluice_local_pending"), secret)

    def test_setup_wizard_root_session_and_site_roles(self):
        status, headers, raw = self.http("GET", "/setup", origin=False)
        self.assertEqual(status, 200, raw)
        self.assertIn("script-src 'self'", dict((k.lower(), v) for k, v in headers)["content-security-policy"])
        self.assertEqual(self.http("GET", "/admin/v1/status", origin=False)[0], 401)

        token = self.setup_token()
        self.assertEqual(self.code(self.http("POST", "/v1/setup", {"token": "wrong", "username": "root"})[2]),
                         "invalid_setup_token")
        status, _, raw = self.http("POST", "/v1/setup", {"token": token, "username": "root"}, origin=False)
        self.assertEqual((status, self.code(raw)), (403, "invalid_origin"))
        status, _, raw = self.http("POST", "/v1/setup", {"token": token, "username": "Root",
                                                         "email": "Root@Example.com"})
        self.assertEqual(status, 201, raw)
        created = json.loads(raw)
        root = created["caller"]
        self.assertEqual(created["username"], "root")
        # Until the root has a second factor the same request resumes setup.
        status, _, raw = self.http("POST", "/v1/setup", {"token": token, "username": "root"})
        self.assertEqual((status, json.loads(raw)["caller"]), (201, root), raw)
        status, headers, raw = self.http("POST", "/v1/auth/local/register",
                                         {"invitation": json.loads(raw)["invitation"], "password": PASSWORD})
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.http("GET", "/setup", origin=False)[0], 200, "a password alone does not finish setup")
        secret, session = self.enroll(self.cookie(headers, "sluice_local_pending"))

        # Setup is closed now, for the page and the API.
        self.assertEqual(self.http("GET", "/setup", origin=False)[0], 404)
        status, _, raw = self.http("POST", "/v1/setup", {"token": token, "username": "second"})
        self.assertEqual((status, self.code(raw)), (404, "setup_closed"))

        status = self.console("GET", "/admin/v1/status", session, origin=False)["admin"]
        self.assertEqual((status["id"], status["role"], status["site_role"]), (f"user:{root}", "operator", "root"))
        self.assertIn("settings", status["write_scopes"])
        self.assertNotIn("deployment", status["write_scopes"])

        # Username and email both sign in, case-insensitively; unknown names fail like a wrong password.
        session = self.login("ROOT", secret)
        self.assertIsNotNone(self.login("root@example.com", secret))
        for login in ("nobody", "nobody@example.com"):
            status, _, raw = self.http("POST", "/v1/auth/local/login", {"login": login, "password": PASSWORD})
            self.assertEqual(status, 401, raw)
        status, _, raw = self.http("POST", "/v1/auth/local/login", {"login": "root", "password": "wrong-password-0000"})
        self.assertEqual(status, 401, raw)

        # Writes need the site's origin and a sign-in within five minutes.
        group = {"id": "staff", "name": "Staff", "models": ["chat"]}
        status = self.console("POST", "/admin/v1/groups", session, group, origin=False, expect=403)
        self.assertEqual(status["error"]["code"], "invalid_admin_origin")
        self.console("POST", "/admin/v1/groups", session, group, expect=201)
        self.console("GET", "/admin/v1/settings", session)
        stale = self.login("root", secret)
        self.age_session(stale)
        status = self.console("POST", "/admin/v1/groups", stale, {"id": "late", "name": "Late", "models": ["chat"]},
                              expect=403)
        self.assertEqual(status["error"]["code"], "recent_authentication_required")
        self.console("GET", "/admin/v1/groups", stale)

        # A root grants the admin role; an admin manages ordinary users only.
        ops = self.console("POST", "/admin/v1/users", session, {"username": "ops", "site_role": "admin"}, expect=201)
        ops_session = self.signup(ops["caller"])
        status = self.console("GET", "/admin/v1/status", ops_session, origin=False)["admin"]
        self.assertEqual(status["site_role"], "admin")
        self.assertNotIn("settings", status["write_scopes"])
        status = self.console("PUT", "/admin/v1/settings", ops_session, {}, expect=403)
        self.assertEqual(status["error"]["code"], "insufficient_admin_scope")
        carol = self.console("POST", "/admin/v1/users", ops_session, {"username": "carol"}, expect=201)
        status = self.console("POST", "/admin/v1/users", ops_session, {"username": "eve", "site_role": "admin"},
                              expect=403)
        self.assertEqual(status["error"]["code"], "root_required")
        current = self.console("GET", f"/admin/v1/users/{root}", ops_session)
        status = self.console("PATCH", f"/admin/v1/users/{root}", ops_session,
                              {"expected_revision": current["revision"], "status": "disabled"}, expect=403)
        self.assertEqual(status["error"]["code"], "root_required")
        status = self.console("PATCH", f"/admin/v1/users/{carol['caller']}", ops_session,
                              {"expected_revision": carol["revision"], "site_role": "admin"}, expect=403)
        self.assertEqual(status["error"]["code"], "root_required")
        self.console("PATCH", f"/admin/v1/users/{carol['caller']}", ops_session,
                     {"expected_revision": carol["revision"], "group_id": "staff"})

        # Invitations and recovery tokens hand over an account, so an admin may
        # issue them only for users without a site role; the relay team has no managers.
        for action in ("invitation", "recovery"):
            status = self.console("POST", f"/admin/v1/identity/teams/public/members/{root}/{action}", ops_session,
                                  expect=403)
            self.assertEqual(status["error"]["code"], "root_required")
        dave = self.console("POST", "/admin/v1/users", ops_session, {"username": "dave"}, expect=201)
        self.console("POST", f"/admin/v1/identity/teams/public/members/{dave['caller']}/invitation", ops_session,
                     expect=201)
        status = self.console("PUT", f"/admin/v1/identity/teams/public/members/{dave['caller']}/role", session,
                              {"role": "manager"}, expect=409)
        self.assertEqual(status["error"]["code"], "relay_team_managed")

        # A user without a site role has no console access.
        carol_session = self.signup(carol["caller"])
        self.assertEqual(self.http("GET", "/admin/v1/status", cookie=carol_session, origin=False)[0], 401)
        # An admin key keeps working next to sessions and ignores the cookie.
        status = self.admin("GET", "/admin/v1/status", key=fixture.VIEWER)
        self.assertEqual(status["admin"]["id"], "reader")

        # Revoking the role stops the admin's session at once.
        current = self.console("GET", f"/admin/v1/users/{ops['caller']}", session)
        self.console("PATCH", f"/admin/v1/users/{ops['caller']}", session,
                     {"expected_revision": current["revision"], "site_role": None})
        self.assertEqual(self.http("GET", "/admin/v1/status", cookie=ops_session, origin=False)[0], 401)

        # The last root can be neither demoted nor disabled.
        current = self.console("GET", f"/admin/v1/users/{root}", session)
        status = self.console("PATCH", f"/admin/v1/users/{root}", session,
                              {"expected_revision": current["revision"], "site_role": None}, expect=409)
        self.assertEqual(status["error"]["code"], "last_root")

        # Session writes are audited under the caller ID, never the username or email.
        records = [json.loads(line).get("fields", {}) for line in self.log_text().splitlines() if line.startswith("{")]
        actions = {(r.get("actor"), r.get("action"), r.get("result")) for r in records if r.get("event") == "admin_action"}
        self.assertIn((f"user:{root}", "relay_group_create", "success"), actions)
        self.assertIn((f"user:{ops['caller']}", "relay_user_create", "success"), actions)
        self.assertIn(("setup", "relay_setup_root", "success"), actions)
        self.assertNotIn("root@example.com", self.log_text())


if __name__ == "__main__":
    unittest.main()
