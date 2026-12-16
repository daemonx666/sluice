"""Relay site settings on one SQLite node: validated and revisioned edits, a
public view without secrets, secret settings sealed with the relay keyring
(never stored, returned or logged in plain text), and keyring rotation after
which the old key can be removed.

Build first. Every credential, key, identity and database here is a synthetic test value.
"""
import json
import sqlite3
import unittest

import admin_api as fixture
import relay_users
from local_authentication import FIRST_KEY, SECOND_KEY

SECRET = "turnstile-local-secret-9876"


class RelaySettings(relay_users.RelayUsers):
    test_operator_created_user_calls_within_group_wallet_and_limits = None
    relay_keys = {"relay-1": FIRST_KEY}
    relay_active = "relay-1"

    def extra_config(self):
        return relay_users.RelayUsers.extra_config(self).replace(
            'active_key_id = "relay-1"', f'active_key_id = "{self.relay_active}"')

    def environment_values(self):
        return dict(relay_users.RelayUsers.environment_values(self), RELAY_TEST_KEYRING=json.dumps(self.relay_keys))

    def stored(self):
        with sqlite3.connect(self.db, timeout=10) as db:
            return db.execute("SELECT key, value_json, secret_key_id, secret_ciphertext FROM site_settings").fetchall()

    def update(self, body, expect=200, key=fixture.OPERATOR):
        return self.admin("PUT", "/admin/v1/settings", body, expect=expect, key=key)

    def test_settings_are_revisioned_public_view_hides_secrets_and_rotation_drops_old_key(self):
        status, _, raw = self.http("GET", "/v1/site", origin=False)
        self.assertEqual(status, 200, raw)
        public = json.loads(raw)["settings"]
        self.assertEqual((public["site.name"], public["registration.mode"], public["turnstile.site_key"]),
                         ("Sluice", "closed", ""))
        for hidden in ("turnstile.secret_key", "billing.reservation_micros", "registration.email_domains_allow"):
            self.assertNotIn(hidden, public)

        current = self.admin("GET", "/admin/v1/settings", key=fixture.VIEWER)
        revision = current["revision"]
        self.assertFalse(current["settings"]["turnstile.secret_key"]["configured"])
        self.update({"expected_revision": revision, "values": {"site.name": "Relay"}}, 403, fixture.VIEWER)
        self.update({"expected_revision": revision, "values": {"registration.mode": "maybe"}}, 400)
        self.update({"expected_revision": revision, "values": {"no.such.key": 1}}, 400)
        self.update({"expected_revision": revision, "values": {"turnstile.secret_key": SECRET}}, 400)
        self.update({"expected_revision": revision + 1, "values": {"site.name": "Relay"}}, 409)

        self.update({"expected_revision": revision, "values": {
            "site.name": "Relay", "registration.mode": "open",
            "registration.email_domains_allow": ["Example.com", "example.com"]},
            "secrets": {"turnstile.secret_key": SECRET}})
        current = self.admin("GET", "/admin/v1/settings", key=fixture.VIEWER)
        settings = current["settings"]
        self.assertGreater(current["revision"], revision)
        self.assertEqual(settings["registration.email_domains_allow"]["value"], ["example.com"])
        self.assertEqual((settings["turnstile.secret_key"]["configured"], settings["turnstile.secret_key"]["last4"]),
                         (True, "9876"))
        self.assertEqual(settings["site.name"]["updated_by"], "writer")
        self.assertNotIn(SECRET, json.dumps(current))
        self.assertEqual(json.loads(self.http("GET", "/v1/site", origin=False)[2])["settings"]["site.name"], "Relay")
        self.update({"expected_revision": revision, "values": {"site.name": "Stale"}}, 409)

        # Only ciphertext is stored; nothing logs the plain text.
        rows = {key: (value, key_id, ciphertext) for key, value, key_id, ciphertext in self.stored()}
        self.assertEqual(rows["turnstile.secret_key"][:2], (None, "relay-1"))
        self.assertNotIn(SECRET.encode(), rows["turnstile.secret_key"][2])
        self.assertNotIn(SECRET, json.dumps([[k, v] for k, (v, _, _) in rows.items()]))
        self.assertNotIn(SECRET, self.log_text())

        # Add a second key, rotate every secret to it, then drop the first key.
        self.relay_keys, self.relay_active = {"relay-1": FIRST_KEY, "relay-2": SECOND_KEY}, "relay-2"
        self.restart()
        rotated = self.admin("POST", "/admin/v1/settings/keyring/rotate")
        self.assertEqual((rotated["resealed"], rotated["active_key_id"]), (1, "relay-2"))
        self.assertEqual({key_id for _, _, key_id, ciphertext in self.stored() if ciphertext}, {"relay-2"})
        self.admin("POST", "/admin/v1/settings/keyring/rotate", key=fixture.VIEWER, expect=403)
        self.relay_keys = {"relay-2": SECOND_KEY}
        self.restart()  # startup opens every stored secret, so this fails if any still needs relay-1
        self.assertEqual(self.admin("POST", "/admin/v1/settings/keyring/rotate")["resealed"], 0)
        current = self.admin("GET", "/admin/v1/settings", key=fixture.VIEWER)
        self.assertEqual(current["settings"]["turnstile.secret_key"]["last4"], "9876")

        # Clearing removes the stored secret.
        self.update({"expected_revision": current["revision"], "clear": ["turnstile.secret_key"]})
        current = self.admin("GET", "/admin/v1/settings", key=fixture.VIEWER)
        self.assertFalse(current["settings"]["turnstile.secret_key"]["configured"])
        self.assertNotIn("turnstile.secret_key", [key for key, *_ in self.stored()])
        self.assertNotIn(SECRET, self.log_text())


if __name__ == "__main__":
    unittest.main()
