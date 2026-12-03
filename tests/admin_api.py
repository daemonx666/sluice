"""Local administrator API acceptance. Build first: python3 tests/admin_api.py"""
import json
import os
import time
import unittest

from usage_persistence import ACCOUNT_A, ACCOUNT_B, CALLER_A, CALLER_B, UsagePersistence

VIEWER = "management-private-viewer"
OPERATOR = "management-private-operator"


class AdminAPI(unittest.TestCase):
    # The shared fixture starts a local mock upstream and uses an isolated scratch database.
    setUp = UsagePersistence.setUp
    stop_server = UsagePersistence.stop_server
    stop_process = UsagePersistence.stop_process
    request = UsagePersistence.request
    chat = UsagePersistence.chat
    usage = UsagePersistence.usage
    wait_row = UsagePersistence.wait_row

    def start_process(self):
        if not hasattr(self, "management_configured"):
            config = self.path.read_text().replace('b = "USAGE_ACCOUNT_B"\n', '')
            config += '''
[management.admins.reader]
role = "viewer"
key_env = "MANAGEMENT_VIEWER_KEY"
[management.admins.writer]
role = "operator"
key_env = "MANAGEMENT_OPERATOR_KEY"
'''
            self.path.write_text(config)
            self.management_configured = True
        previous = {key: os.environ.get(key) for key in ("MANAGEMENT_VIEWER_KEY", "MANAGEMENT_OPERATOR_KEY")}
        os.environ["MANAGEMENT_VIEWER_KEY"] = VIEWER
        os.environ["MANAGEMENT_OPERATOR_KEY"] = OPERATOR
        try:
            UsagePersistence.start_process(self)
        finally:
            for key, value in previous.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value

    def admin(self, method, path, body=None, key=VIEWER):
        return self.request(method, path, body, key)

    def status(self, key=VIEWER):
        status, _, raw = self.admin("GET", "/admin/v1/status", key=key)
        self.assertEqual(status, 200, raw)
        result = json.loads(raw)
        for field in ("revision", "models", "accounts", "callers"):
            self.assertIn(field, result)
        self.assertTrue(result["revision"])
        return result

    def assert_live_account(self, key):
        before = len(self.server.calls)
        status, _, raw = self.chat()
        self.assertEqual(status, 200, raw)
        self.assertEqual(len(self.server.calls), before + 1)
        self.assertEqual(self.server.calls[-1][1], "Bearer " + key)

    def test_auth_roles_and_scoped_admin_usage(self):
        self.assertEqual(self.admin("GET", "/admin/v1/status", key=None)[0], 401)
        self.assertEqual(self.admin("GET", "/admin/v1/status", key=CALLER_A)[0], 401)
        snapshot = self.status()
        original = self.path.read_text()
        payload = {"revision": snapshot["revision"], "toml": original}
        for route in ("preview", "apply"):
            self.assertEqual(self.admin("POST", "/admin/v1/config/" + route, payload)[0], 403)
        self.assertEqual(self.admin("POST", "/admin/v1/config/rollback", {"revision": snapshot["revision"]})[0], 403)
        self.assertEqual(self.path.read_text(), original)
        status, headers, raw = self.chat(CALLER_A)
        self.assertEqual(status, 200, raw)
        self.wait_row(headers["x-request-id"], CALLER_A)
        status, _, raw = self.admin("GET", "/admin/v1/usage?caller=a")
        self.assertEqual(status, 200, raw)
        self.assertIn(headers["x-request-id"], raw.decode())
        self.assertEqual(self.admin("GET", "/admin/v1/usage?caller=a", key=CALLER_B)[0], 401)
        self.assertNotIn(VIEWER, json.dumps(snapshot))
        self.assertNotIn(OPERATOR, json.dumps(snapshot))
        self.assertNotIn(str(self.path), json.dumps(snapshot))
        self.assertNotIn(str(self.db), json.dumps(snapshot))

    def test_preview_apply_stale_invalid_and_rollback_with_restart(self):
        original = self.path.read_text()
        initial = self.status()
        revision = initial["revision"]
        changed = original.replace('a = "USAGE_ACCOUNT_A"', 'b = "USAGE_ACCOUNT_B"')
        self.assertNotEqual(changed, original)
        payload = {"revision": revision, "toml": changed}
        status, _, raw = self.admin("POST", "/admin/v1/config/preview", payload, OPERATOR)
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.path.read_text(), original)
        self.assertEqual(self.status()["revision"], revision)
        self.assert_live_account(ACCOUNT_A)
        status, _, raw = self.admin("POST", "/admin/v1/config/apply", payload, OPERATOR)
        self.assertEqual(status, 200, raw)
        applied = json.loads(raw)
        current = self.status()["revision"]
        self.assertEqual(applied["revision"], current)
        self.assertIn("restart_required", applied)
        self.assertNotEqual(current, revision)
        self.assertEqual(self.path.read_text(), changed)
        self.assert_live_account(ACCOUNT_B)
        for route in ("preview", "apply"):
            status, _, _ = self.admin("POST", "/admin/v1/config/" + route, payload, OPERATOR)
            self.assertEqual(status, 409)
        invalid = {"revision": current, "toml": "invalid = ["}
        nonaccount = {"revision": current, "toml": changed.replace('currency = "USD"', 'currency = "EUR"')}
        self.assertNotEqual(nonaccount["toml"], changed)
        for candidate, preview_status, apply_status in ((invalid, 400, 400), (nonaccount, 200, 409)):
            for route, expected_status in (("preview", preview_status), ("apply", apply_status)):
                status, _, raw = self.admin("POST", "/admin/v1/config/" + route, candidate, OPERATOR)
                self.assertEqual(status, expected_status, raw)
                if status == 200:
                    self.assertTrue(json.loads(raw)["restart_required"])
                self.assertEqual(self.path.read_text(), changed)
                self.assertEqual(self.status()["revision"], current)
        self.assertEqual(self.admin("POST", "/admin/v1/config/rollback", {"revision": revision}, OPERATOR)[0], 409)
        self.assert_live_account(ACCOUNT_B)
        self.stop_process()
        self.start_process()
        self.assertEqual(self.status()["revision"], current)
        self.assert_live_account(ACCOUNT_B)
        status, _, raw = self.admin("POST", "/admin/v1/config/rollback", {"revision": current}, OPERATOR)
        self.assertEqual(status, 200, raw)
        rolled_back = json.loads(raw)
        self.assertEqual(rolled_back["revision"], self.status()["revision"])
        self.assertIn("restart_required", rolled_back)
        self.assertEqual(self.path.read_text(), original)
        self.assert_live_account(ACCOUNT_A)
        self.stop_process()
        self.start_process()
        self.assert_live_account(ACCOUNT_A)

    def test_stage_model_routes_and_rollback_across_restarts(self):
        original = self.path.read_text()
        missing_profile = original.replace('model = "real-model"', 'model = "changed-model"')
        staged = missing_profile.replace("[upstreams.provider.models.real-model]", "[upstreams.provider.models.changed-model]")
        self.assertNotEqual(original, staged)
        initial = self.status()
        self.assertEqual(initial["active_revision"], initial["revision"])
        self.assertFalse(initial["config_pending"])
        original_revision = initial["revision"]
        stage_path = "/admin/v1/config/stage"
        rollback_path = "/admin/v1/config/rollback"
        body = {"revision": original_revision, "toml": staged}
        self.assertEqual(self.admin("POST", stage_path, body, VIEWER)[0], 403)
        self.assertEqual(self.admin("POST", stage_path, {"revision": original_revision, "toml": missing_profile}, OPERATOR)[0], 400)
        self.assertEqual(self.admin("POST", stage_path, {"revision": original_revision, "toml": original}, OPERATOR)[0], 400)
        outside_scope = {"revision": original_revision, "toml": staged.replace('currency = "USD"', 'currency = "EUR"')}
        self.assertEqual(self.admin("POST", stage_path, outside_scope, OPERATOR)[0], 409)
        status, _, raw = self.admin("POST", "/admin/v1/config/preview", body, OPERATOR)
        self.assertEqual(status, 200, raw)
        self.assertTrue(json.loads(raw)["can_stage"])
        self.assertEqual(self.admin("POST", "/admin/v1/config/apply", body, OPERATOR)[0], 409)
        self.assertEqual(self.path.read_text(), original)
        status, _, raw = self.admin("POST", stage_path, body, OPERATOR)
        self.assertEqual(status, 200, raw)
        self.assertTrue(json.loads(raw)["restart_required"])
        stored_revision = json.loads(raw)["revision"]
        pending = self.status()
        self.assertEqual(pending["revision"], stored_revision)
        self.assertEqual(pending["active_revision"], original_revision)
        self.assertTrue(pending["config_pending"])
        self.assertEqual(self.path.read_text(), staged)
        self.assertEqual(self.admin("POST", stage_path, body, OPERATOR)[0], 409)
        self.assert_live_account(ACCOUNT_A)
        self.assertEqual(self.server.calls[-1][2]["model"], "real-model")
        self.stop_process()
        self.start_process()
        self.assertFalse(self.status()["config_pending"])
        self.assertEqual(self.status()["active_revision"], stored_revision)
        self.assert_live_account(ACCOUNT_A)
        self.assertEqual(self.server.calls[-1][2]["model"], "changed-model")
        self.assertEqual(self.admin("POST", rollback_path, {"revision": stored_revision}, OPERATOR)[0], 409)
        rollback = {"revision": stored_revision, "allow_stage": True}
        self.assertEqual(self.admin("POST", rollback_path, rollback, OPERATOR)[0], 200)
        self.assertTrue(self.status()["config_pending"])
        self.assertEqual(self.path.read_text(), original)
        self.assert_live_account(ACCOUNT_A)
        self.assertEqual(self.server.calls[-1][2]["model"], "changed-model")
        self.stop_process()
        self.start_process()
        self.assertFalse(self.status()["config_pending"])
        self.assert_live_account(ACCOUNT_A)
        self.assertEqual(self.server.calls[-1][2]["model"], "real-model")

    def test_metrics_without_distributed_traffic_omit_cluster_and_expose_fixed_zero_reasons(self):
        self.assertEqual(self.admin("GET", "/admin/v1/metrics", key=None)[0], 401)
        status, _, raw = self.admin("GET", "/admin/v1/metrics")
        self.assertEqual(status, 200, raw)
        metrics = raw.decode()
        for name in ("sluice_cluster_state_available", "sluice_cluster_config_drift", "sluice_cluster_active_nodes"):
            self.assertNotIn(name, metrics)
        samples = [line for line in metrics.splitlines() if line.startswith("sluice_upstream_accounts_problem{")]
        reasons = ("credential_rejected", "quota_exhausted", "probe_unhealthy", "qualification_blocked")
        self.assertCountEqual(samples, [f'sluice_upstream_accounts_problem{{reason="{reason}"}} 0' for reason in reasons])
        for secret in (VIEWER, OPERATOR, CALLER_A, CALLER_B, ACCOUNT_A, ACCOUNT_B):
            self.assertNotIn(secret, metrics)

    def test_management_audit_and_redaction(self):
        current = self.status(OPERATOR)["revision"]
        original = self.path.read_text()
        status, _, raw = self.admin("POST", "/admin/v1/config/preview", {"revision": current, "toml": original}, OPERATOR)
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.admin("POST", "/admin/v1/config/apply", {"revision": current, "toml": original}, VIEWER)[0], 403)
        deadline = time.monotonic() + 3
        records = []
        while time.monotonic() < deadline:
            self.log.flush()
            self.log.seek(0)
            text = self.log.read()
            records = [json.loads(line).get("fields", {}) for line in text.splitlines() if line.startswith("{")]
            audit = [item for item in records if item.get("event") == "admin_action" and item.get("actor") and item.get("action") and item.get("result") and item.get("request_id")]
            if any(item.get("actor") == "writer" for item in audit) and any(item.get("actor") == "reader" for item in audit):
                break
            time.sleep(0.02)
        self.assertTrue(any(item.get("actor") == "writer" and item.get("action") == "preview" for item in audit), audit)
        self.assertTrue(any(item.get("actor") == "reader" and item.get("action") == "apply" for item in audit), audit)
        for secret in (VIEWER, OPERATOR, CALLER_A, CALLER_B, ACCOUNT_A, ACCOUNT_B, str(self.path), str(self.db)):
            self.assertNotIn(secret, text)
            self.assertNotIn(secret, raw.decode())


if __name__ == "__main__":
    unittest.main()
