"""Catalog hot-reload acceptance; run after building the gateway."""
import http.client
import json
import os
import signal
import time
import unittest

from admin_api import OPERATOR
from routing_canary_trace import CanaryTrace
from usage_persistence import CALLER_A
from response_context import PersistentResponses


class CatalogReload(CanaryTrace):
    def apply_source(self, source):
        return self.admin("POST", "/admin/v1/config/apply", {
            "revision": self.status()["revision"], "toml": source,
        }, OPERATOR)

    def test_reorder_and_delete_keep_old_session_and_new_route(self):
        self.assertEqual(self.chat_with(session="old")[0], 200)
        self.assertEqual(self.server.calls[-1][2]["model"], "real-model")
        source = self.path.read_text()
        old = ('chat = [{ upstream = "provider", model = "real-model" }, '
               '{ upstream = "provider", model = "canary-model" }]')
        source = source.replace(old, 'chat = [{ upstream = "provider", model = "canary-model" }]')
        self.assertEqual(self.apply_source(source)[0], 200)
        self.assertEqual(self.chat_with(session="old")[0], 200)
        self.assertEqual(self.server.calls[-1][2]["model"], "real-model")
        self.assertEqual(self.chat_with(session="new")[0], 200)
        self.assertEqual(self.server.calls[-1][2]["model"], "canary-model")

    def test_revoke_old_session_permission_and_restore_by_rollback(self):
        self.assertEqual(self.chat_with(session="old")[0], 200)
        source = self.path.read_text().replace(
            '[models]\n', '[models]\nother = [{ upstream = "provider", model = "real-model" }]\n')
        source = source.replace('models = ["chat"]', 'models = ["other"]', 1)
        self.assertEqual(self.apply_source(source)[0], 200)
        count = len(self.server.calls)
        self.assertEqual(self.chat_with(session="old")[0], 404)
        self.assertEqual(len(self.server.calls), count)
        revision = self.status()["revision"]
        self.assertEqual(self.admin("POST", "/admin/v1/config/rollback", {"revision": revision}, OPERATOR)[0], 200)
        self.assertEqual(self.chat_with(session="old")[0], 200)

    def test_generation_limit_fails_before_disk_change(self):
        self.assertEqual(self.chat_with(session="g0")[0], 200)
        source = self.path.read_text()
        for number in range(1, 16):
            source += f"\n# generation {number}\n"
            self.assertEqual(self.apply_source(source)[0], 200)
            self.assertEqual(self.chat_with(session=f"g{number}")[0], 200)
        before = self.status()
        self.assertEqual(before["catalog_live_generations"], 16)
        self.assertEqual(self.apply_source(source)[0], 200)
        self.assertEqual(self.apply_source(source + "\n# overflow\n")[0], 503)
        self.assertEqual(self.path.read_text(), source)
        self.assertEqual(self.status()["active_revision"], before["active_revision"])

    def test_catalog_lists_and_prepare_failure(self):
        source = self.path.read_text().replace(
            '[models]\n', '[models]\nother = [{ upstream = "provider", model = "real-model" }]\n')
        source = source.replace('models = ["chat"]', 'models = ["chat", "other"]', 1)
        self.assertEqual(self.apply_source(source)[0], 200)
        for endpoint in ("/v1/models", "/v1/marketplace"):
            status, _, body = self.request("GET", endpoint)
            self.assertEqual(status, 200, body)
            self.assertIn("other", body.decode())
        before = self.status()
        invalid = source.replace('a = "USAGE_ACCOUNT_A"', 'a = "NO_SUCH_ACCOUNT_SECRET"')
        self.assertEqual(self.apply_source(invalid)[0], 400)
        self.assertEqual(self.path.read_text(), source)
        self.assertEqual(self.status()["active_revision"], before["active_revision"])

    def test_slow_body_permission_revoked_before_dispatch(self):
        body = json.dumps({"model": "chat", "messages": [{"role": "user", "content": "test"}]}).encode()
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        self.addCleanup(conn.close)
        conn.putrequest("POST", "/v1/chat/completions")
        conn.putheader("Authorization", "Bearer " + CALLER_A)
        conn.putheader("Content-Type", "application/json")
        conn.putheader("Content-Length", str(len(body)))
        conn.endheaders()
        conn.send(body[:1])
        source = self.path.read_text().replace(
            '[models]\n', '[models]\nother = [{ upstream = "provider", model = "real-model" }]\n')
        source = source.replace('models = ["chat"]', 'models = ["other"]', 1)
        self.assertEqual(self.apply_source(source)[0], 200)
        count = len(self.server.calls)
        conn.send(body[1:])
        self.assertEqual(conn.getresponse().status, 404)
        self.assertEqual(len(self.server.calls), count)

    def test_stream_keeps_old_generation_during_publish(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        self.addCleanup(conn.close)
        body = json.dumps({"model": "chat", "messages": [{"role": "user", "content": "test"}], "stream": True})
        conn.request("POST", "/v1/chat/completions", body, {
            "Authorization": "Bearer " + CALLER_A, "Content-Type": "application/json",
        })
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        self.assertTrue(self.server.first_sent.wait(3))
        source = self.path.read_text().replace('model = "canary-model" }',
            'model = "canary-model", canary = { percent = 100 } }')
        self.assertEqual(self.apply_source(source)[0], 200)
        self.assertGreaterEqual(self.status()["catalog_live_generations"], 2)
        self.assertIn(b"data:", response.readline())


class ResourceReload(PersistentResponses):
    def test_deleted_owner_never_routes_to_another_target(self):
        status, raw = self.create(store=True)
        self.assertEqual(status, 200, raw)
        public_id = json.loads(raw)["id"]
        source = self.config_path.read_text().replace(
            'chat = [{ upstream = "first", model = "real" }, { upstream = "second", model = "backup", priority = 1 }]',
            'chat = [{ upstream = "second", model = "backup", priority = 1 }]')
        self.config_path.write_text(source)
        os.kill(self.proc.pid, signal.SIGHUP)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            status, raw = self.create(store=False)
            if status == 200 and self.calls()[-1][2]["model"] == "backup":
                break
            time.sleep(0.05)
        else:
            self.fail("catalog was not reloaded")
        before = len(self.calls())
        status, _ = self.request("GET", "/v1/responses/" + public_id)
        self.assertNotEqual(status, 200)
        self.assertEqual(len(self.calls()), before)


def load_tests(loader, tests, pattern):
    suite = unittest.TestSuite(CatalogReload(name) for name in (
        "test_reorder_and_delete_keep_old_session_and_new_route",
        "test_revoke_old_session_permission_and_restore_by_rollback",
        "test_generation_limit_fails_before_disk_change",
        "test_catalog_lists_and_prepare_failure",
        "test_slow_body_permission_revoked_before_dispatch",
        "test_stream_keeps_old_generation_during_publish",
    ))
    suite.addTest(ResourceReload("test_deleted_owner_never_routes_to_another_target"))
    return suite


if __name__ == "__main__":
    unittest.main()
