"""Durable budget local HTTP acceptance. Build first: python3 tests/usage_budget.py"""
import http.client
import json
import unittest

import usage_persistence as fixtures
from usage_persistence import CALLER_A, CALLER_B, PROMPT

ADMIN = "budget-private-admin"


class UsageBudget(unittest.TestCase):
    # Reuse the isolated local server and temporary SQLite fixture without inheriting its tests.
    setUp = fixtures.UsagePersistence.setUp
    stop_server = fixtures.UsagePersistence.stop_server
    stop_process = fixtures.UsagePersistence.stop_process
    request = fixtures.UsagePersistence.request
    chat = fixtures.UsagePersistence.chat
    usage = fixtures.UsagePersistence.usage
    wait_row = fixtures.UsagePersistence.wait_row

    def start_process(self):
        if not hasattr(self, "budget_configured"):
            config = self.path.read_text()
            start = config.index('[usage.pricing.sales.chat]')
            end = config.index('[usage.pricing.costs.provider.real-model]')
            config = config[:start] + '''[usage.pricing.sales.chat]
version = "retail1"
tiers = [{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }]
''' + config[end:]
            config += '''
[usage.budget]
admin_key_env = "BUDGET_ADMIN_KEY"
[usage.budget.callers.a]
daily_limit_micros = 25
reservation_micros = 20
[usage.budget.callers.b]
daily_limit_micros = 25
reservation_micros = 20
'''
            self.path.write_text(config)
            self.budget_configured = True
        # Base fixture constructs the environment locally, so expose the admin key only
        # while spawning; restore it immediately to avoid affecting unrelated tests.
        import os
        previous = os.environ.get("BUDGET_ADMIN_KEY")
        os.environ["BUDGET_ADMIN_KEY"] = ADMIN
        try:
            fixtures.UsagePersistence.start_process(self)
        finally:
            if previous is None:
                os.environ.pop("BUDGET_ADMIN_KEY", None)
            else:
                os.environ["BUDGET_ADMIN_KEY"] = previous

    def budget(self, key=CALLER_A):
        status, _, raw = self.request("GET", "/v1/usage/budget", key=key)
        self.assertEqual(status, 200, raw)
        return json.loads(raw)

    def assert_budget(self, settled, held, unsettled, key=CALLER_A):
        stats = self.budget(key)
        self.assertEqual(tuple(stats[field] for field in ("currency", "daily_limit_micros", "reservation_micros",
                                                          "settled_micros", "held_micros", "unsettled_count")),
                         ("USD", 25, 20, settled, held, unsettled))
        return stats

    def open_stream(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        self.addCleanup(conn.close)
        body = json.dumps({"model": "chat", "messages": [{"role": "user", "content": PROMPT}], "stream": True})
        conn.request("POST", "/v1/chat/completions", body,
                     {"Authorization": "Bearer " + CALLER_A, "Content-Type": "application/json"})
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        request_id = response.getheader("x-request-id")
        self.assertTrue(response.readline().startswith(b"data:"))
        self.assertTrue(self.server.first_sent.wait(1))
        return conn, response, request_id

    def assert_exhausted(self):
        before = len(self.server.calls)
        status, _, raw = self.chat()
        self.assertEqual(status, 402, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "budget_exhausted")
        self.assertEqual(len(self.server.calls), before)

    def reconcile(self, request_id, *, key=ADMIN, amount=5, reference="invoice-001", currency="USD"):
        return self.request("POST", "/admin/usage/reconciliations",
                            {"request_id": request_id, "reference": reference, "currency": currency,
                             "amount_micros": amount}, key=key)

    def test_concurrent_reservation_blocks_extra_dispatch_and_reconciliation_survives_restart(self):
        conn, response, request_id = self.open_stream()
        self.assert_budget(0, 20, 1)
        self.assert_exhausted()
        # The other caller owns an independent allowance.
        status, headers, _ = self.chat(CALLER_B)
        self.assertEqual(status, 200)
        self.wait_row(headers["x-request-id"], CALLER_B)
        self.assert_budget(5, 0, 0, CALLER_B)
        response.close()
        conn.close()
        self.assertTrue(self.server.disconnected.wait(5))
        self.wait_row(request_id)
        self.stop_process()
        self.start_process()
        self.assert_budget(0, 20, 1)
        self.assert_exhausted()
        before = len(self.server.calls)
        self.assertEqual(self.reconcile(request_id, key=CALLER_A)[0], 401)
        self.assertEqual(self.reconcile(request_id, key=None)[0], 401)
        self.assertEqual(len(self.server.calls), before)
        self.assertEqual(self.reconcile(request_id)[0], 200)
        stats = self.assert_budget(5, 0, 0)
        self.assertEqual(self.reconcile(request_id)[0], 200)
        self.assertEqual(self.budget(), stats)
        self.assertEqual(self.reconcile(request_id, amount=6)[0], 409)
        self.assertEqual(self.budget(), stats)
        self.stop_process()
        self.start_process()
        self.assertEqual(self.budget(), stats)
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual(len(self.server.calls), before + 1)

    def test_known_settlement_releases_reservation_to_actual_charge(self):
        status, headers, _ = self.chat()
        self.assertEqual(status, 200)
        self.wait_row(headers["x-request-id"])
        self.assert_budget(5, 0, 0)
        # A 20-micro reservation settles to five micros, leaving exactly 20 available.
        status, headers, _ = self.chat()
        self.assertEqual(status, 200)
        self.wait_row(headers["x-request-id"])
        self.assert_budget(10, 0, 0)
        self.assert_exhausted()
        self.assertEqual(len(self.server.calls), 2)

    def test_missing_usage_remains_reserved_through_restart_until_reconciled(self):
        self.server.omit_usage = True
        status, headers, raw = self.chat()
        self.assertEqual(status, 200, raw)
        request_id = headers["x-request-id"]
        row = self.wait_row(request_id)
        self.assertIsNone(row["charge"]["amount_micros"])
        self.assert_budget(0, 20, 1)
        self.assert_exhausted()
        self.stop_process()
        self.start_process()
        self.assert_exhausted()
        self.assertEqual(self.reconcile(request_id, amount=5, reference="missing-usage")[0], 200)
        self.assert_budget(5, 0, 0)
        self.server.omit_usage = False
        self.assertEqual(self.chat()[0], 200)

    def test_budget_read_is_authenticated_and_scoped(self):
        self.assertEqual(self.request("GET", "/v1/usage/budget", key=None)[0], 401)
        self.assert_budget(0, 0, 0, CALLER_A)
        self.assert_budget(0, 0, 0, CALLER_B)
        status, headers, _ = self.chat(CALLER_A)
        self.assertEqual(status, 200)
        self.wait_row(headers["x-request-id"], CALLER_A)
        self.assert_budget(5, 0, 0, CALLER_A)
        self.assert_budget(0, 0, 0, CALLER_B)


if __name__ == "__main__":
    unittest.main()
