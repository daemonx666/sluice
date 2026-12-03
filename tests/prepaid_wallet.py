"""Local prepaid wallet HTTP acceptance using the isolated usage fixture."""
import concurrent.futures
import http.client
import json
import os
import threading
import unittest
from urllib.parse import urlencode

import usage_persistence as fixture

CALLER_A, CALLER_B = fixture.CALLER_A, fixture.CALLER_B
CALLER_C = "wallet-private-unconfigured-caller"
VIEWER = "wallet-private-viewer"
OPERATOR = "wallet-private-operator"
BUDGET_ADMIN = "wallet-private-reconciliation-admin"


class PrepaidWallet(unittest.TestCase):
    setUp = fixture.UsagePersistence.setUp
    stop_server = fixture.UsagePersistence.stop_server
    stop_process = fixture.UsagePersistence.stop_process
    request = fixture.UsagePersistence.request
    chat = fixture.UsagePersistence.chat
    usage = fixture.UsagePersistence.usage
    wait_row = fixture.UsagePersistence.wait_row

    def start_process(self):
        if not hasattr(self, "wallet_configured"):
            config = self.path.read_text()
            start = config.index("[usage.pricing.sales.chat]")
            end = config.index("[usage.pricing.costs.provider.real-model]")
            config = config[:start] + '''[usage.pricing.sales.chat]
version = "wallet-price"
tiers = [{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }]
''' + config[end:]
            config += '''
[usage.wallet]
callers = ["a", "b"]
[usage.budget]
admin_key_env = "WALLET_BUDGET_ADMIN"
[usage.budget.callers.a]
daily_limit_micros = 100
reservation_micros = 20
[usage.budget.callers.b]
daily_limit_micros = 100
reservation_micros = 20
[management.admins.reader]
role = "viewer"
key_env = "WALLET_VIEWER"
[management.admins.writer]
role = "operator"
key_env = "WALLET_OPERATOR"
[callers.c]
key_env = "WALLET_CALLER_C"
models = ["chat"]
'''
            if self._testMethodName == "test_daily_checkin_is_scoped_and_idempotent_across_restart":
                config = config.replace("[usage.wallet]", "[usage.wallet]\ndaily_checkin_micros = 25")
            self.path.write_text(config)
            self.wallet_configured = True
        values = {"WALLET_BUDGET_ADMIN": BUDGET_ADMIN, "WALLET_VIEWER": VIEWER,
                  "WALLET_OPERATOR": OPERATOR, "WALLET_CALLER_C": CALLER_C}
        previous = {key: os.environ.get(key) for key in values}
        os.environ.update(values)
        try:
            fixture.UsagePersistence.start_process(self)
        finally:
            for key, value in previous.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value

    def wallet(self, key=CALLER_A):
        status, _, raw = self.request("GET", "/v1/wallet", key=key)
        self.assertEqual(status, 200, raw)
        return json.loads(raw)

    def assert_wallet(self, balance, held, key=CALLER_A):
        row = self.wallet(key)
        self.assertEqual((row["currency"], row["balance_micros"], row["held_micros"], row["available_micros"]),
                         ("USD", balance, held, balance - held))
        self.assertIsInstance(row["data"], list)
        return row

    def adjustment(self, caller="a", reference="credit-a", delta=30, key=OPERATOR):
        return self.request("POST", "/admin/v1/wallet/adjustments",
                            {"caller": caller, "reference": reference, "delta_micros": delta}, key)

    def reconcile(self, request_id, reference="reconcile-a", amount=5):
        return self.request("POST", "/admin/usage/reconciliations",
                            {"request_id": request_id, "reference": reference, "currency": "USD", "amount_micros": amount}, BUDGET_ADMIN)

    def assert_insufficient(self, key=CALLER_A):
        before = len(self.server.calls)
        status, _, raw = self.chat(key)
        self.assertEqual(status, 402, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "wallet_insufficient")
        self.assertEqual(len(self.server.calls), before)

    def open_stream(self, barrier=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        self.addCleanup(conn.close)
        body = json.dumps({"model": "chat", "messages": [{"role": "user", "content": fixture.PROMPT}], "stream": True})
        if barrier is not None:
            barrier.wait(timeout=5)
        conn.request("POST", "/v1/chat/completions", body,
                     {"Authorization": "Bearer " + CALLER_A, "Content-Type": "application/json"})
        response = conn.getresponse()
        return conn, response

    def test_daily_checkin_is_scoped_and_idempotent_across_restart(self):
        endpoint = "/v1/wallet/check-in"
        self.assertEqual(self.request("POST", endpoint, key=None)[0], 401)
        self.assertEqual(self.request("POST", endpoint, key=CALLER_C)[0], 404)
        self.assertEqual(self.wallet(CALLER_A)["daily_checkin_micros"], 25)
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            replies = list(pool.map(lambda _: self.request("POST", endpoint, key=CALLER_A), range(6)))
        for status, _, raw in replies:
            self.assertEqual(status, 200, raw)
        entries = [json.loads(reply[2]) for reply in replies]
        self.assertTrue(all(entry == entries[0] for entry in entries))
        self.assertEqual(entries[0]["kind"], "daily_checkin")
        self.assert_wallet(25, 0)
        self.assert_wallet(0, 0, CALLER_B)
        status, _, raw = self.request("POST", endpoint, key=CALLER_B)
        self.assertEqual(status, 200, raw)
        self.assertNotEqual(json.loads(raw)["reference"], entries[0]["reference"])
        self.stop_process()
        self.start_process()
        self.assertEqual(json.loads(self.request("POST", endpoint, key=CALLER_A)[2]), entries[0])
        self.assert_wallet(25, 0)
        self.assert_wallet(25, 0, CALLER_B)

    def test_credit_idempotency_auth_isolation_and_persistence(self):
        self.assert_wallet(0, 0)
        self.assert_wallet(0, 0, CALLER_B)
        self.assert_insufficient()
        self.assertEqual(self.request("GET", "/v1/wallet", key=CALLER_C)[0], 404)
        self.assertEqual(self.request("GET", "/admin/v1/wallet?caller=missing", key=VIEWER)[0], 404)
        self.assertEqual(self.request("GET", "/admin/v1/wallet?caller=c", key=VIEWER)[0], 404)
        self.assertEqual(self.request("GET", "/admin/v1/wallet?caller=a", key=CALLER_A)[0], 401)
        self.assertEqual(self.adjustment(key=VIEWER)[0], 403)
        self.assertEqual(self.adjustment(key=CALLER_A)[0], 401)
        self.assertEqual(self.adjustment()[0], 200)
        original = self.assert_wallet(30, 0)
        self.assertEqual(self.adjustment()[0], 200)
        self.assertEqual(self.assert_wallet(30, 0), original)
        self.assertEqual(self.adjustment(delta=31)[0], 409)
        self.assertEqual(self.adjustment(reference="overdraw", delta=-31)[0], 409)
        self.assert_wallet(30, 0)
        self.assert_wallet(0, 0, CALLER_B)
        status, _, raw = self.request("GET", "/admin/v1/wallet?" + urlencode({"caller": "a"}), key=VIEWER)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["balance_micros"], 30)
        self.stop_process()
        self.start_process()
        self.assert_wallet(30, 0)
        self.assert_wallet(0, 0, CALLER_B)
        self.assertEqual(self.adjustment()[0], 200)
        self.assert_wallet(30, 0)

    def test_known_usage_settles_wallet_and_insufficient_funds_block_dispatch(self):
        self.assertEqual(self.adjustment(delta=20)[0], 200)
        status, headers, raw = self.chat()
        self.assertEqual(status, 200, raw)
        row = self.wait_row(headers["x-request-id"])
        self.assertEqual(row["charge"]["amount_micros"], 5)
        self.assert_wallet(15, 0)
        self.assert_insufficient()
        self.stop_process()
        self.start_process()
        self.assert_wallet(15, 0)
        self.assert_insufficient()

    def test_concurrent_reservation_cancel_and_reconciliation(self):
        self.assertEqual(self.adjustment(delta=20)[0], 200)
        barrier = threading.Barrier(2)
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            attempts = list(pool.map(lambda _: self.open_stream(barrier), range(2)))
        self.assertCountEqual([response.status for _, response in attempts], [200, 402])
        accepted = next((conn, response) for conn, response in attempts if response.status == 200)
        denied = next((conn, response) for conn, response in attempts if response.status == 402)
        self.assertEqual(json.loads(denied[1].read())["error"]["code"], "wallet_insufficient")
        denied[0].close()
        conn, response = accepted
        request_id = response.getheader("x-request-id")
        self.assertTrue(response.readline().startswith(b"data:"))
        self.assertTrue(self.server.first_sent.wait(1))
        self.assertEqual(len(self.server.calls), 1)
        self.assert_wallet(20, 20)
        self.assertEqual(self.adjustment(reference="held-overdraw", delta=-1)[0], 409)
        response.close()
        conn.close()
        self.assertTrue(self.server.disconnected.wait(5))
        row = self.wait_row(request_id)
        self.assertEqual(row["outcome"], "cancelled")
        self.assertIsNone(row["charge"])
        self.assert_wallet(20, 20)
        self.stop_process()
        self.start_process()
        self.assert_wallet(20, 20)
        self.assert_insufficient()
        self.assertEqual(self.reconcile(request_id)[0], 200)
        reconciled = self.assert_wallet(15, 0)
        self.assertEqual(self.reconcile(request_id)[0], 200)
        self.assertEqual(self.assert_wallet(15, 0), reconciled)
        self.assert_insufficient()
        self.assertEqual(self.adjustment(reference="top-up-after-reconciliation", delta=5)[0], 200)
        self.assertEqual(self.chat()[0], 200)

    def test_unknown_usage_retains_hold_until_reconciled(self):
        self.assertEqual(self.adjustment(delta=25)[0], 200)
        self.server.omit_usage = True
        status, headers, raw = self.chat()
        self.assertEqual(status, 200, raw)
        request_id = headers["x-request-id"]
        self.assertIsNone(self.wait_row(request_id)["charge"]["amount_micros"])
        self.assert_wallet(25, 20)
        self.assert_insufficient()
        self.assertEqual(self.reconcile(request_id, reference="unknown", amount=5)[0], 200)
        self.assert_wallet(20, 0)
        self.server.omit_usage = False
        self.assertEqual(self.chat()[0], 200)


if __name__ == "__main__":
    unittest.main()
