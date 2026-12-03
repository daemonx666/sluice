"""Local subscription and entitlement HTTP acceptance using the prepaid wallet fixture."""
import concurrent.futures
import http.client
import json
import threading
import time
import unittest

import prepaid_wallet as fixture

CALLER_A = fixture.CALLER_A
CALLER_B = fixture.CALLER_B


class Subscriptions(unittest.TestCase):
    setUp = fixture.PrepaidWallet.setUp
    stop_server = fixture.PrepaidWallet.stop_server
    stop_process = fixture.PrepaidWallet.stop_process
    request = fixture.PrepaidWallet.request
    chat = fixture.PrepaidWallet.chat
    usage = fixture.PrepaidWallet.usage
    wait_row = fixture.PrepaidWallet.wait_row
    wallet = fixture.PrepaidWallet.wallet
    assert_wallet = fixture.PrepaidWallet.assert_wallet
    adjustment = fixture.PrepaidWallet.adjustment

    def start_process(self):
        if not hasattr(self, "subscription_configured"):
            config = self.path.read_text()
            config = config.replace('[models]\n', '[models]\nother = [{ upstream = "provider", model = "real-model" }]\n', 1)
            config = config.replace('models = ["chat"]', 'models = ["chat", "other"]')
            duration = 3 if self._testMethodName == "test_renewal_is_scheduled_then_next_period_resets_quota" else 3600
            config += f'''
[usage.pricing.sales.other]
version = "other-price"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }}]
[usage.subscriptions]
required_callers = ["a", "b"]
[usage.subscriptions.plans.basic]
price_micros = 10
duration_secs = {duration}
model_aliases = ["chat"]
max_requests = 1
[usage.subscriptions.plans.other]
price_micros = 20
duration_secs = 3600
model_aliases = ["other"]
max_requests = 1
'''
            self.path.write_text(config)
            self.subscription_configured = True
        fixture.PrepaidWallet.start_process(self)

    def listing(self, key=CALLER_A):
        status, _, raw = self.request("GET", "/v1/subscriptions", key=key)
        self.assertEqual(status, 200, raw)
        result = json.loads(raw)
        self.assertEqual(result["currency"], "USD")
        return result

    def buy(self, plan="basic", idem="subscription-local", key=CALLER_A):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            body = json.dumps({"plan": plan}).encode()
            conn.request("POST", "/v1/subscriptions", body,
                         {"Authorization": "Bearer " + key, "Content-Type": "application/json", "Idempotency-Key": idem})
            response = conn.getresponse()
            return response.status, response.read()
        finally:
            conn.close()

    def purchase(self, plan="basic", idem="subscription-local", key=CALLER_A):
        status, raw = self.buy(plan, idem, key)
        self.assertEqual(status, 200, raw)
        result = json.loads(raw)
        self.assertTrue(result["id"])
        self.assertEqual(result["plan"], plan)
        self.assertIn(result["status"], ("active", "scheduled"))
        return result

    def request_chat(self, model="chat", key=CALLER_A):
        return self.request("POST", "/v1/chat/completions",
                            {"model": model, "messages": [{"role": "user", "content": "hello"}]}, key)

    def assert_rejected_without_outbound(self, model, status_expected, code):
        before = len(self.server.calls)
        status, _, raw = self.request_chat(model)
        self.assertEqual(status, status_expected, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], code)
        self.assertEqual(len(self.server.calls), before)

    def test_required_entitlement_purchase_idempotency_and_caller_isolation(self):
        result = self.listing()
        plans = {plan["id"]: plan for plan in result["plans"]}
        self.assertEqual({key: plans["basic"][key] for key in ("price_micros", "duration_secs", "model_aliases", "max_requests")},
                         {"price_micros": 10, "duration_secs": 3600, "model_aliases": ["chat"], "max_requests": 1})
        self.assertEqual(result["subscriptions"], [])
        self.assertEqual(self.buy()[0], 402)
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        self.assert_rejected_without_outbound("chat", 402, "subscription_required")
        first = self.purchase()
        self.assertEqual(first["status"], "active")
        self.assert_wallet(90, 0)
        self.assertEqual(self.purchase()["id"], first["id"])
        self.assert_wallet(90, 0)
        self.assertEqual(self.buy(plan="other")[0], 409)
        self.assertEqual(self.listing(CALLER_B)["subscriptions"], [])
        self.assertEqual(self.request("GET", "/v1/subscriptions", key=fixture.CALLER_C)[0], 404)
        self.assertEqual(self.adjustment(caller="b", reference="credit-b", delta=100)[0], 200)
        second = self.purchase(idem="subscription-local", key=CALLER_B)
        self.assertNotEqual(first["id"], second["id"])
        self.assert_wallet(90, 0, CALLER_B)
        self.assertEqual([item["id"] for item in self.listing(CALLER_A)["subscriptions"]], [first["id"]])
        self.assertEqual([item["id"] for item in self.listing(CALLER_B)["subscriptions"]], [second["id"]])
        self.stop_process()
        self.start_process()
        self.assertEqual(self.purchase()["id"], first["id"])
        self.assert_wallet(90, 0)
        self.assertEqual([item["id"] for item in self.listing()["subscriptions"]], [first["id"]])

    def test_model_denial_and_concurrent_quota_admission(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        self.purchase()
        self.assert_rejected_without_outbound("other", 403, "subscription_model_denied")
        barrier = threading.Barrier(2)
        def send(_):
            barrier.wait(timeout=5)
            return self.request_chat()
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(send, range(2)))
        self.assertCountEqual([result[0] for result in results], [200, 429])
        rejected = next(result for result in results if result[0] == 429)
        self.assertEqual(json.loads(rejected[2])["error"]["code"], "subscription_quota_exhausted")
        self.assertEqual(len(self.server.calls), 1)
        active = next(item for item in self.listing()["subscriptions"] if item["status"] == "active")
        self.assertEqual(active["used_requests"], 1)
        self.assert_rejected_without_outbound("chat", 429, "subscription_quota_exhausted")
        self.stop_process()
        self.start_process()
        self.assert_rejected_without_outbound("chat", 429, "subscription_quota_exhausted")

    def test_concurrent_same_key_purchase_is_single_charge(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        barrier = threading.Barrier(2)
        def buy(_):
            barrier.wait(timeout=5)
            return self.buy(idem="same-concurrent-key")
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(buy, range(2)))
        self.assertEqual([status for status, _ in results], [200, 200])
        self.assertEqual(len({json.loads(raw)["id"] for _, raw in results}), 1)
        self.assert_wallet(90, 0)
        self.assertEqual(len(self.listing()["subscriptions"]), 1)

    def test_renewal_is_scheduled_then_next_period_resets_quota(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        first = self.purchase(idem="period-one")
        self.assertEqual(self.request_chat()[0], 200)
        self.assert_rejected_without_outbound("chat", 429, "subscription_quota_exhausted")
        second = self.purchase(idem="period-two")
        self.assertNotEqual(first["id"], second["id"])
        self.assertEqual(second["status"], "scheduled")
        self.assertEqual(second["starts_at"], first["ends_at"])
        deadline = time.monotonic() + 8
        while True:
            subscriptions = self.listing()["subscriptions"]
            current = next(item for item in subscriptions if item["id"] == second["id"])
            if current["status"] == "active":
                break
            if time.monotonic() >= deadline:
                self.fail("scheduled subscription did not activate")
            time.sleep(0.05)
        self.assertEqual(current["used_requests"], 0)
        self.assertEqual(self.request_chat()[0], 200)
        self.assertEqual(len(self.server.calls), 2)
        self.assert_rejected_without_outbound("chat", 429, "subscription_quota_exhausted")


if __name__ == "__main__":
    unittest.main()
