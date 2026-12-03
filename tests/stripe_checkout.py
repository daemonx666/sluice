"""Local Stripe Checkout acceptance using synthetic API and signed webhook events."""
import concurrent.futures
import hashlib
import hmac
import http.client
import json
import os
import threading
import time
import unittest
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs

import prepaid_wallet as wallet_fixture

CALLER_A = wallet_fixture.CALLER_A
CALLER_B = wallet_fixture.CALLER_B
STRIPE_KEY = "sk_test_local_sluice"
WEBHOOK_SECRET = "whsec_local_sluice"


class StripeMock(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        form = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode(), keep_blank_values=True)
        with self.server.lock:
            index = len(self.server.calls) + 1
            self.server.calls.append((self.path, self.headers.get("Authorization"), self.headers.get("Idempotency-Key"), form))
            hold = self.server.hold
        self.server.received.set()
        if hold:
            self.server.release.wait(8)
        session_id = "cs_test_" + str(index)
        result = {"id": session_id, "object": "checkout.session", "url": "https://checkout.stripe.com/c/pay/" + session_id + "#local-session",
                  "status": "open", "payment_status": "unpaid", "currency": "usd", "amount_total": 100,
                  "livemode": False, "mode": "payment"}
        data = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass


class StripeCheckout(unittest.TestCase):
    stop_server = wallet_fixture.PrepaidWallet.stop_server
    stop_process = wallet_fixture.PrepaidWallet.stop_process
    request = wallet_fixture.PrepaidWallet.request
    chat = wallet_fixture.PrepaidWallet.chat
    usage = wallet_fixture.PrepaidWallet.usage
    wait_row = wallet_fixture.PrepaidWallet.wait_row
    wallet = wallet_fixture.PrepaidWallet.wallet
    assert_wallet = wallet_fixture.PrepaidWallet.assert_wallet

    def setUp(self):
        self.stripe = ThreadingHTTPServer(("127.0.0.1", 0), StripeMock)
        self.stripe.daemon_threads = True
        self.stripe.lock = threading.Lock()
        self.stripe.calls = []
        self.stripe.hold = False
        self.stripe.received = threading.Event()
        self.stripe.release = threading.Event()
        threading.Thread(target=self.stripe.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_stripe)
        wallet_fixture.fixture.UsagePersistence.setUp(self)

    def stop_stripe(self):
        self.stripe.release.set()
        self.stripe.shutdown()
        self.stripe.server_close()

    def start_process(self):
        if not hasattr(self, "stripe_configured"):
            config = self.path.read_text()
            config += f'''
[stripe]
api_key_env = "TEST_STRIPE_KEY"
webhook_secret_env = "TEST_STRIPE_WEBHOOK"
success_url = "https://example.invalid/success"
cancel_url = "https://example.invalid/cancel"
topups_micros = [1000000]
api_base_url = "http://127.0.0.1:{self.stripe.server_address[1]}/v1"
'''
            if self._testMethodName == "test_alipay_checkout_requires_confirmed_payment":
                config += 'payment_methods = ["card", "alipay"]\n'
            self.path.write_text(config)
            self.stripe_configured = True
        values = {"TEST_STRIPE_KEY": STRIPE_KEY, "TEST_STRIPE_WEBHOOK": WEBHOOK_SECRET}
        previous = {key: os.environ.get(key) for key in values}
        os.environ.update(values)
        try:
            wallet_fixture.PrepaidWallet.start_process(self)
        finally:
            for key, value in previous.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value

    def stripe_calls(self):
        with self.stripe.lock:
            return list(self.stripe.calls)

    def raw_request(self, method, path, body=None, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            conn.request(method, path, body, headers or {})
            response = conn.getresponse()
            return response.status, response.read()
        finally:
            conn.close()

    def order(self, key=CALLER_A, idem="local-order", amount=1000000):
        return self.raw_request("POST", "/v1/wallet/orders", json.dumps({"amount_micros": amount}).encode(),
                                {"Authorization": "Bearer " + key, "Content-Type": "application/json", "Idempotency-Key": idem})

    def get_order(self, order_id, key=CALLER_A):
        return self.raw_request("GET", "/v1/wallet/orders/" + order_id, headers={"Authorization": "Bearer " + key})

    @staticmethod
    def event(order_id, session_id="cs_test_1", kind="checkout.session.completed", amount=100, payment="paid", event_id="evt_test_1"):
        return {"id": event_id, "object": "event", "type": kind, "created": int(time.time()), "livemode": False,
                "data": {"object": {"id": session_id, "object": "checkout.session", "client_reference_id": order_id,
                                    "metadata": {"sluice_order": order_id}, "currency": "usd", "amount_total": amount,
                                    "payment_status": payment, "payment_intent": "pi_test_1", "mode": "payment", "livemode": False}}}

    def webhook(self, event, secret=WEBHOOK_SECRET, signed=True):
        body = json.dumps(event, separators=(",", ":")).encode()
        timestamp = str(int(time.time()))
        signature = hmac.new(secret.encode(), timestamp.encode() + b"." + body, hashlib.sha256).hexdigest()
        headers = {"Content-Type": "application/json"}
        if signed:
            headers["Stripe-Signature"] = f"t={timestamp},v1={signature}"
        return self.raw_request("POST", "/webhooks/stripe", body, headers)

    def create_order(self, key=CALLER_A, idem="local-order"):
        status, raw = self.order(key, idem)
        self.assertEqual(status, 200, raw)
        order = json.loads(raw)
        uuid.UUID(order["id"])
        self.assertIn(order["state"], ("draft", "checkout_open"))
        self.assertEqual((order["amount_micros"], order["currency"]), (1000000, "USD"))
        self.assertTrue(order["checkout_url"].startswith("https://checkout.stripe.com/c/pay/cs_test_"))
        self.assertTrue(order["checkout_url"].endswith("#local-session"))
        self.assertTrue(order["created_at"])
        return order

    def test_order_scope_checkout_and_signed_replay_credit_once_across_restart(self):
        self.assert_wallet(0, 0, CALLER_A)
        order = self.create_order()
        self.assert_wallet(0, 0, CALLER_A)
        calls = self.stripe_calls()
        self.assertEqual(len(calls), 1)
        path, auth, idem, form = calls[0]
        self.assertEqual((path, auth), ("/v1/checkout/sessions", "Bearer " + STRIPE_KEY))
        self.assertIn(order["id"], idem)
        self.assertEqual(form["payment_method_types[0]"], ["card"])
        self.assertNotIn("payment_method_types[1]", form)
        self.assertEqual(form["line_items[0][price_data][unit_amount]"], ["100"])
        self.assertEqual(form["line_items[0][price_data][currency]"], ["usd"])
        self.assertEqual(form["client_reference_id"], [order["id"]])
        self.assertEqual(form["metadata[sluice_order]"], [order["id"]])
        status, raw = self.order()
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["id"], order["id"])
        self.assertEqual(len(self.stripe_calls()), 1)
        self.assertEqual(self.get_order(order["id"], CALLER_B)[0], 404)
        self.assertEqual(self.get_order(order["id"])[0], 200)
        event = self.event(order["id"])
        self.assertEqual(self.webhook(event, signed=False)[0], 400)
        self.assertEqual(self.webhook(event, secret="whsec_wrong")[0], 400)
        self.assertGreaterEqual(self.webhook(self.event(order["id"], amount=99, event_id="evt_mismatch"))[0], 400)
        self.assert_wallet(0, 0, CALLER_A)
        self.assertEqual(self.webhook(event)[0], 204)
        self.assert_wallet(1000000, 0, CALLER_A)
        self.assert_wallet(0, 0, CALLER_B)
        status, raw = self.get_order(order["id"])
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["state"], "paid")
        self.assertEqual(self.webhook(event)[0], 204)
        self.assertEqual(self.webhook(self.event(order["id"], kind="checkout.session.async_payment_succeeded", event_id="evt_async"))[0], 204)
        self.assert_wallet(1000000, 0, CALLER_A)
        self.stop_process()
        self.start_process()
        self.assertEqual(self.webhook(event)[0], 204)
        self.assert_wallet(1000000, 0, CALLER_A)
        self.assertEqual(json.loads(self.get_order(order["id"])[1])["state"], "paid")

    def test_alipay_checkout_requires_confirmed_payment(self):
        order = self.create_order()
        form = self.stripe_calls()[0][3]
        self.assertEqual(form["payment_method_types[0]"], ["card"])
        self.assertEqual(form["payment_method_types[1]"], ["alipay"])
        unpaid = self.event(order["id"], payment="unpaid", event_id="evt_unpaid")
        self.assertEqual(self.webhook(unpaid)[0], 204)
        failed = self.event(order["id"], kind="checkout.session.async_payment_failed",
                            payment="unpaid", event_id="evt_failed")
        self.assertEqual(self.webhook(failed)[0], 204)
        self.assert_wallet(0, 0, CALLER_A)
        paid = self.event(order["id"], kind="checkout.session.async_payment_succeeded",
                          event_id="evt_alipay")
        self.assertEqual(self.webhook(paid, signed=False)[0], 400)
        self.assertEqual(self.webhook(paid)[0], 204)
        self.assertEqual(self.webhook(paid)[0], 204)
        self.assert_wallet(1000000, 0, CALLER_A)

    def test_two_callers_own_orders_and_expired_does_not_credit(self):
        first = self.create_order(idem="shared-key")
        second = self.create_order(key=CALLER_B, idem="shared-key")
        self.assertNotEqual(first["id"], second["id"])
        self.assertEqual(self.get_order(second["id"], CALLER_A)[0], 404)
        self.assertEqual(self.get_order(first["id"], CALLER_B)[0], 404)
        event = self.event(second["id"], session_id="cs_test_2", kind="checkout.session.expired", payment="unpaid", event_id="evt_expired")
        self.assertEqual(self.webhook(event)[0], 204)
        self.assertEqual(json.loads(self.get_order(second["id"], CALLER_B)[1])["state"], "expired")
        self.assert_wallet(0, 0, CALLER_A)
        self.assert_wallet(0, 0, CALLER_B)

    def test_order_requires_idempotency_key_and_allowed_amount(self):
        status, _ = self.raw_request("POST", "/v1/wallet/orders", b'{"amount_micros":1000000}',
                                     {"Authorization": "Bearer " + CALLER_A, "Content-Type": "application/json"})
        self.assertEqual(status, 400)
        status, _ = self.order(idem="bad-amount", amount=2000000)
        self.assertTrue(400 <= status < 500, status)
        self.assertEqual(self.stripe_calls(), [])

    def test_paid_webhook_racing_checkout_attachment_credits_once(self):
        self.stripe.hold = True
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(self.order, CALLER_A, "attachment-race")
            try:
                self.assertTrue(self.stripe.received.wait(5))
                form = self.stripe_calls()[0][3]
                order_id = form["client_reference_id"][0]
                status, raw = self.webhook(self.event(order_id, event_id="evt_race"))
                self.assertEqual(status, 204, raw)
            finally:
                self.stripe.release.set()
            status, raw = future.result(timeout=10)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["id"], order_id)
        self.assertEqual(json.loads(self.get_order(order_id)[1])["state"], "paid")
        self.assert_wallet(1000000, 0, CALLER_A)
        self.assertEqual(self.webhook(self.event(order_id, event_id="evt_race"))[0], 204)
        self.assert_wallet(1000000, 0, CALLER_A)


if __name__ == "__main__":
    unittest.main()
