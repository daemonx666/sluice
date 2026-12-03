"""Local Stripe refund acceptance with synthetic Checkout, Refunds and signed webhooks."""
import concurrent.futures
import json
import threading
import time
import unittest
import uuid
from urllib.parse import parse_qs

import stripe_checkout as fixture

CALLER_A = fixture.CALLER_A
VIEWER = fixture.wallet_fixture.VIEWER
OPERATOR = fixture.wallet_fixture.OPERATOR


class RefundStripeMock(fixture.StripeMock):
    def do_POST(self):
        if self.path != "/v1/refunds":
            return super().do_POST()
        form = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode(), keep_blank_values=True)
        with self.server.lock:
            index = sum(call[0] == "/v1/refunds" for call in self.server.calls) + 1
            self.server.calls.append((self.path, self.headers.get("Authorization"), self.headers.get("Idempotency-Key"), form))
            hold = self.server.refund_hold
        self.server.refund_received.set()
        if hold:
            self.server.refund_release.wait(8)
        result = {"id": "re_test_" + str(index), "object": "refund", "amount": int(form["amount"][0]),
                  "currency": "usd", "payment_intent": form["payment_intent"][0], "status": "pending",
                  "metadata": {"sluice_refund": form["metadata[sluice_refund]"][0]}, "livemode": False}
        data = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass


class StripeRefunds(unittest.TestCase):
    stop_server = fixture.StripeCheckout.stop_server
    stop_process = fixture.StripeCheckout.stop_process
    stop_stripe = fixture.StripeCheckout.stop_stripe
    start_process = fixture.StripeCheckout.start_process
    request = fixture.StripeCheckout.request
    raw_request = fixture.StripeCheckout.raw_request
    chat = fixture.StripeCheckout.chat
    usage = fixture.StripeCheckout.usage
    wait_row = fixture.StripeCheckout.wait_row
    wallet = fixture.StripeCheckout.wallet
    assert_wallet = fixture.StripeCheckout.assert_wallet
    stripe_calls = fixture.StripeCheckout.stripe_calls
    order = fixture.StripeCheckout.order
    get_order = fixture.StripeCheckout.get_order
    create_order = fixture.StripeCheckout.create_order
    webhook = fixture.StripeCheckout.webhook
    event = staticmethod(fixture.StripeCheckout.event)
    adjustment = fixture.wallet_fixture.PrepaidWallet.adjustment

    def setUp(self):
        fixture.StripeCheckout.setUp(self)
        self.stripe.RequestHandlerClass = RefundStripeMock
        self.stripe.refund_hold = False
        self.stripe.refund_received = threading.Event()
        self.stripe.refund_release = threading.Event()
        self.addCleanup(self.stripe.refund_release.set)

    def paid_order(self):
        order = self.create_order()
        status, raw = self.webhook(self.event(order["id"]))
        self.assertEqual(status, 204, raw)
        self.assert_wallet(1000000, 0)
        return order["id"]

    def refund(self, order_id, amount=300000, idem="refund-local", key=OPERATOR):
        return self.raw_request("POST", f"/admin/v1/wallet/orders/{order_id}/refunds",
                                json.dumps({"amount_micros": amount}).encode(),
                                {"Authorization": "Bearer " + key, "Content-Type": "application/json", "Idempotency-Key": idem})

    def get_refund(self, order_id, refund_id, key=VIEWER):
        return self.raw_request("GET", f"/admin/v1/wallet/orders/{order_id}/refunds/{refund_id}",
                                headers={"Authorization": "Bearer " + key})

    def create_refund(self, order_id, amount=300000, idem="refund-local"):
        status, raw = self.refund(order_id, amount, idem)
        self.assertEqual(status, 200, raw)
        refund = json.loads(raw)
        uuid.UUID(refund["id"])
        self.assertEqual((refund["order_id"], refund["currency"], refund["amount_micros"]), (order_id, "USD", amount))
        self.assertIn(refund["state"], ("draft", "pending", "succeeded", "failed"))
        self.assertTrue(refund["created_at"])
        return refund

    @staticmethod
    def refund_event(refund_id, *, event_id="evt_refund_1", kind="refund.updated", status="succeeded",
                     amount=30, intent="pi_test_1", created=None, provider_id="re_test_1"):
        return {"id": event_id, "object": "event", "type": kind, "created": int(time.time()) if created is None else created,
                "livemode": False, "data": {"object": {"id": provider_id, "object": "refund", "status": status,
                "amount": amount, "currency": "usd", "payment_intent": intent, "metadata": {"sluice_refund": refund_id},
                "livemode": False}}}

    def test_partial_refund_limits_permissions_idempotency_and_provider_fields(self):
        order_id = self.paid_order()
        before = len(self.stripe_calls())
        self.assertEqual(self.refund(order_id, key=VIEWER)[0], 403)
        self.assertEqual(self.refund(order_id, key=CALLER_A)[0], 401)
        self.assertEqual(len(self.stripe_calls()), before)
        refund = self.create_refund(order_id)
        self.assert_wallet(700000, 0)
        calls = [call for call in self.stripe_calls() if call[0] == "/v1/refunds"]
        self.assertEqual(len(calls), 1)
        _, auth, idem, form = calls[0]
        self.assertEqual(auth, "Bearer " + fixture.STRIPE_KEY)
        self.assertIn(refund["id"], idem)
        self.assertEqual((form["payment_intent"], form["amount"], form["metadata[sluice_refund]"]),
                         (["pi_test_1"], ["30"], [refund["id"]]))
        self.assertEqual(self.refund(order_id)[0], 200)
        self.assertEqual(len([call for call in self.stripe_calls() if call[0] == "/v1/refunds"]), 1)
        self.assertEqual(self.refund(order_id, amount=200000)[0], 409)
        self.assertEqual(self.refund(order_id, amount=800000, idem="exceeds-order")[0], 409)
        self.assertEqual(len([call for call in self.stripe_calls() if call[0] == "/v1/refunds"]), 1)
        self.assertEqual(self.get_refund(order_id, refund["id"], key=CALLER_A)[0], 401)
        status, raw = self.get_refund(order_id, refund["id"])
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["id"], refund["id"])
        self.assert_wallet(700000, 0)

    def test_refund_cannot_exceed_available_wallet_balance(self):
        order_id = self.paid_order()
        self.assertEqual(self.adjustment(caller="a", reference="spend-local", delta=-600000)[0], 200)
        self.assert_wallet(400000, 0)
        before = len(self.stripe_calls())
        status, _ = self.refund(order_id, amount=500000, idem="insufficient")
        self.assertEqual(status, 409)
        self.assertEqual(len(self.stripe_calls()), before)
        self.assert_wallet(400000, 0)

    def test_signed_updates_are_ordered_idempotent_and_failed_refund_restores_balance(self):
        order_id = self.paid_order()
        refund = self.create_refund(order_id)
        identifier = refund["id"]
        self.assert_wallet(700000, 0)
        base = int(time.time()) - 2
        self.assertGreaterEqual(self.webhook(self.refund_event(identifier, event_id="evt_bad_amount", amount=29))[0], 400)
        self.assertGreaterEqual(self.webhook(self.refund_event(identifier, event_id="evt_bad_intent", intent="pi_other"))[0], 400)
        self.assert_wallet(700000, 0)
        same_second = self.refund_event(identifier, event_id="evt_pending", status="pending", created=base + 1)
        self.assertEqual(self.webhook(same_second)[0], 204)
        done = self.refund_event(identifier, event_id="evt_done", status="succeeded", created=base + 1)
        self.assertEqual(self.webhook(done)[0], 204)
        self.assertEqual(self.webhook(done)[0], 204)
        self.assertEqual(json.loads(self.get_refund(order_id, identifier)[1])["state"], "succeeded")
        self.assert_wallet(700000, 0)
        old = self.refund_event(identifier, event_id="evt_old", status="pending", created=base)
        self.assertEqual(self.webhook(old)[0], 204)
        self.assertEqual(json.loads(self.get_refund(order_id, identifier)[1])["state"], "succeeded")
        failed = self.refund_event(identifier, event_id="evt_failed", kind="refund.failed", status="failed", created=base + 2)
        self.assertEqual(self.webhook(failed)[0], 204)
        self.assertEqual(self.webhook(failed)[0], 204)
        self.assertEqual(json.loads(self.get_refund(order_id, identifier)[1])["state"], "failed")
        self.assert_wallet(1000000, 0)
        self.stop_process()
        self.start_process()
        self.assertEqual(self.webhook(failed)[0], 204)
        self.assert_wallet(1000000, 0)

    def test_cancelled_refund_releases_hold_only_once(self):
        order_id = self.paid_order()
        refund = self.create_refund(order_id, amount=200000)
        self.assert_wallet(800000, 0)
        event = self.refund_event(refund["id"], event_id="evt_cancel", status="canceled", amount=20)
        self.assertEqual(self.webhook(event)[0], 204)
        self.assertEqual(self.webhook(event)[0], 204)
        self.assertEqual(json.loads(self.get_refund(order_id, refund["id"])[1])["state"], "failed")
        self.assert_wallet(1000000, 0)

    def test_webhook_before_refund_attachment_does_not_double_charge(self):
        order_id = self.paid_order()
        self.stripe.refund_hold = True
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(self.refund, order_id, 300000, "refund-race")
            try:
                self.assertTrue(self.stripe.refund_received.wait(5))
                call = [call for call in self.stripe_calls() if call[0] == "/v1/refunds"][0]
                refund_id = call[3]["metadata[sluice_refund]"][0]
                status, raw = self.webhook(self.refund_event(refund_id, event_id="evt_race"))
                self.assertEqual(status, 204, raw)
            finally:
                self.stripe.refund_release.set()
            status, raw = future.result(timeout=10)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["id"], refund_id)
        self.assertEqual(json.loads(self.get_refund(order_id, refund_id)[1])["state"], "succeeded")
        self.assert_wallet(700000, 0)


if __name__ == "__main__":
    unittest.main()
