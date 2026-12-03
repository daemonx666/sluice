"""Local referral rewards acceptance with synthetic Stripe Checkout and Refunds."""
import json
import time
import unittest

import stripe_refunds as fixture

CALLER_A = fixture.CALLER_A
CALLER_B = fixture.fixture.CALLER_B
CALLER_C = fixture.fixture.wallet_fixture.CALLER_C


class Referrals(unittest.TestCase):
    setUp = fixture.StripeRefunds.setUp
    stop_server = fixture.StripeRefunds.stop_server
    stop_process = fixture.StripeRefunds.stop_process
    stop_stripe = fixture.StripeRefunds.stop_stripe
    request = fixture.StripeRefunds.request
    raw_request = fixture.StripeRefunds.raw_request
    chat = fixture.StripeRefunds.chat
    usage = fixture.StripeRefunds.usage
    wait_row = fixture.StripeRefunds.wait_row
    wallet = fixture.StripeRefunds.wallet
    assert_wallet = fixture.StripeRefunds.assert_wallet
    stripe_calls = fixture.StripeRefunds.stripe_calls
    order = fixture.StripeRefunds.order
    get_order = fixture.StripeRefunds.get_order
    create_order = fixture.StripeRefunds.create_order
    webhook = fixture.StripeRefunds.webhook
    event = staticmethod(fixture.StripeRefunds.event)
    refund = fixture.StripeRefunds.refund
    get_refund = fixture.StripeRefunds.get_refund
    create_refund = fixture.StripeRefunds.create_refund
    refund_event = staticmethod(fixture.StripeRefunds.refund_event)

    def start_process(self):
        if not hasattr(self, "referrals_configured"):
            config = self.path.read_text() + '''
[usage.referrals]
reward_micros = 100000
minimum_payment_micros = 750000
'''
            self.path.write_text(config)
            self.referrals_configured = True
        fixture.StripeRefunds.start_process(self)

    def referrals(self, key=CALLER_A):
        status, _, raw = self.request("GET", "/v1/wallet/referrals", key=key)
        self.assertEqual(status, 200, raw)
        return json.loads(raw)

    def code(self, key=CALLER_A):
        status, _, raw = self.request("POST", "/v1/wallet/referrals/code", {}, key)
        self.assertEqual(status, 200, raw)
        code = json.loads(raw)["code"]
        self.assertTrue(code)
        return code

    def bind(self, code, key=CALLER_B):
        return self.request("POST", "/v1/wallet/referrals/bind", {"code": code}, key)

    def test_binding_self_and_unavailable_wallet_are_isolated(self):
        code_a, code_b = self.code(CALLER_A), self.code(CALLER_B)
        self.assertNotEqual(code_a, code_b)
        self.assertEqual(self.code(CALLER_A), code_a)
        self.assertEqual(self.bind(code_a, CALLER_A)[0], 409)
        self.assertEqual(self.bind(code_b, CALLER_B)[0], 409)
        self.assertEqual(self.request("GET", "/v1/wallet/referrals", key=CALLER_C)[0], 404)
        self.assertEqual(self.bind(code_a, CALLER_C)[0], 404)
        self.assertEqual(self.request("POST", "/v1/wallet/referrals/code", {}, CALLER_C)[0], 404)
        self.assertEqual(self.bind(code_a, CALLER_B)[0], 200)
        self.assertTrue(self.referrals(CALLER_B)["bound"])
        self.create_order(key=CALLER_B, idem="binding-retry-order")
        self.assertEqual(self.bind(code_a, CALLER_B)[0], 200)
        self.assertEqual(self.referrals(CALLER_A)["referrals_count"], 1)
        self.assertEqual(self.referrals(CALLER_A)["credited_count"], 0)
        self.assert_wallet(0, 0, CALLER_A)
        self.assert_wallet(0, 0, CALLER_B)
        self.stop_process()
        self.start_process()
        self.assertEqual(self.code(CALLER_A), code_a)
        self.assertTrue(self.referrals(CALLER_B)["bound"])
        self.assertEqual(self.referrals(CALLER_A)["referrals_count"], 1)

    def test_payment_reward_once_refund_reversal_and_failure_restore(self):
        code = self.code(CALLER_A)
        self.assertEqual(self.bind(code, CALLER_B)[0], 200)
        first = self.create_order(key=CALLER_B, idem="invitee-payment-one")
        self.assert_wallet(0, 0, CALLER_A)
        self.assertEqual(self.referrals(CALLER_A)["credited_count"], 0)
        paid = self.event(first["id"], event_id="evt_first_paid")
        status, raw = self.webhook(paid)
        self.assertEqual(status, 204, raw)
        self.assert_wallet(100000, 0, CALLER_A)
        self.assert_wallet(1000000, 0, CALLER_B)
        info = self.referrals(CALLER_A)
        self.assertEqual((info["referrals_count"], info["credited_count"], info["credited_micros"]), (1, 1, 100000))
        self.assertEqual(self.webhook(paid)[0], 204)
        self.assertEqual(self.webhook(self.event(first["id"], event_id="evt_duplicate_paid"))[0], 204)
        self.assert_wallet(100000, 0, CALLER_A)
        second = self.create_order(key=CALLER_B, idem="invitee-payment-two")
        second_event = self.event(second["id"], session_id="cs_test_2", event_id="evt_second_paid")
        second_event["data"]["object"]["payment_intent"] = "pi_test_2"
        self.assertEqual(self.webhook(second_event)[0], 204)
        self.assert_wallet(100000, 0, CALLER_A)
        self.assert_wallet(2000000, 0, CALLER_B)
        refund = self.create_refund(first["id"], amount=300000)
        self.assert_wallet(1700000, 0, CALLER_B)
        now = int(time.time())
        succeeded = self.refund_event(refund["id"], event_id="evt_ref_succeeded", status="succeeded", created=now)
        self.assertEqual(self.webhook(succeeded)[0], 204)
        self.assertEqual(self.webhook(succeeded)[0], 204)
        self.assert_wallet(0, 0, CALLER_A)
        self.assertEqual(self.webhook(self.refund_event(refund["id"], event_id="evt_ref_succeeded_again", status="succeeded", created=now))[0], 204)
        self.assert_wallet(0, 0, CALLER_A)
        self.stop_process()
        self.start_process()
        self.assert_wallet(0, 0, CALLER_A)
        failed = self.refund_event(refund["id"], event_id="evt_ref_failed", kind="refund.failed", status="failed", created=now + 1)
        self.assertEqual(self.webhook(failed)[0], 204)
        self.assertEqual(self.webhook(failed)[0], 204)
        self.assert_wallet(100000, 0, CALLER_A)
        self.assert_wallet(2000000, 0, CALLER_B)
        self.stop_process()
        self.start_process()
        self.assert_wallet(100000, 0, CALLER_A)
        self.assertEqual(self.referrals(CALLER_A)["credited_count"], 1)

    def test_invitee_cannot_bind_after_first_order_or_payment(self):
        code = self.code(CALLER_A)
        order = self.create_order(key=CALLER_B, idem="paid-before-binding")
        self.assertEqual(self.bind(code, CALLER_B)[0], 409)
        self.assertEqual(self.webhook(self.event(order["id"], event_id="evt_paid_before"))[0], 204)
        self.assertEqual(self.bind(code, CALLER_B)[0], 409)
        self.assert_wallet(0, 0, CALLER_A)
        self.assert_wallet(1000000, 0, CALLER_B)
        self.assertEqual(self.referrals(CALLER_A)["referrals_count"], 0)


if __name__ == "__main__":
    unittest.main()
