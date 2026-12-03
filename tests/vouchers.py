"""Local voucher issuance/redemption acceptance using the prepaid wallet fixture."""
import concurrent.futures
import json
from pathlib import Path
import threading
import time
import unittest

import prepaid_wallet as fixture

CALLER_A, CALLER_B, CALLER_C = fixture.CALLER_A, fixture.CALLER_B, fixture.CALLER_C
VIEWER, OPERATOR = fixture.VIEWER, fixture.OPERATOR
CODE_A = "local-voucher-Alpha0123456789_abcdef987654321"
CODE_B = "local-voucher-Beta0123456789_abcdef9876543210"
CODE_C = "local-voucher-Gamma0123456789_abcdef987654321"


class Vouchers(unittest.TestCase):
    setUp = fixture.PrepaidWallet.setUp
    stop_server = fixture.PrepaidWallet.stop_server
    stop_process = fixture.PrepaidWallet.stop_process
    start_process = fixture.PrepaidWallet.start_process
    request = fixture.PrepaidWallet.request
    chat = fixture.PrepaidWallet.chat
    usage = fixture.PrepaidWallet.usage
    wait_row = fixture.PrepaidWallet.wait_row
    wallet = fixture.PrepaidWallet.wallet
    assert_wallet = fixture.PrepaidWallet.assert_wallet
    adjustment = fixture.PrepaidWallet.adjustment

    def issue(self, *, reference="voucher-ref-a", code=CODE_A, amount=100, limit=2, expires_at=None, key=OPERATOR):
        return self.request("POST", "/admin/v1/wallet/vouchers", {
            "reference": reference, "code": code, "amount_micros": amount, "max_redemptions": limit,
            "expires_at": int(time.time()) + 3600 if expires_at is None else expires_at,
        }, key)

    def create_voucher(self, *, reference="voucher-ref-a", code=CODE_A, amount=100, limit=2, expires_at=None):
        expires = int(time.time()) + 3600 if expires_at is None else expires_at
        status, _, raw = self.issue(reference=reference, code=code, amount=amount, limit=limit, expires_at=expires)
        self.assertEqual(status, 200, raw)
        voucher = json.loads(raw)
        self.assertTrue(voucher["id"])
        self.assertEqual((voucher["reference"], voucher["currency"], voucher["amount_micros"], voucher["max_redemptions"],
                          voucher["redeemed_count"], voucher["expires_at"], voucher["revoked_at"]),
                         (reference, "USD", amount, limit, 0, expires, None))
        self.assertNotIn(code, raw.decode())
        return voucher

    def get_voucher(self, identifier, key=VIEWER):
        return self.request("GET", "/admin/v1/wallet/vouchers/" + identifier, key=key)

    def revoke(self, identifier, key=OPERATOR):
        return self.request("POST", "/admin/v1/wallet/vouchers/" + identifier + "/revoke", {}, key)

    def redeem(self, code=CODE_A, key=CALLER_A):
        return self.request("POST", "/v1/wallet/redeem", {"code": code}, key)

    def receipt(self, code=CODE_A, key=CALLER_A):
        status, _, raw = self.redeem(code, key)
        self.assertEqual(status, 200, raw)
        result = json.loads(raw)
        self.assertTrue(result["id"])
        self.assertTrue(result["voucher_id"])
        self.assertEqual(result["currency"], "USD")
        self.assertTrue(result["redeemed_at"])
        self.assertNotIn(code, raw.decode())
        return result

    def test_issue_is_idempotent_conflicts_safe_and_access_controlled(self):
        expires = int(time.time()) + 3600
        self.assertEqual(self.issue(expires_at=expires, key=VIEWER)[0], 403)
        self.assertEqual(self.issue(expires_at=expires, key=CALLER_A)[0], 401)
        voucher = self.create_voucher(expires_at=expires)
        status, _, raw = self.issue(expires_at=expires)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["id"], voucher["id"])
        self.assertEqual(self.issue(expires_at=expires, amount=101)[0], 409)
        self.assertEqual(self.issue(reference="other-ref", code=CODE_A, expires_at=expires)[0], 409)
        for invalid in ("x" * 31, "x" * 129, "bad!" + "x" * 32):
            status, _, _ = self.issue(reference="invalid", code=invalid, expires_at=expires)
            self.assertEqual(status, 400)
        status, _, raw = self.get_voucher(voucher["id"])
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["id"], voucher["id"])
        self.assertEqual(self.get_voucher(voucher["id"], key=CALLER_A)[0], 401)
        self.assertEqual(self.revoke(voucher["id"], key=VIEWER)[0], 403)
        self.assert_wallet(0, 0, CALLER_A)
        self.assert_wallet(0, 0, CALLER_B)

    def test_same_caller_redeem_once_receipt_and_restart(self):
        voucher = self.create_voucher(limit=2)
        self.assertEqual(self.redeem(CODE_A, CALLER_C)[0], 404)
        self.assertEqual(self.redeem("unknown-" + "x" * 40, CALLER_A)[0], 404)
        receipt = self.receipt()
        self.assertEqual((receipt["voucher_id"], receipt["amount_micros"]), (voucher["id"], 100))
        self.assertEqual(self.receipt(), receipt)
        self.assert_wallet(100, 0, CALLER_A)
        self.assert_wallet(0, 0, CALLER_B)
        status, _, raw = self.get_voucher(voucher["id"])
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["redeemed_count"], 1)
        self.stop_process()
        self.start_process()
        self.assertEqual(self.receipt(), receipt)
        self.assert_wallet(100, 0, CALLER_A)
        self.assertEqual(json.loads(self.get_voucher(voucher["id"])[2])["redeemed_count"], 1)

    def test_two_callers_compete_for_one_redemption(self):
        voucher = self.create_voucher(limit=1)
        barrier = threading.Barrier(2)
        def redeem(key):
            barrier.wait(timeout=5)
            return key, self.redeem(CODE_A, key)
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(redeem, (CALLER_A, CALLER_B)))
        self.assertCountEqual([result[1][0] for result in results], [200, 404])
        winner, (_, _, raw) = next(item for item in results if item[1][0] == 200)
        loser = CALLER_B if winner == CALLER_A else CALLER_A
        receipt = json.loads(raw)
        self.assertEqual(receipt["voucher_id"], voucher["id"])
        self.assertEqual(self.receipt(CODE_A, winner), receipt)
        self.assertEqual(self.redeem(CODE_A, loser)[0], 404)
        self.assert_wallet(100, 0, winner)
        self.assert_wallet(0, 0, loser)
        self.assertEqual(json.loads(self.get_voucher(voucher["id"])[2])["redeemed_count"], 1)

    def test_expired_and_revoked_codes_remain_unusable_after_restart(self):
        expires = int(time.time()) + 2
        expired = self.create_voucher(reference="expiring", code=CODE_B, limit=1, expires_at=expires)
        revoked = self.create_voucher(reference="revoked", code=CODE_C, limit=1)
        status, _, raw = self.revoke(revoked["id"])
        self.assertEqual(status, 200, raw)
        self.assertIsNotNone(json.loads(raw)["revoked_at"])
        self.assertEqual(self.redeem(CODE_C)[0], 404)
        deadline = time.monotonic() + 5
        while int(time.time()) <= expires:
            if time.monotonic() >= deadline:
                self.fail("expiration clock did not advance")
            time.sleep(0.05)
        self.assertEqual(self.redeem(CODE_B)[0], 404)
        self.stop_process()
        self.start_process()
        self.assertEqual(self.redeem(CODE_B)[0], 404)
        self.assertEqual(self.redeem(CODE_C)[0], 404)
        self.assertIsNotNone(json.loads(self.get_voucher(revoked["id"])[2])["revoked_at"])
        self.assertEqual(json.loads(self.get_voucher(expired["id"])[2])["redeemed_count"], 0)
        self.assert_wallet(0, 0)

    def test_raw_code_is_not_persisted_or_logged(self):
        voucher = self.create_voucher()
        self.receipt()
        self.get_voucher(voucher["id"])
        self.log.flush()
        self.log.seek(0)
        self.assertNotIn(CODE_A, self.log.read())
        for path in Path(self.temp.name).glob(self.db.name + "*"):
            if path.is_file():
                self.assertNotIn(CODE_A.encode(), path.read_bytes())


if __name__ == "__main__":
    unittest.main()
