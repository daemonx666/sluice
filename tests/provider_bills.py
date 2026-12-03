"""Local provider bill reconciliation acceptance using synthetic usage records."""
import json
import unittest
import uuid

import admin_api as fixture

VIEWER, OPERATOR = fixture.VIEWER, fixture.OPERATOR
CALLER = fixture.CALLER_A
BASE = "/admin/v1/provider-bills"


class ProviderBills(unittest.TestCase):
    setUp = fixture.AdminAPI.setUp
    stop_server = fixture.AdminAPI.stop_server
    stop_process = fixture.AdminAPI.stop_process
    request = fixture.AdminAPI.request
    chat = fixture.AdminAPI.chat
    usage = fixture.AdminAPI.usage
    wait_row = fixture.AdminAPI.wait_row

    def start_process(self):
        if not hasattr(self, "bill_configured"):
            port = self.server.server_address[1]
            config = self.path.read_text() + f'''
[upstreams.backup]
base_url = "http://127.0.0.1:{port}/v1"
[upstreams.backup.accounts]
fallback = "USAGE_ACCOUNT_B"
[upstreams.backup.models.real-model]
protocols = ["chat_completions"]
inputs = ["text"]
tools = true
streaming = true
'''
            self.path.write_text(config)
            self.bill_configured = True
        fixture.AdminAPI.start_process(self)

    def usage_record(self, cached=True):
        self.server.usage = {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}
        if cached:
            self.server.usage["prompt_tokens_details"] = {"cached_tokens": 2}
        status, headers, raw = self.chat()
        self.assertEqual(status, 200, raw)
        row = self.wait_row(headers["x-request-id"])
        self.assertEqual(len(row["attempts"]), 1)
        self.assertEqual(row["attempts"][0]["upstream"], "provider")
        return row

    def import_bill(self, payload, key=OPERATOR):
        return self.request("POST", BASE, payload, key)

    def detail(self, bill_id, key=VIEWER):
        status, _, raw = self.request("GET", BASE + "/" + bill_id, key=key)
        self.assertEqual(status, 200, raw)
        return json.loads(raw)

    def test_import_reconciliation_idempotency_and_no_double_count(self):
        equal, changed, unknown = self.usage_record(), self.usage_record(), self.usage_record(cached=False)
        self.assertEqual(equal["attempts"][0]["cost"]["amount_micros"], 9)
        self.assertEqual(equal["charge"]["amount_micros"], 15)
        self.assertIsNone(unknown["attempts"][0]["cost"]["amount_micros"])
        lines = [{"id": "line-equal", "request_id": equal["request_id"],
                  "attempt_index": equal["attempts"][0]["index"], "actual_micros": 9},
                 {"id": "line-difference", "request_id": changed["request_id"],
                  "attempt_index": changed["attempts"][0]["index"], "actual_micros": 12},
                 {"id": "line-unknown", "request_id": unknown["request_id"],
                  "attempt_index": unknown["attempts"][0]["index"], "actual_micros": 4},
                 {"id": "line-credit", "actual_micros": -2},
                 {"id": "line-missing", "request_id": str(uuid.uuid4()), "attempt_index": 1, "actual_micros": 1}]
        payload = {"upstream": "provider", "reference": "local-invoice-1", "currency": "USD", "lines": lines}
        self.assertEqual(self.import_bill(payload, VIEWER)[0], 403)
        self.assertEqual(self.import_bill(payload, CALLER)[0], 401)
        status, _, raw = self.import_bill(payload)
        self.assertEqual(status, 201, raw)
        created = json.loads(raw)
        self.assertTrue(created["created"])
        bill_id = created["bill"]["id"]
        status, _, raw = self.import_bill(payload)
        self.assertEqual(status, 200, raw)
        self.assertFalse(json.loads(raw)["created"])
        self.assertEqual(json.loads(raw)["bill"]["id"], bill_id)
        altered = json.loads(json.dumps(payload))
        altered["lines"][0]["actual_micros"] = 10
        self.assertEqual(self.import_bill(altered)[0], 409)
        duplicate = {"upstream": "provider", "reference": "another-invoice", "currency": "USD", "lines": [lines[0]]}
        self.assertEqual(self.import_bill(duplicate)[0], 409)
        detail = self.detail(bill_id)
        self.assertEqual(detail["bill"]["id"], bill_id)
        actual = {line["id"]: line for line in detail["lines"]}
        self.assertEqual(set(actual), {line["id"] for line in lines})
        self.assertEqual((actual["line-equal"]["status"], actual["line-equal"]["estimated_micros"], actual["line-equal"]["difference_micros"]),
                         ("matched", 9, 0))
        self.assertEqual((actual["line-difference"]["status"], actual["line-difference"]["estimated_micros"], actual["line-difference"]["difference_micros"]),
                         ("difference", 9, 3))
        self.assertEqual(actual["line-unknown"]["status"], "unknown_estimate")
        self.assertIsNone(actual["line-unknown"]["estimated_micros"])
        self.assertIsNone(actual["line-unknown"]["difference_micros"])
        for identifier in ("line-credit", "line-missing"):
            self.assertEqual(actual[identifier]["status"], "unmatched")
            self.assertIsNone(actual[identifier]["estimated_micros"])
        self.assertEqual(actual["line-credit"]["actual_micros"], -2)
        status, _, raw = self.request("GET", BASE, key=VIEWER)
        self.assertEqual(status, 200, raw)
        self.assertTrue(any(item["id"] == bill_id for item in json.loads(raw)["data"]))
        self.assertNotIn(CALLER, raw.decode())
        self.assertNotIn(fixture.ACCOUNT_A, raw.decode())
        self.assertEqual(self.wait_row(equal["request_id"])["charge"], equal["charge"])
        self.stop_process()
        self.start_process()
        self.assertEqual(self.detail(bill_id), detail)
        self.assertEqual(self.import_bill(payload)[0], 200)

    def test_upstream_and_currency_mismatch_are_kept_for_review(self):
        wrong_upstream, wrong_currency = self.usage_record(), self.usage_record()
        cases = [("backup", "USD", wrong_upstream, "upstream_mismatch"),
                 ("provider", "EUR", wrong_currency, "currency_mismatch")]
        for upstream, currency, row, expected in cases:
            with self.subTest(expected=expected):
                payload = {"upstream": upstream, "reference": "invoice-" + expected, "currency": currency,
                           "lines": [{"id": "line-" + expected, "request_id": row["request_id"],
                                      "attempt_index": row["attempts"][0]["index"], "actual_micros": 9}]}
                status, _, raw = self.import_bill(payload)
                self.assertEqual(status, 201, raw)
                bill_id = json.loads(raw)["bill"]["id"]
                detail = self.detail(bill_id)
                self.assertEqual(len(detail["lines"]), 1)
                self.assertEqual(detail["lines"][0]["status"], expected)
                self.assertEqual(detail["lines"][0]["actual_micros"], 9)
                self.assertEqual(self.wait_row(row["request_id"])["charge"], row["charge"])


if __name__ == "__main__":
    unittest.main()
