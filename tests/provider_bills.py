"""Local provider bill reconciliation acceptance using synthetic usage records."""
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import unittest
import uuid
from urllib.parse import parse_qs, urlsplit

import admin_api as fixture

VIEWER, OPERATOR = fixture.VIEWER, fixture.OPERATOR
CALLER = fixture.CALLER_A
BASE = "/admin/v1/provider-bills"
FEED_TOKEN = "local-provider-feed-private-token"


class BillFeed(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_GET(self):
        with self.server.lock:
            self.server.calls.append((self.path, self.headers.get("Authorization")))
            mode = self.server.mode
        bill1 = {"upstream": "provider", "reference": "feed-one", "currency": "USD",
                 "lines": [{"id": "one", "actual_micros": 10}]}
        bill2 = {"upstream": "provider", "reference": "feed-two", "currency": "USD",
                 "lines": [{"id": "two", "actual_micros": -2}]}
        if mode == "wrong":
            payload = {"bills": [bill1, {**bill2, "upstream": "backup"}]}
        elif mode == "partial":
            payload = {"bills": [bill1, {**bill2, "reference": ""}]}
        else:
            payload = {"bills": [bill1, bill2]}
        body = b"{invalid-json" if mode == "invalid" else json.dumps(payload).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class AnthropicCostFeed(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_GET(self):
        parsed = urlsplit(self.path)
        query = parse_qs(parsed.query)
        with self.server.lock:
            self.server.calls.append((parsed.path, query, {
                "authorization": self.headers.get("Authorization"),
                "api_key": self.headers.get("x-api-key"),
                "version": self.headers.get("anthropic-version"),
                "beta": self.headers.get("anthropic-beta"),
            }))
            mode = self.server.mode
        page = query.get("page", [None])[0]
        refreshed = "2026-09-04T00:00:00Z"
        if mode == "partial":
            refreshed = "2026-09-01T12:00:00Z"
        elif mode == "unavailable":
            refreshed = None
        row = {
            "starting_at": "2026-09-01T00:00:00Z" if page is None else "2026-09-02T00:00:00Z",
            "ending_at": "2026-09-02T00:00:00Z" if page is None else "2026-09-03T00:00:00Z",
            "group": {"organization_id": "org_other" if mode == "wrong_org" else "org_test"},
            "cost": {
                "amount": "1.234567" if page is None else "2.345678",
                "currency": "USD",
            },
        }
        payload = {
            "data": [] if mode == "unavailable" else [row],
            "has_more": mode != "unavailable" and page is None,
            "next_page": "cursor-two" if mode != "unavailable" and page is None else None,
            "data_refreshed_at": refreshed,
        }
        body = b"{invalid-json" if mode == "invalid" else json.dumps(payload).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class OpenAICostFeed(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_GET(self):
        parsed = urlsplit(self.path)
        query = parse_qs(parsed.query)
        with self.server.lock:
            self.server.calls.append((parsed.path, query, {
                "authorization": self.headers.get("Authorization"),
                "organization": self.headers.get("OpenAI-Organization"),
                "api_key": self.headers.get("x-api-key"),
            }))
            mode = self.server.mode
        page = query.get("page", [None])[0]
        first_bucket = page is None or mode == "duplicate"
        start = 1788220800 if first_bucket else 1788307200
        amount = 1.2345674 if page is None else 2.3456784
        bucket = {
            "object": "bucket",
            "start_time": start,
            "end_time": start + 86400,
            "results": [{"object": "organization.costs.result", "amount": {
                "value": amount,
                "currency": "eur" if mode == "wrong_currency" else "usd",
            }}],
        }
        empty = mode == "unavailable"
        single = mode in ("unavailable", "missing")
        payload = {
            "object": "page",
            "data": [] if empty else [bucket],
            "has_more": not single and page is None,
            "next_page": "openai-cursor-two" if not single and page is None else None,
        }
        body = json.dumps(payload).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class ProviderBills(unittest.TestCase):
    def setUp(self):
        if self._testMethodName.startswith(("test_feed_", "test_anthropic_cost_", "test_openai_cost_")):
            if self._testMethodName.startswith("test_anthropic_cost_"):
                handler = AnthropicCostFeed
            elif self._testMethodName.startswith("test_openai_cost_"):
                handler = OpenAICostFeed
            else:
                handler = BillFeed
            self.feed = ThreadingHTTPServer(("127.0.0.1", 0), handler)
            self.feed.daemon_threads = True
            self.feed.lock = threading.Lock()
            self.feed.calls = []
            self.feed.mode = "wrong" if self._testMethodName.endswith("recovery") else "valid"
            threading.Thread(target=self.feed.serve_forever, daemon=True).start()
            self.addCleanup(self.stop_feed)
        fixture.AdminAPI.setUp(self)

    def stop_feed(self):
        self.feed.shutdown()
        self.feed.server_close()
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
            if hasattr(self, "feed"):
                is_anthropic = self._testMethodName.startswith("test_anthropic_cost_")
                is_openai = self._testMethodName.startswith("test_openai_cost_")
                if is_anthropic:
                    endpoint = "/v1/organizations/analytics/cost"
                elif is_openai:
                    endpoint = "/v1/organization/costs"
                else:
                    endpoint = "/feed"
                config += f'''
[egress]
allowed_hosts = ["127.0.0.1"]
allow_http = true
allow_private = true
[provider_bill_feeds.local]
url = "http://127.0.0.1:{self.feed.server_address[1]}{endpoint}"
upstream = "provider"
token_env = "TEST_PROVIDER_FEED_TOKEN"
interval_seconds = 1
'''
                if is_anthropic:
                    config += '''
[provider_bill_feeds.local.anthropic_cost]
organization_id = "org_test"
starting_at = "2026-09-01T00:00:00Z"
ending_at = "2026-09-03T00:00:00Z"
'''
                elif is_openai:
                    config += '''
[provider_bill_feeds.local.openai_cost]
organization_id = "org-cost-test"
starting_at = "2026-09-01T00:00:00Z"
ending_at = "2026-09-03T00:00:00Z"
'''
            self.path.write_text(config)
            self.bill_configured = True
        previous = os.environ.get("TEST_PROVIDER_FEED_TOKEN")
        os.environ["TEST_PROVIDER_FEED_TOKEN"] = FEED_TOKEN
        try:
            fixture.AdminAPI.start_process(self)
        finally:
            if previous is None:
                os.environ.pop("TEST_PROVIDER_FEED_TOKEN", None)
            else:
                os.environ["TEST_PROVIDER_FEED_TOKEN"] = previous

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

    def feed_status(self):
        status, _, raw = self.request("GET", BASE + "/feeds", key=VIEWER)
        self.assertEqual(status, 200, raw)
        self.assertNotIn(FEED_TOKEN, raw.decode())
        self.assertNotIn(f"127.0.0.1:{self.feed.server_address[1]}", raw.decode())
        rows = json.loads(raw)["data"]
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]["id"], rows[0]["upstream"]), ("local", "provider"))
        return rows[0]

    def wait_feed(self, predicate):
        deadline = time.monotonic() + 10
        while True:
            row = self.feed_status()
            if predicate(row):
                return row
            if time.monotonic() >= deadline:
                self.fail("feed state did not converge: " + json.dumps(row))
            time.sleep(0.05)

    def feed_bills(self):
        status, _, raw = self.request("GET", BASE, key=VIEWER)
        self.assertEqual(status, 200, raw)
        return json.loads(raw)["data"]

    def test_feed_auto_import_replay_and_viewer_redaction(self):
        self.assertEqual(self.request("GET", BASE + "/feeds", key=None)[0], 401)
        self.assertEqual(self.request("GET", BASE + "/feeds", key=CALLER)[0], 401)
        status = self.wait_feed(lambda row: row["created"] == 2 and row["replayed"] >= 2 and row["last_error"] is None)
        self.assertIsNotNone(status["last_attempt"])
        self.assertIsNotNone(status["last_success"])
        bills = self.feed_bills()
        self.assertEqual({bill["reference"] for bill in bills}, {"feed-one", "feed-two"})
        self.assertEqual(len(bills), 2)
        with self.feed.lock:
            calls = list(self.feed.calls)
        self.assertGreaterEqual(len(calls), 2)
        self.assertTrue(all(call == ("/feed", "Bearer " + FEED_TOKEN) for call in calls))

    def test_feed_wrong_upstream_partial_import_and_recovery(self):
        failed = self.wait_feed(lambda row: row["last_error"] == "invalid_payload")
        self.assertEqual(failed["created"], 0)
        self.assertEqual(self.feed_bills(), [])
        with self.feed.lock:
            self.feed.mode = "partial"
        partial = self.wait_feed(lambda row: row["last_error"] == "import_failed" and row["created"] == 1)
        self.assertIsNone(partial["last_success"])
        self.assertEqual([bill["reference"] for bill in self.feed_bills()], ["feed-one"])
        with self.feed.lock:
            self.feed.mode = "invalid"
        self.wait_feed(lambda row: row["last_error"] == "invalid_payload" and row["created"] == 1)
        with self.feed.lock:
            self.feed.mode = "valid"
        recovered = self.wait_feed(lambda row: row["last_error"] is None and row["last_success"] is not None and
                                   row["created"] == 2 and row["replayed"] >= 1)
        self.assertIsNotNone(recovered["last_attempt"])
        self.assertEqual({bill["reference"] for bill in self.feed_bills()}, {"feed-one", "feed-two"})

    def test_anthropic_cost_pagination_freshness_and_recovery(self):
        self.assertEqual(self.request("GET", BASE + "/feeds", key=None)[0], 401)
        self.assertEqual(self.request("GET", BASE + "/feeds", key=CALLER)[0], 401)
        row = self.wait_feed(lambda item: item.get("cost_snapshot") is not None and
                             item["last_error"] is None)
        snapshot = row["cost_snapshot"]
        self.assertEqual(snapshot, {
            "starting_at": "2026-09-01T00:00:00Z",
            "ending_at": "2026-09-03T00:00:00Z",
            "data_refreshed_at": "2026-09-04T00:00:00Z",
            "currency": "USD",
            "amount_micros": 35802,
            "row_count": 2,
            "coverage": "watermark_reached",
        })
        self.assertEqual((row["created"], row["replayed"]), (0, 0))
        self.assertEqual(self.feed_bills(), [])
        with self.feed.lock:
            calls = list(self.feed.calls)
        self.assertGreaterEqual(len(calls), 2)
        first, second = calls[:2]
        self.assertEqual(first[0], "/v1/organizations/analytics/cost")
        self.assertEqual(second[0], first[0])
        self.assertEqual(first[1]["starting_at"], ["2026-09-01T00:00:00Z"])
        self.assertEqual(first[1]["ending_at"], ["2026-09-03T00:00:00Z"])
        self.assertEqual(second[1]["page"], ["cursor-two"])
        self.assertEqual(first[1]["group_by[]"], ["organization_id"])
        self.assertEqual(first[1]["time_bucket_width"], ["1d"])
        for _, _, headers in (first, second):
            self.assertEqual(headers, {
                "authorization": None,
                "api_key": FEED_TOKEN,
                "version": "2026-10-21",
                "beta": "analytics-usage-cost-2026-08-24",
            })

        with self.feed.lock:
            self.feed.mode = "wrong_org"
        failed = self.wait_feed(lambda item: item["last_error"] is not None)
        self.assertEqual(failed["cost_snapshot"], snapshot)
        self.assertEqual(self.feed_bills(), [])

        with self.feed.lock:
            self.feed.mode = "partial"
        partial = self.wait_feed(lambda item: item["last_error"] is None and
                                 (item.get("cost_snapshot") or {}).get("coverage") == "watermark_before_end")
        self.assertEqual(partial["cost_snapshot"]["amount_micros"], 35802)
        self.assertEqual(partial["cost_snapshot"]["data_refreshed_at"], "2026-09-01T12:00:00Z")

        with self.feed.lock:
            self.feed.mode = "unavailable"
        missing = self.wait_feed(lambda item: item["last_error"] is None and
                                 (item.get("cost_snapshot") or {}).get("coverage") == "unavailable")
        self.assertIsNone(missing["cost_snapshot"]["amount_micros"])
        self.assertEqual(missing["cost_snapshot"]["row_count"], 0)
        self.assertEqual(self.feed_bills(), [])

    def test_openai_cost_pagination_precision_and_recovery(self):
        self.assertEqual(self.request("GET", BASE + "/feeds", key=None)[0], 401)
        self.assertEqual(self.request("GET", BASE + "/feeds", key=CALLER)[0], 401)
        row = self.wait_feed(lambda item: item.get("cost_snapshot") is not None and
                             item["last_error"] is None)
        snapshot = row["cost_snapshot"]
        self.assertEqual(snapshot, {
            "starting_at": "2026-09-01T00:00:00Z",
            "ending_at": "2026-09-03T00:00:00Z",
            "data_refreshed_at": None,
            "currency": "USD",
            "amount_micros": 3580246,
            "row_count": 2,
            "coverage": "reported_buckets",
        })
        self.assertEqual((row["created"], row["replayed"]), (0, 0))
        self.assertEqual(self.feed_bills(), [])
        with self.feed.lock:
            calls = list(self.feed.calls)
        self.assertGreaterEqual(len(calls), 2)
        first, second = calls[:2]
        for path, query, headers in (first, second):
            self.assertEqual(path, "/v1/organization/costs")
            self.assertEqual(query["start_time"], ["1788220800"])
            self.assertEqual(query["end_time"], ["1788393600"])
            self.assertEqual(query["bucket_width"], ["1d"])
            self.assertEqual(headers, {
                "authorization": "Bearer " + FEED_TOKEN,
                "organization": "org-cost-test",
                "api_key": None,
            })
        self.assertNotIn("page", first[1])
        self.assertEqual(second[1]["page"], ["openai-cursor-two"])

        for mode in ("duplicate", "wrong_currency"):
            with self.feed.lock:
                self.feed.mode = mode
            failed = self.wait_feed(lambda item: item["last_error"] is not None)
            self.assertEqual(failed["cost_snapshot"], snapshot)
            self.assertEqual(self.feed_bills(), [])
            with self.feed.lock:
                self.feed.mode = "valid"
            self.wait_feed(lambda item: item["last_error"] is None)

        with self.feed.lock:
            self.feed.mode = "missing"
        missing = self.wait_feed(lambda item: item["last_error"] is None and
                                 (item.get("cost_snapshot") or {}).get("coverage") == "buckets_missing")
        self.assertEqual(missing["cost_snapshot"]["amount_micros"], 1234567)
        self.assertEqual(missing["cost_snapshot"]["row_count"], 1)
        with self.feed.lock:
            self.feed.mode = "unavailable"
        empty = self.wait_feed(lambda item: item["last_error"] is None and
                               (item.get("cost_snapshot") or {}).get("coverage") == "unavailable")
        self.assertIsNone(empty["cost_snapshot"]["amount_micros"])
        self.assertEqual(empty["cost_snapshot"]["row_count"], 0)
        self.assertEqual(self.feed_bills(), [])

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
