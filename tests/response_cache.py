"""Local exact response cache acceptance; build the gateway before running."""
import json
import sqlite3
import threading
import unittest

import admin_api
import prepaid_wallet as wallet_fixture
import subscriptions
import usage_persistence as fixture


class FaultUpstream(fixture.Upstream):
    def do_POST(self):
        mode = getattr(self.server, "fault_mode", None)
        if mode is None:
            return super().do_POST()
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with self.server.lock:
            self.server.calls.append((self.path, self.headers.get("Authorization"), body))
        if mode == "error":
            data = b'{"error":"temporary failure"}'
            self.send_response(500)
            self.send_header("Content-Type", "application/json")
        elif mode == "stream":
            data = (b'data: {"id":"stream","object":"chat.completion.chunk","model":"real-model",'
                    b'"choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}],'
                    b'"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}\n\n'
                    b'data: [DONE]\n\n')
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
        else:
            connection = sqlite3.connect(str(self.server.usage_db), timeout=5)
            connection.execute("BEGIN IMMEDIATE")
            self.server.lock_acquired.set()
            data = json.dumps({"id": "chat_local", "object": "chat.completion", "model": body["model"],
                               "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"},
                                            "finish_reason": "stop"}],
                               "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)
        self.wfile.flush()
        if mode == "locked":
            try:
                self.server.release_lock.wait(15)
            finally:
                connection.rollback()
                connection.close()
                self.server.lock_released.set()


class BridgeLockedUpstream(fixture.Upstream):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with self.server.lock:
            self.server.calls.append((self.path, self.headers.get("Authorization"), body))
        connection = None
        if self.path.endswith("/chat/completions"):
            self.send_response(429)
            self.send_header("x-ratelimit-scope", "account")
            data = b'{"error":"try another account"}'
        else:
            connection = sqlite3.connect(str(self.server.usage_db), timeout=5)
            connection.execute("BEGIN IMMEDIATE")
            self.server.lock_acquired.set()
            self.send_response(200)
            data = json.dumps({"id": "resp_up", "object": "response", "created_at": 1,
                               "model": body["model"], "status": "completed",
                               "output": [{"type": "message", "role": "assistant", "status": "completed",
                                           "content": [{"type": "output_text", "text": "ok", "annotations": []}]}],
                               "usage": {"input_tokens": 3, "output_tokens": 2, "total_tokens": 5}}).encode()
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)
        self.wfile.flush()
        if connection is not None:
            try:
                self.server.release_lock.wait(15)
            finally:
                connection.rollback()
                connection.close()
                self.server.lock_released.set()


class ExactResponseCache(unittest.TestCase):
    setUp = fixture.UsagePersistence.setUp
    stop_server = fixture.UsagePersistence.stop_server
    stop_process = fixture.UsagePersistence.stop_process
    request = fixture.UsagePersistence.request
    chat = fixture.UsagePersistence.chat
    usage = fixture.UsagePersistence.usage
    wait_row = fixture.UsagePersistence.wait_row
    wallet = wallet_fixture.PrepaidWallet.wallet
    adjustment = wallet_fixture.PrepaidWallet.adjustment

    def start_process(self):
        if not hasattr(self, "cache_configured"):
            config = self.path.read_text().replace('b = "USAGE_ACCOUNT_B"\n', "")
            if self._testMethodName != "test_default_disabled":
                config += '''
[response_cache]
callers = ["a", "b"]
ttl_secs = 60
max_entries = 10
max_total_bytes = 20000
max_entry_bytes = 10000
'''
            config += '''
[chat_request_policy.chat]
blocked_literals = ["forbidden phrase"]
redacted_literals = ["sensitive phrase"]
'''
            if self._testMethodName == "test_revoked_caller_cannot_use_cached_reply":
                config += '\n[management]\nidentity = true\n'
            if self._testMethodName == "test_rate_limit_applies_to_hits":
                config += '''
[traffic.callers.a]
requests_per_minute = 2
'''
            if self._testMethodName == "test_ip_limit_applies_to_hits":
                config += '\n[traffic.ip]\nrequests_per_minute = 2\n'
            self.path.write_text(config)
            self.cache_configured = True
        wallet_fixture.PrepaidWallet.start_process(self)

    def send(self, key=fixture.CALLER_A, **extra):
        body = {"model": "chat", "messages": [{"role": "user", "content": fixture.PROMPT}], **extra}
        return self.request("POST", "/v1/chat/completions", body, key)

    def test_hit_zero_cost_wallet_admission_and_identity(self):
        self.assertEqual(self.adjustment(delta=30)[0], 200)
        status, first_headers, first = self.send()
        self.assertEqual(status, 200, first)
        self.assertEqual(self.wallet()["balance_micros"], 25)
        status, headers, raw = self.send()
        self.assertEqual(status, 200, raw)
        self.assertEqual(headers["x-sluice-response-cache"], "hit")
        self.assertNotEqual(headers["x-request-id"], first_headers["x-request-id"])
        self.assertNotEqual(json.loads(raw)["id"], json.loads(first)["id"])
        self.assertEqual(len(self.server.calls), 1)
        row = self.wait_row(headers["x-request-id"])
        self.assertEqual(row["outcome"], "response_cache_hit")
        self.assertEqual(row["charge"]["amount_micros"], 0)
        self.assertEqual(row["upstream_cost_micros"], 0)
        self.assertEqual(row["prompt_tokens"], 3)
        self.assertEqual(self.wallet()["balance_micros"], 25)
        self.assertEqual(self.wallet()["held_micros"], 0)
        self.assertEqual(self.adjustment(reference="remove-credit", delta=-6)[0], 200)
        status, _, _ = self.send()
        self.assertEqual(status, 402)
        self.assertEqual(len(self.server.calls), 1)
        self.assertEqual(self.send(key="invalid")[0], 401)
        self.assertEqual(len(self.server.calls), 1)

    def test_caller_and_request_isolation_and_tool_bypass(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        self.assertEqual(self.adjustment(caller="b", reference="credit-b", delta=100)[0], 200)
        self.assertEqual(self.send()[0], 200)
        self.assertEqual(self.send(key=fixture.CALLER_B)[0], 200)
        self.assertEqual(len(self.server.calls), 2)
        self.assertEqual(self.send(temperature=0)[0], 200)
        self.assertEqual(len(self.server.calls), 3)
        self.assertEqual(self.send(tools=[])[0], 200)
        self.assertEqual(self.send(tools=[])[0], 200)
        self.assertEqual(len(self.server.calls), 5)
        status, _, _ = self.send(model="not-allowed")
        self.assertEqual(status, 404)
        self.assertEqual(len(self.server.calls), 5)

    def test_missing_usage_never_populates(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        self.server.omit_usage = True
        self.assertEqual(self.send()[0], 200)
        self.server.omit_usage = False
        # The first dispatched request retains its hold; enough credit remains.
        self.assertEqual(self.send()[0], 200)
        self.assertEqual(len(self.server.calls), 2)

    def test_policy_applies_before_lookup(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        def with_text(value):
            return self.send(messages=[{"role": "user", "content": value}])
        self.assertEqual(with_text("sensitive phrase")[0], 200)
        self.assertEqual(with_text("sensitive phrase")[1]["x-sluice-response-cache"], "hit")
        self.assertEqual(with_text("forbidden phrase")[0], 403)
        self.assertEqual(len(self.server.calls), 1)

    def test_rate_limit_applies_to_hits(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        self.assertEqual(self.send()[0], 200)
        self.assertEqual(self.send()[1]["x-sluice-response-cache"], "hit")
        self.assertEqual(self.send()[0], 429)
        self.assertEqual(len(self.server.calls), 1)

    def test_ip_limit_applies_to_hits(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        self.assertEqual(self.send()[0], 200)
        self.assertEqual(self.send()[1]["x-sluice-response-cache"], "hit")
        status, _, raw = self.send()
        self.assertEqual(status, 429, raw)
        self.assertEqual(json.loads(raw)["error"]["scope"], "ip")
        self.assertEqual(len(self.server.calls), 1)

    def test_unknown_vendor_fields_bypass_without_rejection(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        for extra in ({"session_id": "vendor-session"}, {"vendor_video": {"format": "text"}}):
            for _ in range(2):
                status, headers, raw = self.send(**extra)
                self.assertEqual(status, 200, raw)
                self.assertNotIn("x-sluice-response-cache", headers)
        self.assertEqual(len(self.server.calls), 4)

    def test_unknown_vendor_usage_never_populates_cache(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        self.server.usage["prompt_cache_hit_tokens"] = 2
        for _ in range(2):
            status, headers, raw = self.send()
            self.assertEqual(status, 200, raw)
            self.assertEqual(json.loads(raw)["usage"]["prompt_cache_hit_tokens"], 2)
            self.assertNotIn("x-sluice-response-cache", headers)
        self.assertEqual(len(self.server.calls), 2)

    def test_default_disabled(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        self.assertEqual(self.send()[0], 200)
        self.assertEqual(self.send()[0], 200)
        self.assertEqual(len(self.server.calls), 2)

    def test_runtime_revision_isolates_entries(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        self.assertEqual(self.send()[0], 200)
        self.assertEqual(self.send()[1]["x-sluice-response-cache"], "hit")
        status, _, raw = self.request("GET", "/admin/v1/status", key=wallet_fixture.VIEWER)
        self.assertEqual(status, 200, raw)
        revision = json.loads(raw)["revision"]
        config = self.path.read_text() + "\n# response cache revision test\n"
        status, _, raw = self.request("POST", "/admin/v1/config/apply",
                                      {"revision": revision, "toml": config}, wallet_fixture.OPERATOR)
        self.assertEqual(status, 200, raw)
        result = self.send()
        self.assertEqual(result[0], 200, result[2])
        self.assertNotIn("x-sluice-response-cache", result[1])
        self.assertEqual(len(self.server.calls), 2)

    def test_revoked_caller_cannot_use_cached_reply(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        team = "/admin/v1/identity/teams/alpha"
        member = team + "/members/alice"
        binding = member + "/keys/a"
        for path in (team, member, binding):
            self.assertEqual(self.request("PUT", path, key=wallet_fixture.OPERATOR)[0], 204)
        self.assertEqual(self.send()[0], 200)
        self.assertEqual(self.send()[1]["x-sluice-response-cache"], "hit")
        self.assertEqual(self.request("POST", binding + "/revoke", key=wallet_fixture.OPERATOR)[0], 204)
        self.assertEqual(self.send()[0], 401)
        self.assertEqual(len(self.server.calls), 1)
        status = self.request("GET", "/admin/v1/status", key=wallet_fixture.VIEWER)
        self.assertEqual(json.loads(status[2])["response_cache"]["hits"], 1)

    def test_stream_and_upstream_errors_bypass_cache(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        self.server.RequestHandlerClass = FaultUpstream
        self.server.fault_mode = "stream"
        for _ in range(2):
            status, headers, raw = self.send(stream=True)
            self.assertEqual(status, 200, raw)
            self.assertNotIn("x-sluice-response-cache", headers)
        self.assertEqual(len(self.server.calls), 2)
        self.server.fault_mode = "error"
        for _ in range(2):
            status, headers, _ = self.send()
            self.assertNotEqual(status, 200)
            self.assertNotIn("x-sluice-response-cache", headers)
        self.assertEqual(len(self.server.calls), 4)

    def test_usage_commit_failure_does_not_populate_cache(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        self.server.RequestHandlerClass = FaultUpstream
        self.server.fault_mode = "locked"
        self.server.usage_db = self.db
        self.server.lock_acquired = threading.Event()
        self.server.release_lock = threading.Event()
        self.server.lock_released = threading.Event()
        self.addCleanup(self.server.release_lock.set)
        try:
            status, _, raw = self.send()
            self.assertTrue(self.server.lock_acquired.is_set())
            self.assertEqual(status, 503, raw)
        finally:
            self.server.release_lock.set()
        self.assertTrue(self.server.lock_released.wait(5))
        status, _, raw = self.request("GET", "/admin/v1/status", key=wallet_fixture.VIEWER)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["response_cache"]["entries"], 0)
        self.assertEqual(len(self.server.calls), 1)
        # A failed usage writer remains unavailable until process restart.
        self.assertEqual(self.send()[0], 503)
        self.assertEqual(len(self.server.calls), 1)
        self.stop_process()
        self.server.fault_mode = None
        self.start_process()
        status, headers, raw = self.send()
        self.assertEqual(status, 200, raw)
        self.assertNotIn("x-sluice-response-cache", headers)
        self.assertEqual(len(self.server.calls), 2)


class CacheWithoutUsage(unittest.TestCase):
    setUp = fixture.UsagePersistence.setUp
    stop_server = fixture.UsagePersistence.stop_server
    stop_process = fixture.UsagePersistence.stop_process
    request = fixture.UsagePersistence.request
    chat = fixture.UsagePersistence.chat

    def start_process(self):
        if not hasattr(self, "cache_configured"):
            config = self.path.read_text().replace('b = "USAGE_ACCOUNT_B"\n', "")
            start = config.index("[usage]")
            models = config.index("[models]")
            config = config[:start] + config[models:]
            config += '''
[response_cache]
callers = ["a"]
ttl_secs = 60
max_entries = 10
max_total_bytes = 20000
max_entry_bytes = 10000
'''
            self.path.write_text(config)
            self.cache_configured = True
        admin_api.AdminAPI.start_process(self)

    def test_cache_hit_without_usage_store_has_trace_and_no_ledger(self):
        status, first_headers, first = self.chat()
        self.assertEqual(status, 200, first)
        status, headers, raw = self.chat()
        self.assertEqual(status, 200, raw)
        self.assertEqual(headers["x-sluice-response-cache"], "hit")
        self.assertNotEqual(headers["x-request-id"], first_headers["x-request-id"])
        self.assertNotEqual(headers["x-trace-id"], first_headers["x-trace-id"])
        self.assertEqual(len(self.server.calls), 1)
        self.assertFalse(self.db.exists())
        status, _, raw = self.request("GET", "/v1/usage")
        self.assertEqual(status, 503, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "usage_unavailable")
        status, _, raw = self.request("GET", "/admin/v1/metrics", key=admin_api.VIEWER)
        self.assertEqual(status, 200, raw)
        self.assertIn(b'sluice_response_cache_events_total{event="hit"} 1', raw)
        self.log.flush()
        self.log.seek(0)
        records = [json.loads(line)["fields"] for line in self.log.read().splitlines() if line.startswith("{")]
        completion = next(row for row in records
                          if row.get("request_id") == headers["x-request-id"]
                          and row.get("event") == "request_completed")
        self.assertEqual(completion["outcome"], "response_cache_hit")
        self.assertEqual(completion["attempts"], 0)
        self.assertEqual(completion["total_tokens"], 5)
        self.assertNotIn("currency", completion)
        self.assertNotIn("charge", completion)


class CacheWithoutSalePricing(unittest.TestCase):
    setUp = fixture.UsagePersistence.setUp
    stop_server = fixture.UsagePersistence.stop_server
    stop_process = fixture.UsagePersistence.stop_process
    request = fixture.UsagePersistence.request
    chat = fixture.UsagePersistence.chat
    usage = fixture.UsagePersistence.usage
    wait_row = fixture.UsagePersistence.wait_row

    def start_process(self):
        if not hasattr(self, "cache_configured"):
            config = self.path.read_text().replace('b = "USAGE_ACCOUNT_B"\n', "")
            start = config.index("[usage.pricing]")
            models = config.index("[models]")
            if self._testMethodName == "test_no_pricing":
                config = config[:start] + config[models:]
            else:
                config = config[:start] + '[usage.pricing]\ncurrency = "USD"\n' + config[models:]
            if self._testMethodName in ("test_bridge_bypasses_durable_commit",
                                        "test_native_retry_to_bridge_bypasses_durable_commit"):
                backup = '{ upstream = "backup", model = "responses-real", convert_from = "chat_completions", priority = 1 }'
                targets = backup
                if self._testMethodName == "test_native_retry_to_bridge_bypasses_durable_commit":
                    targets = '{ upstream = "provider", model = "real-model", priority = 0 }, ' + backup
                config = config.replace('chat = [{ upstream = "provider", model = "real-model" }]',
                                        'chat = [' + targets + ']')
                port = self.server.server_address[1]
                config += f'''
[upstreams.backup]
base_url = "http://127.0.0.1:{port}/v1"
[upstreams.backup.accounts]
bridge = "USAGE_ACCOUNT_B"
[upstreams.backup.models.responses-real]
protocols = ["responses"]
inputs = ["text"]
'''
            config += '''
[response_cache]
callers = ["a"]
ttl_secs = 60
max_entries = 10
max_total_bytes = 20000
max_entry_bytes = 10000
'''
            self.path.write_text(config)
            self.cache_configured = True
        admin_api.AdminAPI.start_process(self)

    def assert_free_hit(self, currency):
        self.assertEqual(self.chat()[0], 200)
        status, headers, raw = self.chat()
        self.assertEqual(status, 200, raw)
        self.assertEqual(headers["x-sluice-response-cache"], "hit")
        row = self.wait_row(headers["x-request-id"])
        self.assertEqual(row["charge"]["amount_micros"], 0)
        self.assertEqual(row["charge"]["version"], "response-cache-v1")
        self.assertEqual(row["charge"]["reason"], "response_cache_hit")
        self.assertEqual(row["currency"], currency)
        self.assertEqual(row["upstream_cost_micros"], 0)
        self.assertEqual(len(self.server.calls), 1)

    def test_no_pricing(self):
        self.assert_free_hit(None)

    def test_missing_alias_price(self):
        self.assert_free_hit("USD")

    def test_failed_cache_hit_durable_commit_is_not_counted(self):
        self.assertEqual(self.chat()[0], 200)
        connection = sqlite3.connect(str(self.db), timeout=5)
        try:
            connection.execute("BEGIN IMMEDIATE")
            status, headers, raw = self.chat()
            self.assertEqual(status, 503, raw)
            self.assertNotIn("x-sluice-response-cache", headers)
        finally:
            connection.rollback()
            connection.close()
        status, _, raw = self.request("GET", "/admin/v1/status", key=admin_api.VIEWER)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["response_cache"]["hits"], 0)
        self.assertEqual(len(self.server.calls), 1)

    def assert_bridge_does_not_wait_for_sqlite(self, expected_calls):
        self.server.RequestHandlerClass = BridgeLockedUpstream
        self.server.usage_db = self.db
        self.server.lock_acquired = threading.Event()
        self.server.release_lock = threading.Event()
        self.server.lock_released = threading.Event()
        self.addCleanup(self.server.release_lock.set)
        try:
            status, headers, raw = self.chat()
            self.assertTrue(self.server.lock_acquired.is_set())
            self.assertEqual(status, 200, raw)
            self.assertNotIn("x-sluice-response-cache", headers)
            self.assertEqual(len(self.server.calls), expected_calls)
        finally:
            self.server.release_lock.set()
        self.assertTrue(self.server.lock_released.wait(5))
        status, _, raw = self.request("GET", "/admin/v1/status", key=admin_api.VIEWER)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["response_cache"]["entries"], 0)

    def test_bridge_bypasses_durable_commit(self):
        self.assert_bridge_does_not_wait_for_sqlite(1)

    def test_native_retry_to_bridge_bypasses_durable_commit(self):
        self.assert_bridge_does_not_wait_for_sqlite(2)


class CacheSubscriptions(unittest.TestCase):
    setUp = fixture.UsagePersistence.setUp
    stop_server = fixture.UsagePersistence.stop_server
    stop_process = fixture.UsagePersistence.stop_process
    request = fixture.UsagePersistence.request
    chat = fixture.UsagePersistence.chat
    usage = fixture.UsagePersistence.usage
    wait_row = fixture.UsagePersistence.wait_row
    wallet = wallet_fixture.PrepaidWallet.wallet
    adjustment = wallet_fixture.PrepaidWallet.adjustment
    buy = subscriptions.Subscriptions.buy
    purchase = subscriptions.Subscriptions.purchase
    listing = subscriptions.Subscriptions.listing

    def start_process(self):
        if not hasattr(self, "subscription_cache_configured"):
            config = self.path.read_text().replace('b = "USAGE_ACCOUNT_B"\n', "")
            config += '''
[response_cache]
callers = ["a"]
ttl_secs = 60
max_entries = 10
max_total_bytes = 20000
max_entry_bytes = 10000
[usage.subscriptions]
required_callers = ["a"]
[usage.subscriptions.plans.basic]
price_micros = 10
duration_secs = 3600
model_aliases = ["chat"]
max_requests = 2
'''
            self.path.write_text(config)
            self.subscription_cache_configured = True
        wallet_fixture.PrepaidWallet.start_process(self)

    def test_cache_hit_consumes_subscription_quota_without_wallet_charge(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        self.purchase()
        first = self.chat()
        self.assertEqual(first[0], 200, first[2])
        after_first = self.wallet()["balance_micros"]
        second = self.chat()
        self.assertEqual(second[0], 200, second[2])
        self.assertEqual(second[1]["x-sluice-response-cache"], "hit")
        row = self.wait_row(second[1]["x-request-id"])
        self.assertEqual(row["charge"]["amount_micros"], 0)
        self.assertEqual(row["upstream_cost_micros"], 0)
        self.assertEqual(row["attempts"], [])
        self.assertEqual(self.wallet()["balance_micros"], after_first)
        self.assertEqual(self.wallet()["held_micros"], 0)
        active = next(item for item in self.listing()["subscriptions"] if item["status"] == "active")
        self.assertEqual(active["used_requests"], 2)
        status, _, raw = self.chat()
        self.assertEqual(status, 429, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "subscription_quota_exhausted")
        self.assertEqual(len(self.server.calls), 1)

if __name__ == "__main__":
    unittest.main()
