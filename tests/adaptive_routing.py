"""Local adaptive routing acceptance; build the gateway before running."""
import http.client
import json
import threading
import time
import unittest

from usage_persistence import ACCOUNT_A, CALLER_A, PROMPT, Upstream, UsagePersistence
from admin_api import AdminAPI, OPERATOR
import distributed_traffic as distributed
import prepaid_wallet as wallet
import response_cache as cache_fixture
import catalog_reload as catalog_fixture


class AdaptiveRouting(unittest.TestCase):
    setUp = UsagePersistence.setUp
    stop_server = UsagePersistence.stop_server
    stop_process = UsagePersistence.stop_process
    request = UsagePersistence.request
    chat = UsagePersistence.chat
    admin = AdminAPI.admin
    status = AdminAPI.status

    def start_process(self):
        source = self.path.read_text()
        self.path.write_text(source.replace("[models]", '[routing_strategies]\nchat = "least_inflight"\n[models]'))
        source = self.path.read_text()
        source += '\n[management.admins.reader]\nrole = "viewer"\nkey_env = "MANAGEMENT_VIEWER_KEY"\n[management.admins.writer]\nrole = "operator"\nkey_env = "MANAGEMENT_OPERATOR_KEY"\n'
        self.path.write_text(source)
        self.management_configured = True
        AdminAPI.start_process(self)

    def test_concurrent_stream_chooses_another_account_and_releases_on_disconnect(self):
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        self.addCleanup(connection.close)
        payload = json.dumps({"model": "chat", "stream": True, "messages": [{"role": "user", "content": PROMPT}]})
        connection.request("POST", "/v1/chat/completions", payload, {"Authorization": "Bearer " + CALLER_A, "Content-Type": "application/json"})
        response = connection.getresponse()
        self.addCleanup(response.close)
        self.assertEqual(response.status, 200)
        self.assertTrue(response.readline().startswith(b"data:"))
        self.assertEqual(self.chat()[0], 200)
        with self.server.lock:
            first, second = self.server.calls[-2:]
        self.assertNotEqual(first[1], second[1])
        response.close()
        connection.close()
        self.assertTrue(self.server.disconnected.wait(5))
        wait_active(self, 0)


def wait_active(case, expected):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        actual = case.status()["scheduler"]["active"]
        if actual == expected:
            return
        time.sleep(0.05)
    case.fail(f"scheduler active did not reach {expected}: {actual}")


class CredentialRotation(unittest.TestCase):
    setUp = UsagePersistence.setUp
    stop_server = UsagePersistence.stop_server
    stop_process = UsagePersistence.stop_process
    request = UsagePersistence.request
    admin = AdminAPI.admin
    status = AdminAPI.status

    def start_process(self):
        source = self.path.read_text().replace("[models]", '[routing_strategies]\nchat = "latency"\n[models]')
        self.path.write_text(source)
        AdminAPI.start_process(self)

    def open_stream(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        self.addCleanup(conn.close)
        payload = json.dumps({"model": "chat", "stream": True, "messages": [{"role": "user", "content": PROMPT}]})
        conn.request("POST", "/v1/chat/completions", payload, {"Authorization": "Bearer " + CALLER_A, "Content-Type": "application/json"})
        response = conn.getresponse()
        self.addCleanup(response.close)
        self.assertEqual(response.status, 200)
        self.assertTrue(response.readline().startswith(b"data:"))
        return conn, response

    def test_rotation_keeps_old_active_and_isolates_new_samples(self):
        old_conn, old_response = self.open_stream()
        self.assertEqual(self.status()["scheduler"]["valid_samples"], 1)
        initial = self.status()
        changed = self.path.read_text().replace('a = "USAGE_ACCOUNT_A"', 'a = "USAGE_ACCOUNT_B"')
        code, _, raw = self.admin("POST", "/admin/v1/config/apply", {"revision": initial["revision"], "toml": changed}, OPERATOR)
        self.assertEqual(code, 200, raw)
        self.assertFalse(json.loads(raw)["restart_required"])
        wait_active(self, 1)
        new_conn, new_response = self.open_stream()
        with self.server.lock:
            self.assertNotEqual(self.server.calls[-2][1], self.server.calls[-1][1])
        snapshot = self.status()["scheduler"]
        self.assertEqual(snapshot["active"], 2)
        self.assertEqual(snapshot["valid_samples"], 2)
        old_response.close()
        old_conn.close()
        wait_active(self, 1)
        new_response.close()
        new_conn.close()
        wait_active(self, 0)


class AdaptiveConfiguration(unittest.TestCase):
    setUp = UsagePersistence.setUp
    stop_server = UsagePersistence.stop_server
    stop_process = UsagePersistence.stop_process
    request = UsagePersistence.request
    start_process = AdminAPI.start_process
    admin = AdminAPI.admin
    status = AdminAPI.status

    def test_hot_apply_and_reject_unknown_alias_or_strategy(self):
        snapshot = self.status()
        self.assertEqual(snapshot["scheduler"]["stats_scope"], "local")
        original = self.path.read_text()
        changed = original.replace("[models]", '[routing_strategies]\nchat = "latency"\n[models]')
        code, _, raw = self.admin("POST", "/admin/v1/config/apply", {"revision": snapshot["revision"], "toml": changed}, OPERATOR)
        self.assertEqual(code, 200, raw)
        self.assertFalse(json.loads(raw)["restart_required"])
        current = self.status()["revision"]
        for invalid in (changed.replace('chat = "latency"', 'missing = "latency"'), changed.replace('chat = "latency"', 'chat = "unknown"')):
            code, _, _ = self.admin("POST", "/admin/v1/config/preview", {"revision": current, "toml": invalid}, OPERATOR)
            self.assertEqual(code, 400)


class LatencyUpstream(Upstream):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        auth = self.headers.get("Authorization")
        with self.server.lock:
            self.server.calls.append((self.path, auth, body))
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Connection", "close")
        self.end_headers()
        try:
            self.wfile.write(b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n')
            self.wfile.flush()
            time.sleep(0.20 if auth == "Bearer " + ACCOUNT_A else 0.01)
            self.wfile.write(b'data: {"choices":[{"delta":{"content":"hello"}}]}\n\ndata: [DONE]\n\n')
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass
        self.close_connection = True


class AdaptiveLatency(unittest.TestCase):
    setUp = UsagePersistence.setUp
    stop_server = UsagePersistence.stop_server
    stop_process = UsagePersistence.stop_process
    request = UsagePersistence.request

    def start_process(self):
        self.server.RequestHandlerClass = LatencyUpstream
        source = self.path.read_text()
        self.path.write_text(source.replace("[models]", '[routing_strategies]\nchat = "latency"\n[models]'))
        UsagePersistence.start_process(self)

    def test_content_delay_not_role_frame_drives_selection(self):
        body = {"model": "chat", "stream": True, "messages": [{"role": "user", "content": PROMPT}]}
        for _ in range(20):
            code, _, raw = self.request("POST", "/v1/chat/completions", body)
            self.assertEqual(code, 200, raw)
        with self.server.lock:
            selected = [call[1] for call in self.server.calls]
        self.assertIn("Bearer " + ACCOUNT_A, selected)
        self.assertNotEqual(selected[-1], "Bearer " + ACCOUNT_A)


class AdaptiveSharedAdmission(distributed.DistributedTraffic):
    def start_gateway(self, namespace, **kwargs):
        kwargs["rules"] = kwargs.get("rules", "") + '\n[routing_strategies]\nhold = "least_inflight"\n'
        return super().start_gateway(namespace, **kwargs)

    def test_shared_rejection_releases_selected_candidate(self):
        self.server.mode = "hold_sse"
        conn = http.client.HTTPConnection("127.0.0.1", self.ports[0], timeout=10)
        self.addCleanup(conn.close)
        payload = json.dumps({"model": "hold", "messages": [], "stream": True})
        conn.request("POST", "/v1/chat/completions", payload, {"Authorization": "Bearer " + distributed.CALLER, "Content-Type": "application/json"})
        response = conn.getresponse()
        self.addCleanup(response.close)
        self.assertEqual(response.status, 200)
        self.assertTrue(response.readline().startswith(b"data:"))
        before = len(self.calls())
        code, headers, raw = self.chat(self.ports[1], "hold")
        self.assertEqual(code, 429, raw)
        self.assertEqual(len(self.calls()), before)
        self.logs[1].flush()
        self.logs[1].seek(0)
        events = [json.loads(line).get("fields", {}) for line in self.logs[1].read().splitlines()]
        self.assertTrue(any(event.get("event") == "trace_route_selected" and event.get("request_id") == headers["x-request-id"] for event in events))
        self.wait_metrics(self.ports[1], {"sluice_scheduler_active": 0})
        response.close()
        conn.close()
        self.assertTrue(self.server.disconnected.wait(5))
        self.wait_metrics(self.ports[0], {"sluice_scheduler_active": 0})

    def test_redis_failure_is_closed_without_upstream_dispatch(self):
        self.stop_redis()
        before = len(self.calls())
        code, _, raw = self.chat(self.ports[0], "hold")
        self.assertEqual(code, 503, raw)
        self.assertEqual(len(self.calls()), before)
        self.wait_metrics(self.ports[0], {"sluice_scheduler_active": 0})


class AdaptiveCacheAndBudget(cache_fixture.ExactResponseCache):
    def start_process(self):
        if not hasattr(self, "cache_configured"):
            self.path.write_text(self.path.read_text().replace("[models]", '[routing_strategies]\nchat = "latency"\n[models]'))
        super().start_process()

    def scheduler_status(self):
        code, _, raw = self.request("GET", "/admin/v1/status", key=wallet.VIEWER)
        self.assertEqual(code, 200, raw)
        return json.loads(raw)["scheduler"]

    def first_content_count(self):
        code, _, raw = self.request("GET", "/admin/v1/metrics", key=wallet.VIEWER)
        self.assertEqual(code, 200, raw)
        prefix = 'sluice_first_content_seconds_count{protocol="all"} '
        return int(next(line[len(prefix):] for line in raw.decode().splitlines() if line.startswith(prefix)))

    def test_budget_denial_releases_candidate_without_dispatch(self):
        before = len(self.server.calls)
        code, _, raw = self.send()
        self.assertEqual(code, 402, raw)
        self.assertEqual(len(self.server.calls), before)
        self.assertEqual(self.scheduler_status()["active"], 0)

    def test_cache_hit_releases_candidate_without_sampling_or_dispatch(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        self.assertEqual(self.send()[0], 200)
        before_calls = len(self.server.calls)
        before_samples = self.first_content_count()
        code, headers, raw = self.send()
        self.assertEqual(code, 200, raw)
        self.assertEqual(headers["x-sluice-response-cache"], "hit")
        self.assertEqual(len(self.server.calls), before_calls)
        self.assertEqual(self.first_content_count(), before_samples)
        self.assertEqual(self.scheduler_status()["active"], 0)

    def test_failed_ledger_blocks_next_dispatch_and_releases_active(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        self.server.RequestHandlerClass = cache_fixture.FaultUpstream
        self.server.fault_mode = "locked"
        self.server.usage_db = self.db
        self.server.lock_acquired = threading.Event()
        self.server.release_lock = threading.Event()
        self.server.lock_released = threading.Event()
        self.addCleanup(self.server.release_lock.set)
        try:
            code, _, raw = self.send()
            self.assertEqual(code, 503, raw)
            self.assertTrue(self.server.lock_acquired.is_set())
        finally:
            self.server.release_lock.set()
        self.assertTrue(self.server.lock_released.wait(5))
        before = len(self.server.calls)
        self.assertEqual(self.send()[0], 503)
        self.assertEqual(len(self.server.calls), before)
        self.assertEqual(self.scheduler_status()["active"], 0)


class AdaptiveSession(catalog_fixture.CatalogReload):
    def start_process(self):
        if not hasattr(self, "canary_fixture"):
            self.path.write_text(self.path.read_text().replace("[models]", '[routing_strategies]\nchat = "least_inflight"\n[models]'))
        super().start_process()

    def test_old_session_stays_bound_after_strategy_and_catalog_change(self):
        self.assertEqual(self.chat_with(session="old")[0], 200)
        source = self.path.read_text().replace('chat = "least_inflight"', 'chat = "weighted"')
        self.assertEqual(self.apply_source(source)[0], 200)
        catalog_fixture.CatalogReload.test_reorder_and_delete_keep_old_session_and_new_route(self)

    def test_current_grant_still_controls_old_session(self):
        catalog_fixture.CatalogReload.test_revoke_old_session_permission_and_restore_by_rollback(self)


def load_tests(loader, standard_tests, pattern):
    classes = (AdaptiveRouting, CredentialRotation, AdaptiveConfiguration, AdaptiveLatency,
               AdaptiveSharedAdmission, AdaptiveCacheAndBudget, AdaptiveSession)
    suite = unittest.TestSuite()
    for cls in classes:
        for name in cls.__dict__:
            if name.startswith("test_"):
                suite.addTest(cls(name))
    return suite


if __name__ == "__main__":
    unittest.main()
