"""Traffic control HTTP acceptance tests. Build first, then run this file."""
import concurrent.futures
import http.client
import json
from pathlib import Path
import signal
import socket
import threading
import time

from gateway_e2e import CALLER, OTHER_CALLER, GatewayFixture


class TrafficFixture(GatewayFixture):
    traffic = ""
    two_accounts = False

    def configure(self, _config, upstream):
        accounts = 'a = "TEST_UPSTREAM_A"\n'
        if self.two_accounts:
            accounts += 'b = "TEST_UPSTREAM_B"\n'
        return f'''listen = "127.0.0.1:{self.port}"
[models]
first = [{{ upstream = "primary", model = "one" }}]
second = [{{ upstream = "primary", model = "two" }}]
[upstreams.primary]
base_url = "http://127.0.0.1:{upstream}/v1"
[upstreams.primary.accounts]
{accounts}
[callers.team-a]
key_env = "SLUICE_CALLER_KEY"
models = ["first", "second"]
[callers.team-b]
key_env = "TEST_OTHER_CALLER"
models = ["first", "second"]
{self.traffic}
'''

    def chat(self, model="first", *, key=CALLER, headers=None, **extra):
        return self.request("POST", "/v1/chat/completions",
                            {"model": model, "messages": [], **extra}, key=key, headers=headers)

    def rejected(self, result, scope, kind):
        status, headers, raw = result
        self.assertEqual(status, 429, raw)
        error = json.loads(raw)["error"]
        self.assertEqual(error["code"], f"local_{kind}_limit")
        self.assertEqual(error["scope"], scope)
        if kind == "rate":
            retry = next((v for k, v in headers.items() if k.lower() == "retry-after"), None)
            self.assertIsNotNone(retry)
            self.assertGreater(int(retry), 0)
        request_id = next((v for k, v in headers.items() if k.lower() == "x-request-id"), None)
        self.assertTrue(request_id)
        self.log.flush()
        self.log.seek(0)
        records = [json.loads(line)["fields"] for line in self.log.read().splitlines() if line.startswith("{")]
        self.assertTrue(any(r.get("event") == "traffic_rejected" and r.get("scope") == scope
                            and r.get("kind") == kind and r.get("request_id") == request_id
                            for r in records), records)

    def open_stream(self, model="first", key=CALLER, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        self.addCleanup(conn.close)
        request_headers = {"Authorization": "Bearer " + key, "Content-Type": "application/json"}
        request_headers.update(headers or {})
        conn.request("POST", "/v1/chat/completions",
                     json.dumps({"model": model, "messages": [], "stream": True}), request_headers)
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        self.assertTrue(response.readline().startswith(b"data: "))
        return conn, response

    def eventually_success(self, model="first", key=CALLER, headers=None):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            result = self.chat(model, key=key, headers=headers)
            if result[0] == 200:
                return
            self.assertEqual(result[0], 429, result)
            time.sleep(0.05)
        self.fail("concurrency permit was not released within 5 seconds")

    def held_stream_rejects_and_releases(self, scope, blocked_model="first", blocked_key=CALLER):
        self.state["stream_end"] = "observe_cancel"
        conn, response = self.open_stream()
        self.assertTrue(self.state["first_sent"].wait(1))
        before = len(self.calls())
        self.rejected(self.chat(blocked_model, key=blocked_key), scope, "concurrency")
        self.assertEqual(len(self.calls()), before)
        response.close()
        conn.close()
        self.assertTrue(self.state["disconnected"].wait(5))
        self.eventually_success(blocked_model, blocked_key)


class CallerRate(TrafficFixture):
    traffic = '[traffic.callers.team-a]\nrequests_per_minute = 1'

    def test_caller_isolated_across_aliases_and_other_caller(self):
        self.assertEqual(self.chat()[0], 200)
        before = len(self.calls())
        self.rejected(self.chat("second"), "caller", "rate")
        self.assertEqual(len(self.calls()), before)
        self.assertEqual(self.chat(key=OTHER_CALLER)[0], 200)


class ModelRate(TrafficFixture):
    traffic = '[traffic.models.first]\nrequests_per_minute = 1'

    def test_alias_shared_between_callers(self):
        self.assertEqual(self.chat()[0], 200)
        before = len(self.calls())
        self.rejected(self.chat(key=OTHER_CALLER), "model", "rate")
        self.assertEqual(len(self.calls()), before)
        self.assertEqual(self.chat("second", key=OTHER_CALLER)[0], 200)


class AccountRate(TrafficFixture):
    traffic = '[traffic.accounts.primary.a]\nrequests_per_minute = 1'

    def test_account_shared_between_aliases(self):
        self.assertEqual(self.chat()[0], 200)
        before = len(self.calls())
        self.rejected(self.chat("second", key=OTHER_CALLER), "account", "rate")
        self.assertEqual(len(self.calls()), before)


class CallerConcurrency(TrafficFixture):
    traffic = '[traffic.callers.team-a]\nmax_concurrent = 1'

    def test_stream_occupies_caller_until_client_closes(self):
        self.held_stream_rejects_and_releases("caller", "second")


class ModelConcurrency(TrafficFixture):
    traffic = '[traffic.models.first]\nmax_concurrent = 1'

    def test_stream_occupies_alias_across_callers_until_client_closes(self):
        self.held_stream_rejects_and_releases("model", blocked_key=OTHER_CALLER)


class AccountConcurrency(TrafficFixture):
    traffic = '[traffic.accounts.primary.a]\nmax_concurrent = 1'

    def test_stream_occupies_account_across_aliases_until_client_closes(self):
        self.held_stream_rejects_and_releases("account", "second", OTHER_CALLER)

    def test_stream_normal_end_and_error_release(self):
        for end in ("done", "interrupt"):
            self.state["release"].clear()
            self.state["stream_end"] = end
            conn, response = self.open_stream()
            self.rejected(self.chat("second"), "account", "concurrency")
            self.state["release"].set()
            try:
                response.read()
            except (http.client.IncompleteRead, ConnectionError):
                pass
            response.close()
            conn.close()
            self.eventually_success("second")

    def test_parallel_admission_never_exceeds_limit(self):
        self.state["stream_end"] = "observe_cancel"
        conn, response = self.open_stream()
        before = len(self.calls())
        barrier = threading.Barrier(12)
        def attempt(_):
            barrier.wait(timeout=5)
            return self.chat("second", key=OTHER_CALLER)
        with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
            results = list(pool.map(attempt, range(12)))
        for result in results:
            self.rejected(result, "account", "concurrency")
        self.assertEqual(len(self.calls()), before)
        response.close()
        conn.close()
        self.assertTrue(self.state["disconnected"].wait(5))
        self.eventually_success("second", OTHER_CALLER)


class RacingAdmission(TrafficFixture):
    traffic = '[traffic.accounts.primary.a]\nmax_concurrent = 2'

    def test_empty_capacity_is_reserved_atomically(self):
        barrier = threading.Barrier(8)
        def attempt(_):
            conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
            barrier.wait(timeout=5)
            conn.request("POST", "/v1/chat/completions",
                         json.dumps({"model": "first", "messages": [], "stream": True}),
                         {"Authorization": "Bearer " + CALLER, "Content-Type": "application/json"})
            response = conn.getresponse()
            if response.status == 200:
                self.assertTrue(response.readline().startswith(b"data: "))
                return conn, response, None
            result = (response.status, dict(response.getheaders()), response.read())
            conn.close()
            return None, None, result

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(attempt, range(8)))
        opened = [(conn, response) for conn, response, result in results if result is None]
        try:
            self.assertEqual(len(opened), 2)
            rejected = [result for _, _, result in results if result is not None]
            self.assertEqual(len(rejected), 6)
            for result in rejected:
                self.rejected(result, "account", "concurrency")
            self.assertEqual(len(self.calls()), 2)
        finally:
            self.state["release"].set()
            for conn, response in opened:
                response.close()
                conn.close()
        self.eventually_success()


class PreFirstCancellation(TrafficFixture):
    traffic = '[traffic.accounts.primary.a]\nmax_concurrent = 1'

    def test_client_disconnect_before_first_event_releases_permit(self):
        self.state["stream_end"] = "observe_pre_first_cancel"
        body = json.dumps({"model": "first", "messages": [], "stream": True}).encode()
        request = (b"POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\n"
                   + ("Authorization: Bearer " + CALLER + "\r\n").encode()
                   + b"Content-Type: application/json\r\n"
                   + f"Content-Length: {len(body)}\r\n\r\n".encode() + body)
        client = socket.create_connection(("127.0.0.1", self.port), timeout=5)
        self.addCleanup(client.close)
        client.sendall(request)
        self.assertTrue(self.state["received"].wait(5), "mock did not receive stream")
        before = len(self.calls())
        self.rejected(self.chat("second"), "account", "concurrency")
        self.assertEqual(len(self.calls()), before)
        client.shutdown(socket.SHUT_RDWR)
        client.close()
        self.assertTrue(self.state["disconnected"].wait(5), "upstream did not observe cancellation")
        self.eventually_success("second")


class AccountReload(TrafficFixture):
    traffic = '[traffic.accounts.primary.a]\nrequests_per_minute = 1'

    def test_credential_rotation_preserves_stable_account_limit(self):
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual(self.calls()[-1][0], "a")
        path = Path(self.temp.name) / "config.toml"
        path.write_text(path.read_text().replace('a = "TEST_UPSTREAM_A"', 'a = "TEST_UPSTREAM_B"'))
        self.proc.send_signal(signal.SIGHUP)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            self.log.flush()
            self.log.seek(0)
            records = [json.loads(line)["fields"] for line in self.log.read().splitlines() if line.startswith("{")]
            if any(r.get("event") == "accounts_reloaded" for r in records):
                break
            self.assertFalse(any(r.get("event") == "accounts_reload_failed" for r in records), records)
            time.sleep(0.05)
        else:
            self.fail("account reload timed out")
        before = len(self.calls())
        self.rejected(self.chat("second"), "account", "rate")
        self.assertEqual(len(self.calls()), before)


class SameNameDifferentUpstreams(TrafficFixture):
    traffic = '[traffic.accounts.primary.a]\nrequests_per_minute = 1'

    def configure(self, config, upstream):
        config = super().configure(config, upstream)
        config = config.replace('second = [{ upstream = "primary", model = "two" }]',
                                'second = [{ upstream = "backup", model = "two" }]')
        return config + f'''
[upstreams.backup]
base_url = "http://127.0.0.1:{upstream}/v1"
[upstreams.backup.accounts]
a = "TEST_UPSTREAM_B"
'''

    def test_account_ids_are_scoped_to_upstream(self):
        self.assertEqual(self.chat()[0], 200)
        before = len(self.calls())
        self.rejected(self.chat(), "account", "rate")
        self.assertEqual(len(self.calls()), before)
        self.assertEqual(self.chat("second")[0], 200)
        self.assertEqual(self.calls()[-1][0], "b")


class AccountFallback(TrafficFixture):
    two_accounts = True
    traffic = '[traffic.accounts.primary.a]\nrequests_per_minute = 1'

    def test_exhausted_account_falls_through_to_other_account(self):
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual(self.calls()[-1][0], "a")
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual(self.calls()[-1][0], "b")
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual(self.calls()[-1][0], "b")

    def test_strict_bound_session_does_not_bypass_account_limit(self):
        session = {"X-Sluice-Session": "traffic-session"}
        self.assertEqual(self.chat(headers=session)[0], 200)
        self.assertEqual(self.calls()[-1][0], "a")
        before = len(self.calls())
        self.rejected(self.chat(headers=session), "account", "rate")
        self.assertEqual(len(self.calls()), before)
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual(self.calls()[-1][0], "b")


class RetryAccounting(TrafficFixture):
    two_accounts = True
    traffic = '''[traffic.callers.team-a]
requests_per_minute = 2
[traffic.models.first]
requests_per_minute = 2'''

    def test_upstream_retry_charges_caller_and_model_once(self):
        self.state["actions"]["a"] = "account429"
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual([c[0] for c in self.calls()], ["a", "b"])
        self.assertEqual(self.chat()[0], 200)
        before = len(self.calls())
        self.rejected(self.chat(), "caller", "rate")
        self.assertEqual(len(self.calls()), before)
        self.rejected(self.chat(key=OTHER_CALLER), "model", "rate")
        self.assertEqual(len(self.calls()), before)


class ModelRejectionAccounting(TrafficFixture):
    traffic = '''[traffic.callers.team-a]
requests_per_minute = 1
[traffic.models.first]
requests_per_minute = 1'''

    def test_model_rejection_does_not_charge_caller(self):
        self.assertEqual(self.chat(key=OTHER_CALLER)[0], 200)
        before = len(self.calls())
        self.rejected(self.chat(), "model", "rate")
        self.assertEqual(len(self.calls()), before)
        self.assertEqual(self.chat("second")[0], 200)


class RejectionAccounting(TrafficFixture):
    traffic = '''[traffic.callers.team-a]
requests_per_minute = 1
[traffic.models.first]
requests_per_minute = 1
[traffic.accounts.primary.a]
max_concurrent = 1'''

    def test_account_rejection_does_not_charge_caller_or_model(self):
        self.state["stream_end"] = "observe_cancel"
        conn, response = self.open_stream("second", key=OTHER_CALLER)
        before = len(self.calls())
        self.rejected(self.chat(), "account", "concurrency")
        self.assertEqual(len(self.calls()), before)
        response.close()
        conn.close()
        self.assertTrue(self.state["disconnected"].wait(5))
        self.eventually_success()


class AggregateGlobal(TrafficFixture):
    traffic = '[[traffic.rules]]\nid="global"\nlimits={requests_per_minute=1}'

    def test_global_shared_by_callers_and_models(self):
        self.assertEqual(self.chat()[0], 200)
        before = len(self.calls())
        self.rejected(self.chat("second", key=OTHER_CALLER), "global", "rate")
        self.assertEqual(len(self.calls()), before)


class AggregateUpstream(TrafficFixture):
    two_accounts = True
    traffic = '[[traffic.rules]]\nid="primary"\nupstream="primary"\nlimits={max_concurrent=1}'

    def test_all_accounts_share_capacity_and_cancel_releases(self):
        self.held_stream_rejects_and_releases("upstream", "second", OTHER_CALLER)


class AggregateKeyModel(TrafficFixture):
    traffic = '[[traffic.rules]]\nid="key-model"\nkey="caller:team-a"\nmodel="first"\nlimits={requests_per_minute=1}'

    def test_legacy_key_and_model_intersection(self):
        self.assertEqual(self.chat()[0], 200)
        before = len(self.calls())
        self.rejected(self.chat(), "key_model", "rate")
        self.assertEqual(len(self.calls()), before)
        self.assertEqual(self.chat("second")[0], 200)
        self.assertEqual(self.chat(key=OTHER_CALLER)[0], 200)


class TokenRules(TrafficFixture):
    traffic = '[[traffic.rules]]\nid="tokens"\ntokens={input_per_minute=6,output_per_minute=4,total_per_minute=10,reserve_input=3,reserve_output=2}'

    def test_actual_tokens_exhaust_quota_before_dispatch(self):
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual(self.chat(key=OTHER_CALLER)[0], 200)
        before = len(self.calls())
        self.rejected(self.chat(), "global", "token")
        self.assertEqual(len(self.calls()), before)


class ShadowRules(TrafficFixture):
    traffic = '[[traffic.rules]]\nid="preview"\nshadow=true\nlimits={requests_per_minute=1,max_concurrent=1}'

    def test_shadow_allows_and_logs_would_block(self):
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual(self.chat(key=OTHER_CALLER)[0], 200)
        self.assertEqual(len(self.calls()), 2)
        self.log.flush()
        self.log.seek(0)
        records = [json.loads(line)["fields"] for line in self.log.read().splitlines() if line.startswith("{")]
        self.assertTrue(any(r.get("event") == "traffic_policy_hit" and r.get("shadow") is True for r in records))


if __name__ == "__main__":
    import unittest
    unittest.main()
