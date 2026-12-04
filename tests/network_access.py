"""Local client-network access and traffic admission acceptance tests."""
import http.client
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import time
import unittest

from gateway_e2e import BINARY, ROOT, CALLER, OTHER_CALLER
from traffic_control import TrafficFixture
from distributed_traffic import DistributedTraffic, CALLER as DIST_CALLER, LIMITED


class Access(TrafficFixture):
    traffic = '''
[network]
trusted_proxies = ["127.0.0.1/32", "10.0.0.0/8"]
[[network.policies]]
caller = "team-a"
allow = ["192.0.2.0/24", "2001:db8::/32"]
deny = ["192.0.2.128/25"]
[[network.policies]]
key = "caller:team-a"
deny = ["192.0.2.5/32"]
'''

    def test_policy_intersection_and_native_keys(self):
        self.assertEqual(self.chat(headers={"X-Forwarded-For": "192.0.2.3, 10.1.1.1"})[0], 200)
        for ip in ("192.0.2.5", "192.0.2.128", "198.51.100.1", "bad"):
            before = len(self.calls())
            self.assertEqual(self.chat(headers={"X-Forwarded-For": ip})[0], 403)
            self.assertEqual(len(self.calls()), before)
        self.assertEqual(self.chat(key=OTHER_CALLER, headers={"X-Forwarded-For": "198.51.100.1"})[0], 200)
        self.assertEqual(self.request("POST", "/v1/messages", {}, key=None, headers={"x-api-key": CALLER, "X-Forwarded-For": "192.0.2.128"})[0], 403)
        self.assertEqual(self.request("GET", "/v1beta/cachedContents", key=None, headers={"x-goog-api-key": CALLER, "X-Forwarded-For": "192.0.2.128"})[0], 403)
        self.assertEqual(self.request("GET", "/v1/models", headers={"X-Forwarded-For": "192.0.2.128"})[0], 403)

    def test_denial_covers_caller_endpoints_and_has_correlated_json(self):
        denied = {"X-Forwarded-For": "192.0.2.128"}
        for path in ("/v1/models", "/v1/wallet", "/v1/usage", "/v1/responses/resp_missing",
                     "/v1/realtime?model=first", "/v1/responses", "/v1beta/cachedContents"):
            status, headers, raw = self.request("GET", path, headers=denied)
            self.assertEqual(status, 403, (path, raw))
            self.assertIn("error", json.loads(raw))
            self.assertTrue(any(key.lower() == "x-request-id" for key in headers))
            self.assertTrue(any(key.lower() == "x-trace-id" for key in headers))
        status, _, raw = self.request("POST", "/v1/messages", {}, key=None,
                                      headers={"x-api-key": CALLER, **denied})
        self.assertEqual(status, 403)
        self.assertEqual(json.loads(raw)["type"], "error")
        self.assertEqual(json.loads(raw)["error"]["type"], "permission_error")
        status, _, raw = self.request("GET", "/v1beta/cachedContents", key=None,
                                      headers={"x-goog-api-key": CALLER, **denied})
        self.assertEqual(status, 403)
        self.assertEqual(json.loads(raw)["error"]["status"], "PERMISSION_DENIED")
        self.log.flush()
        self.log.seek(0)
        records = [json.loads(line)["fields"] for line in self.log.read().splitlines() if line.startswith("{")]
        denied_records = [r for r in records if r.get("event") == "network_access_denied" and r.get("reason") == "policy"]
        self.assertTrue(any(r.get("request_id") and r.get("trace_id") and r.get("caller") == "team-a" and r.get("ip_hash") for r in denied_records))

    def test_duplicate_forwarded_header_is_denied(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        self.addCleanup(conn.close)
        conn.putrequest("GET", "/v1/models")
        conn.putheader("Authorization", "Bearer " + CALLER)
        conn.putheader("X-Forwarded-For", "192.0.2.3")
        conn.putheader("X-Forwarded-For", "192.0.2.4")
        conn.endheaders()
        self.assertEqual(conn.getresponse().status, 403)

    def test_health_routes_ignore_credentials_and_invalid_forwarding(self):
        for path in ("/healthz", "/readyz"):
            baseline = self.request("GET", path, key=None)[0]
            for key in (CALLER, OTHER_CALLER, "sluice_sk_" + "a" * 64, "other-bearer-token", None):
                status, _, _ = self.request("GET", path, key=key, headers={"X-Forwarded-For": "not-an-ip"})
                self.assertEqual(status, baseline, (path, key))


class PerIpRate(TrafficFixture):
    traffic = '''
[network]
trusted_proxies = ["127.0.0.1/32"]
[traffic.ip]
requests_per_minute = 1
'''

    def test_shared_between_callers_and_isolated_by_address(self):
        self.assertEqual(self.chat(headers={"X-Forwarded-For": "192.0.2.1"})[0], 200)
        before = len(self.calls())
        self.rejected(self.chat(key=OTHER_CALLER, headers={"X-Forwarded-For": "::ffff:192.0.2.1"}), "ip", "rate")
        self.assertEqual(len(self.calls()), before)
        self.assertEqual(self.chat(key=OTHER_CALLER, headers={"X-Forwarded-For": "192.0.2.2"})[0], 200)


class PerIpConcurrency(TrafficFixture):
    traffic = '[traffic.ip]\nmax_concurrent = 1'

    def test_cancel_releases_across_callers(self):
        self.held_stream_rejects_and_releases("ip", blocked_key=OTHER_CALLER)


class IPv6Loopback(TrafficFixture):
    traffic = '''
[[network.policies]]
caller = "team-a"
allow = ["::1/128"]
'''

    def test_real_ipv6_peer(self):
        try:
            with socket.socket(socket.AF_INET6, socket.SOCK_STREAM) as probe:
                probe.bind(("::1", 0))
                port = probe.getsockname()[1]
        except OSError:
            self.skipTest("IPv6 loopback unavailable")
        self.stop_process()
        path = Path(self.temp.name) / "config.toml"
        path.write_text(path.read_text().replace(f'listen = "127.0.0.1:{self.port}"', f'listen = "[::1]:{port}"'))
        env = dict(os.environ, SLUICE_CONFIG=str(path), SLUICE_CALLER_KEY=CALLER,
                   TEST_OTHER_CALLER=OTHER_CALLER, TEST_UPSTREAM_A="local-upstream-a",
                   TEST_UPSTREAM_B="local-upstream-b", TEST_UPSTREAM_C="local-upstream-c")
        self.proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=self.log, stderr=self.log)
        deadline = time.monotonic() + 10
        while True:
            try:
                conn = http.client.HTTPConnection("::1", port, timeout=1)
                conn.request("GET", "/v1/models", headers={"Authorization": "Bearer " + CALLER})
                response = conn.getresponse()
                self.assertEqual(response.status, 200, response.read())
                conn.close()
                break
            except OSError:
                if self.proc.poll() is not None or time.monotonic() >= deadline:
                    self.fail("IPv6 gateway failed to start")
                time.sleep(0.05)


class SharedIp(DistributedTraffic):
    def start_gateway(self, namespace, drift=False, probe_generation=None, distributed=True, rules=""):
        return super().start_gateway(namespace, drift, probe_generation, distributed,
                                     rules + '\n[traffic.ip]\nrequests_per_minute=1\n')

    def test_shared_between_nodes_and_callers(self):
        self.assertEqual(self.chat(self.ports[0], "caller-model", key=DIST_CALLER)[0], 200)
        before = len(self.calls())
        status, headers, raw = self.chat(self.ports[1], "caller-model", key=LIMITED)
        self.assertEqual(status, 429, raw)
        self.assertEqual(len(self.calls()), before)
        self.assertIn("retry-after", headers)

    def test_redis_failure_does_not_dispatch(self):
        self.stop_redis()
        before = len(self.calls())
        status, _, _ = self.chat(self.ports[0], "caller-model", key=DIST_CALLER)
        self.assertEqual(status, 503)
        self.assertEqual(len(self.calls()), before)
        for key in (DIST_CALLER, "sluice_sk_" + "a" * 64, "other-bearer-token"):
            status, _, _ = self.request(self.ports[0], "GET", "/readyz", key=key)
            self.assertEqual(status, 503)
            self.assertEqual(self.request(self.ports[0], "GET", "/healthz", key=key)[0], 200)

    def test_capacity_rejects_without_charge_and_recovers_after_expiry(self):
        registry = "sluice:{cluster-one}:ip:" + hashlib.sha256(b"").hexdigest() + ":registry"
        def fill(score):
            args = ["ZADD", registry]
            for index in range(65536):
                args.extend((str(score), "entry-" + str(index)))
            payload = b"*" + str(len(args)).encode() + b"\r\n" + b"".join(
                b"$" + str(len(v.encode())).encode() + b"\r\n" + v.encode() + b"\r\n" for v in args)
            with socket.create_connection(("127.0.0.1", self.redis_port), timeout=10) as conn:
                conn.sendall(payload)
                self.assertTrue(conn.recv(128).startswith(b":"))
        fill(int(time.time() * 1000) + 2000000)
        before = len(self.calls())
        status, _, raw = self.chat(self.ports[0], "caller-model")
        self.assertEqual(status, 429, raw)
        error = json.loads(raw)["error"]
        self.assertEqual((error["scope"], error["kind"], error["code"]), ("ip", "capacity", "local_ip_capacity"))
        self.assertEqual(len(self.calls()), before)
        fill(0)
        self.assertEqual(self.chat(self.ports[1], "caller-model")[0], 200)


def load_tests(loader, _standard_tests, _pattern):
    suite = unittest.TestSuite()
    for cls in (Access, PerIpRate, PerIpConcurrency, IPv6Loopback):
        suite.addTests(loader.loadTestsFromTestCase(cls))
    suite.addTest(SharedIp("test_shared_between_nodes_and_callers"))
    suite.addTest(SharedIp("test_redis_failure_does_not_dispatch"))
    suite.addTest(SharedIp("test_capacity_rejects_without_charge_and_recovers_after_expiry"))
    return suite


if __name__ == "__main__":
    unittest.main()
