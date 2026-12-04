"""Local two-instance Redis traffic acceptance; never connects to external services."""
import concurrent.futures
import http.client
import json
import os
import re
from pathlib import Path
import select
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from gateway_e2e import BINARY, ROOT, free_port

REDIS = os.environ.get("SLUICE_TEST_REDIS_SERVER") or shutil.which("redis-server")
CALLER = "distributed-private-caller"
LIMITED = "distributed-private-limited"
ACCOUNT = "distributed-private-account"
ACCOUNT_B = "distributed-private-account-b"
VIEWER = "distributed-private-viewer"
OPERATOR = "distributed-private-operator"


class MockUpstream(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_GET(self):
        auth = self.headers.get("Authorization")
        with self.server.lock:
            self.server.probe_calls.append((self.path, auth))
            index = sum(path == "/v1/models" for path, _ in self.server.probe_calls)
            block = self.path == "/v1/models" and self.server.probe_block_from is not None and index >= self.server.probe_block_from
        if block:
            self.server.probe_blocked.set()
            self.server.probe_release.wait(8)
        result = {"data": [{"id": "discovered-model"}]} if self.path == "/v1/models" else {"remaining": 10}
        data = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)
        if self.path == "/v1/quota":
            self.server.probe_quota_sent.set()

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with self.server.lock:
            self.server.calls.append((self.path, self.headers.get("Authorization"), body))
            mode = self.server.mode
            action = self.server.actions.get(self.headers.get("Authorization"))
        if action in ("upstream429", "account429", "unauthorized"):
            data = b'{"error":"local rate limit"}'
            self.send_response(401 if action == "unauthorized" else 429)
            self.send_header("Retry-After", "60")
            if action == "account429":
                self.send_header("x-ratelimit-scope", "account")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        self.server.entered.set()
        if mode == "hold_sse":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Connection", "close")
            self.end_headers()
            try:
                self.wfile.write(b'data: {"model":"real","choices":[{"delta":{"content":"hello"}}]}\n\n')
                self.wfile.flush()
                self.server.first_sent.set()
                readable, _, _ = select.select([self.connection], [], [], 8)
                if readable and not self.connection.recv(1, socket.MSG_PEEK):
                    self.server.disconnected.set()
            except (BrokenPipeError, ConnectionResetError):
                self.server.disconnected.set()
            self.close_connection = True
            return
        if mode == "hold_json":
            self.server.release.wait(8)
        result = {"id": "local", "object": "chat.completion", "model": body["model"],
                  "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}]}
        if mode == "metered":
            result["usage"] = {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5}
        data = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class LocalRedis:
    def start_redis(self):
        if REDIS is None:
            self.skipTest("redis-server is required for the two-instance acceptance")
        self.redis_port = free_port()
        self.redis_log = open(Path(self.temp.name) / "redis.log", "w+")
        self.addCleanup(self.redis_log.close)
        self.redis = subprocess.Popen([REDIS, "--bind", "127.0.0.1", "--port", str(self.redis_port), "--save", "", "--appendonly", "no"],
                                      cwd=self.temp.name, env=dict(os.environ, LC_ALL="C", LANG="C"),
                                      stdout=self.redis_log, stderr=subprocess.STDOUT)
        self.addCleanup(self.stop_redis)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self.redis.poll() is not None:
                self.redis_log.seek(0)
                self.fail("temporary Redis exited during startup:\n" + self.redis_log.read()[-2000:])
            try:
                with socket.create_connection(("127.0.0.1", self.redis_port), timeout=1) as conn:
                    conn.sendall(b"*1\r\n$4\r\nPING\r\n")
                    if conn.recv(64).startswith(b"+PONG"):
                        break
            except OSError:
                time.sleep(0.05)
        else:
            self.fail("temporary Redis startup timed out")

    def stop_redis(self):
        if self.redis.poll() is None:
            self.redis.terminate()
            try:
                self.redis.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.redis.kill()
                self.redis.wait(timeout=3)


class DistributedTraffic(LocalRedis, unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.start_redis()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), MockUpstream)
        self.server.daemon_threads = True
        self.server.lock = threading.Lock()
        self.server.calls = []
        self.server.mode = "ok"
        self.server.actions = {}
        self.server.probe_calls = []
        self.server.probe_block_from = None
        self.server.probe_blocked = threading.Event()
        self.server.probe_release = threading.Event()
        self.server.probe_quota_sent = threading.Event()
        self.server.entered = threading.Event()
        self.server.release = threading.Event()
        self.server.first_sent = threading.Event()
        self.server.disconnected = threading.Event()
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.procs = []
        self.logs = []
        self.addCleanup(self.stop_gateways)
        self.ports = [self.start_gateway("cluster-one"), self.start_gateway("cluster-one")]

    def stop_server(self):
        self.server.release.set()
        self.server.probe_release.set()
        self.server.shutdown()
        self.server.server_close()

    def stop_gateways(self):
        for proc in self.procs:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=3)
        for log in self.logs:
            log.close()

    def start_gateway(self, namespace, drift=False, probe_generation=None, distributed=True, rules=""):
        port = free_port()
        upstream = self.server.server_address[1]
        config = f'''listen = "127.0.0.1:{port}"
[distributed_traffic]
url_env = "TEST_REDIS_URL"
namespace = "{namespace}"
node_id = "node-{port}"
[usage]
path = {json.dumps(str(Path(self.temp.name) / ("usage-" + str(port) + ".sqlite")))}
[management.admins.viewer]
role = "viewer"
key_env = "DIST_VIEWER"
[management.admins.operator]
role = "operator"
key_env = "DIST_OPERATOR"
[models]
caller-model = [{{ upstream = "normal", model = "real" }}]
model-limit = [{{ upstream = "normal", model = "real" }}]
account-limit = [{{ upstream = "account", model = "real" }}]
hold = [{{ upstream = "normal", model = "real" }}]
[upstreams.normal]
base_url = "http://127.0.0.1:{upstream}/v1"
[upstreams.normal.accounts]
a = "DIST_ACCOUNT"
b = "DIST_ACCOUNT_B"
[upstreams.normal.models.real]
protocols = ["chat_completions"]
inputs = ["text"]
tools = false
streaming = true
[upstreams.account]
base_url = "http://127.0.0.1:{upstream}/v1"
[upstreams.account.accounts]
a = "DIST_ACCOUNT"
[upstreams.account.models.real]
protocols = ["chat_completions"]
inputs = ["text"]
tools = false
streaming = true
[callers.normal]
key_env = "DIST_CALLER"
models = ["caller-model", "model-limit", "account-limit", "hold"]
[callers.limited]
key_env = "DIST_LIMITED"
models = ["caller-model", "model-limit", "account-limit", "hold"]
[traffic.callers.limited]
requests_per_minute = 1
[traffic.models.model-limit]
requests_per_minute = 1
[traffic.models.hold]
max_concurrent = 1
[traffic.accounts.account.a]
requests_per_minute = 1
'''
        if not distributed:
            config = config.replace(f'[distributed_traffic]\nurl_env = "TEST_REDIS_URL"\nnamespace = "{namespace}"\nnode_id = "node-{port}"\n', "")
        if probe_generation is not None:
            config = config.replace('[models]\n', '[models]\nprobed-model = [{ upstream = "probed", model = "real" }]\n', 1)
            config = config.replace('models = ["caller-model", "model-limit", "account-limit", "hold"]',
                                    'models = ["caller-model", "model-limit", "account-limit", "hold", "probed-model"]')
            config += f"""
[upstreams.probed]
base_url = "http://127.0.0.1:{upstream}/v1"
[upstreams.probed.accounts]
a = "DIST_ACCOUNT"
[upstreams.probed.credential_generations]
a = "{probe_generation}"
[upstreams.probed.probe]
shared = true
interval_secs = 2
quota_path = "quota"
[upstreams.probed.models.real]
protocols = ["chat_completions"]
inputs = ["text"]
tools = false
streaming = true
"""
        if drift:
            config = config.replace("[traffic.models.model-limit]\nrequests_per_minute = 1", "[traffic.models.model-limit]\nrequests_per_minute = 2")
        config += rules
        path = Path(self.temp.name) / ("gateway-" + str(port) + ".toml")
        path.write_text(config)
        log = open(Path(self.temp.name) / ("gateway-" + str(port) + ".log"), "w+")
        self.logs.append(log)
        env = dict(os.environ, SLUICE_CONFIG=str(path), DIST_ACCOUNT=ACCOUNT, DIST_ACCOUNT_B=ACCOUNT_B, DIST_CALLER=CALLER, DIST_LIMITED=LIMITED, DIST_VIEWER=VIEWER, DIST_OPERATOR=OPERATOR,
                   TEST_REDIS_URL=f"redis://127.0.0.1:{self.redis_port}/0")
        proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=log, stderr=log)
        self.procs.append(proc)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                log.flush()
                log.seek(0)
                self.fail("gateway exited: " + log.read())
            try:
                if self.request(port, "GET", "/readyz", key=None)[0] == 200:
                    return port
            except OSError:
                time.sleep(0.05)
        self.fail("gateway readiness timed out")

    def request(self, port, method, path, body=None, key=CALLER, session=None):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        headers = {} if key is None else {"Authorization": "Bearer " + key}
        if session is not None:
            headers["x-sluice-session"] = session
        payload = None if body is None else json.dumps(body).encode()
        if payload is not None:
            headers["Content-Type"] = "application/json"
        try:
            conn.request(method, path, payload, headers)
            response = conn.getresponse()
            return response.status, {k.lower(): v for k, v in response.getheaders()}, response.read()
        finally:
            conn.close()

    def chat(self, port, alias, key=CALLER, session=None, **extra):
        return self.request(port, "POST", "/v1/chat/completions",
                            {"model": alias, "messages": [{"role": "user", "content": "hello"}], **extra}, key, session)

    def calls(self):
        with self.server.lock:
            return list(self.server.calls)

    def metrics(self, port):
        status, _, raw = self.request(port, "GET", "/admin/v1/metrics", key=VIEWER)
        self.assertEqual(status, 200, raw)
        return raw.decode()

    def metric_value(self, text, name):
        matches = re.findall(r"(?m)^" + re.escape(name) + r"\s+([0-9.]+)\s*$", text)
        self.assertEqual(len(matches), 1, (name, text))
        return float(matches[0])

    def wait_metrics(self, port, expected):
        deadline = time.monotonic() + 15
        while True:
            text = self.metrics(port)
            if all(self.metric_value(text, name) == value for name, value in expected.items()):
                return text
            if time.monotonic() >= deadline:
                self.fail("metrics did not converge: " + text)
            time.sleep(0.05)

    def cluster(self, port):
        status, _, raw = self.request(port, "GET", "/admin/v1/cluster", key=VIEWER)
        self.assertEqual(status, 200, raw)
        return json.loads(raw)

    def wait_cluster(self, port, predicate):
        deadline = time.monotonic() + 15
        while True:
            snapshot = self.cluster(port)
            if predicate(snapshot):
                return snapshot
            if time.monotonic() >= deadline:
                self.fail("cluster did not reach expected state: " + json.dumps(snapshot))
            time.sleep(0.05)

    def test_cluster_node_heartbeat_drift_and_namespace_isolation(self):
        for port in self.ports:
            self.assertEqual(self.request(port, "GET", "/admin/v1/cluster", key=None)[0], 401)
            snapshot = self.wait_cluster(port, lambda value: len(value["nodes"]) == 2)
            self.assertFalse(snapshot["config_drift"])
            self.assertEqual({node["node_id"] for node in snapshot["nodes"]}, {f"node-{p}" for p in self.ports})
            self.assertEqual(len({node["revision"] for node in snapshot["nodes"]}), 1)
            for node in snapshot["nodes"]:
                self.assertTrue(node["instance"])
                self.assertTrue(node["revision"])
                self.assertGreater(node["last_seen_unix_ms"], 0)
        self.wait_metrics(self.ports[0], {"sluice_cluster_state_available": 1,
                                          "sluice_cluster_config_drift": 0, "sluice_cluster_active_nodes": 2})
        changed = self.start_gateway("cluster-one", drift=True)
        snapshot = self.wait_cluster(self.ports[0], lambda value: len(value["nodes"]) == 3 and value["config_drift"])
        self.assertEqual(len({node["revision"] for node in snapshot["nodes"]}), 2)
        self.wait_metrics(self.ports[0], {"sluice_cluster_state_available": 1,
                                          "sluice_cluster_config_drift": 1, "sluice_cluster_active_nodes": 3})
        isolated = self.start_gateway("cluster-two")
        snapshot = self.wait_cluster(isolated, lambda value: len(value["nodes"]) == 1)
        self.assertFalse(snapshot["config_drift"])
        self.assertEqual(snapshot["nodes"][0]["node_id"], f"node-{isolated}")
        self.wait_metrics(isolated, {"sluice_cluster_state_available": 1,
                                     "sluice_cluster_config_drift": 0, "sluice_cluster_active_nodes": 1})
        self.assertEqual(len(self.cluster(self.ports[0])["nodes"]), 3)
        changed_index = next(index for index, proc in enumerate(self.procs) if proc.args and str(changed) in str(self.logs[index].name))
        self.procs[changed_index].terminate()
        self.procs[changed_index].wait(timeout=5)
        snapshot = self.wait_cluster(self.ports[0], lambda value: len(value["nodes"]) == 2 and not value["config_drift"])
        self.assertNotIn(f"node-{changed}", [node["node_id"] for node in snapshot["nodes"]])
        self.wait_metrics(self.ports[0], {"sluice_cluster_state_available": 1,
                                          "sluice_cluster_config_drift": 0, "sluice_cluster_active_nodes": 2})

    def test_desired_revision_permissions_cross_node_isolation_and_cas(self):
        first, second = self.ports
        snapshot = self.wait_cluster(first, lambda value: len(value["nodes"]) == 2)
        self.assertEqual(snapshot["desired"], {"generation": 0, "revision": None})
        self.assertEqual(snapshot["nodes_pending_revision"], 0)
        self.assertFalse(snapshot["config_drift"])
        actual = snapshot["nodes"][0]["revision"]
        endpoint = "/admin/v1/cluster/desired-revision"
        valid = {"expected_generation": 0, "revision": actual}
        self.assertEqual(self.request(first, "POST", endpoint, valid, key=VIEWER)[0], 403)
        self.assertEqual(self.request(first, "POST", endpoint, valid, key=CALLER)[0], 401)
        for invalid in ({"expected_generation": -1, "revision": actual},
                        {"expected_generation": 0, "revision": "short"},
                        {"expected_generation": 0, "revision": "G" * 64},
                        {"expected_generation": 0, "revision": 42},
                        {"revision": actual}, {"expected_generation": 0}):
            with self.subTest(invalid=invalid):
                status, _, raw = self.request(first, "POST", endpoint, invalid, key=OPERATOR)
                self.assertEqual(status, 400, raw)
        self.assertEqual(self.cluster(second)["desired"], {"generation": 0, "revision": None})
        status, _, raw = self.request(first, "POST", endpoint, valid, key=OPERATOR)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw), {"generation": 1, "revision": actual})
        self.wait_cluster(second, lambda value: value["desired"] == {"generation": 1, "revision": actual}
                          and value["nodes_pending_revision"] == 0 and not value["config_drift"])
        status_path = "/admin/v1/status"
        status, _, raw = self.request(second, "GET", status_path, key=VIEWER)
        self.assertEqual(status, 200, raw)
        stored = json.loads(raw)
        self.assertEqual(stored["file_cluster_revision"], actual)
        config_path = Path(self.temp.name) / f"gateway-{second}.toml"
        candidate = config_path.read_text().replace(
            'upstream = "normal", model = "real"', 'upstream = "normal", model = "v2"'
        ).replace("[upstreams.normal.models.real]", "[upstreams.normal.models.v2]")
        self.assertNotEqual(candidate, config_path.read_text())
        config_path.write_text(candidate)
        status, _, raw = self.request(second, "GET", status_path, key=VIEWER)
        self.assertEqual(status, 200, raw)
        staged = json.loads(raw)
        self.assertTrue(staged["config_pending"])
        self.assertEqual(staged["active_revision"], stored["active_revision"])
        mismatch = staged["file_cluster_revision"]
        self.assertRegex(mismatch, "^[0-9a-f]{64}$")
        self.assertNotEqual(mismatch, actual)
        status, _, raw = self.request(second, "POST", endpoint, {"expected_generation": 1, "revision": mismatch}, key=OPERATOR)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw), {"generation": 2, "revision": mismatch})
        self.wait_cluster(first, lambda value: value["desired"] == {"generation": 2, "revision": mismatch}
                          and value["nodes_pending_revision"] == 2 and value["config_drift"])
        self.assertEqual(self.request(first, "POST", endpoint, valid, key=OPERATOR)[0], 409)
        isolated = self.start_gateway("desired-isolated")
        isolated_snapshot = self.wait_cluster(isolated, lambda value: len(value["nodes"]) == 1)
        self.assertEqual(isolated_snapshot["desired"], {"generation": 0, "revision": None})
        self.assertEqual(isolated_snapshot["nodes_pending_revision"], 0)
        self.assertFalse(isolated_snapshot["config_drift"])
        status, _, raw = self.request(first, "POST", endpoint, {"expected_generation": 2, "revision": None}, key=OPERATOR)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw), {"generation": 3, "revision": None})
        self.wait_cluster(second, lambda value: value["desired"] == {"generation": 3, "revision": None}
                          and value["nodes_pending_revision"] == 0 and not value["config_drift"])
        barrier = threading.Barrier(2)
        def compete(args):
            port, revision = args
            barrier.wait(timeout=5)
            return self.request(port, "POST", endpoint, {"expected_generation": 3, "revision": revision}, key=OPERATOR)
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(compete, ((first, "b" * 64), (second, "c" * 64))))
        self.assertCountEqual([result[0] for result in results], [200, 409])
        winner = json.loads(next(result[2] for result in results if result[0] == 200))
        self.assertEqual(winner["generation"], 4)
        self.assertIn(winner["revision"], ("b" * 64, "c" * 64))
        self.wait_cluster(first, lambda value: value["desired"] == winner)
        self.assertEqual(self.cluster(isolated)["desired"], {"generation": 0, "revision": None})
        status, _, raw = self.request(first, "POST", endpoint,
                                      {"expected_generation": 4, "revision": None}, key=OPERATOR)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw), {"generation": 5, "revision": None})
        self.wait_cluster(second, lambda value: value["desired"] == {"generation": 5, "revision": None}
                          and value["nodes_pending_revision"] == 0 and not value["config_drift"])

        status, _, raw = self.request(second, "POST", "/admin/v1/config/apply",
                                      {"revision": staged["revision"], "toml": candidate}, key=OPERATOR)
        self.assertEqual(status, 200, raw)
        self.assertFalse(json.loads(raw)["restart_required"])
        self.wait_cluster(first, lambda value: value["desired"] == {"generation": 5, "revision": None}
                          and value["nodes_pending_revision"] == 0 and value["config_drift"]
                          and {node["revision"] for node in value["nodes"]} == {actual, mismatch})
        status, _, raw = self.chat(second, "caller-model")
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.calls()[-1][2]["model"], "v2")
        status, _, raw = self.chat(first, "caller-model")
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.calls()[-1][2]["model"], "real")

        status, _, raw = self.request(first, "GET", status_path, key=VIEWER)
        self.assertEqual(status, 200, raw)
        first_status = json.loads(raw)
        first_path = Path(self.temp.name) / f"gateway-{first}.toml"
        first_candidate = first_path.read_text().replace(
            'upstream = "normal", model = "real"', 'upstream = "normal", model = "v2"'
        ).replace("[upstreams.normal.models.real]", "[upstreams.normal.models.v2]")
        self.assertNotEqual(first_candidate, first_path.read_text())
        status, _, raw = self.request(first, "POST", "/admin/v1/config/apply",
                                      {"revision": first_status["revision"], "toml": first_candidate}, key=OPERATOR)
        self.assertEqual(status, 200, raw)
        self.assertFalse(json.loads(raw)["restart_required"])
        self.wait_cluster(second, lambda value: value["desired"] == {"generation": 5, "revision": None}
                          and value["nodes_pending_revision"] == 0 and not value["config_drift"]
                          and {node["revision"] for node in value["nodes"]} == {mismatch})
        for port in (first, second):
            status, _, raw = self.chat(port, "caller-model")
            self.assertEqual(status, 200, raw)
            self.assertEqual(self.calls()[-1][2]["model"], "v2")
        standalone = self.start_gateway("unused", distributed=False)
        status, _, raw = self.request(standalone, "POST", endpoint,
                                      {"expected_generation": 0, "revision": None}, key=OPERATOR)
        self.assertEqual(status, 404, raw)

    def test_viewer_metrics_show_aggregates_without_caller_secrets_or_request_id(self):
        port = self.ports[0]
        self.assertEqual(self.request(port, "GET", "/admin/v1/metrics", key=None)[0], 401)
        self.assertEqual(self.request(port, "GET", "/admin/v1/metrics", key=CALLER)[0], 401)
        status, headers, raw = self.chat(port, "caller-model")
        self.assertEqual(status, 200, raw)
        request_id = headers["x-request-id"]
        self.assertEqual(self.request(port, "POST", "/v1/chat/completions",
                                      {"model": "caller-model", "messages": []}, key="bad-client-key")[0], 401)
        status, headers, raw = self.request(port, "GET", "/admin/v1/metrics", key=VIEWER)
        self.assertEqual(status, 200, raw)
        self.assertIn("text/plain", headers.get("content-type", ""))
        metrics = raw.decode()
        for name in ("sluice_requests_total", "sluice_requests_in_flight", "sluice_upstream_dispatches_total"):
            self.assertIn(name, metrics)
        samples = [line for line in metrics.splitlines() if line and not line.startswith("#")]
        for code in ("200", "401"):
            matches = [line for line in samples if line.startswith("sluice_requests_total{") and
                       'protocol="chat_completions"' in line and f'status="{code}"' in line]
            self.assertTrue(matches, metrics)
            self.assertGreater(float(matches[0].rsplit(None, 1)[1]), 0)
        dispatches = [line for line in samples if line.startswith("sluice_upstream_dispatches_total{") and
                      'protocol="chat_completions"' in line]
        self.assertTrue(dispatches, metrics)
        self.assertGreater(float(dispatches[0].rsplit(None, 1)[1]), 0)
        for secret in (CALLER, LIMITED, ACCOUNT, ACCOUNT_B, VIEWER, request_id, "bad-client-key"):
            self.assertNotIn(secret, metrics)
        self.assertNotIn('caller="normal"', metrics)
        self.assertNotIn('caller="limited"', metrics)
        self.assertNotIn("request_id=", metrics)

    def probe_account(self, port):
        status, _, raw = self.request(port, "GET", "/admin/v1/status", key=VIEWER)
        self.assertEqual(status, 200, raw)
        return next(item for item in json.loads(raw)["accounts"] if item["upstream"] == "probed" and item["account"] == "a")

    def wait_probe_account(self, port, predicate):
        deadline = time.monotonic() + 5
        while True:
            account = self.probe_account(port)
            if predicate(account):
                return account
            if time.monotonic() >= deadline:
                self.fail("probe state did not converge: " + json.dumps(account))
            time.sleep(0.02)

    def test_shared_probe_is_reused_by_other_node_with_same_generation(self):
        self.server.probe_block_from = 1
        first = self.start_gateway("probe-cluster", probe_generation="v1")
        self.assertTrue(self.server.probe_blocked.wait(5))
        second = self.start_gateway("probe-cluster", probe_generation="v1")
        with self.server.lock:
            self.assertEqual(self.server.probe_calls.count(("/v1/models", "Bearer " + ACCOUNT)), 1)
        self.server.probe_release.set()
        for port in (first, second):
            account = self.wait_probe_account(port, lambda row: "discovered-model" in row["models"])
            self.assertEqual(account["state"], "available")
        with self.server.lock:
            self.assertEqual(self.server.probe_calls.count(("/v1/models", "Bearer " + ACCOUNT)), 1)
            self.assertEqual(self.server.probe_calls.count(("/v1/quota", "Bearer " + ACCOUNT)), 1)

    def test_new_credential_generation_does_not_import_old_probe_sample(self):
        first = self.start_gateway("probe-cluster", probe_generation="v1")
        self.wait_probe_account(first, lambda row: "discovered-model" in row["models"])
        self.server.probe_block_from = 2
        second = self.start_gateway("probe-cluster", probe_generation="v2")
        self.assertTrue(self.server.probe_blocked.wait(5))
        account = self.probe_account(second)
        self.assertNotIn("discovered-model", account["models"])
        self.server.probe_release.set()
        self.wait_probe_account(second, lambda row: "discovered-model" in row["models"])

    def test_delayed_probe_cannot_overwrite_cross_node_business_cooldown(self):
        self.server.probe_block_from = 1
        first = self.start_gateway("probe-cluster", probe_generation="v1")
        self.assertTrue(self.server.probe_blocked.wait(5))
        second = self.start_gateway("probe-cluster", probe_generation="v1")
        self.server.actions["Bearer " + ACCOUNT] = "account429"
        status, _, raw = self.chat(second, "probed-model")
        self.assertEqual(status, 503, raw)
        before = len(self.calls())
        self.server.probe_release.set()
        self.assertTrue(self.server.probe_quota_sent.wait(5))
        self.assertEqual(self.chat(first, "probed-model")[0], 503)
        self.assertEqual(len(self.calls()), before)
        self.wait_probe_account(first, lambda row: row["state"] == "cooling")
        self.assertNotIn("discovered-model", self.probe_account(first)["models"])
        self.wait_probe_account(second, lambda row: row["state"] == "cooling")
        self.server.actions.clear()
        before = len(self.calls())
        self.assertEqual(self.chat(second, "probed-model")[0], 503)
        self.assertEqual(len(self.calls()), before)

    def test_rejected_account_problem_gauge_uses_only_fixed_reason_labels(self):
        port = self.ports[0]
        before = self.metrics(port)
        reasons = {"credential_rejected", "quota_exhausted", "probe_unhealthy", "qualification_blocked"}
        for reason in reasons:
            self.assertRegex(before, r'(?m)^sluice_upstream_accounts_problem\{reason="' + reason + r'"\}\s+0(?:\.0+)?\s*$')
        self.server.actions["Bearer " + ACCOUNT] = "unauthorized"
        status, _, raw = self.chat(port, "caller-model")
        self.assertEqual(status, 200, raw)
        metrics = self.metrics(port)
        self.assertRegex(metrics, r'(?m)^sluice_upstream_accounts_problem\{reason="credential_rejected"\}\s+1(?:\.0+)?\s*$')
        samples = [line for line in metrics.splitlines() if line.startswith("sluice_upstream_accounts_problem{")]
        self.assertEqual(len(samples), len(reasons))
        self.assertEqual({re.search(r'reason="([^"]+)"', line).group(1) for line in samples}, reasons)
        for line in samples:
            self.assertRegex(line, r'^sluice_upstream_accounts_problem\{reason="(?:credential_rejected|quota_exhausted|probe_unhealthy|qualification_blocked)"\}\s+[0-9.]+$')
            for secret in (CALLER, LIMITED, ACCOUNT, ACCOUNT_B, VIEWER):
                self.assertNotIn(secret, line)

    def test_cross_instance_rate_limits_for_caller_model_and_account(self):
        for alias, key, scope in (("caller-model", LIMITED, "caller"), ("model-limit", CALLER, "model"),
                                  ("account-limit", CALLER, "account")):
            with self.subTest(scope=scope):
                self.assertEqual(self.chat(self.ports[0], alias, key)[0], 200)
                before = len(self.calls())
                status, headers, raw = self.chat(self.ports[1], alias, key)
                self.assertEqual(status, 429, raw)
                self.assertEqual(json.loads(raw)["error"]["scope"], scope)
                self.assertIn("retry-after", headers)
                self.assertEqual(len(self.calls()), before)

    def test_account_round_robin_is_shared_across_nodes(self):
        for port in (self.ports[0], self.ports[1], self.ports[0], self.ports[1]):
            self.assertEqual(self.chat(port, "caller-model")[0], 200)
        self.assertEqual([call[1] for call in self.calls()], ["Bearer " + ACCOUNT, "Bearer " + ACCOUNT_B,
                                                               "Bearer " + ACCOUNT, "Bearer " + ACCOUNT_B])

    def test_upstream_cooldown_is_shared_but_not_between_namespaces(self):
        self.server.actions["Bearer " + ACCOUNT] = "upstream429"
        status, _, raw = self.chat(self.ports[0], "caller-model")
        self.assertEqual(status, 503, raw)
        self.assertEqual(len(self.calls()), 1)
        before = len(self.calls())
        self.assertEqual(self.chat(self.ports[1], "caller-model")[0], 503)
        self.assertEqual(len(self.calls()), before)
        self.server.actions.clear()
        isolated = self.start_gateway("cluster-two")
        self.assertEqual(self.chat(isolated, "caller-model")[0], 200)
        self.assertEqual(self.calls()[-1][1], "Bearer " + ACCOUNT)
        before = len(self.calls())
        self.assertEqual(self.chat(self.ports[1], "caller-model")[0], 503)
        self.assertEqual(len(self.calls()), before)

    def test_account_cooldown_is_shared_without_bypassing_caller_or_namespace(self):
        self.server.actions["Bearer " + ACCOUNT] = "account429"
        self.assertEqual(self.chat(self.ports[0], "caller-model")[0], 200)
        self.assertEqual([call[1] for call in self.calls()], ["Bearer " + ACCOUNT, "Bearer " + ACCOUNT_B])
        self.assertEqual(self.chat(self.ports[1], "caller-model", LIMITED, session="cooldown-fallback")[0], 200)
        self.assertEqual(self.calls()[-1][1], "Bearer " + ACCOUNT_B)
        before = len(self.calls())
        status, _, raw = self.chat(self.ports[0], "caller-model", LIMITED)
        self.assertEqual(status, 429, raw)
        self.assertEqual(json.loads(raw)["error"]["scope"], "caller")
        self.assertEqual(len(self.calls()), before)
        self.assertEqual(self.chat(self.ports[0], "model-limit")[0], 200)
        self.assertEqual(self.calls()[-1][1], "Bearer " + ACCOUNT_B)
        before = len(self.calls())
        status, _, raw = self.chat(self.ports[1], "model-limit")
        self.assertEqual(status, 429, raw)
        self.assertEqual(json.loads(raw)["error"]["scope"], "model")
        self.assertEqual(len(self.calls()), before)
        self.server.actions.clear()
        isolated = self.start_gateway("cluster-two")
        self.assertEqual(self.chat(isolated, "caller-model")[0], 200)
        self.assertEqual(self.calls()[-1][1], "Bearer " + ACCOUNT)
        self.assertEqual(self.chat(self.ports[1], "caller-model")[0], 200)
        self.assertEqual(self.calls()[-1][1], "Bearer " + ACCOUNT_B)

    def test_simultaneous_instances_only_dispatch_one_concurrent_request(self):
        self.server.mode = "hold_json"
        barrier = threading.Barrier(2)
        def send(port):
            barrier.wait(timeout=5)
            return self.chat(port, "hold")
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            pending = [pool.submit(send, port) for port in self.ports]
            self.assertTrue(self.server.entered.wait(5))
            done, _ = concurrent.futures.wait(pending, timeout=5, return_when=concurrent.futures.FIRST_COMPLETED)
            self.assertEqual(len(done), 1)
            status, _, raw = next(iter(done)).result()
            self.assertEqual(status, 429, raw)
            self.assertEqual(len(self.calls()), 1)
            self.server.release.set()
            results = [future.result(timeout=5)[0] for future in pending]
        self.assertCountEqual(results, [200, 429])

    def test_sse_close_releases_shared_concurrency(self):
        self.server.mode = "hold_sse"
        conn = http.client.HTTPConnection("127.0.0.1", self.ports[0], timeout=10)
        self.addCleanup(conn.close)
        payload = json.dumps({"model": "hold", "messages": [], "stream": True})
        conn.request("POST", "/v1/chat/completions", payload,
                     {"Authorization": "Bearer " + CALLER, "Content-Type": "application/json"})
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        self.assertTrue(response.readline().startswith(b"data:"))
        self.assertTrue(self.server.first_sent.wait(1))
        before = len(self.calls())
        self.assertEqual(self.chat(self.ports[1], "hold")[0], 429)
        self.assertEqual(len(self.calls()), before)
        response.close()
        conn.close()
        self.assertTrue(self.server.disconnected.wait(5))
        self.server.mode = "ok"
        deadline = time.monotonic() + 3
        while True:
            status, _, raw = self.chat(self.ports[1], "hold")
            if status != 429 or time.monotonic() >= deadline:
                break
            time.sleep(0.02)
        self.assertEqual(status, 200, raw)
        self.assertEqual(len(self.calls()), before + 1)

    def test_redis_disconnect_fails_closed_and_readyz_reports_unready(self):
        self.stop_redis()
        deadline = time.monotonic() + 5
        for port in self.ports:
            while True:
                status, _, _ = self.request(port, "GET", "/readyz", key=None)
                if status == 503 or time.monotonic() >= deadline:
                    break
                time.sleep(0.05)
            self.assertEqual(status, 503)
            metrics = self.wait_metrics(port, {"sluice_cluster_state_available": 0})
            self.assertNotRegex(metrics, r"(?m)^sluice_cluster_config_drift(?:\{|\s)")
            self.assertNotRegex(metrics, r"(?m)^sluice_cluster_active_nodes(?:\{|\s)")
            before = len(self.calls())
            status, _, raw = self.chat(port, "caller-model")
            self.assertEqual(status, 503, raw)
            self.assertEqual(len(self.calls()), before)

    def test_namespaces_do_not_share_rate_state(self):
        self.assertEqual(self.chat(self.ports[0], "model-limit")[0], 200)
        self.assertEqual(self.chat(self.ports[1], "model-limit")[0], 429)
        isolated = self.start_gateway("cluster-two")
        self.assertEqual(self.chat(isolated, "model-limit")[0], 200)
        self.assertEqual(len(self.calls()), 2)


    def test_aggregate_global_rate_is_atomic_across_nodes(self):
        rules = '\n[[traffic.rules]]\nid="global"\nlimits={requests_per_minute=1}\n'
        ports = [self.start_gateway("aggregate-rate", rules=rules) for _ in range(2)]
        barrier = threading.Barrier(2)
        def send(port):
            barrier.wait(timeout=5)
            return self.chat(port, "caller-model")
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(send, ports))
        self.assertEqual(sorted(result[0] for result in results), [200, 429])
        rejected = next(result for result in results if result[0] == 429)
        self.assertEqual(json.loads(rejected[2])["error"]["scope"], "global")
        self.assertEqual(len(self.calls()), 1)

    def test_aggregate_shadow_counts_across_nodes_without_rejection(self):
        rules = '\n[[traffic.rules]]\nid="shadow"\nshadow=true\nlimits={requests_per_minute=1}\n'
        ports = [self.start_gateway("aggregate-shadow", rules=rules) for _ in range(2)]
        for port in ports:
            self.assertEqual(self.chat(port, "caller-model")[0], 200)
        self.assertEqual(len(self.calls()), 2)
        metrics = self.request(ports[1], "GET", "/admin/v1/metrics", key=VIEWER)
        self.assertEqual(metrics[0], 200, metrics)
        self.assertIn(b'sluice_traffic_policy_hits_total{scope="global",kind="rate",shadow="true"} 1', metrics[2])

    def test_aggregate_tokens_reserve_across_nodes_with_unknown_usage(self):
        rules = '\n[[traffic.rules]]\nid="tokens"\ntokens={total_per_minute=2,reserve_input=1,reserve_output=1}\n'
        ports = [self.start_gateway("aggregate-tokens", rules=rules) for _ in range(2)]
        self.assertEqual(self.chat(ports[0], "caller-model")[0], 200)
        status, headers, raw = self.chat(ports[1], "caller-model")
        self.assertEqual(status, 429, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "local_token_limit")
        self.assertEqual(len(self.calls()), 1)

    def test_actual_token_settlement_restores_shared_capacity(self):
        self.server.mode = "metered"
        rules = '\n[[traffic.rules]]\nid="tokens"\ntokens={total_per_minute=55,reserve_input=25,reserve_output=25}\n'
        ports = [self.start_gateway("token-settlement", rules=rules) for _ in range(2)]
        self.assertEqual(self.chat(ports[0], "caller-model")[0], 200)
        deadline = time.monotonic() + 5
        while True:
            result = self.chat(ports[1], "caller-model")
            if result[0] == 200:
                break
            self.assertEqual(result[0], 429, result)
            if time.monotonic() >= deadline:
                self.fail("shared token reservation was not reconciled")
            time.sleep(0.05)
        self.assertEqual(self.chat(ports[0], "caller-model")[0], 429)
        self.assertEqual(len(self.calls()), 2)


if __name__ == "__main__":
    unittest.main()
