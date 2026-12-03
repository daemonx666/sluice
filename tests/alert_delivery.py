"""Loopback Prometheus -> Alertmanager -> webhook smoke test using repository templates."""
import http.client
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from gateway_e2e import ROOT, free_port

TOKEN = "local-alert-test-viewer-secret"
ALERT = "SluiceUpstreamAccountProblem"
def executable(env_name, fallback):
    candidate = os.environ.get(env_name) or shutil.which(fallback)
    return candidate if candidate and os.path.isfile(candidate) and os.access(candidate, os.X_OK) else None


PROMETHEUS = executable("SLUICE_TEST_PROMETHEUS", "prometheus")
ALERTMANAGER = executable("SLUICE_TEST_ALERTMANAGER", "alertmanager")


class LocalReceiver(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def send_data(self, status, data, mime):
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path != "/admin/v1/metrics" or self.headers.get("Authorization") != "Bearer " + TOKEN:
            self.send_data(401, b"unauthorized", "text/plain")
            return
        with self.server.condition:
            gauge = self.server.gauge
            self.server.scrapes += 1
            self.server.condition.notify_all()
        data = ("# TYPE sluice_cluster_state_available gauge\nsluice_cluster_state_available 1\n"
                "# TYPE sluice_cluster_config_drift gauge\nsluice_cluster_config_drift 0\n"
                "# TYPE sluice_cluster_active_nodes gauge\nsluice_cluster_active_nodes 1\n"
                "# TYPE sluice_upstream_accounts_problem gauge\n"
                'sluice_upstream_accounts_problem{reason="credential_rejected"} 0\n'
                'sluice_upstream_accounts_problem{reason="quota_exhausted"} 0\n'
                f'sluice_upstream_accounts_problem{{reason="probe_unhealthy"}} {gauge}\n').encode()
        self.send_data(200, data, "text/plain; version=0.0.4")

    def do_POST(self):
        if self.path != "/sluice-alerts":
            self.send_data(404, b"", "text/plain")
            return
        data = self.rfile.read(int(self.headers["Content-Length"]))
        with self.server.condition:
            self.server.payloads.append(data)
            self.server.condition.notify_all()
        self.send_data(200, b"ok", "text/plain")


@unittest.skipUnless(PROMETHEUS and ALERTMANAGER, "set SLUICE_TEST_PROMETHEUS and SLUICE_TEST_ALERTMANAGER or install both executables")
class AlertDelivery(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), LocalReceiver)
        self.server.daemon_threads = True
        self.server.condition = threading.Condition()
        self.server.gauge = 0
        self.server.scrapes = 0
        self.server.payloads = []
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.processes = []
        self.logs = []
        self.addCleanup(self.stop_processes)
        self.prom_port, self.am_port = free_port(), free_port()
        self.metrics_port = self.server.server_address[1]
        token_path = self.root / "viewer-token"
        token_path.write_text(TOKEN)
        os.chmod(token_path, 0o600)
        prom = (ROOT / "examples/sluice-prometheus.yml").read_text()
        rules = (ROOT / "examples/sluice-alerts.yml").read_text()
        manager = (ROOT / "examples/sluice-alertmanager.yml").read_text()
        for text, value in ((prom, "127.0.0.1:8080"), (prom, "127.0.0.1:9093"),
                            (prom, "/etc/prometheus/sluice-bearer-token"), (rules, "for: 1m"),
                            (manager, "127.0.0.1:9085"), (manager, "group_wait: 10s"), (manager, "group_interval: 1m")):
            self.assertIn(value, text)
        prom = (prom.replace("127.0.0.1:8080", f"127.0.0.1:{self.metrics_port}")
                    .replace("127.0.0.1:9093", f"127.0.0.1:{self.am_port}")
                    .replace("/etc/prometheus/sluice-bearer-token", str(token_path))
                    .replace("30s", "1s"))
        rules = rules.replace("interval: 30s", "interval: 1s").replace("for: 1m", "for: 2s")
        manager = (manager.replace("127.0.0.1:9085", f"127.0.0.1:{self.metrics_port}")
                          .replace("group_wait: 10s", "group_wait: 0s")
                          .replace("group_interval: 1m", "group_interval: 1s"))
        (self.root / "prometheus.yml").write_text(prom)
        (self.root / "sluice-alerts.yml").write_text(rules)
        (self.root / "alertmanager.yml").write_text(manager)
        env = {key: value for key, value in os.environ.items() if key.lower() not in ("http_proxy", "https_proxy", "all_proxy", "no_proxy")}
        self.spawn(ALERTMANAGER, [f"--config.file={self.root / 'alertmanager.yml'}",
                                  f"--storage.path={self.root / 'alertmanager-data'}",
                                  f"--web.listen-address=127.0.0.1:{self.am_port}", "--cluster.listen-address="], env, "alertmanager")
        self.wait_ready(self.am_port, "/-/ready")
        self.spawn(PROMETHEUS, [f"--config.file={self.root / 'prometheus.yml'}",
                                f"--storage.tsdb.path={self.root / 'prometheus-data'}",
                                f"--web.listen-address=127.0.0.1:{self.prom_port}"], env, "prometheus")
        self.wait_ready(self.prom_port, "/-/ready")

    def spawn(self, binary, args, env, name):
        log = open(self.root / (name + ".log"), "w+")
        self.logs.append(log)
        self.processes.append(subprocess.Popen([binary, *args], cwd=self.root, env=env, stdout=log, stderr=log))

    def stop_server(self):
        self.server.shutdown()
        self.server.server_close()

    def stop_processes(self):
        for proc in reversed(self.processes):
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
        for log in self.logs:
            log.close()

    def check_processes(self):
        for proc, log in zip(self.processes, self.logs):
            if proc.poll() is not None:
                log.flush()
                log.seek(0)
                self.fail("monitoring process exited: " + log.read()[-3000:])

    def wait_ready(self, port, path):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            self.check_processes()
            try:
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
                conn.request("GET", path)
                response = conn.getresponse()
                response.read()
                conn.close()
                if response.status == 200:
                    return
            except OSError:
                pass
            time.sleep(0.05)
        self.fail("monitoring process did not become ready")

    def wait_for(self, predicate, description, timeout=35):
        deadline = time.monotonic() + timeout
        with self.server.condition:
            while not predicate():
                self.check_processes()
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self.fail("timed out waiting for " + description)
                self.server.condition.wait(min(remaining, 1))

    def matching(self, status):
        result = []
        for payload in self.server.payloads:
            data = json.loads(payload)
            for alert in data.get("alerts", []):
                if alert.get("status") == status and alert.get("labels", {}).get("alertname") == ALERT:
                    result.append((payload, alert))
        return result

    def test_authorized_scrape_firing_and_resolved_delivery(self):
        self.wait_for(lambda: self.server.scrapes >= 1, "authorized initial metrics scrape")
        with self.server.condition:
            self.server.gauge = 1
        self.wait_for(lambda: bool(self.matching("firing")), "firing webhook")
        with self.server.condition:
            firing = self.matching("firing")[0]
            self.server.gauge = 0
        self.wait_for(lambda: bool(self.matching("resolved")), "resolved webhook")
        with self.server.condition:
            resolved = self.matching("resolved")[0]
            payloads = list(self.server.payloads)
        for payload, alert in (firing, resolved):
            self.assertEqual(alert["labels"]["reason"], "probe_unhealthy")
            self.assertEqual(alert["labels"]["cluster"], "example")
            self.assertNotIn(TOKEN.encode(), payload)
        self.assertEqual(firing[1]["fingerprint"], resolved[1]["fingerprint"])
        self.assertTrue(all(TOKEN.encode() not in payload for payload in payloads))


if __name__ == "__main__":
    unittest.main()
