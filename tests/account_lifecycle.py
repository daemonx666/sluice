"""Local account lifecycle HTTP acceptance. Build first: python3 tests/account_lifecycle.py"""
import concurrent.futures
import http.client
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = Path(__file__).resolve().parents[1]
BINARY = ROOT / "target/debug/sluice"
CALLER = "lifecycle-caller-secret"
OLD = "lifecycle-old-secret"
NEW = "lifecycle-new-secret"
BACKUP = "lifecycle-backup-secret"
BACKUP2 = "lifecycle-backup2-secret"
VIEWER = "lifecycle-viewer-secret"


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Upstream(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def respond(self, status, value):
        body = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self):
        secret = self.headers.get("Authorization", "").removeprefix("Bearer ")
        with self.server.state["lock"]:
            self.server.state["calls"].append(("GET", self.path, secret))
            action = self.server.state["probe"].get(secret, "healthy")
        if action == "rejected":
            return self.respond(401, {"error": "rejected"})
        if action == "rate_limited":
            return self.respond(429, {"error": "limited"})
        if action == "temporary":
            return self.respond(503, {"error": "temporary"})
        if self.path == "/v1/entitlement":
            plan = self.server.state["plan"]
            if plan is None:
                return self.respond(503, {"error": "temporary"})
            return self.respond(200, {"subscription": {"tier": plan}})
        if self.path == "/v1/models":
            models = [] if action == "empty_catalog" else [{"id": "discovered-model"}]
            return self.respond(200, {"data": models})
        if self.path == "/v1/quota" and action == "quota_forbidden":
            return self.respond(401, {"error": "billing permission required"})
        if self.path == "/v1/quota":
            if action in ("nested_quota", "empty_catalog"):
                return self.respond(200, {"account": {"remaining": 2.5}})
            return self.respond(200, {"remaining": 0 if action == "exhausted" else 10})
        self.respond(404, {})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length))
        secret = self.headers.get("Authorization", "").removeprefix("Bearer ")
        state = self.server.state
        with state["lock"]:
            state["calls"].append(("POST", self.path, secret))
            action = state["chat"].get(secret, "ok")
        if action == "late401":
            state["old_arrived"].set()
            state["release_old"].wait(10)
            return self.respond(401, {"error": "old credential rejected"})
        if action == "rejected":
            return self.respond(401, {"error": "rejected"})
        if action == "rate_limited":
            self.send_response(429)
            self.send_header("Content-Length", "0")
            self.send_header("Retry-After", "60")
            self.send_header("x-ratelimit-scope", "account")
            self.end_headers()
            return
        self.respond(200, {"id": "mock", "object": "chat.completion", "model": body["model"],
                           "choices": [{"message": {"role": "assistant", "content": "ok"}}]})


class AccountLifecycle(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.key = self.root / "upstream.key"
        self.key.write_text(OLD)
        self.config_path = self.root / "sluice.toml"
        self.state = {"lock": threading.Lock(), "calls": [], "probe": {}, "chat": {}, "plan": "trial",
                      "old_arrived": threading.Event(), "release_old": threading.Event()}
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
        self.server.daemon_threads = True
        self.server.state = self.state
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        self.log = open(self.root / "sluice.log", "w+")
        self.addCleanup(self.log.close)
        self.proc = None
        self.addCleanup(self.stop_process)

    def stop_server(self):
        self.state["release_old"].set()
        self.server.shutdown()
        self.server.server_close()

    def stop_process(self):
        self.state["release_old"].set()
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=3)

    def config(self, enabled=True, probe=True, env_account=False, management=False, quota_pointer=False, probe_template=False, qualification=False):
        address = self.server.server_address[1]
        account = '"TEST_LIFECYCLE_OLD"' if env_account else (
            '{ enabled = ' + str(enabled).lower() + ', key_file = ' + json.dumps(str(self.key)) + ' }')
        probe_config = '\n[upstreams.primary.probe]\ninterval_secs = 1\nmodels_path = "models"\nquota_path = "quota"\n' if probe else ''
        if quota_pointer:
            probe_config += 'quota_remaining_pointer = "/account/remaining"\n'
        if probe_template:
            probe_config = 'probe_template = "account-check"\n' + probe_config.replace(
                "[upstreams.primary.probe]", "[probe_templates.account-check]"
            )
        if qualification:
            probe_config += '''
[upstreams.primary.probe.qualification]
path = "entitlement"
pointer = "/subscription/tier"
expected = "pro"
valid_secs = 3
'''
        management_config = '''
[management.admins.viewer]
role = "viewer"
key_env = "TEST_LIFECYCLE_VIEWER"
''' if management else ""
        return f'''listen = "127.0.0.1:{self.port}"
[models]
chat = [{{ upstream = "primary", model = "actual-model" }}]
backup = [{{ upstream = "secondary", model = "backup-model" }}]
[upstreams.primary]
base_url = "http://127.0.0.1:{address}/v1"
accounts = {{ a = {account} }}
{probe_config}
[upstreams.secondary]
base_url = "http://127.0.0.1:{address}/v1"
accounts = {{ b = "TEST_LIFECYCLE_BACKUP", c = "TEST_LIFECYCLE_BACKUP2" }}
[callers.test]
key_env = "TEST_LIFECYCLE_CALLER"
models = ["chat", "backup"]
{management_config}'''

    def start(self, **options):
        self.config_path.write_text(self.config(**options))
        env = dict(os.environ, SLUICE_CONFIG=str(self.config_path), TEST_LIFECYCLE_OLD=OLD,
                   TEST_LIFECYCLE_BACKUP=BACKUP, TEST_LIFECYCLE_BACKUP2=BACKUP2, TEST_LIFECYCLE_CALLER=CALLER,
                   TEST_LIFECYCLE_VIEWER=VIEWER)
        self.proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=self.log, stderr=self.log)
        def ready():
            if self.proc.poll() is not None:
                self.fail("gateway exited at startup: " + self.log_text())
            try:
                return self.request("GET", "/healthz")[0] == 200
            except OSError:
                return False
        self.wait_for(ready, "gateway startup")

    def reload(self, contents=None, *, expect="accounts_reloaded", **options):
        before = len(self.records(expect))
        self.config_path.write_text(contents if contents is not None else self.config(**options))
        os.kill(self.proc.pid, signal.SIGHUP)
        self.wait_for(lambda: len(self.records(expect)) > before, expect)

    def request(self, method, path, payload=None, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=8)
        request_headers = {"Authorization": "Bearer " + CALLER, **(headers or {})}
        body = None if payload is None else json.dumps(payload).encode()
        if body is not None:
            request_headers["Content-Type"] = "application/json"
        try:
            conn.request(method, path, body, request_headers)
            response = conn.getresponse()
            return response.status, response.read()
        finally:
            conn.close()

    def chat(self, alias="chat", session=None):
        headers = {"X-Sluice-Session": session} if session else {}
        return self.request("POST", "/v1/chat/completions",
                            {"model": alias, "messages": [{"role": "user", "content": "hello"}]}, headers)[0]

    def calls(self, method=None, secret=None):
        with self.state["lock"]:
            return [c for c in self.state["calls"] if (method is None or c[0] == method)
                    and (secret is None or c[2] == secret)]

    def log_text(self):
        self.log.flush()
        self.log.seek(0)
        return self.log.read()

    def records(self, event=None):
        records = [json.loads(line).get("fields", {}) for line in self.log_text().splitlines() if line.startswith("{")]
        return [record for record in records if event is None or record.get("event") == event]

    def wait_for(self, predicate, description, timeout=8):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(0.05)
        self.fail("timed out waiting for " + description + "; log: " + self.log_text())

    def wait_probe(self, outcome):
        self.wait_for(lambda: any(r.get("upstream") == "primary" and r.get("account") == "a"
                                  and r.get("outcome") == outcome for r in self.records("account_probe")),
                      "probe " + outcome)

    def test_admin_discovery_distinguishes_unobserved_empty_and_stale_samples(self):
        self.state["probe"][OLD] = "temporary"
        self.start(management=True, quota_pointer=True, probe_template=True)
        headers = {"Authorization": "Bearer " + VIEWER}

        def snapshot():
            status, result = self.request("GET", "/admin/v1/status", headers=headers)
            self.assertEqual(status, 200, result)
            data = json.loads(result)
            discovery = {row["account"]: row for row in data["model_discovery"]}
            accounts = {row["account"]: row for row in data["accounts"]}
            return discovery, accounts

        self.wait_probe("temporary")
        discovery, accounts = snapshot()
        self.assertEqual(discovery["a"]["state"], "unobserved")
        self.assertIsNone(discovery["a"]["sample_age_seconds"])
        self.assertEqual(discovery["a"]["configured_only"], [])
        self.assertEqual(discovery["b"]["state"], "disabled")
        self.assertIsNone(accounts["a"]["quota_remaining"])

        self.state["probe"][OLD] = "nested_quota"
        self.wait_for(lambda: snapshot()[0]["a"]["state"] == "fresh", "first valid sample")
        discovery, accounts = snapshot()
        self.assertEqual(discovery["a"]["discovered_only"], ["discovered-model"])
        self.assertEqual(discovery["a"]["configured_only"], ["actual-model"])
        self.assertEqual(accounts["a"]["quota_remaining"], 2.5)

        self.state["probe"][OLD] = "empty_catalog"
        self.wait_for(lambda: snapshot()[0]["a"]["discovered_only"] == [], "successful empty catalog")
        discovery, _ = snapshot()
        self.assertEqual(discovery["a"]["state"], "fresh")
        self.assertIsNotNone(discovery["a"]["sample_age_seconds"])
        self.assertEqual(discovery["a"]["configured_only"], ["actual-model"])

        self.state["probe"][OLD] = "temporary"
        self.wait_for(lambda: snapshot()[0]["a"]["state"] == "stale", "marked stale")
        discovery, accounts = snapshot()
        self.assertEqual(discovery["a"]["configured_only"], ["actual-model"])
        self.assertIsNone(accounts["a"]["quota_remaining"])

    def test_required_subscription_qualification_blocks_dispatch_until_verified(self):
        self.start(management=True, qualification=True)
        headers = {"Authorization": "Bearer " + VIEWER}

        def qualification():
            status, result = self.request("GET", "/admin/v1/status", headers=headers)
            self.assertEqual(status, 200, result)
            account = next(row for row in json.loads(result)["accounts"] if row["account"] == "a")
            return account["qualification"]

        self.wait_for(lambda: qualification() == "denied", "ineligible provider account")
        status, metrics = self.request("GET", "/admin/v1/metrics", headers=headers)
        self.assertEqual(status, 200)
        self.assertIn(b'sluice_upstream_accounts_problem{reason="qualification_blocked"} 1\n', metrics)
        self.assertEqual(self.chat(), 503)
        self.assertEqual(self.calls("POST", OLD), [])
        self.state["plan"] = "pro"
        self.wait_for(lambda: qualification() == "qualified", "qualified provider account")
        self.assertEqual(self.chat(), 200)
        self.assertEqual(len(self.calls("POST", OLD)), 1)

        self.state["plan"] = None
        self.wait_for(lambda: qualification() == "expired", "qualification cache expiry")
        self.assertEqual(self.chat(), 503)
        self.assertEqual(len(self.calls("POST", OLD)), 1)
        self.state["plan"] = "pro"
        self.wait_for(lambda: qualification() == "qualified", "qualification recovery")
        self.assertEqual(self.chat(), 200)

    def test_disabled_account_has_no_probe_or_forward_and_can_be_enabled(self):
        self.start(enabled=False)
        self.assertEqual(self.chat(), 503)
        time.sleep(1.5)
        self.assertEqual(self.calls(secret=OLD), [])
        self.reload(enabled=True)
        self.wait_probe("healthy")
        self.wait_for(lambda: self.chat() == 200, "enabled account")
        self.assertTrue(self.calls("POST", OLD))
        self.reload(enabled=False)
        self.wait_for(lambda: self.chat() == 503, "disabled account")
        before = len(self.calls(secret=OLD))
        time.sleep(1.5)
        self.assertEqual(len(self.calls(secret=OLD)), before)

    def test_no_probe_configuration_and_legacy_env_account(self):
        self.start(probe=False, env_account=True)
        self.assertEqual(self.chat(), 200)
        time.sleep(1.5)
        self.assertEqual(self.calls("GET"), [])
        self.assertEqual(self.calls("POST", OLD)[0][1], "/v1/chat/completions")

    def test_probe_health_quota_discovery_and_recovery(self):
        self.state["probe"][OLD] = "exhausted"
        self.start()
        self.wait_probe("exhausted")
        self.assertEqual(self.chat(), 503)
        self.assertTrue(any(r.get("upstream") == "primary" and r.get("account") == "a"
                            for r in self.records("account_alert")))
        self.state["probe"][OLD] = "healthy"
        self.wait_probe("healthy")
        self.wait_for(lambda: self.chat() == 200, "quota recovery")
        paths = {c[1] for c in self.calls("GET", OLD)}
        self.assertTrue({"/v1/models", "/v1/quota"}.issubset(paths))
        self.assertIn("discovered-model", self.log_text())
        for secret in (OLD, NEW, BACKUP, BACKUP2, CALLER):
            self.assertNotIn(secret, self.log_text())

    def test_temporary_probe_failure_recovers(self):
        self.state["probe"][OLD] = "temporary"
        self.start()
        self.wait_probe("temporary")
        self.state["probe"][OLD] = "healthy"
        self.wait_probe("healthy")
        self.wait_for(lambda: self.chat() == 200, "temporary probe recovery")

    def test_separate_quota_permission_does_not_disable_healthy_account(self):
        self.state["probe"][OLD] = "quota_forbidden"
        self.start()
        self.wait_probe("quota_unavailable")
        self.assertEqual(self.chat(), 200)
        self.assertIn("discovered-model", self.log_text())

    def test_probe_rejection_persists_until_credential_rotation(self):
        self.state["probe"][OLD] = "rejected"
        self.start()
        self.wait_probe("rejected")
        self.assertEqual(self.chat(), 503)
        self.state["probe"][OLD] = "healthy"
        time.sleep(1.5)
        self.assertEqual(self.chat(), 503)
        self.key.write_text(NEW)
        self.reload()
        self.wait_for(lambda: bool(self.calls("GET", NEW)), "new credential probe")
        self.wait_for(lambda: self.chat() == 200 and bool(self.calls("POST", NEW)), "rotated credential")

    def test_rate_limited_probe_is_reported(self):
        self.state["probe"][OLD] = "rate_limited"
        self.start()
        self.wait_probe("rate_limited")

    def test_invalid_reload_is_atomic_and_preserves_other_pool_cooldown(self):
        self.state["chat"].update({BACKUP: "rate_limited", BACKUP2: "rate_limited"})
        self.start(probe=False)
        self.assertEqual(self.chat("backup", session="other-pool-session"), 503)
        self.assertEqual(len(self.calls("POST", BACKUP)), 1)
        self.key.write_text(NEW)
        invalid = self.config(probe=False).replace('b = "TEST_LIFECYCLE_BACKUP"', 'b = "MISSING_LIFECYCLE_SECRET"')
        self.reload(contents=invalid, expect="accounts_reload_failed")
        self.assertEqual(self.chat(), 200)
        self.assertTrue(self.calls("POST", OLD))
        self.assertFalse(self.calls("POST", NEW))
        self.assertEqual(self.chat("backup", session="other-pool-session"), 503)
        self.assertEqual(len(self.calls("POST", BACKUP)), 1)

    def test_session_keeps_account_identity_when_earlier_accounts_are_added_or_removed(self):
        self.start(probe=False)
        self.assertEqual(self.chat("backup"), 200)
        self.assertEqual(self.calls("POST")[-1][2], BACKUP)
        self.assertEqual(self.chat("backup", session="stable-account-session"), 200)
        self.assertEqual(self.calls("POST")[-1][2], BACKUP2)
        original = 'accounts = { b = "TEST_LIFECYCLE_BACKUP", c = "TEST_LIFECYCLE_BACKUP2" }'
        added = 'accounts = { a = "TEST_LIFECYCLE_OLD", b = "TEST_LIFECYCLE_BACKUP", c = "TEST_LIFECYCLE_BACKUP2" }'
        after_add = self.config(probe=False).replace(original, added)
        self.assertNotEqual(after_add, self.config(probe=False))
        self.reload(contents=after_add)
        self.assertEqual(self.chat("backup", session="stable-account-session"), 200)
        self.assertEqual(self.calls("POST")[-1][2], BACKUP2)
        after_remove = after_add.replace(added, 'accounts = { a = "TEST_LIFECYCLE_OLD", c = "TEST_LIFECYCLE_BACKUP2" }')
        self.reload(contents=after_remove)
        self.assertEqual(self.chat("backup", session="stable-account-session"), 200)
        self.assertEqual(self.calls("POST")[-1][2], BACKUP2)

    def test_valid_reload_preserves_other_pool_session_and_cooldown(self):
        self.start(probe=False)
        self.assertEqual(self.chat("backup", session="persistent-session"), 200)
        bound = self.calls("POST")[-1][2]
        self.assertEqual(self.chat("backup"), 200)
        other = self.calls("POST")[-1][2]
        self.assertNotEqual(bound, other)
        self.assertEqual(self.chat("backup"), 200)
        self.state["chat"][other] = "rate_limited"
        self.assertEqual(self.chat("backup", session="cooldown-session"), 503)
        self.assertEqual(self.calls("POST")[-1][2], other)
        self.assertEqual(self.chat("backup"), 200)
        self.assertEqual(self.calls("POST")[-1][2], bound)
        self.assertEqual(len(self.calls("POST", other)), 2)
        self.key.write_text(NEW)
        self.reload(probe=False)
        self.wait_for(lambda: self.chat() == 200 and bool(self.calls("POST", NEW)), "valid reload")
        before = len(self.calls("POST", other))
        self.assertEqual(self.chat("backup", session="cooldown-session"), 503)
        self.assertEqual(self.chat("backup", session="persistent-session"), 200)
        self.assertEqual(self.calls("POST")[-1][2], bound)
        self.assertEqual(self.chat("backup"), 200)
        self.assertEqual(len(self.calls("POST", other)), before)

    def test_old_credential_late_401_does_not_reject_rotated_key(self):
        self.state["chat"][OLD] = "late401"
        self.start(probe=False)
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(self.chat)
            self.assertTrue(self.state["old_arrived"].wait(3))
            self.key.write_text(NEW)
            self.reload(probe=False)
            self.wait_for(lambda: self.chat() == 200 and bool(self.calls("POST", NEW)), "new credential")
            self.state["release_old"].set()
            pending.result(timeout=8)
        before = len(self.calls("POST", NEW))
        self.assertEqual(self.chat(), 200)
        self.assertGreater(len(self.calls("POST", NEW)), before)


if __name__ == "__main__":
    unittest.main()
