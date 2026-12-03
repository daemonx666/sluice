"""Local managed model deployment HTTP acceptance; no real model service."""
import http.client
import json
import os
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import admin_api as fixture

VIEWER, OPERATOR = fixture.VIEWER, fixture.OPERATOR
CALLER = fixture.CALLER_A
DEPLOYER = "deployment-scoped-private-operator"
BASE = "/admin/v1/model-deployments"


class ModelServer(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def respond(self, body=None):
        with self.server.lock:
            self.server.calls.append((self.command, self.path, dict(self.headers), body))
            redirect = self.server.redirect
        if self.command == "POST" and self.server.hold_mutations.is_set():
            self.server.mutation_entered.set()
            self.server.release_mutation.wait(timeout=8)
        if redirect:
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{self.server.server_address[1]}/redirect-target")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if self.path.endswith("/health"):
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        result = {"models": [{"name": "gemma4"}]} if self.command == "GET" else {"status": "success"}
        if self.path.endswith("/v1/models"):
            result = {"object": "list", "data": [{"id": "gemma4", "object": "model"}]}
        data = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self.respond()

    def do_POST(self):
        self.respond(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))


class Deployments(unittest.TestCase):
    stop_server = fixture.AdminAPI.stop_server
    stop_process = fixture.AdminAPI.stop_process
    request = fixture.AdminAPI.request
    chat = fixture.AdminAPI.chat
    usage = fixture.AdminAPI.usage
    wait_row = fixture.AdminAPI.wait_row

    def setUp(self):
        self.model_server = ThreadingHTTPServer(("127.0.0.1", 0), ModelServer)
        self.model_server.daemon_threads = True
        self.model_server.lock = threading.Lock()
        self.model_server.calls = []
        self.model_server.redirect = False
        self.model_server.hold_mutations = threading.Event()
        self.model_server.mutation_entered = threading.Event()
        self.model_server.release_mutation = threading.Event()
        self.addCleanup(self.model_server.release_mutation.set)
        threading.Thread(target=self.model_server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_model_server)
        fixture.AdminAPI.setUp(self)

    def stop_model_server(self):
        self.model_server.shutdown()
        self.model_server.server_close()

    def start_process(self):
        if not hasattr(self, "deployments_configured"):
            config = self.path.read_text()
            config += f'''
[egress]
allowed_hosts = ["127.0.0.1"]
allow_private = true
allow_http = true
[deployments.local]
base_url = "http://127.0.0.1:{self.model_server.server_address[1]}"
managed_models = ["gemma4"]
'''
            if self._testMethodName == "test_background_rotated_operator_cannot_dispatch_queued_job":
                config = config.replace('managed_models = ["gemma4"]',
                                        'managed_models = ["gemma4", "other-model"]')
            if self._testMethodName.startswith("test_background_"):
                config += f'''
[deployment_jobs]
path = {json.dumps(str(self.path.parent / "deployment-jobs.sqlite"))}
'''
            if self._testMethodName in (
                "test_background_deployment_scope_limits_operator_writes",
                "test_background_rotated_operator_cannot_dispatch_queued_job",
            ):
                config += '''
[management.admins.deployer]
role = "operator"
key_env = "TEST_DEPLOYMENT_SCOPED_KEY"
write_scopes = ["deployment"]
'''
            if self._testMethodName == "test_serving_engines_models_health_and_no_mutations":
                for engine in ("vllm", "sglang"):
                    config += f'''
[deployments.{engine}]
engine = "{engine}"
base_url = "http://127.0.0.1:{self.model_server.server_address[1]}/{engine}"
key_env = "TEST_DEPLOYMENT_ENGINE_KEY"
'''
            self.path.write_text(config)
            self.deployments_configured = True
        credentials = {
            "TEST_DEPLOYMENT_ENGINE_KEY": "dedicated-deployment-key",
            "TEST_DEPLOYMENT_SCOPED_KEY": getattr(self, "deployment_scoped_key", DEPLOYER),
        }
        previous = {key: os.environ.get(key) for key in credentials}
        os.environ.update(credentials)
        try:
            fixture.AdminAPI.start_process(self)
        finally:
            for key, value in previous.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value

    def calls(self):
        with self.model_server.lock:
            return list(self.model_server.calls)

    def action(self, action, model="gemma4", key=OPERATOR, deployment="local"):
        return self.request("POST", f"{BASE}/{deployment}/{action}", {"model": model}, key)

    def submit_job(self, action="pull", model="gemma4", key=OPERATOR,
                   idempotency="background-test-key", deployment="local"):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=4)
        headers = {"Content-Type": "application/json"}
        if key is not None:
            headers["Authorization"] = "Bearer " + key
        if idempotency is not None:
            headers["Idempotency-Key"] = idempotency
        try:
            conn.request("POST", f"{BASE}/{deployment}/{action}/jobs",
                         json.dumps({"model": model}).encode(), headers)
            response = conn.getresponse()
            return response.status, response.read()
        finally:
            conn.close()

    def wait_job(self, job_id, state):
        deadline = time.monotonic() + 6
        while time.monotonic() < deadline:
            status, _, raw = self.request("GET", "/admin/v1/deployment-jobs/" + job_id, key=VIEWER)
            self.assertEqual(status, 200, raw)
            job = json.loads(raw)["job"]
            if job["state"] == state:
                return job
            time.sleep(0.05)
        self.fail(f"deployment job {job_id} did not reach {state}")

    def test_background_auth_async_idempotency_and_restart(self):
        for key, expected in ((None, 401), (CALLER, 401), (VIEWER, 403)):
            status, raw = self.submit_job(key=key)
            self.assertEqual(status, expected, raw)
        self.assertEqual(self.submit_job(idempotency=None)[0], 400)
        self.assertEqual(self.submit_job(model="unknown-model")[0], 403)
        self.assertEqual(self.submit_job(deployment="missing")[0], 404)
        self.assertEqual(self.calls(), [])

        self.model_server.hold_mutations.set()
        try:
            status, raw = self.submit_job()
            self.assertEqual(status, 202, raw)
            job = json.loads(raw)["job"]
            job_id = job["id"]
            self.assertEqual((job["target"], job["action"], job["model"]),
                             ("local", "pull", "gemma4"))
            self.assertIn(job["state"], ("queued", "running"))
            self.assertTrue(self.model_server.mutation_entered.wait(timeout=4))
            self.wait_job(job_id, "running")
            status, raw = self.submit_job()
            self.assertEqual(status, 202, raw)
            self.assertEqual(json.loads(raw)["job"]["id"], job_id)
            self.assertEqual(self.submit_job(action="load")[0], 409)
            self.assertEqual(self.submit_job(idempotency="other-key")[0], 409)
            self.assertEqual(self.request("GET", "/admin/v1/deployment-jobs/" + job_id, key=CALLER)[0], 401)
            self.assertEqual(len(self.calls()), 1)
            method, path, headers, body = self.calls()[0]
            self.assertEqual((method, path, body),
                             ("POST", "/api/pull", {"model": "gemma4", "stream": False}))
            self.assertNotIn(OPERATOR, json.dumps(headers))
        finally:
            self.model_server.release_mutation.set()
        completed = self.wait_job(job_id, "succeeded")
        self.stop_process()
        self.start_process()
        restored = self.wait_job(job_id, "succeeded")
        self.assertEqual(restored["id"], completed["id"])
        self.assertEqual(len(self.calls()), 1)
        status, raw = self.submit_job()
        self.assertEqual(status, 202, raw)
        self.assertEqual(json.loads(raw)["job"]["id"], job_id)
        self.assertEqual(len(self.calls()), 1)

    def test_background_unknown_requires_operator_resolution_before_reentry(self):
        self.model_server.redirect = True
        status, raw = self.submit_job(idempotency="uncertain-operation")
        self.assertEqual(status, 202, raw)
        job_id = json.loads(raw)["job"]["id"]
        uncertain = self.wait_job(job_id, "unknown")
        self.assertEqual(uncertain["action"], "pull")
        self.assertEqual(len(self.calls()), 1)
        self.assertEqual(self.submit_job(action="load", idempotency="fresh-operation")[0], 409)
        self.assertEqual(len(self.calls()), 1)

        resolve = "/admin/v1/deployment-jobs/" + job_id + "/resolve"
        self.assertEqual(self.request("POST", resolve, {"status": "failed"}, VIEWER)[0], 403)
        self.assertEqual(self.submit_job(idempotency="still-uncertain")[0], 409)
        status, _, raw = self.request("POST", resolve, {"status": "failed"}, OPERATOR)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["job"]["state"], "failed")
        self.assertEqual(self.wait_job(job_id, "failed")["id"], job_id)

        self.model_server.redirect = False
        status, raw = self.submit_job(action="load", idempotency="confirmed-retry")
        self.assertEqual(status, 202, raw)
        retry_id = json.loads(raw)["job"]["id"]
        self.assertNotEqual(retry_id, job_id)
        self.wait_job(retry_id, "succeeded")
        self.assertEqual([call[1] for call in self.calls()], ["/api/pull", "/api/generate"])

    def test_background_deployment_scope_limits_operator_writes(self):
        status, _, raw = self.request("GET", "/admin/v1/status", key=DEPLOYER)
        self.assertEqual(status, 200, raw)
        state = json.loads(raw)
        self.assertEqual(state["admin"]["write_scopes"], ["deployment"])
        revision = state["revision"]
        original_config = self.path.read_text()
        denied = (
            ("/admin/v1/wallet/adjustments", {"caller": "a", "reference": "scoped-wallet-test",
                                               "delta_micros": 30}),
            ("/admin/v1/config/apply", {"revision": revision, "toml": original_config}),
            ("/admin/v1/extensions/example/invoke", {"input": {"test": "scope"}}),
        )
        for path, body in denied:
            with self.subTest(path=path):
                status, _, raw = self.request("POST", path, body, DEPLOYER)
                self.assertEqual(status, 403, raw)
                self.assertEqual(json.loads(raw)["error"]["code"], "insufficient_admin_scope")
        self.assertEqual(self.path.read_text(), original_config)
        self.assertEqual(self.calls(), [])
        self.assertEqual(self.server.calls, [])

        status, _, raw = self.action("pull", key=DEPLOYER)
        self.assertEqual(status, 200, raw)
        self.assertEqual(self.calls()[-1][1], "/api/pull")
        status, raw = self.submit_job(action="load", key=DEPLOYER,
                                      idempotency="scoped-deployment-test")
        self.assertEqual(status, 202, raw)
        job_id = json.loads(raw)["job"]["id"]
        self.wait_job(job_id, "succeeded")
        self.assertEqual([call[1] for call in self.calls()], ["/api/pull", "/api/generate"])

    def test_background_rotated_operator_cannot_dispatch_queued_job(self):
        self.model_server.hold_mutations.set()
        try:
            status, raw = self.submit_job(key=DEPLOYER, idempotency="rotation-running")
            self.assertEqual(status, 202, raw)
            running_id = json.loads(raw)["job"]["id"]
            self.assertTrue(self.model_server.mutation_entered.wait(timeout=4))
            self.wait_job(running_id, "running")
            status, raw = self.submit_job(model="other-model", key=DEPLOYER,
                                          idempotency="rotation-queued")
            self.assertEqual(status, 202, raw)
            queued_id = json.loads(raw)["job"]["id"]
            self.wait_job(queued_id, "queued")
            self.assertEqual(len(self.calls()), 1)
            self.stop_process()
        finally:
            self.model_server.release_mutation.set()
        self.deployment_scoped_key = "deployment-scoped-rotated-private-operator"
        self.start_process()
        self.assertEqual(self.request("GET", "/admin/v1/status", key=DEPLOYER)[0], 401)
        self.assertEqual(self.request("GET", "/admin/v1/status", key=self.deployment_scoped_key)[0], 200)
        self.assertEqual(self.wait_job(queued_id, "failed")["id"], queued_id)
        self.assertEqual(len(self.calls()), 1)
        self.assertEqual(self.calls()[0][3]["model"], "gemma4")

    def test_listing_models_running_and_viewer_auth(self):
        self.assertEqual(self.request("GET", BASE, key=None)[0], 401)
        self.assertEqual(self.request("GET", BASE, key=CALLER)[0], 401)
        status, _, raw = self.request("GET", BASE, key=VIEWER)
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["data"], [{"id": "local", "managed_models": ["gemma4"]}])
        for operation, path in (("models", "/api/tags"), ("running", "/api/ps")):
            status, _, raw = self.request("GET", f"{BASE}/local/{operation}", key=VIEWER)
            self.assertEqual(status, 200, raw)
            result = json.loads(raw)
            self.assertEqual(result["id"], "local")
            self.assertEqual(result["result"]["models"][0]["name"], "gemma4")
            self.assertEqual(self.calls()[-1][:2], ("GET", path))
        self.assertEqual(self.request("GET", f"{BASE}/missing/models", key=VIEWER)[0], 404)
        self.assertEqual(len(self.calls()), 2)

    def test_serving_engines_models_health_and_no_mutations(self):
        status, _, raw = self.request("GET", BASE, key=VIEWER)
        self.assertEqual(status, 200, raw)
        self.assertEqual({row.get("engine") for row in json.loads(raw)["data"]}, {None, "vllm", "sglang"})
        for engine in ("vllm", "sglang"):
            for action in ("pull", "load", "unload"):
                self.assertEqual(self.action(action, deployment=engine)[0], 501)
            self.assertEqual(self.request("GET", f"{BASE}/{engine}/models", key=CALLER)[0], 401)
        self.assertEqual(self.calls(), [])
        for engine in ("vllm", "sglang"):
            status, _, raw = self.request("GET", f"{BASE}/{engine}/models", key=VIEWER)
            self.assertEqual(status, 200, raw)
            self.assertEqual(json.loads(raw)["result"]["data"][0]["id"], "gemma4")
            status, _, raw = self.request("GET", f"{BASE}/{engine}/health", key=VIEWER)
            self.assertEqual(status, 200, raw)
            self.assertTrue(json.loads(raw)["result"]["healthy"])
        self.assertEqual([call[:2] for call in self.calls()],
                         [("GET", "/vllm/v1/models"), ("GET", "/vllm/health"),
                          ("GET", "/sglang/v1/models"), ("GET", "/sglang/health")])
        for _, _, headers, _ in self.calls():
            received = {name.lower(): value for name, value in headers.items()}
            self.assertEqual(received["authorization"], "Bearer dedicated-deployment-key")

    def test_operator_pull_load_unload_and_no_credential_forwarding(self):
        expected = [("pull", "/api/pull", {"model": "gemma4", "stream": False}),
                    ("load", "/api/generate", {"model": "gemma4", "prompt": "", "stream": False, "keep_alive": "5m"}),
                    ("unload", "/api/generate", {"model": "gemma4", "prompt": "", "stream": False, "keep_alive": 0})]
        for operation, path, body in expected:
            with self.subTest(operation=operation):
                status, _, raw = self.action(operation)
                self.assertEqual(status, 200, raw)
                self.assertEqual(json.loads(raw)["id"], "local")
                method, actual_path, headers, actual_body = self.calls()[-1]
                self.assertEqual((method, actual_path, actual_body), ("POST", path, body))
                self.assertNotIn(VIEWER, json.dumps(headers))
                self.assertNotIn(OPERATOR, json.dumps(headers))
                self.assertNotIn(CALLER, json.dumps(headers))
                self.assertNotIn("authorization", {name.lower() for name in headers})

    def test_forbidden_role_model_and_unknown_deployment_never_dispatch(self):
        for operation in ("pull", "load", "unload"):
            with self.subTest(operation=operation):
                self.assertEqual(self.action(operation, key=VIEWER)[0], 403)
                self.assertEqual(self.action(operation, key=CALLER)[0], 401)
                self.assertEqual(self.action(operation, model="other-model")[0], 403)
                self.assertEqual(self.action(operation, deployment="missing")[0], 404)
        self.assertEqual(self.calls(), [])

    def test_upstream_redirect_is_not_followed(self):
        self.model_server.redirect = True
        status, _, raw = self.request("GET", f"{BASE}/local/models", key=VIEWER)
        self.assertEqual(status, 502, raw)
        self.assertEqual([call[1] for call in self.calls()], ["/api/tags"])
        self.assertNotIn("/redirect-target", [call[1] for call in self.calls()])


if __name__ == "__main__":
    unittest.main()
