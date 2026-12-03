"""Local managed model deployment HTTP acceptance; no real model service."""
import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import admin_api as fixture

VIEWER, OPERATOR = fixture.VIEWER, fixture.OPERATOR
CALLER = fixture.CALLER_A
BASE = "/admin/v1/model-deployments"


class ModelServer(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def respond(self, body=None):
        with self.server.lock:
            self.server.calls.append((self.command, self.path, dict(self.headers), body))
            redirect = self.server.redirect
        if redirect:
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{self.server.server_address[1]}/redirect-target")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        result = {"models": [{"name": "gemma4"}]} if self.command == "GET" else {"status": "success"}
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
            self.path.write_text(config)
            self.deployments_configured = True
        fixture.AdminAPI.start_process(self)

    def calls(self):
        with self.model_server.lock:
            return list(self.model_server.calls)

    def action(self, action, model="gemma4", key=OPERATOR, deployment="local"):
        return self.request("POST", f"{BASE}/{deployment}/{action}", {"model": model}, key)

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
