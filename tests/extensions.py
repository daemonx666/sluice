"""Local HTTP extension lifecycle and egress acceptance; no external calls."""
import json
import sqlite3
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import admin_api as fixture

VIEWER, OPERATOR = fixture.VIEWER, fixture.OPERATOR
CALLER = fixture.CALLER_A
ROOT_PATH = "/admin/v1/extensions"


class ExtensionMock(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        with self.server.lock:
            self.server.calls.append((self.path, dict(self.headers), raw))
        if self.path == "/redirect":
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{self.server.server_address[1]}/redirect-target")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if self.path == "/invalid":
            payload = b"not-json"
            mime = "text/plain"
        else:
            payload = json.dumps({"echo": json.loads(raw), "endpoint": self.path}).encode()
            mime = "application/json"
        self.send_response(200)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


class Extensions(unittest.TestCase):
    stop_server = fixture.AdminAPI.stop_server
    stop_process = fixture.AdminAPI.stop_process
    request = fixture.AdminAPI.request
    chat = fixture.AdminAPI.chat
    usage = fixture.AdminAPI.usage
    wait_row = fixture.AdminAPI.wait_row

    def setUp(self):
        self.extension = ThreadingHTTPServer(("127.0.0.1", 0), ExtensionMock)
        self.extension.daemon_threads = True
        self.extension.lock = threading.Lock()
        self.extension.calls = []
        threading.Thread(target=self.extension.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_extension)
        fixture.AdminAPI.setUp(self)

    def stop_extension(self):
        self.extension.shutdown()
        self.extension.server_close()

    def start_process(self):
        if not hasattr(self, "extension_configured"):
            enabled = "false" if self._testMethodName == "test_disabled_returns_404" else "true"
            config = 'extensions = ' + enabled + '\n' + self.path.read_text()
            config += '''
[egress]
allowed_hosts = ["127.0.0.1"]
allow_private = true
allow_http = true
'''
            self.path.write_text(config)
            self.extension_configured = True
        fixture.AdminAPI.start_process(self)

    def calls(self):
        with self.extension.lock:
            return list(self.extension.calls)

    def endpoint(self, path):
        return f"http://127.0.0.1:{self.extension.server_address[1]}{path}"

    def version(self, identifier, version, *, role="viewer", endpoint=None, key=OPERATOR):
        return self.request("PUT", f"{ROOT_PATH}/{identifier}/versions/{version}",
                            {"endpoint": endpoint or self.endpoint("/" + version), "role": role}, key)

    def state(self, identifier="demo", key=VIEWER):
        status, _, raw = self.request("GET", f"{ROOT_PATH}/{identifier}", key=key)
        self.assertEqual(status, 200, raw)
        return json.loads(raw)

    def activate(self, identifier, generation, version, key=OPERATOR):
        return self.request("POST", f"{ROOT_PATH}/{identifier}/activate",
                            {"expected_generation": generation, "version": version}, key)

    def rollback(self, identifier, generation, key=OPERATOR):
        return self.request("POST", f"{ROOT_PATH}/{identifier}/rollback", {"expected_generation": generation}, key)

    def invoke(self, identifier="demo", key=VIEWER):
        return self.request("POST", f"{ROOT_PATH}/{identifier}/invoke", {"example": "local input"}, key)

    def test_disabled_returns_404(self):
        for method, path, body in (("GET", ROOT_PATH, None), ("GET", ROOT_PATH + "/demo", None),
                                   ("PUT", ROOT_PATH + "/demo/versions/v1", {"endpoint": self.endpoint("/v1"), "role": "viewer"}),
                                   ("POST", ROOT_PATH + "/demo/invoke", {"example": "hello"})):
            self.assertEqual(self.request(method, path, body, key=OPERATOR)[0], 404)
        self.assertEqual(self.calls(), [])

    def test_versions_are_immutable_and_roles_enforced_before_outbound(self):
        self.assertEqual(self.request("GET", ROOT_PATH, key=None)[0], 401)
        self.assertEqual(self.request("GET", ROOT_PATH, key=CALLER)[0], 401)
        self.assertEqual(self.version("demo", "v1", key=VIEWER)[0], 403)
        self.assertEqual(self.invoke("missing")[0], 404)
        self.assertEqual(self.calls(), [])
        self.assertEqual(self.version("demo", "v1", role="viewer")[0], 200)
        status, _, raw = self.request("GET", ROOT_PATH, key=VIEWER)
        self.assertEqual(status, 200, raw)
        self.assertTrue(any(item["id"] == "demo" for item in json.loads(raw)["data"]))
        state = self.state()
        self.assertEqual(state["id"], "demo")
        self.assertTrue(any(version["version"] == "v1" and version["role"] == "viewer" for version in state["versions"]))
        self.assertEqual(self.version("demo", "v1", role="operator")[0], 409)
        self.assertEqual(self.version("demo", "v1", endpoint=self.endpoint("/changed"))[0], 409)
        generation = state["generation"]
        self.assertEqual(self.activate("demo", generation, "v1", key=VIEWER)[0], 403)
        self.assertEqual(self.activate("demo", generation, "v1")[0], 200)
        current = self.state()
        self.assertEqual(current["active_version"], "v1")
        self.assertGreater(current["generation"], generation)
        status, _, raw = self.invoke()
        self.assertEqual(status, 200, raw)
        result = json.loads(raw)
        self.assertEqual((result["id"], result["version"]), ("demo", "v1"))
        self.assertEqual(result["result"]["echo"], {"example": "local input"})
        path, headers, request_body = self.calls()[-1]
        self.assertEqual(path, "/v1")
        self.assertEqual(json.loads(request_body), {"example": "local input"})
        serialized = json.dumps(headers)
        self.assertNotIn(VIEWER, serialized)
        self.assertNotIn(OPERATOR, serialized)
        self.assertNotIn(CALLER, serialized)
        self.assertEqual(self.version("demo", "v2", role="operator")[0], 200)
        current = self.state()
        self.assertEqual(self.activate("demo", current["generation"], "v2")[0], 200)
        before = len(self.calls())
        self.assertEqual(self.invoke(key=VIEWER)[0], 403)
        self.assertEqual(len(self.calls()), before)
        self.assertEqual(self.invoke(key=OPERATOR)[0], 200)
        self.assertEqual(self.calls()[-1][0], "/v2")

    def test_version_limit_is_enforced_without_disabling_installed_versions(self):
        self.assertEqual(self.version("demo", "v1")[0], 200)
        with sqlite3.connect(self.db) as database:
            database.executemany(
                "INSERT INTO extension_versions(extension_id, version, endpoint, role) "
                "VALUES ('demo', ?, ?, 'viewer')",
                ((f"fixture-{number}", self.endpoint("/v1")) for number in range(1023)),
            )
        self.assertEqual(self.version("demo", "overflow")[0], 409)
        self.assertEqual(len(self.state()["versions"]), 1024)
        self.assertEqual(self.activate("demo", 0, "v1")[0], 200)
        self.assertEqual(self.invoke()[0], 200)

    def test_generation_cas_rollback_and_restart_preserve_active_version(self):
        self.assertEqual(self.version("demo", "v1")[0], 200)
        self.assertEqual(self.version("demo", "v2")[0], 200)
        first = self.state()["generation"]
        self.assertEqual(self.activate("demo", first, "v1")[0], 200)
        state = self.state()
        self.assertEqual(self.activate("demo", first, "v2")[0], 409)
        self.assertEqual(self.rollback("demo", first)[0], 409)
        self.assertEqual(self.state()["active_version"], "v1")
        self.assertEqual(self.activate("demo", state["generation"], "v2")[0], 200)
        state = self.state()
        self.assertEqual((state["active_version"], state["previous_version"]), ("v2", "v1"))
        self.stop_process()
        self.start_process()
        self.assertEqual(self.state()["active_version"], "v2")
        self.assertEqual(self.invoke()[0], 200)
        self.assertEqual(self.calls()[-1][0], "/v2")
        state = self.state()
        self.assertEqual(self.rollback("demo", state["generation"])[0], 200)
        self.assertEqual(self.state()["active_version"], "v1")
        self.stop_process()
        self.start_process()
        self.assertEqual(self.state()["active_version"], "v1")
        self.assertEqual(self.invoke()[0], 200)
        self.assertEqual(self.calls()[-1][0], "/v1")

    def test_forbidden_endpoint_redirect_and_invalid_response_are_blocked(self):
        denied = f"http://localhost:{self.extension.server_address[1]}/forbidden"
        self.assertEqual(self.version("demo", "denied", endpoint=denied)[0], 400)
        self.assertEqual(self.calls(), [])
        for version, path in (("redirect", "/redirect"), ("invalid", "/invalid")):
            self.assertEqual(self.version("demo", version, endpoint=self.endpoint(path))[0], 200)
            state = self.state()
            self.assertEqual(self.activate("demo", state["generation"], version)[0], 200)
            before = len(self.calls())
            status, _, raw = self.invoke()
            self.assertEqual(status, 502, raw)
            self.assertEqual(len(self.calls()), before + 1)
            self.assertEqual(self.calls()[-1][0], path)
        self.assertNotIn("/redirect-target", [call[0] for call in self.calls()])


if __name__ == "__main__":
    unittest.main()
