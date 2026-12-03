"""Local outbound policy acceptance with a loopback HTTP/CONNECT proxy."""
import base64
import hashlib
import http.client
import json
import os
from pathlib import Path
import select
import socket
import socketserver
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from gateway_e2e import BINARY, ROOT, free_port

CALLER = "egress-private-caller"
ACCOUNT = "egress-private-account"


class Upstream(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        body = parse_qs(raw.decode()) if self.path == "/token" else json.loads(raw)
        with self.server.lock:
            self.server.calls.append((self.command, self.path, self.headers.get("Authorization"), body))
            redirect = self.server.redirect
        if self.path == "/token":
            result = {"access_token": "egress-local-access", "token_type": "Bearer", "expires_in": 3600}
        elif redirect:
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{self.server.server_address[1]}/redirect-target")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        else:
            result = {"id": "local", "object": "chat.completion", "model": body["model"],
                      "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}]}
        data = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.headers.get("Upgrade", "").lower() != "websocket":
            with self.server.lock:
                self.server.calls.append((self.command, self.path, self.headers.get("Authorization"), None))
            self.send_error(404)
            return
        with self.server.lock:
            self.server.calls.append((self.command, self.path, self.headers.get("Authorization"), None))
        accept = base64.b64encode(hashlib.sha1((self.headers["Sec-WebSocket-Key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()
        self.send_response(101, "Switching Protocols")
        self.send_header("Upgrade", "websocket")
        self.send_header("Connection", "Upgrade")
        self.send_header("Sec-WebSocket-Accept", accept)
        self.end_headers()
        event = json.dumps({"type": "session.created", "event_id": "local", "session": {"id": "s", "object": "realtime.session", "model": "real"}}).encode()
        self.wfile.write(bytes([0x81, len(event)]) + event if len(event) < 126 else bytes([0x81, 126]) + len(event).to_bytes(2, "big") + event)
        self.wfile.flush()
        self.close_connection = True


class Proxy(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        parsed = urlsplit(self.path)
        with self.server.lock:
            self.server.calls.append(("POST", self.path))
        if parsed.hostname != "127.0.0.1" or parsed.port != self.server.upstream_port:
            self.send_error(403)
            return
        data = self.rfile.read(int(self.headers["Content-Length"]))
        conn = http.client.HTTPConnection("127.0.0.1", self.server.upstream_port, timeout=5)
        try:
            headers = {k: v for k, v in self.headers.items() if k.lower() not in ("host", "proxy-connection", "connection")}
            conn.request("POST", parsed.path + (("?" + parsed.query) if parsed.query else ""), data, headers)
            response = conn.getresponse()
            body = response.read()
            self.send_response(response.status)
            self.send_header("Content-Type", response.getheader("Content-Type", "application/json"))
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        finally:
            conn.close()

    def do_CONNECT(self):
        with self.server.lock:
            self.server.calls.append(("CONNECT", self.path))
        if self.path != f"127.0.0.1:{self.server.upstream_port}":
            self.send_error(403)
            return
        with socket.create_connection(("127.0.0.1", self.server.upstream_port), timeout=5) as peer:
            self.send_response(200, "Connection Established")
            self.end_headers()
            sockets = (self.connection, peer)
            while True:
                ready, _, _ = select.select(sockets, [], [], 8)
                if not ready:
                    break
                for src in ready:
                    try:
                        data = src.recv(65536)
                        if not data:
                            return
                        (peer if src is self.connection else self.connection).sendall(data)
                    except OSError:
                        return
        self.close_connection = True


class Egress(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.upstream = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
        self.upstream.daemon_threads = True
        self.upstream.lock = threading.Lock()
        self.upstream.calls = []
        self.upstream.redirect = False
        threading.Thread(target=self.upstream.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_upstream)
        self.proxy = ThreadingHTTPServer(("127.0.0.1", 0), Proxy)
        self.proxy.daemon_threads = True
        self.proxy.lock = threading.Lock()
        self.proxy.calls = []
        self.proxy.upstream_port = self.upstream.server_address[1]
        threading.Thread(target=self.proxy.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_proxy)
        self.processes = []
        self.logs = []
        self.addCleanup(self.stop_processes)

    def stop_upstream(self):
        self.upstream.shutdown()
        self.upstream.server_close()

    def stop_proxy(self):
        self.proxy.shutdown()
        self.proxy.server_close()

    def stop_processes(self):
        for proc in self.processes:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=3)
        for log in self.logs:
            log.close()

    def start(self, *, egress=None, host="127.0.0.1", proxies=None, oauth_url=None, startup_failure=False):
        port = free_port()
        account = 'a = "EGRESS_ACCOUNT"' if oauth_url is None else (
            'a = { type = "oauth", token_url = ' + json.dumps(oauth_url) +
            ', client_id = "local-client", refresh_token_env = "EGRESS_REFRESH" }')
        config = f'''listen = "127.0.0.1:{port}"
{egress or ""}
[models]
chat = [{{ upstream = "provider", model = "real" }}]
voice = [{{ upstream = "provider", model = "real" }}]
[upstreams.provider]
base_url = "http://{host}:{self.upstream.server_address[1]}/v1"
[upstreams.provider.accounts]
{account}
[upstreams.provider.models.real]
protocols = ["chat_completions", "realtime"]
inputs = ["text", "audio"]
tools = true
streaming = true
[callers.team]
key_env = "EGRESS_CALLER"
models = ["chat", "voice"]
'''
        path = Path(self.temp.name) / f"config-{port}.toml"
        path.write_text(config)
        log = open(Path(self.temp.name) / f"gateway-{port}.log", "w+")
        self.logs.append(log)
        env = {key: value for key, value in os.environ.items() if key.lower() not in ("http_proxy", "https_proxy", "all_proxy", "no_proxy")}
        env.update(SLUICE_CONFIG=str(path), EGRESS_ACCOUNT=ACCOUNT, EGRESS_CALLER=CALLER, EGRESS_REFRESH="local-refresh")
        env.update(proxies or {})
        proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=log, stderr=log)
        self.processes.append(proc)
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                if startup_failure:
                    return None
                log.flush()
                log.seek(0)
                self.fail("gateway exited: " + log.read())
            try:
                if self.request(port, "GET", "/healthz", key=None)[0] == 200:
                    if startup_failure:
                        self.fail("invalid egress configuration was accepted")
                    return port
            except OSError:
                time.sleep(0.05)
        self.fail("gateway startup timed out")

    def request(self, port, method, path, body=None, key=CALLER):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        headers = {} if key is None else {"Authorization": "Bearer " + key}
        payload = None if body is None else json.dumps(body).encode()
        if payload is not None:
            headers["Content-Type"] = "application/json"
        try:
            conn.request(method, path, payload, headers)
            response = conn.getresponse()
            return response.status, response.read()
        finally:
            conn.close()

    def chat(self, port):
        return self.request(port, "POST", "/v1/chat/completions", {"model": "chat", "messages": [{"role": "user", "content": "local"}]})

    def calls(self, server):
        with server.lock:
            return list(server.calls)

    def test_allow_local_http_and_ignore_ambient_proxy(self):
        egress = '[egress]\nallowed_hosts = ["127.0.0.1"]\nallow_private = true\nallow_http = true'
        proxy_url = f"http://127.0.0.1:{self.proxy.server_address[1]}"
        port = self.start(egress=egress, proxies={"HTTP_PROXY": proxy_url, "NO_PROXY": ""})
        status, raw = self.chat(port)
        self.assertEqual(status, 200, raw)
        self.assertEqual(len(self.calls(self.upstream)), 1)
        self.assertEqual(self.calls(self.proxy), [])

    def test_http_and_private_are_denied_by_default_and_loopback_dns_is_checked(self):
        for host, config in (("127.0.0.1", '[egress]\nallowed_hosts = ["127.0.0.1"]'),
                             ("127.0.0.1", '[egress]\nallowed_hosts = ["127.0.0.1"]\nallow_http = true'),
                             ("localhost", '[egress]\nallowed_hosts = ["localhost"]\nallow_http = true')):
            with self.subTest(host=host, config=config):
                before = len(self.calls(self.upstream))
                # Policy may reject a literal address at startup or at request time.
                try:
                    port = self.start(egress=config, host=host)
                except AssertionError as error:
                    if "gateway exited" not in str(error):
                        raise
                else:
                    status, _ = self.chat(port)
                    self.assertGreaterEqual(status, 400)
                self.assertEqual(len(self.calls(self.upstream)), before)

    def test_oauth_host_outside_allowlist_is_rejected_at_configuration(self):
        policy = '[egress]\nallowed_hosts = ["127.0.0.1"]\nallow_private = true\nallow_http = true'
        self.start(egress=policy, oauth_url=f"http://localhost:{self.upstream.server_address[1]}/token", startup_failure=True)
        self.assertEqual(self.calls(self.upstream), [])

    def test_explicit_proxy_http_absolute_form_and_ws_connect(self):
        try:
            from websockets.sync.client import connect
        except ImportError:
            self.skipTest("install websockets for local WebSocket test")
        policy = '[egress]\nallowed_hosts = ["127.0.0.1"]\nallow_private = true\nallow_http = true\nproxy_env = "TEST_EGRESS_PROXY"'
        proxy_url = f"http://127.0.0.1:{self.proxy.server_address[1]}"
        port = self.start(egress=policy, proxies={"TEST_EGRESS_PROXY": proxy_url, "NO_PROXY": "*"})
        status, raw = self.chat(port)
        self.assertEqual(status, 200, raw)
        with connect(f"ws://127.0.0.1:{port}/v1/realtime?model=voice", additional_headers={"Authorization": "Bearer " + CALLER}, proxy=None) as ws:
            event = json.loads(ws.recv(timeout=5))
            self.assertEqual(event["type"], "session.created")
            self.assertEqual(event["session"]["model"], "voice")
        calls = self.calls(self.proxy)
        self.assertTrue(any(method == "POST" and path.startswith(f"http://127.0.0.1:{self.upstream.server_address[1]}/v1/") for method, path in calls), calls)
        self.assertIn(("CONNECT", f"127.0.0.1:{self.upstream.server_address[1]}"), calls)
        self.assertTrue(all(call[2] == "Bearer " + ACCOUNT for call in self.calls(self.upstream)))

    def test_oauth_refresh_and_chat_both_use_explicit_proxy(self):
        policy = '[egress]\nallowed_hosts = ["127.0.0.1"]\nallow_private = true\nallow_http = true\nproxy_env = "TEST_EGRESS_PROXY"'
        proxy_url = f"http://127.0.0.1:{self.proxy.server_address[1]}"
        token_url = f"http://127.0.0.1:{self.upstream.server_address[1]}/token"
        port = self.start(egress=policy, oauth_url=token_url,
                          proxies={"TEST_EGRESS_PROXY": proxy_url, "NO_PROXY": "*"})
        status, raw = self.chat(port)
        self.assertEqual(status, 200, raw)
        calls = self.calls(self.upstream)
        self.assertEqual([call[1] for call in calls], ["/token", "/v1/chat/completions"])
        self.assertEqual(calls[0][3]["grant_type"], ["refresh_token"])
        self.assertEqual(calls[0][3]["refresh_token"], ["local-refresh"])
        self.assertEqual(calls[0][3]["client_id"], ["local-client"])
        self.assertEqual(calls[1][2], "Bearer egress-local-access")
        proxy_calls = self.calls(self.proxy)
        self.assertEqual([urlsplit(path).path for method, path in proxy_calls if method == "POST"],
                         ["/token", "/v1/chat/completions"])

    def test_upstream_redirect_is_not_followed(self):
        policy = '[egress]\nallowed_hosts = ["127.0.0.1"]\nallow_private = true\nallow_http = true'
        self.upstream.redirect = True
        port = self.start(egress=policy)
        status, _ = self.chat(port)
        self.assertGreaterEqual(status, 400)
        calls = self.calls(self.upstream)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][1], "/v1/chat/completions")
        self.assertFalse(any(call[1] == "/redirect-target" for call in calls))

    def test_no_policy_preserves_ambient_proxy_behavior(self):
        proxy_url = f"http://127.0.0.1:{self.proxy.server_address[1]}"
        port = self.start(proxies={"HTTP_PROXY": proxy_url, "NO_PROXY": ""})
        status, raw = self.chat(port)
        self.assertEqual(status, 200, raw)
        self.assertTrue(any(method == "POST" and path.startswith("http://127.0.0.1:") for method, path in self.calls(self.proxy)))


if __name__ == "__main__":
    unittest.main()
