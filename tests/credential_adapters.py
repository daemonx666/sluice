"""Loopback credential acceptance; build first, then run: python3 tests/credential_adapters.py"""
import base64
import concurrent.futures
import hashlib
import hmac
import http.client
import json
import os
from pathlib import Path
import re
import select
import socket
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, urlencode, urlsplit

ROOT = Path(__file__).resolve().parents[1]
BINARY = ROOT / "target/debug/sluice"
CALLER = "adapter-caller-secret"
AUTH_CODE = "adapter-authorized-code"
REFRESH = "adapter-refresh-initial"
ROTATED = "adapter-refresh-rotated"
ACCESS = "adapter-access-token"
AWS_ACCESS = "AKIDEXAMPLEADAPTER"
AWS_SECRET = "adapter-aws-secret-example"
AWS_SESSION = "adapter-aws-session-example"
REGION = "us-east-1"
SERVICE = "execute-api"


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def verify_sigv4(method, target, headers, body):
    auth = headers.get("authorization", "")
    match = re.fullmatch(r"AWS4-HMAC-SHA256 Credential=([^/]+)/([^/]+)/([^/]+)/([^/]+)/aws4_request, SignedHeaders=([^,]+), Signature=([0-9a-f]{64})", auth)
    if not match:
        return False
    access, date, region, service, signed, signature = match.groups()
    if (access, region, service) != (AWS_ACCESS, REGION, SERVICE):
        return False
    timestamp = headers.get("x-amz-date", "")
    if not timestamp.startswith(date) or headers.get("x-amz-security-token") != AWS_SESSION:
        return False
    names = signed.split(";")
    if names != sorted(set(names)) or "host" not in names or "x-amz-date" not in names or "x-amz-security-token" not in names:
        return False
    if any(name not in headers for name in names):
        return False
    canonical_headers = "".join(name + ":" + " ".join(headers[name].split()) + "\n" for name in names)
    parsed = urlsplit(target)
    path = quote(parsed.path or "/", safe="/-_.~")
    query = "&".join(f"{quote(k, safe='-_.~')}={quote(v, safe='-_.~')}" for k, v in sorted(
        (item.split("=", 1) if "=" in item else [item, ""]) for item in parsed.query.split("&") if item))
    payload_hash = hashlib.sha256(body).hexdigest()
    canonical = "\n".join([method, path, query, canonical_headers, signed, payload_hash])
    scope = f"{date}/{region}/{service}/aws4_request"
    to_sign = "\n".join(["AWS4-HMAC-SHA256", timestamp, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    def sign(key, value):
        return hmac.new(key, value.encode(), hashlib.sha256).digest()
    key = sign(sign(sign(sign(("AWS4" + AWS_SECRET).encode(), date), region), service), "aws4_request")
    return hmac.compare_digest(hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest(), signature)


class AdapterServer(ThreadingHTTPServer):
    request_queue_size = 32


class Mock(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def respond(self, status, data):
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        state = self.server.state
        if self.path == "/token":
            form = parse_qs(body.decode(), strict_parsing=True)
            if form.get("grant_type") == ["authorization_code"]:
                with state["lock"]:
                    state["code_exchanges"].append(form)
                redirect, challenge = state["loopback_grant"]
                verifier = form.get("code_verifier", [""])[0].encode()
                computed = base64.urlsafe_b64encode(hashlib.sha256(verifier).digest()).decode().rstrip("=")
                if form.get("code") != [AUTH_CODE] or form.get("redirect_uri") != [redirect] \
                        or form.get("client_id") != ["adapter-client"] or computed != challenge:
                    return self.respond(400, {"error": "invalid_grant"})
                return self.respond(200, {"access_token": ACCESS, "token_type": "Bearer", "refresh_token": REFRESH})
            with state["lock"]:
                state["refreshes"].append(form)
                index = len(state["refreshes"])
            time.sleep(0.2)  # Let concurrent chat requests contend for the same refresh.
            expected = REFRESH if index == 1 else ROTATED
            if form.get("grant_type") != ["refresh_token"] or form.get("refresh_token") != [expected] or form.get("client_id") != ["adapter-client"]:
                return self.respond(400, {"error": "invalid_grant"})
            return self.respond(200, {"access_token": ACCESS + str(index), "token_type": "Bearer", "expires_in": 3, "refresh_token": ROTATED})
        headers = {key.lower(): value for key, value in self.headers.items()}
        valid = verify_sigv4(self.command, self.path, headers, body) if state["mode"] == "aws" else headers.get("authorization", "").startswith("Bearer " + ACCESS)
        with state["lock"]:
            state["chats"].append((self.path, headers, body, valid))
            reject = state["reject_chats"] > 0
            if reject:
                state["reject_chats"] -= 1
        if reject or not valid:
            return self.respond(401, {"error": "invalid credential"})
        self.respond(200, {"id": "mock", "object": "chat.completion", "model": "actual-model", "choices": [{"message": {"role": "assistant", "content": "ok"}}]})


class CredentialAdapters(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.state = {"lock": threading.Lock(), "refreshes": [], "code_exchanges": [], "chats": [], "mode": "oauth", "reject_chats": 0}
        self.server = AdapterServer(("127.0.0.1", 0), Mock)
        self.server.daemon_threads = True
        self.server.state = self.state
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        self.log = open(Path(self.temp.name) / "gateway.log", "w+")
        self.addCleanup(self.log.close)
        self.proc = None
        self.addCleanup(self.stop_process)

    def stop_server(self):
        self.server.shutdown()
        self.server.server_close()

    def stop_process(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=3)

    def request(self, method, path, body=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = {"Authorization": "Bearer " + CALLER}
        if body is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(body).encode()
        try:
            conn.request(method, path, body, headers)
            response = conn.getresponse()
            return response.status, response.read()
        finally:
            conn.close()

    def settings(self, mode, token_file=None, traffic="", authorize=False):
        upstream = self.server.server_address[1]
        if mode == "oauth":
            source = f"refresh_token_file = {json.dumps(str(token_file))}" if token_file else 'refresh_token_env = "ADAPTER_REFRESH"'
            auth = f', authorization = {{ url = "http://127.0.0.1:{upstream}/authorize?access_type=offline", scopes = ["chat", "offline_access"] }}' if authorize else ""
            account = f'{{ type = "oauth", token_url = "http://127.0.0.1:{upstream}/token", client_id = "adapter-client", {source}{auth} }}'
        else:
            account = '{ type = "aws_sigv4", region = "us-east-1", service = "execute-api", access_key_env = "ADAPTER_AWS_ACCESS", secret_key_env = "ADAPTER_AWS_SECRET", session_token_env = "ADAPTER_AWS_SESSION" }'
        config = f'''listen = "127.0.0.1:{self.port}"
[models]
chat = [{{ upstream = "primary", model = "actual-model" }}]
[upstreams.primary]
base_url = "http://127.0.0.1:{upstream}/v1"
accounts = {{ a = {account} }}
[callers.test]
key_env = "ADAPTER_CALLER"
models = ["chat"]
'''
        config_path = Path(self.temp.name) / "sluice.toml"
        config_path.write_text(config + traffic)
        env = dict(os.environ, SLUICE_CONFIG=str(config_path), ADAPTER_CALLER=CALLER, ADAPTER_REFRESH=REFRESH,
                   ADAPTER_AWS_ACCESS=AWS_ACCESS, ADAPTER_AWS_SECRET=AWS_SECRET, ADAPTER_AWS_SESSION=AWS_SESSION)
        return env

    def start(self, mode, token_file=None, traffic=""):
        self.state["mode"] = mode
        env = self.settings(mode, token_file, traffic)
        self.proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=self.log, stderr=self.log)
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                self.log.flush()
                self.log.seek(0)
                self.fail("gateway exited: " + self.log.read())
            try:
                if self.request("GET", "/healthz")[0] == 200:
                    return
            except OSError:
                pass
            time.sleep(0.05)
        self.fail("gateway startup timed out")

    def chat(self):
        return self.request("POST", "/v1/chat/completions", {"model": "chat", "messages": [{"role": "user", "content": "hello"}]})

    def assert_no_secrets(self, body):
        for secret in (REFRESH, ROTATED, ACCESS, AWS_ACCESS, AWS_SECRET, AWS_SESSION):
            self.assertNotIn(secret.encode(), body)

    def test_oauth_refresh_singleflight_and_rotation(self):
        self.start("oauth")
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            responses = list(pool.map(lambda _: self.chat(), range(8)))
        for status, body in responses:
            self.assertEqual(status, 200, body)
            self.assert_no_secrets(body)
        with self.state["lock"]:
            self.assertEqual(len(self.state["refreshes"]), 1)
            self.assertEqual(len(self.state["chats"]), 8)
        time.sleep(3.2)
        status, body = self.chat()
        self.assertEqual(status, 200, body)
        self.assert_no_secrets(body)
        with self.state["lock"]:
            self.assertEqual(len(self.state["refreshes"]), 2)
            self.assertEqual(self.state["refreshes"][1]["refresh_token"], [ROTATED])
            self.assertEqual(self.state["chats"][-1][1]["authorization"], "Bearer " + ACCESS + "2")

    def test_oauth_rejected_access_token_recovers_after_refresh(self):
        self.state["reject_chats"] = 1
        self.start("oauth")
        self.chat()
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            status, body = self.chat()
            if status == 200:
                break
            time.sleep(0.2)
        self.assertEqual(status, 200, body)
        self.assert_no_secrets(body)
        with self.state["lock"]:
            self.assertEqual(len(self.state["refreshes"]), 2)
            self.assertEqual(self.state["refreshes"][1]["refresh_token"], [ROTATED])
            self.assertEqual(self.state["chats"][-1][1]["authorization"], "Bearer " + ACCESS + "2")

    def test_local_account_limit_precedes_oauth_refresh_and_chat(self):
        self.state["reject_chats"] = 1
        self.start("oauth", traffic='[traffic.accounts.primary.a]\nrequests_per_minute = 1\n')
        # The provider's first 401 invalidates the cached token. Another admitted
        # attempt would need both a refresh and a chat call.
        self.assertEqual(self.chat()[0], 503)
        status, raw = self.chat()
        self.assertEqual(status, 429)
        self.assertEqual(json.loads(raw)["error"]["scope"], "account")
        with self.state["lock"]:
            self.assertEqual(len(self.state["refreshes"]), 1)
            self.assertEqual(len(self.state["chats"]), 1)

    def test_oauth_repeated_rejection_disables_account(self):
        self.state["reject_chats"] = 2
        self.start("oauth")
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            self.chat()
            with self.state["lock"]:
                count = len(self.state["chats"])
            if count >= 2:
                break
            time.sleep(0.2)
        self.assertEqual(count, 2)
        with self.state["lock"]:
            self.assertEqual(len(self.state["refreshes"]), 2)
            self.assertEqual(self.state["refreshes"][1]["refresh_token"], [ROTATED])
        time.sleep(1.5)
        for _ in range(3):
            status, body = self.chat()
            self.assertEqual(status, 503, body)
            self.assert_no_secrets(body)
        with self.state["lock"]:
            self.assertEqual(len(self.state["chats"]), 2)
            self.assertEqual(len(self.state["refreshes"]), 2)

    @unittest.skipUnless(os.name == "posix", "OAuth files require Unix")
    def test_authorized_oauth_import_is_private_atomic_and_ready_for_existing_rotation(self):
        target = Path(self.temp.name) / "oauth-imported-token"
        env = self.settings("oauth", token_file=target)

        def run_import(client, refresh=REFRESH, account="a"):
            data = json.dumps({"client_id": client, "refresh_token": refresh, "access_token": ACCESS})
            return subprocess.run(
                [str(BINARY), "oauth-import", "primary", account], cwd=ROOT, env=env,
                input=data.encode(), capture_output=True, timeout=8,
            )

        for result in (run_import("some-other-client"), run_import("adapter-client", account="missing")):
            self.assertNotEqual(result.returncode, 0)
            self.assert_no_secrets(result.stdout + result.stderr)
        self.assertFalse(target.exists())
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(run_import, ["adapter-client", "adapter-client"]))
        self.assertEqual(sum(result.returncode == 0 for result in results), 1)
        for result in results:
            self.assert_no_secrets(result.stdout + result.stderr)
        self.assertEqual(target.read_text(), REFRESH)
        self.assertEqual(target.stat().st_mode & 0o777, 0o600)
        self.assertEqual(list(target.parent.glob(".sluice-import-*.tmp")), [])
        self.assertEqual(self.state["refreshes"], [])

        self.start("oauth", token_file=target)
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual(target.read_text(), ROTATED)
        self.assertEqual(target.stat().st_mode & 0o777, 0o600)
        self.assertNotEqual(run_import("adapter-client").returncode, 0)
        self.assertEqual(target.read_text(), ROTATED)

    @unittest.skipUnless(os.name == "posix", "OAuth files require Unix")
    def test_loopback_authorization_validates_state_and_exchanges_pkce_code(self):
        target = Path(self.temp.name) / "loopback-refresh-token"
        env = self.settings("oauth", token_file=target, authorize=True)
        proc = subprocess.Popen(
            [str(BINARY), "oauth-authorize", "primary", "a"], cwd=ROOT, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        self.addCleanup(lambda: proc.kill() if proc.poll() is None else None)
        ready, _, _ = select.select([proc.stdout], [], [], 8)
        self.assertTrue(ready, "local launch did not return an authorization URL")
        line = proc.stdout.readline()
        self.assertTrue(line, "local launch exited before returning an authorization URL")
        authorization = urlsplit(json.loads(line)["authorization_url"])
        args = parse_qs(authorization.query)
        redirect = args["redirect_uri"][0]
        callback = urlsplit(redirect)
        self.assertEqual(callback.hostname, "127.0.0.1")
        self.assertEqual(callback.path, "/oauth/callback")
        self.assertEqual(args["client_id"], ["adapter-client"])
        self.assertEqual(args["code_challenge_method"], ["S256"])
        self.assertEqual(args["scope"], ["chat offline_access"])
        self.assertEqual(args["access_type"], ["offline"])
        self.state["loopback_grant"] = (redirect, args["code_challenge"][0])

        def complete(state, host=callback.netloc):
            payload = urlencode({"state": state, "code": AUTH_CODE})
            conn = http.client.HTTPConnection(callback.hostname, callback.port, timeout=5)
            try:
                conn.request("GET", callback.path + "?" + payload, headers={"Host": host})
                response = conn.getresponse()
                return response.status, response.getheader("cache-control"), response.read()
            finally:
                conn.close()

        self.assertEqual(complete("invalid-state")[0], 400)
        self.assertEqual(complete(args["state"][0], "wrong-host.test")[0], 400)
        self.assertEqual(self.state["code_exchanges"], [])
        status, cache, body = complete(args["state"][0])
        self.assertEqual((status, cache), (200, "no-store"), body)
        out, err = proc.communicate(timeout=10)
        self.assertEqual(proc.returncode, 0, err)
        self.assertEqual(json.loads(out)["operation"], "oauth_authorize")
        self.assert_no_secrets(out.encode() + err.encode())
        self.assertNotIn(AUTH_CODE, out + err)
        self.assertEqual(target.read_text(), REFRESH)
        self.assertEqual(target.stat().st_mode & 0o777, 0o600)
        self.assertEqual(len(self.state["code_exchanges"]), 1)
        self.assertEqual(self.state["refreshes"], [])
        self.start("oauth", token_file=target)
        self.assertEqual(self.chat()[0], 200)
        self.assertEqual(target.read_text(), ROTATED)

    def test_oauth_file_rotation_survives_restart(self):
        token_file = Path(self.temp.name) / "refresh-token"
        token_file.write_text(REFRESH)
        token_file.chmod(0o600)
        self.start("oauth", token_file=token_file)
        status, body = self.chat()
        self.assertEqual(status, 200, body)
        self.assert_no_secrets(body)
        self.assertEqual(token_file.read_text(), ROTATED)
        self.assertEqual(token_file.stat().st_mode & 0o777, 0o600)
        self.stop_process()
        self.start("oauth", token_file=token_file)
        status, body = self.chat()
        self.assertEqual(status, 200, body)
        self.assert_no_secrets(body)
        with self.state["lock"]:
            self.assertEqual(len(self.state["refreshes"]), 2)
            self.assertEqual(self.state["refreshes"][1]["refresh_token"], [ROTATED])
            self.assertEqual(self.state["chats"][-1][1]["authorization"], "Bearer " + ACCESS + "2")
        self.assertEqual(token_file.read_text(), ROTATED)
        self.assertEqual(token_file.stat().st_mode & 0o777, 0o600)

    def test_aws_signature_matches_real_http_request(self):
        self.start("aws")
        status, body = self.chat()
        self.assertEqual(status, 200, body)
        self.assert_no_secrets(body)
        with self.state["lock"]:
            self.assertEqual(len(self.state["chats"]), 1)
            path, _, _, valid = self.state["chats"][0]
            self.assertEqual(path, "/v1/chat/completions")
            self.assertTrue(valid)


if __name__ == "__main__":
    unittest.main()
