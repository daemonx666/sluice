"""Local team/member/caller identity and persistent revocation acceptance."""
import http.client
import json
import os
import threading
import unittest

import admin_api as fixture

VIEWER, OPERATOR = fixture.VIEWER, fixture.OPERATOR
CALLER_A, CALLER_B = fixture.CALLER_A, fixture.CALLER_B
LEGACY = "identity-local-legacy-caller"
BASE = "/admin/v1/identity/teams"


class Identity(unittest.TestCase):
    setUp = fixture.AdminAPI.setUp
    stop_server = fixture.AdminAPI.stop_server
    stop_process = fixture.AdminAPI.stop_process
    request = fixture.AdminAPI.request
    chat = fixture.AdminAPI.chat
    usage = fixture.AdminAPI.usage
    wait_row = fixture.AdminAPI.wait_row

    def start_process(self):
        if not hasattr(self, "identity_configured"):
            config = self.path.read_text()
            if self._testMethodName.startswith("test_traffic_"):
                config += '\n[[traffic.rules]]\nid="alpha-team"\nteam="alpha"\nlimits={requests_per_minute=1}\n'
                if self._testMethodName == "test_traffic_member_aggregates_legacy_keys":
                    config = config.replace('id="alpha-team"\nteam="alpha"', 'id="alpha-member"\nteam="alpha"\nmember="alice"')
            if self._testMethodName.startswith("test_team_pricing_"):
                start = config.index("[usage.pricing.sales.chat]")
                end = config.index("[usage.pricing.costs.provider.real-model]")
                config = config[:start] + '''[usage.pricing.sales.chat]
version = "default-price"
tiers = [{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }]
''' + config[end:]
                config = config.replace('chat = [{ upstream = "provider", model = "real-model" }]',
                                        'chat = [{ upstream = "provider", model = "real-model", priority = 0 }, { upstream = "backup", model = "real-model", priority = 1 }]')
                upstream_port = self.server.server_address[1]
                config += f'''
[upstreams.backup]
base_url = "http://127.0.0.1:{upstream_port}/v1"
[upstreams.backup.accounts]
fallback = "USAGE_ACCOUNT_B"
[upstreams.backup.models.real-model]
protocols = ["chat_completions"]
inputs = ["text"]
tools = true
streaming = true
[usage.pricing.team_sales.alpha.chat]
version = "alpha-team"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 2000000, output_micros_per_million = 2000000 }}]
[usage.pricing.team_sales.beta.chat]
version = "beta-private"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 5000000, output_micros_per_million = 5000000 }}]
[usage.pricing.upstream_sales.provider.chat]
version = "provider-price"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 3000000, output_micros_per_million = 3000000 }}]
[usage.pricing.team_upstream_sales.alpha.provider.chat]
version = "alpha-provider"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 4000000, output_micros_per_million = 4000000 }}]
'''
            config += '''
[management]
identity = true
[callers.legacy]
key_env = "IDENTITY_LEGACY"
models = ["chat"]
'''
            self.path.write_text(config)
            self.identity_configured = True
        previous = os.environ.get("IDENTITY_LEGACY")
        os.environ["IDENTITY_LEGACY"] = LEGACY
        try:
            fixture.AdminAPI.start_process(self)
        finally:
            if previous is None:
                os.environ.pop("IDENTITY_LEGACY", None)
            else:
                os.environ["IDENTITY_LEGACY"] = previous

    def write(self, method, path, key=OPERATOR):
        return self.request(method, path, key=key)

    def team(self, team):
        return f"{BASE}/{team}"

    def member(self, team, member):
        return f"{self.team(team)}/members/{member}"

    def binding(self, team, member, caller):
        return f"{self.member(team, member)}/keys/{caller}"

    def create_binding(self, team, member, caller):
        self.assertEqual(self.write("PUT", self.team(team))[0], 204)
        self.assertEqual(self.write("PUT", self.member(team, member))[0], 204)
        self.assertEqual(self.write("PUT", self.binding(team, member, caller))[0], 204)

    def identity(self, key):
        status, _, raw = self.request("GET", "/v1/identity", key=key)
        self.assertEqual(status, 200, raw)
        return json.loads(raw)

    def test_traffic_team_aggregates_members(self):
        self.create_binding("alpha", "alice", "a")
        self.create_binding("alpha", "bob", "b")
        self.assertEqual(self.chat(CALLER_A)[0], 200)
        before = len(self.server.calls)
        status, _, raw = self.chat(CALLER_B)
        self.assertEqual(status, 429, raw)
        self.assertEqual(json.loads(raw)["error"]["scope"], "team")
        self.assertEqual(len(self.server.calls), before)
        self.assertEqual(self.chat(LEGACY)[0], 200)

    def test_traffic_member_aggregates_legacy_keys(self):
        self.create_binding("alpha", "alice", "a")
        self.create_binding("alpha", "alice", "b")
        self.assertEqual(self.chat(CALLER_A)[0], 200)
        before = len(self.server.calls)
        status, _, raw = self.chat(CALLER_B)
        self.assertEqual(status, 429, raw)
        self.assertEqual(json.loads(raw)["error"]["scope"], "member")
        self.assertEqual(len(self.server.calls), before)

    def denied(self, key):
        before = len(self.server.calls)
        status, _, _ = self.chat(key)
        self.assertEqual(status, 401)
        self.assertEqual(len(self.server.calls), before)

    def native_messages(self, key):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            conn.request("POST", "/v1/messages", json.dumps({"model": "chat", "max_tokens": 10, "messages": []}),
                         {"x-api-key": key, "Content-Type": "application/json", "anthropic-version": "2023-06-01"})
            response = conn.getresponse()
            response.read()
            return response.status
        finally:
            conn.close()

    def test_team_pricing_precedence_marketplace_and_cross_team_isolation(self):
        self.create_binding("alpha", "alice", "a")
        self.create_binding("beta", "bob", "b")
        expected = [(CALLER_A, "alpha-provider", 20, "alpha", "provider"),
                    (CALLER_B, "beta-private", 25, "beta", None),
                    (LEGACY, "provider-price", 15, None, "provider")]
        for key, version, amount, team, upstream in expected:
            with self.subTest(version=version):
                status, headers, raw = self.chat(key)
                self.assertEqual(status, 200, raw)
                row = self.wait_row(headers["x-request-id"], key)
                quote = row["charge"]
                self.assertEqual((quote["version"], quote["amount_micros"], quote.get("pricing_team"), quote.get("pricing_upstream")),
                                 (version, amount, team, upstream))
                self.assertEqual(row["upstream"], "provider")
        expected_market = [(CALLER_A, "alpha-team", "alpha-provider", "beta-private"),
                           (CALLER_B, "beta-private", None, "alpha-provider"),
                           (LEGACY, "default-price", "provider-price", "alpha-team")]
        for key, base_version, provider_version, forbidden in expected_market:
            with self.subTest(base=base_version):
                status, _, raw = self.request("GET", "/v1/marketplace", key=key)
                self.assertEqual(status, 200, raw)
                model = next(model for model in json.loads(raw)["models"] if model["id"] == "chat")
                self.assertEqual(model["pricing"]["version"], base_version)
                entries = model["upstream_pricing"]
                if provider_version is not None:
                    self.assertTrue(any(item["upstream"] == "provider" and item["version"] == provider_version for item in entries))
                else:
                    self.assertFalse(any(item["upstream"] == "provider" for item in entries))
                self.assertNotIn(forbidden, raw.decode())

    def test_team_pricing_uses_actual_fallback_upstream_not_failed_preference(self):
        self.create_binding("alpha", "alice", "a")
        self.server.fail_first = True
        status, headers, raw = self.chat(CALLER_A)
        self.assertEqual(status, 200, raw)
        row = self.wait_row(headers["x-request-id"], CALLER_A)
        self.assertEqual(row["upstream"], "backup")
        self.assertEqual([(attempt["upstream"], attempt["status"]) for attempt in row["attempts"]],
                         [("provider", 429), ("backup", 200)])
        self.assertEqual((row["charge"]["version"], row["charge"]["amount_micros"],
                          row["charge"].get("pricing_team"), row["charge"].get("pricing_upstream")),
                         ("alpha-team", 10, "alpha", None))
        status, headers, raw = self.chat(LEGACY)
        self.assertEqual(status, 200, raw)
        row = self.wait_row(headers["x-request-id"], LEGACY)
        self.assertEqual(row["upstream"], "backup")
        self.assertEqual((row["charge"]["version"], row["charge"]["amount_micros"],
                          row["charge"].get("pricing_team"), row["charge"].get("pricing_upstream")),
                         ("default-price", 5, None, None))

    def test_management_rbac_idempotent_immutable_bindings_and_owner_view(self):
        self.assertEqual(self.request("GET", BASE, key=None)[0], 401)
        self.assertEqual(self.request("GET", BASE, key=CALLER_A)[0], 401)
        self.assertEqual(self.write("PUT", self.team("alpha"), key=VIEWER)[0], 403)
        self.assertEqual(self.identity(CALLER_A), {"caller": "a", "ownership": None})
        self.assertEqual(self.identity(LEGACY), {"caller": "legacy", "ownership": None})
        self.create_binding("alpha", "alice", "a")
        self.assertEqual(self.write("PUT", self.team("alpha"))[0], 204)
        self.assertEqual(self.write("PUT", self.member("alpha", "alice"))[0], 204)
        self.assertEqual(self.write("PUT", self.binding("alpha", "alice", "a"))[0], 204)
        self.assertEqual(self.write("PUT", self.member("alpha", "bob"))[0], 204)
        self.assertEqual(self.write("PUT", self.binding("alpha", "bob", "a"))[0], 409)
        self.assertEqual(self.write("PUT", self.team("beta"))[0], 204)
        self.assertEqual(self.write("PUT", self.member("beta", "alice"))[0], 204)
        self.assertEqual(self.write("PUT", self.binding("beta", "alice", "a"))[0], 409)
        for path in (self.binding("missing", "alice", "a"), self.binding("alpha", "missing", "a"),
                     self.binding("alpha", "alice", "missing")):
            self.assertEqual(self.write("PUT", path)[0], 404)
        status, _, raw = self.request("GET", BASE, key=VIEWER)
        self.assertEqual(status, 200, raw)
        self.assertIn("alpha", raw.decode())
        self.assertIn("beta", raw.decode())
        self.assertNotIn(CALLER_A, raw.decode())
        self.assertNotIn(CALLER_B, raw.decode())
        self.assertEqual(self.request("GET", self.team("alpha"), key=VIEWER)[0], 200)
        self.assertEqual(self.identity(CALLER_A), {"caller": "a", "ownership": {"team": "alpha", "member": "alice"}})
        self.assertEqual(self.identity(CALLER_B), {"caller": "b", "ownership": None})
        self.assertEqual(self.chat(CALLER_A)[0], 200)
        self.assertEqual(self.chat(LEGACY)[0], 200)

    def test_key_revocation_is_idempotent_persistent_and_enforced_when_management_disabled(self):
        self.create_binding("alpha", "alice", "a")
        self.assertEqual(self.write("PUT", self.binding("alpha", "alice", "b"))[0], 204)
        self.assertEqual(self.chat(CALLER_A)[0], 200)
        path = self.binding("alpha", "alice", "a") + "/revoke"
        self.assertEqual(self.write("POST", path, key=VIEWER)[0], 403)
        self.assertEqual(self.write("POST", path)[0], 204)
        self.assertEqual(self.write("POST", path)[0], 204)
        self.denied(CALLER_A)
        before = len(self.server.calls)
        self.assertEqual(self.native_messages(CALLER_A), 401)
        self.assertEqual(len(self.server.calls), before)
        self.assertEqual(self.chat(CALLER_B)[0], 200)
        self.assertEqual(self.chat(LEGACY)[0], 200)
        self.stop_process()
        self.path.write_text(self.path.read_text().replace("identity = true", "identity = false"))
        self.start_process()
        self.assertEqual(self.request("GET", BASE, key=VIEWER)[0], 404)
        self.denied(CALLER_A)
        self.assertEqual(self.chat(CALLER_B)[0], 200)
        self.assertEqual(self.chat(LEGACY)[0], 200)
        self.assertEqual(self.identity(CALLER_B), {"caller": "b", "ownership": {"team": "alpha", "member": "alice"}})
        self.assertEqual(self.identity(LEGACY), {"caller": "legacy", "ownership": None})

    def test_existing_realtime_socket_rechecks_key_before_next_event(self):
        try:
            from websockets.exceptions import ConnectionClosed
            from websockets.sync.client import connect
            from websockets.sync.server import serve
        except ImportError:
            self.skipTest("install websockets to exercise local Realtime")
        frames = []
        connected = threading.Event()
        disconnected = threading.Event()
        def upstream(ws):
            try:
                connected.set()
                ws.send(json.dumps({"type": "session.created", "event_id": "evt_local", "session":
                                    {"id": "session_local", "object": "realtime.session", "model": "real-model"}}))
                for frame in ws:
                    frames.append(frame)
            except ConnectionClosed:
                pass
            finally:
                disconnected.set()
        mock = serve(upstream, "127.0.0.1", 0, compression=None)
        worker = threading.Thread(target=mock.serve_forever, daemon=True)
        worker.start()
        self.addCleanup(mock.shutdown)
        upstream_port = mock.socket.getsockname()[1]
        self.stop_process()
        config = self.path.read_text()
        original_url = f"http://127.0.0.1:{self.server.server_address[1]}/v1"
        self.assertIn(original_url, config)
        config = config.replace(original_url, f"http://127.0.0.1:{upstream_port}/v1")
        config = config.replace('protocols = ["chat_completions"]', 'protocols = ["chat_completions", "realtime"]')
        self.path.write_text(config)
        self.start_process()
        self.create_binding("alpha", "alice", "a")
        with connect(f"ws://127.0.0.1:{self.port}/v1/realtime?model=chat",
                     additional_headers={"Authorization": "Bearer " + CALLER_A}, proxy=None,
                     open_timeout=5, close_timeout=2) as ws:
            initial = json.loads(ws.recv(timeout=5))
            self.assertEqual(initial["type"], "session.created")
            self.assertTrue(connected.wait(1))
            self.assertEqual(self.write("POST", self.binding("alpha", "alice", "a") + "/revoke")[0], 204)
            ws.send(json.dumps({"type": "response.create"}))
            with self.assertRaises(ConnectionClosed):
                while True:
                    ws.recv(timeout=5)
        self.assertTrue(disconnected.wait(5))
        self.assertEqual(frames, [])

    def test_member_and_team_revocation_block_children_but_not_legacy(self):
        self.create_binding("alpha", "alice", "a")
        self.create_binding("beta", "bob", "b")
        path = self.member("alpha", "alice") + "/revoke"
        self.assertEqual(self.write("POST", path)[0], 204)
        self.assertEqual(self.write("POST", path)[0], 204)
        self.denied(CALLER_A)
        self.assertEqual(self.chat(CALLER_B)[0], 200)
        self.assertEqual(self.chat(LEGACY)[0], 200)
        path = self.team("beta") + "/revoke"
        self.assertEqual(self.write("POST", path)[0], 204)
        self.assertEqual(self.write("POST", path)[0], 204)
        self.denied(CALLER_B)
        self.assertEqual(self.chat(LEGACY)[0], 200)
        self.stop_process()
        self.start_process()
        self.denied(CALLER_A)
        self.denied(CALLER_B)
        self.assertEqual(self.chat(LEGACY)[0], 200)


if __name__ == "__main__":
    unittest.main()
