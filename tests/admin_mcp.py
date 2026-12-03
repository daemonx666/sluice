"""Local stateless admin MCP HTTP acceptance; optional official Python MCP SDK."""
import asyncio
import base64
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import threading
import time
import unittest
from urllib.parse import parse_qs

import admin_api as fixture

VIEWER, OPERATOR = fixture.VIEWER, fixture.OPERATOR
CALLER_A, CALLER_B = fixture.CALLER_A, fixture.CALLER_B


class Introspection(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_POST(self):
        data = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
        token = data["token"][0]
        self.server.inspect_calls.append(token)
        expected = "Basic " + base64.b64encode(b"sluice-mcp:local-introspection-secret").decode()
        if (self.path != "/introspect" or self.headers["Authorization"] != expected or
                data.get("token_type_hint") != ["access_token"] or token == "unavailable-local"):
            self.send_error(503)
            return
        result = {"active": token != "revoked-local", "sub": "reader",
                  "aud": [self.server.resource], "exp": int(time.time()) + 600,
                  "token_type": "Bearer", "scope": "mcp:access mcp:gateway:read"}
        if token == "wrong-audience-local":
            result["aud"] = ["https://other.example/admin/mcp"]
        if token == "expired-local":
            result["exp"] = int(time.time()) - 1
        if token == "refresh-local":
            result["typ"] = "Refresh"
        if token == "wrong-issuer-local":
            result["iss"] = "https://untrusted.example"
        if token == "no-access-local":
            result["scope"] = "mcp:gateway:read"
        raw = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


class AdminMCP(unittest.TestCase):
    def setUp(self):
        if self._testMethodName == "test_oauth_discovery_access_token_and_tool_scope":
            self.idp = ThreadingHTTPServer(("127.0.0.1", 0), Introspection)
            self.idp.inspect_calls = []
            threading.Thread(target=self.idp.serve_forever, daemon=True).start()
            self.addCleanup(self.idp.server_close)
            self.addCleanup(self.idp.shutdown)
        fixture.AdminAPI.setUp(self)

    stop_server = fixture.AdminAPI.stop_server
    stop_process = fixture.AdminAPI.stop_process
    request = fixture.AdminAPI.request
    chat = fixture.AdminAPI.chat
    usage = fixture.AdminAPI.usage
    wait_row = fixture.AdminAPI.wait_row

    def start_process(self):
        if not hasattr(self, "mcp_configured"):
            enabled = "false" if self._testMethodName == "test_disabled_mcp_is_404" else "true"
            config = 'extensions = true\n' + self.path.read_text()
            config += f'''
[management]
mcp = {enabled}
[egress]
allowed_hosts = ["127.0.0.1"]
allow_private = true
allow_http = true
'''
            if hasattr(self, "idp"):
                self.idp.resource = f"http://127.0.0.1:{self.port}/admin/mcp"
                issuer = f"http://127.0.0.1:{self.idp.server_address[1]}"
                config += f'''
[management.mcp_oauth]
resource = "{self.idp.resource}"
issuer = "{issuer}"
introspection_url = "{issuer}/introspect"
client_id = "sluice-mcp"
client_secret_env = "TEST_MCP_OAUTH_SECRET"
'''
            self.path.write_text(config)
            self.mcp_configured = True
        if not hasattr(self, "idp"):
            fixture.AdminAPI.start_process(self)
            return
        original = os.environ.get("TEST_MCP_OAUTH_SECRET")
        os.environ["TEST_MCP_OAUTH_SECRET"] = "local-introspection-secret"
        try:
            fixture.AdminAPI.start_process(self)
        finally:
            if original is None:
                os.environ.pop("TEST_MCP_OAUTH_SECRET", None)
            else:
                os.environ["TEST_MCP_OAUTH_SECRET"] = original

    def http(self, method, body=None, *, key=VIEWER, origin=None, version=None, path="/admin/mcp"):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = {"Accept": "application/json, text/event-stream"}
        if key is not None:
            headers["Authorization"] = "Bearer " + key
        if origin is not None:
            headers["Origin"] = origin
        if version is not None:
            headers["MCP-Protocol-Version"] = version
        payload = None if body is None else json.dumps(body).encode()
        if payload is not None:
            headers["Content-Type"] = "application/json"
        try:
            conn.request(method, path, payload, headers)
            response = conn.getresponse()
            return response.status, {k.lower(): v for k, v in response.getheaders()}, response.read()
        finally:
            conn.close()

    def rpc(self, method, params=None, *, request_id=1, key=VIEWER, version=None):
        body = {"jsonrpc": "2.0", "id": request_id, "method": method}
        if params is not None:
            body["params"] = params
        status, headers, raw = self.http("POST", body, key=key, version=version)
        self.assertEqual(status, 200, raw)
        self.assertNotIn("mcp-session-id", headers)
        result = json.loads(raw)
        self.assertEqual((result["jsonrpc"], result["id"]), ("2.0", request_id))
        return result

    def initialize(self, version="2025-11-25", key=VIEWER):
        return self.rpc("initialize", {"protocolVersion": version, "capabilities": {},
                                       "clientInfo": {"name": "local-test", "version": "1"}}, key=key)

    def call_tool(self, name, arguments, key=VIEWER):
        return self.rpc("tools/call", {"name": name, "arguments": arguments}, key=key)

    def test_disabled_mcp_is_404(self):
        body = {"jsonrpc": "2.0", "id": 1, "method": "ping"}
        self.assertEqual(self.http("POST", body)[0], 404)
        self.assertEqual(self.http("GET")[0], 404)

    def test_origin_auth_method_and_stateless_initialize(self):
        body = {"jsonrpc": "2.0", "id": 1, "method": "ping"}
        self.assertEqual(self.http("POST", body, key=None)[0], 401)
        self.assertEqual(self.http("POST", body, key=CALLER_A)[0], 401)
        self.assertEqual(self.http("POST", body, origin="http://127.0.0.1")[0], 403)
        self.assertEqual(self.http("POST", body, origin="null")[0], 403)
        self.assertEqual(self.http("GET", key=VIEWER)[0], 405)
        for version in ("2025-11-25", "2025-06-18", "2025-03-26"):
            with self.subTest(version=version):
                result = self.initialize(version)
                self.assertEqual(result["result"]["protocolVersion"], version)
                self.assertIn("tools", result["result"]["capabilities"])
        status, headers, raw = self.http("POST", {"jsonrpc": "2.0", "method": "notifications/initialized"})
        self.assertEqual(status, 202, raw)
        self.assertNotIn("mcp-session-id", headers)
        self.assertEqual(self.rpc("ping")["result"], {})

    def test_tools_list_read_only_for_both_admin_roles(self):
        expected = {"gateway_status", "cluster_status", "query_usage", "list_extensions"}
        for key in (VIEWER, OPERATOR):
            with self.subTest(key=key):
                response = self.rpc("tools/list", key=key)
                tools = response["result"]["tools"]
                self.assertEqual({tool["name"] for tool in tools}, expected)
                for tool in tools:
                    self.assertEqual(tool["inputSchema"]["type"], "object")
        for name in ("gateway_status", "cluster_status", "list_extensions"):
            result = self.call_tool(name, {})["result"]
            self.assertIsInstance(result["structuredContent"], dict)
            self.assertTrue(any(block["type"] == "text" for block in result["content"]))

    def test_query_usage_returns_typed_scoped_data_without_secrets(self):
        status, headers_a, raw = self.chat(CALLER_A)
        self.assertEqual(status, 200, raw)
        status, headers_b, raw = self.chat(CALLER_B)
        self.assertEqual(status, 200, raw)
        self.wait_row(headers_a["x-request-id"], CALLER_A)
        self.wait_row(headers_b["x-request-id"], CALLER_B)
        result = self.call_tool("query_usage", {"caller": "a", "request_id": headers_a["x-request-id"], "limit": 1})["result"]
        self.assertIsInstance(result["structuredContent"], dict)
        self.assertTrue(any(block["type"] == "text" for block in result["content"]))
        data = result["structuredContent"]["data"]
        self.assertEqual(len(data), 1)
        self.assertEqual((data[0]["caller"], data[0]["request_id"]), ("a", headers_a["x-request-id"]))
        other = self.call_tool("query_usage", {"caller": "b", "request_id": headers_a["x-request-id"]})["result"]
        self.assertEqual(other["structuredContent"]["data"], [])
        serialized = json.dumps(result)
        for secret in (VIEWER, OPERATOR, CALLER_A, CALLER_B, fixture.ACCOUNT_A, fixture.ACCOUNT_B,
                       "usage-private-request-payload"):
            self.assertNotIn(secret, serialized)

    def test_jsonrpc_unknown_methods_and_invalid_tool_parameters(self):
        unknown = self.rpc("unknown/method")
        self.assertEqual(unknown["error"]["code"], -32601)
        for name, arguments in (("unknown_tool", {}), ("query_usage", {}),
                                ("query_usage", {"caller": "a", "limit": 101}),
                                ("query_usage", {"caller": "a", "limit": "10"}),
                                ("query_usage", {"caller": "a", "request_id": "invalid"})):
            with self.subTest(name=name, arguments=arguments):
                result = self.call_tool(name, arguments)
                self.assertTrue("error" in result or result.get("result", {}).get("isError") is True, result)
        status, _, raw = self.http("POST", {"jsonrpc": "2.0", "id": 1})
        self.assertTrue(status == 400 or (status == 200 and "error" in json.loads(raw)), (status, raw))

    def test_oauth_discovery_access_token_and_tool_scope(self):
        metadata_path = "/.well-known/oauth-protected-resource/admin/mcp"
        status, _, raw = self.http("GET", key=None, path=metadata_path)
        self.assertEqual(status, 200, raw)
        metadata = json.loads(raw)
        self.assertEqual(metadata["resource"], self.idp.resource)
        self.assertEqual(metadata["authorization_servers"], [f"http://127.0.0.1:{self.idp.server_address[1]}"])
        self.assertIn("mcp:usage:read", metadata["scopes_supported"])
        status, headers, _ = self.http("GET", key=None)
        self.assertEqual(status, 401)
        self.assertIn(metadata_path, headers["www-authenticate"])
        self.assertEqual(self.idp.inspect_calls, [])
        for key in ("wrong-audience-local", "wrong-issuer-local", "expired-local", "refresh-local", "revoked-local"):
            self.assertEqual(self.http("GET", key=key)[0], 401)
        self.assertEqual(self.http("GET", key="unavailable-local")[0], 503)
        self.assertEqual(self.http("GET", key="no-access-local")[0], 403)
        self.assertEqual(self.http("GET", key="read-local", path="/admin/v1/status")[0], 401)
        tools = self.rpc("tools/list", key="read-local")["result"]["tools"]
        self.assertEqual([tool["name"] for tool in tools], ["gateway_status"])
        data = self.call_tool("gateway_status", {}, key="read-local")["result"]["structuredContent"]
        self.assertEqual(data["admin"], {"id": "oauth:reader", "role": "viewer"})
        status, headers, _ = self.http("POST", {
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": "query_usage", "arguments": {"caller": "a"}},
        }, key="read-local")
        self.assertEqual(status, 403)
        self.assertIn('scope="mcp:access mcp:usage:read"', headers["www-authenticate"])
        count = len(self.idp.inspect_calls)
        self.assertIn("result", self.rpc("tools/list", key=VIEWER))
        self.assertEqual(len(self.idp.inspect_calls), count)

    def test_optional_official_mcp_sdk(self):
        try:
            import httpx
            from mcp import ClientSession
            from mcp.client.streamable_http import streamable_http_client
        except ImportError:
            self.skipTest("install the MCP Python SDK to exercise its client")
        async def run():
            async with httpx.AsyncClient(headers={"Authorization": "Bearer " + VIEWER}, trust_env=False) as http:
                url = f"http://127.0.0.1:{self.port}/admin/mcp"
                async with streamable_http_client(url, http_client=http) as (read, write, _):
                    async with ClientSession(read, write) as session:
                        await session.initialize()
                        tools = await session.list_tools()
                        self.assertIn("gateway_status", {tool.name for tool in tools.tools})
                        result = await session.call_tool("gateway_status", {})
                        self.assertFalse(result.isError)
                        self.assertTrue(result.content)
        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
