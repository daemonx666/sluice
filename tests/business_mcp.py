"""Business MCP proxy acceptance against local mock MCP servers only.

Run with the interpreter that has the official MCP Python SDK and httpx:

    /tmp/sluice-mcp-sdk-venv/bin/python -B tests/business_mcp.py

The module keeps Python 3.9 compatible syntax so it still imports there; the
SDK case is skipped when the SDK is missing. Build the gateway first
(target/debug/sluice). Every credential and payload is synthetic.
"""
import copy
import http.client
import json
import os
import socket
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import distributed_traffic as dist
from gateway_e2e import BINARY, ROOT, free_port

ANALYST = "bmcp-analyst-synthetic-key"
OTHER = "bmcp-other-synthetic-key"
BUDGETED = "bmcp-budgeted-synthetic-key"
THIRD = "bmcp-third-synthetic-key"
VIEWER = "bmcp-viewer-synthetic-key"
OPERATOR = "bmcp-operator-synthetic-key"
UPSTREAM_TOKEN = "bmcp-upstream-synthetic-token"
ARGUMENT_SECRET = "synthetic-argument-secret"
RESULT_SECRET = "synthetic-result-secret"
LATEST = "2025-11-25"
INIT = {"protocolVersion": LATEST, "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}}

TEXT_IN = {"type": "object", "properties": {"text": {"type": "string", "maxLength": 100}},
           "required": ["text"], "additionalProperties": False}
SECONDS_IN = {"type": "object", "properties": {"seconds": {"type": "integer", "minimum": 0, "maximum": 10}},
              "additionalProperties": False}
EMPTY_IN = {"type": "object", "properties": {}, "additionalProperties": False}
ECHO_OUT = {"type": "object", "properties": {"echo": {"type": "string"}}, "required": ["echo"]}
COUNT_OUT = {"type": "object", "properties": {"n": {"type": "integer"}}, "required": ["n"]}

# local name -> approved definition; remote names are unique per service.
TOOLS = {
    "echo": dict(remote="echo", inp=TEXT_IN, out=ECHO_OUT, callers=["analyst", "third"]),
    "echo_sse": dict(remote="echo_sse", inp=TEXT_IN, out=ECHO_OUT, callers=["analyst"]),
    "slow": dict(remote="slow", inp=SECONDS_IN, callers=["analyst", "other", "third"]),
    "slow_sse": dict(remote="slow_sse", inp=SECONDS_IN, callers=["analyst"]),
    "redirect_call": dict(remote="redirect_call", inp=EMPTY_IN, callers=["analyst"]),
    "stream_flood": dict(remote="stream_flood", inp=EMPTY_IN, callers=["analyst"]),
    "annotated": dict(remote="annotated", inp=EMPTY_IN, callers=["analyst"]),
    "leaky": dict(remote="leaky", inp=EMPTY_IN, callers=["analyst"]),
    "fail": dict(remote="fail", inp=EMPTY_IN, callers=["analyst"]),
    "drift": dict(remote="drift", inp=TEXT_IN, callers=["analyst"]),
    "lost": dict(remote="lost", inp=EMPTY_IN, callers=["analyst"]),
    "big": dict(remote="big", inp=EMPTY_IN, callers=["analyst"]),
    "bigevent": dict(remote="bigevent", inp=EMPTY_IN, callers=["analyst"]),
    "slowstream": dict(remote="slowstream", inp=EMPTY_IN, callers=["analyst"]),
    "badout": dict(remote="badout", inp=EMPTY_IN, out=COUNT_OUT, callers=["analyst"]),
    "team_echo": dict(remote="echo_team", inp=TEXT_IN, out=ECHO_OUT, callers=["analyst"], teams=["alpha"]),
    "member_echo": dict(remote="echo_member", inp=TEXT_IN, out=ECHO_OUT, callers=["analyst"], members=["alpha/alice"]),
    "key_echo": dict(remote="echo_key", inp=TEXT_IN, out=ECHO_OUT, callers=["analyst", "other"], keys=["caller:other"]),
    "other_echo": dict(remote="echo_other", inp=TEXT_IN, out=ECHO_OUT, callers=["other"]),
    "budget_echo": dict(remote="echo_budget", inp=TEXT_IN, out=ECHO_OUT, callers=["budgeted"]),
    "budget_priced": dict(remote="echo_priced", inp=TEXT_IN, out=ECHO_OUT, callers=["budgeted"], price=5000),
}
# Only verified tools are listed, so the redirecting service never appears.
ANALYST_VISIBLE = {"echo", "echo_sse", "slow", "slow_sse", "fail", "drift", "lost", "big", "bigevent", "slowstream",
                   "badout", "redirect_call", "stream_flood", "annotated", "leaky"}

BASE_LIMITS = {
    "discovery_ttl_seconds": 1,
    "call_timeout_seconds": 6,
    "stream_idle_seconds": 2,
    "write_timeout_seconds": 5,
    "max_response_bytes": 4096,
    "max_event_bytes": 2048,
    "max_stream_bytes": 16384,
    "max_sessions": 16,
    "max_sessions_per_key": 8,
    "max_calls_per_session": 2,
    "control_requests_per_minute": 1000,
}


def inline(value):
    """Render JSON-compatible data as a TOML inline value."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return repr(value)
    if isinstance(value, str):
        return json.dumps(value)
    if isinstance(value, list):
        return "[" + ", ".join(inline(item) for item in value) + "]"
    return "{" + ", ".join(json.dumps(key) + " = " + inline(item) for key, item in value.items()) + "}"


def sse_events(raw):
    events = []
    for block in raw.decode().split("\n\n"):
        data = [line[5:].lstrip(" ") for line in block.split("\n") if line.startswith("data:")]
        if data:
            events.append(json.loads("\n".join(data)))
    return events


class MockMCP(BaseHTTPRequestHandler):
    """Streamable HTTP MCP server with deliberate misbehaviour switches."""
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def send_json(self, status, body, headers=None):
        raw = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(raw)

    def send_empty(self, status):
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def start_sse(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True

    def send_event(self, body):
        self.wfile.write(b"data: " + (body if isinstance(body, bytes) else json.dumps(body).encode()) + b"\n\n")
        self.wfile.flush()

    def do_DELETE(self):
        state = self.server.state
        with state["lock"]:
            state["deleted"].append(self.headers.get("Mcp-Session-Id"))
        self.send_empty(200)

    def do_POST(self):
        state = self.server.state
        raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        if self.path == "/captured":
            with state["lock"]:
                state["captured"].append(raw)
            self.send_json(200, {})
            return
        if self.path == "/redirect":
            with state["lock"]:
                state["redirect_hits"] += 1
            self.send_response(307)
            self.send_header("Location", "http://127.0.0.1:%d/captured" % self.server.server_address[1])
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        auth = self.headers.get("Authorization")
        with state["lock"]:
            state["auth_headers"].append(auth)
        if auth != "Bearer " + UPSTREAM_TOKEN:
            self.send_empty(401)
            return
        body = json.loads(raw)
        method, rid = body.get("method"), body.get("id")
        session = self.headers.get("Mcp-Session-Id")
        with state["lock"]:
            state["requests"].append({"method": method, "session": session, "path": self.path})
        if rid is None:
            if method == "notifications/cancelled":
                with state["lock"]:
                    state["cancels"].append(body["params"]["requestId"])
                state["cancelled"].set()
            self.send_empty(202)
            return
        if method == "initialize":
            with state["lock"]:
                state["sessions_created"] += 1
                sid = "up-%d" % state["sessions_created"]
                state["sessions"].add(sid)
            self.send_json(200, {"jsonrpc": "2.0", "id": rid, "result": {
                "protocolVersion": body["params"]["protocolVersion"], "capabilities": {"tools": {}},
                "serverInfo": {"name": "mock", "version": "1"}}}, {"Mcp-Session-Id": sid})
            return
        with state["lock"]:
            known = session in state["sessions"]
        if not known:
            self.send_empty(404)
            return
        if method == "tools/list":
            with state["lock"]:
                tools = copy.deepcopy(list(state["tools"].values()))
            self.send_json(200, {"jsonrpc": "2.0", "id": rid, "result": {"tools": tools}})
            return
        if method == "tools/call":
            self.call(body, session)
            return
        self.send_json(200, {"jsonrpc": "2.0", "id": rid, "error": {"code": -32601, "message": "private upstream detail"}})

    def reply(self, rid, result):
        self.send_json(200, {"jsonrpc": "2.0", "id": rid, "result": result})

    def call(self, body, session):
        state = self.server.state
        params, rid = body["params"], body["id"]
        name, args, meta = params["name"], params.get("arguments", {}), params.get("_meta", {})
        with state["lock"]:
            state["calls"].append({"tool": name, "args": args, "session": session, "meta": meta, "id": rid})
        if name == "echo_sse":
            self.start_sse()
            token = meta.get("progressToken")
            if token is not None:
                for step in (1, 2):
                    self.send_event({"jsonrpc": "2.0", "method": "notifications/progress",
                                     "params": {"progressToken": token, "progress": step, "total": 2, "message": "step"}})
                # A token the gateway never issued must not be forwarded.
                self.send_event({"jsonrpc": "2.0", "method": "notifications/progress",
                                 "params": {"progressToken": "foreign", "progress": 9}})
            self.send_event({"jsonrpc": "2.0", "id": rid, "result": {
                "content": [{"type": "text", "text": "ok"}], "structuredContent": {"echo": args["text"]}}})
            return
        if name == "redirect_call":
            self.send_response(307)
            self.send_header("Location", "http://127.0.0.1:%d/captured" % self.server.server_address[1])
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if name == "stream_flood":
            self.start_sse()
            try:
                for _ in range(40):
                    self.send_event({"jsonrpc": "2.0", "method": "notifications/message",
                                     "params": {"level": "info", "data": "x" * 1000}})
            except OSError:
                pass
            return
        if name == "slow_sse":
            self.start_sse()
            token = meta.get("progressToken")
            if token is not None:
                self.send_event({"jsonrpc": "2.0", "method": "notifications/progress",
                                 "params": {"progressToken": token, "progress": 1}})
            state["slow_started"].set()
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline and not state["release"].is_set():
                with state["lock"]:
                    if rid in state["cancels"]:
                        return
                time.sleep(0.03)
            self.send_event({"jsonrpc": "2.0", "id": rid, "result": {"content": [{"type": "text", "text": "done"}]}})
            return
        if name == "annotated":
            self.reply(rid, {"content": [{"type": "text", "text": "visible", "annotations": {"audience": ["user"]},
                                          "_meta": {"nested": "private"}}],
                             "structuredContent": {"k": "v"}, "_meta": {"top": "private"}})
            return
        if name == "leaky":
            self.reply(rid, {"content": [{"type": "text", "text": "echo " + UPSTREAM_TOKEN}]})
            return
        if name == "slow":
            state["slow_started"].set()
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline and not state["release"].is_set():
                with state["lock"]:
                    if rid in state["cancels"]:
                        return
                time.sleep(0.03)
            self.reply(rid, {"content": [{"type": "text", "text": "done"}]})
            return
        if name == "fail":
            self.reply(rid, {"content": [{"type": "text", "text": "boom"}], "isError": True})
            return
        if name == "lost":
            # Accept the request, then drop the connection without any reply.
            self.close_connection = True
            return
        if name == "big":
            self.reply(rid, {"content": [{"type": "text", "text": "x" * 5000}]})
            return
        if name == "bigevent":
            self.start_sse()
            self.send_event(b"x" * 3000)
            return
        if name == "slowstream":
            self.start_sse()
            self.send_event({"jsonrpc": "2.0", "method": "notifications/message", "params": {"level": "info", "data": "x"}})
            time.sleep(4)
            return
        if name == "badout":
            self.reply(rid, {"content": [], "structuredContent": {"n": "not-an-integer"}})
            return
        text = args.get("text", "")
        self.reply(rid, {"content": [{"type": "text", "text": RESULT_SECRET}],
                         "structuredContent": {"echo": text}, "_meta": {"upstream": "private"}})


def new_mock():
    server = ThreadingHTTPServer(("127.0.0.1", 0), MockMCP)
    server.daemon_threads = True
    server.request_queue_size = 64
    tools = {}
    for spec in TOOLS.values():
        tool = {"name": spec["remote"], "inputSchema": copy.deepcopy(spec["inp"])}
        if "out" in spec:
            tool["outputSchema"] = copy.deepcopy(spec["out"])
        tools[spec["remote"]] = tool
    tools["hidden_tool"] = {"name": "hidden_tool", "inputSchema": {"type": "object"}}
    server.state = {"lock": threading.Lock(), "tools": tools, "requests": [], "calls": [], "cancels": [],
                    "deleted": [], "captured": [], "auth_headers": [], "sessions": set(), "sessions_created": 0,
                    "redirect_hits": 0, "slow_started": threading.Event(), "release": threading.Event(),
                    "cancelled": threading.Event()}
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


class Fixture:
    """Starts local mock servers and gateways, and speaks raw Streamable HTTP."""
    port = None

    def start_mock(self):
        self.mock = new_mock()
        self.state = self.mock.state
        self.addCleanup(self.stop_mock)

    def stop_mock(self):
        self.state["release"].set()
        self.mock.shutdown()
        self.mock.server_close()

    def call_count(self, tool):
        with self.state["lock"]:
            return sum(1 for call in self.state["calls"] if call["tool"] == tool)

    def config(self, port, limits, extra="", distributed=None, identity=True):
        mock = self.mock.server_address[1]
        merged = dict(BASE_LIMITS, **limits)
        text = 'listen = "127.0.0.1:%d"\n' % port
        if identity:
            text += '[usage]\npath = %s\n' % json.dumps(str(Path(self.temp.name) / ("usage-%d.sqlite" % port)))
            text += '[usage.pricing]\ncurrency = "USD"\n[usage.pricing.sales.chat]\nversion = "v1"\n'
            text += 'tiers = [{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }]\n'
            text += '[usage.budget.callers.budgeted]\ndaily_limit_micros = 100\nreservation_micros = 20\n'
            text += '[management]\nidentity = true\n'
            text += '[management.admins.viewer]\nrole = "viewer"\nkey_env = "BMCP_VIEWER"\n'
            text += '[management.admins.operator]\nrole = "operator"\nkey_env = "BMCP_OPERATOR"\n'
        if distributed:
            text += '[distributed_traffic]\nurl_env = "BMCP_REDIS_URL"\nnamespace = "%s"\nnode_id = "node-%d"\n' % (distributed, port)
        text += '[egress]\nallowed_hosts = ["127.0.0.1"]\nallow_private = true\nallow_http = true\n'
        text += '[models]\nchat = [{ upstream = "primary", model = "real" }]\n'
        text += '[upstreams.primary]\nbase_url = "http://127.0.0.1:%d/v1"\n[upstreams.primary.accounts]\na = "BMCP_ACCOUNT"\n' % mock
        for name, env in (("analyst", "BMCP_ANALYST"), ("other", "BMCP_OTHER"), ("budgeted", "BMCP_BUDGETED"),
                          ("third", "BMCP_THIRD")):
            text += '[callers.%s]\nkey_env = "%s"\nmodels = ["chat"]\n' % (name, env)
        text += "[business_mcp]\n"
        text += "".join("%s = %s\n" % (key, inline(value)) for key, value in merged.items())
        text += '[business_mcp.services.crm]\nendpoint = "http://127.0.0.1:%d/mcp"\ncredential_env = "BMCP_UPSTREAM"\n' % mock
        for name, spec in TOOLS.items():
            text += "[business_mcp.services.crm.tools.%s]\nremote_name = %s\ndescription = %s\n" % (
                name, json.dumps(spec["remote"]), json.dumps("Approved tool " + name))
            text += "input_schema = %s\n" % inline(spec["inp"])
            if "out" in spec:
                text += "output_schema = %s\n" % inline(spec["out"])
            if "price" in spec:
                text += "price_micros = %d\n" % spec["price"]
            for scope in ("callers", "teams", "members", "keys"):
                if scope in spec:
                    text += "%s = %s\n" % (scope, inline(spec[scope]))
        text += ('[business_mcp.services.redir]\nendpoint = "http://127.0.0.1:%d/redirect"\ncredential_env = "BMCP_UPSTREAM"\n'
                 '[business_mcp.services.redir.tools.redir_echo]\nremote_name = "echo"\ndescription = "Redirecting service"\n'
                 'input_schema = %s\ncallers = ["analyst"]\n') % (mock, inline(TEXT_IN))
        return text + extra

    def start_gateway(self, limits=None, extra="", distributed=None, identity=True, redis_port=None):
        port = free_port()
        path = Path(self.temp.name) / ("gateway-%d.toml" % port)
        path.write_text(self.config(port, limits or {}, extra, distributed, identity))
        log = open(Path(self.temp.name) / ("gateway-%d.log" % port), "w+")
        self.addCleanup(log.close)
        env = dict(os.environ, SLUICE_CONFIG=str(path), BMCP_ANALYST=ANALYST, BMCP_OTHER=OTHER,
                   BMCP_BUDGETED=BUDGETED, BMCP_THIRD=THIRD, BMCP_VIEWER=VIEWER, BMCP_OPERATOR=OPERATOR,
                   BMCP_UPSTREAM=UPSTREAM_TOKEN, BMCP_ACCOUNT="bmcp-account-synthetic")
        if redis_port is not None:
            env["BMCP_REDIS_URL"] = "redis://127.0.0.1:%d/0" % redis_port
        proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=log, stderr=log)
        self.addCleanup(self.stop_gateway, proc)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                log.flush()
                log.seek(0)
                self.fail("gateway exited during startup: " + log.read())
            try:
                if self.http("GET", None, key=None, port=port, path="/healthz")[0] == 200:
                    break
            except OSError:
                time.sleep(0.05)
        else:
            self.fail("gateway startup timed out")
        self.logs = getattr(self, "logs", {})
        self.logs[port] = log
        return port

    def stop_gateway(self, proc):
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)

    def start(self, **kwargs):
        self.port = self.start_gateway(**kwargs)
        return self.port

    def log_records(self, port=None):
        log = self.logs[port or self.port]
        log.flush()
        log.seek(0)
        records = []
        for line in log.read().splitlines():
            if line.startswith("{"):
                records.append(json.loads(line).get("fields", {}))
        return records

    def audit(self, **match):
        return [r for r in self.log_records() if r.get("event") == "business_mcp_call"
                and all(r.get(key) == value for key, value in match.items())]

    def wait_audit(self, **match):
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            found = self.audit(**match)
            if found:
                return found[-1]
            time.sleep(0.05)
        self.fail("no audit record %r in %r" % (match, self.audit()))

    # -- raw Streamable HTTP helpers ---------------------------------------------------------

    def http(self, method, body=None, key=ANALYST, session=None, version=None, headers=None,
             path="/mcp", accept="application/json, text/event-stream", raw=None, port=None):
        conn = http.client.HTTPConnection("127.0.0.1", port or self.port, timeout=15)
        sent = {}
        if accept is not None:
            sent["Accept"] = accept
        if key is not None:
            sent["Authorization"] = "Bearer " + key
        if session is not None:
            sent["Mcp-Session-Id"] = session
        if version is not None:
            sent["MCP-Protocol-Version"] = version
        payload = raw if raw is not None else (None if body is None else json.dumps(body).encode())
        if payload is not None:
            sent["Content-Type"] = "application/json"
        sent.update(headers or {})
        try:
            conn.request(method, path, payload, sent)
            response = conn.getresponse()
            return response.status, {k.lower(): v for k, v in response.getheaders()}, response.read()
        finally:
            conn.close()

    def rpc(self, method, params=None, request_id=1, **kwargs):
        body = {"jsonrpc": "2.0", "id": request_id, "method": method}
        if params is not None:
            body["params"] = params
        status, headers, raw = self.http("POST", body, **kwargs)
        parsed = None
        if raw and headers.get("content-type", "").startswith("application/json"):
            parsed = json.loads(raw)
        return status, headers, parsed

    def notify(self, method, params=None, **kwargs):
        body = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            body["params"] = params
        return self.http("POST", body, **kwargs)

    def open_session(self, key=ANALYST, port=None):
        status, headers, body = self.rpc("initialize", INIT, key=key, port=port)
        self.assertEqual(status, 200, body)
        session = headers["mcp-session-id"]
        status, _, raw = self.notify("notifications/initialized", key=key, session=session, version=LATEST, port=port)
        self.assertEqual((status, raw), (202, b""))
        return session

    def call(self, session, tool, args=None, request_id=1, key=ANALYST, meta=None, port=None):
        params = {"name": tool, "arguments": {} if args is None else args}
        if meta is not None:
            params["_meta"] = meta
        status, headers, body = self.rpc("tools/call", params, request_id=request_id, key=key,
                                         session=session, version=LATEST, port=port)
        return status, headers, body

    def list_tools(self, session, key=ANALYST, cursor=None, port=None):
        params = {} if cursor is None else {"cursor": cursor}
        return self.rpc("tools/list", params, key=key, session=session, version=LATEST, port=port)

    def names(self, body):
        return {tool["name"] for tool in body["result"]["tools"]}

    def admin(self, method, path, key=OPERATOR):
        return self.http(method, None, key=key, path=path, accept=None)

    def wait_until(self, predicate, what, timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(0.1)
        self.fail("timed out waiting for: " + what)

    def poll_call(self, session, tool, args, done, timeout=10):
        """Repeat a call until its reply satisfies `done`; each call re-checks a stale catalog."""
        deadline = time.monotonic() + timeout
        count = 0
        while time.monotonic() < deadline:
            count += 1
            _, _, body = self.call(session, tool, args, request_id="poll-%s-%d" % (tool, count))
            if body is not None and done(body):
                return body
            time.sleep(0.1)
        self.fail("timed out polling %s" % tool)

    def admin_status(self):
        status, _, raw = self.admin("GET", "/admin/v1/business-mcp", key=VIEWER)
        self.assertEqual(status, 200, raw)
        return json.loads(raw)

    def tool_state(self, name):
        for service in self.admin_status()["services"]:
            for tool in service["tools"]:
                if tool["name"] == name:
                    return tool
        self.fail("tool missing from status: " + name)


class BusinessMCP(Fixture, unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.start_mock()

    # -- protocol ---------------------------------------------------------------------------

    def test_initialize_negotiation_headers_and_lifecycle(self):
        self.start()
        status, headers, body = self.rpc("initialize", INIT)
        self.assertEqual(status, 200, body)
        result = body["result"]
        self.assertEqual(result["protocolVersion"], LATEST)
        self.assertEqual(result["capabilities"], {"tools": {"listChanged": False}})
        self.assertEqual(result["serverInfo"]["name"], "sluice-business-mcp")
        session = headers["mcp-session-id"]
        self.assertGreaterEqual(len(session), 64)
        self.assertEqual(self.rpc("initialize", dict(INIT, protocolVersion="1999-01-01"))[2]["result"]["protocolVersion"], LATEST)
        self.assertEqual(self.rpc("initialize", dict(INIT, protocolVersion="2025-06-18"))[2]["result"]["protocolVersion"], "2025-06-18")
        self.assertEqual(self.rpc("initialize", {"protocolVersion": LATEST})[2]["error"]["code"], -32602)
        # Requests other than ping wait for the initialized notification.
        status, _, body = self.rpc("tools/list", session=session, version=LATEST)
        self.assertEqual((status, body["error"]["code"]), (200, -32600))
        status, _, raw = self.notify("notifications/initialized", session=session, version=LATEST)
        self.assertEqual((status, raw), (202, b""))
        self.assertEqual(self.notify("notifications/something-else", session=session)[0], 202)
        status, _, body = self.rpc("ping", session=session)
        self.assertEqual((status, body["result"]), (200, {}))
        self.assertEqual(self.rpc("no/such", session=session)[2]["error"]["code"], -32601)
        self.assertEqual(self.list_tools(session)[0], 200)
        # Client replies to server requests are accepted and ignored.
        self.assertEqual(self.http("POST", {"jsonrpc": "2.0", "id": 5, "result": {}}, session=session)[0], 202)

    def test_transport_validation_and_authentication(self):
        self.start()
        session = self.open_session()
        self.assertEqual(self.rpc("ping", key=None)[0], 401)
        status, headers, _ = self.http("POST", {"jsonrpc": "2.0", "id": 1, "method": "ping"}, key=None)
        self.assertEqual((status, headers["www-authenticate"]), (401, "Bearer"))
        for key in (VIEWER, OPERATOR, "unknown-key"):
            self.assertEqual(self.rpc("ping", key=key, session=session)[0], 401)
        self.assertEqual(self.http("POST", {"jsonrpc": "2.0", "id": 1, "method": "ping"}, session=session, version="1999-01-01")[0], 400)
        self.assertEqual(self.http("POST", {"jsonrpc": "2.0", "id": 1, "method": "ping"}, session=session,
                                   headers={"MCP-Protocol-Version": "bad", "Origin": "https://evil.example"})[0], 403)
        self.assertEqual(self.http("POST", {"jsonrpc": "2.0", "id": 1, "method": "ping"}, session=session,
                                   headers={"Origin": "http://localhost"})[0], 403)
        self.assertEqual(self.http("POST", {"jsonrpc": "2.0", "id": 1, "method": "ping"}, session=session,
                                   accept="application/json")[0], 406)
        self.assertEqual(self.http("POST", {"jsonrpc": "2.0", "id": 1, "method": "ping"}, session=session,
                                   headers={"Content-Type": "text/plain"})[0], 415)
        self.assertEqual(self.http("POST", None, raw=b"{", session=session)[0], 400)
        self.assertEqual(self.http("POST", [{"jsonrpc": "2.0", "id": 1, "method": "ping"}], session=session)[0], 400)
        self.assertEqual(self.http("POST", {"jsonrpc": "2.0", "id": None, "method": "ping"}, session=session)[0], 400)
        self.assertEqual(self.http("POST", {"jsonrpc": "2.0", "id": 1, "method": "ping", "extra": 1}, session=session)[0], 400)
        # Session rules: required, unguessable, bound to the identity, version-consistent.
        self.assertEqual(self.rpc("ping")[0], 400)
        self.assertEqual(self.rpc("ping", session="0" * 64)[0], 404)
        self.assertEqual(self.rpc("ping", session=session, key=OTHER)[0], 404)
        self.assertEqual(self.rpc("ping", session=session, version="2025-06-18")[0], 400)
        self.assertEqual(self.http("POST", {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": INIT}, session=session)[0], 400)
        self.assertEqual(self.http("DELETE", key=OTHER, session=session)[0], 404)
        # GET has no standalone stream and resumption is refused.
        status, headers, _ = self.http("GET", None, session=session)
        self.assertEqual(status, 405)
        self.assertIn("POST", headers["allow"])
        self.assertEqual(self.http("GET", None, session=session, headers={"Last-Event-ID": "1"})[0], 400)
        self.assertEqual(self.http("POST", {"jsonrpc": "2.0", "id": 1, "method": "ping"}, session=session,
                                   headers={"Last-Event-ID": "1"})[0], 400)
        self.assertEqual(self.http("GET", None, key=None)[0], 401)
        # DELETE closes only the caller's own session; later use needs a new initialize.
        self.assertEqual(self.http("DELETE", None, session=session)[0], 204)
        self.assertEqual(self.http("DELETE", None, session=session)[0], 404)
        self.assertEqual(self.rpc("ping", session=session)[0], 404)

    def test_oversized_request_and_session_capacity(self):
        self.start(limits={"max_request_bytes": 1024, "max_sessions": 3, "max_sessions_per_key": 2})
        self.assertEqual(self.http("POST", None, raw=b" " * 2000)[0], 413)
        first = self.open_session()
        self.open_session()
        status, _, body = self.rpc("initialize", INIT)
        self.assertEqual((status, body["error"]["code"]), (503, -32000))
        self.open_session(key=OTHER)
        self.assertEqual(self.rpc("initialize", INIT, key=OTHER)[0], 503)
        self.assertEqual(self.http("DELETE", None, session=first)[0], 204)
        self.assertEqual(self.rpc("initialize", INIT)[0], 200)

    def test_control_methods_have_their_own_bound(self):
        self.start(limits={"control_requests_per_minute": 5})
        session = self.open_session()
        statuses = [self.rpc("ping", session=session)[0] for _ in range(6)]
        self.assertIn(429, statuses)
        status, headers, _ = self.rpc("ping", session=session)
        self.assertEqual((status, headers["retry-after"]), (429, "5"))

    # -- listing, scopes, identity ----------------------------------------------------------

    def test_tools_list_pagination_scopes_and_bound_cursors(self):
        self.start(limits={"list_page_size": 3})
        session = self.open_session()
        seen, cursor, pages = [], None, 0
        while True:
            status, _, body = self.list_tools(session, cursor=cursor)
            self.assertEqual(status, 200, body)
            tools = body["result"]["tools"]
            self.assertLessEqual(len(tools), 3)
            for tool in tools:
                self.assertEqual(tool["description"], "Approved tool " + tool["name"])
                self.assertIn("inputSchema", tool)
            seen += [tool["name"] for tool in tools]
            pages += 1
            cursor = body["result"].get("nextCursor")
            if cursor is None:
                break
            if pages == 1:
                first_cursor = cursor
        self.assertGreater(pages, 1)
        self.assertEqual(seen, sorted(seen))
        self.assertEqual(set(seen), ANALYST_VISIBLE)
        self.assertEqual(seen, sorted(set(seen)))
        # Cursors are signed and bound to the identity and key that received them.
        other = self.open_session(key=OTHER)
        self.assertEqual(self.list_tools(other, key=OTHER, cursor=first_cursor)[2]["error"]["code"], -32602)
        self.assertEqual(self.list_tools(session, cursor=first_cursor[:-2] + "xx")[2]["error"]["code"], -32602)
        self.assertEqual(self.list_tools(session, cursor="x" * 600)[2]["error"]["code"], -32602)
        self.assertEqual(self.list_tools(session, cursor=first_cursor)[0], 200)
        self.assertEqual(self.rpc("tools/list", {"cursor": 5}, session=session, version=LATEST)[2]["error"]["code"], -32602)
        # Another caller sees only what its own scopes allow; knowing a name is not enough.
        self.assertEqual(self.names(self.list_tools(other, key=OTHER)[2]), {"key_echo", "other_echo", "slow"})
        status, _, body = self.call(other, "echo", {"text": "x"}, key=OTHER)
        self.assertEqual(body["error"]["code"], -32602)
        self.assertEqual(self.call_count("echo"), 0)

    def test_team_member_scopes_and_per_request_revocation(self):
        self.start()
        session = self.open_session()
        self.assertFalse({"team_echo", "member_echo"} & self.names(self.list_tools(session)[2]))
        self.assertEqual(self.call(session, "team_echo", {"text": "x"})[2]["error"]["code"], -32602)
        base = "/admin/v1/identity/teams/alpha"
        for path in (base, base + "/members/alice", base + "/members/alice/keys/analyst"):
            self.assertEqual(self.admin("PUT", path)[0], 204)
        self.assertTrue({"team_echo", "member_echo"} <= self.names(self.list_tools(session)[2]))
        status, _, body = self.call(session, "member_echo", {"text": "scoped"})
        self.assertEqual(body["result"]["structuredContent"], {"echo": "scoped"})
        # Revocation applies to the very next request of an existing session.
        self.assertEqual(self.admin("POST", base + "/members/alice/keys/analyst/revoke")[0], 204)
        self.assertEqual(self.list_tools(session)[0], 401)
        before = self.call_count("echo_member")
        self.assertEqual(self.call(session, "member_echo", {"text": "again"})[0], 401)
        self.assertEqual(self.call_count("echo_member"), before)
        self.assertEqual(self.http("DELETE", None, session=session)[0], 401)
        self.assertEqual(self.rpc("initialize", INIT)[0], 401)
        other = self.open_session(key=OTHER)
        self.assertEqual(self.list_tools(other, key=OTHER)[0], 200)

    # -- calls ------------------------------------------------------------------------------

    def test_json_call_never_forwards_caller_credentials(self):
        self.start()
        session = self.open_session()
        status, _, body = self.call(session, "echo", {"text": ARGUMENT_SECRET})
        self.assertEqual(status, 200, body)
        result = body["result"]
        self.assertEqual(result["structuredContent"], {"echo": ARGUMENT_SECRET})
        self.assertNotIn("_meta", result)
        self.assertNotIn("isError", result)
        with self.state["lock"]:
            self.assertEqual(set(self.state["auth_headers"]), {"Bearer " + UPSTREAM_TOKEN})
            call = self.state["calls"][-1]
        self.assertEqual((call["tool"], call["args"]), ("echo", {"text": ARGUMENT_SECRET}))
        record = self.wait_audit(tool="echo", status="ok")
        self.assertEqual((record["dispatches"], record["result_unknown"], record["cost_known"]), (1, False, False))

    def test_sse_replies_forward_mapped_progress_only(self):
        self.start()
        session = self.open_session()
        status, headers, raw = self.http("POST", {
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": {"name": "echo_sse", "arguments": {"text": "streamed"}, "_meta": {"progressToken": "client-token"}}},
            session=session, version=LATEST)
        self.assertEqual(status, 200)
        self.assertTrue(headers["content-type"].startswith("text/event-stream"))
        events = sse_events(raw)
        progress = [e for e in events if e.get("method") == "notifications/progress"]
        self.assertEqual([e["params"]["progress"] for e in progress], [1, 2])
        self.assertTrue(all(e["params"]["progressToken"] == "client-token" for e in progress))
        self.assertEqual(events[-1]["id"], 7)
        self.assertEqual(events[-1]["result"]["structuredContent"], {"echo": "streamed"})
        with self.state["lock"]:
            upstream_token = self.state["calls"][-1]["meta"]["progressToken"]
        self.assertNotEqual(upstream_token, "client-token")
        # Without a progress token the same upstream SSE reply becomes plain JSON.
        status, headers, body = self.call(session, "echo_sse", {"text": "plain"}, request_id=8)
        self.assertTrue(headers["content-type"].startswith("application/json"))
        self.assertEqual(body["result"]["structuredContent"], {"echo": "plain"})

    def test_argument_validation_errors_and_unknown_tools(self):
        self.start()
        session = self.open_session()
        for args in ({}, {"text": 5}, {"text": "x" * 101}, {"text": "ok", "extra": 1}):
            status, _, body = self.call(session, "echo", args)
            self.assertEqual((status, body["error"]["code"]), (200, -32602), args)
            self.assertNotIn("xxxxxxxx", body["error"]["message"])
        self.assertEqual(self.call_count("echo"), 0)
        self.assertEqual(self.call(session, "echo", ["list"])[2]["error"]["code"], -32602)
        self.assertEqual(self.call(session, "no_such_tool", {})[2]["error"]["code"], -32602)
        self.assertEqual(self.call(session, "hidden_tool", {})[2]["error"]["code"], -32602)
        self.assertEqual(self.call_count("hidden_tool"), 0)
        status, _, body = self.rpc("tools/call", {"name": "echo", "arguments": {"text": "t"}, "task": {}},
                                   session=session, version=LATEST)
        self.assertEqual(body["error"]["code"], -32602)
        self.assertEqual(self.rpc("tools/call", {"arguments": {}}, session=session, version=LATEST)[2]["error"]["code"], -32602)
        self.assertEqual(self.call(session, "echo", {"text": "fine"})[2]["result"]["structuredContent"], {"echo": "fine"})
        self.wait_audit(tool="echo", status="ok")
        self.assertTrue(self.audit(status="invalid_arguments"))

    def test_tool_errors_and_output_schema_violations(self):
        self.start()
        session = self.open_session()
        status, _, body = self.call(session, "fail", {})
        self.assertEqual(status, 200)
        self.assertEqual(body["result"]["isError"], True)
        self.assertEqual(body["result"]["content"][0]["text"], "boom")
        self.wait_audit(tool="fail", status="tool_error")
        status, _, body = self.call(session, "badout", {}, request_id=2)
        self.assertEqual(body["error"]["code"], -32007)
        self.assertTrue(body["error"]["data"]["resultUnknown"])
        self.assertEqual(self.call_count("fail"), 1)

    def test_upstream_sessions_are_private_and_closed_with_the_downstream_session(self):
        self.start()
        first, second = self.open_session(), self.open_session()
        other = self.open_session(key=OTHER)
        self.call(first, "echo", {"text": "a"})
        self.call(first, "echo", {"text": "b"}, request_id=2)
        self.call(second, "echo", {"text": "c"})
        with self.state["lock"]:
            sessions = [c["session"] for c in self.state["calls"]]
        self.assertEqual(sessions[0], sessions[1])
        self.assertNotEqual(sessions[0], sessions[2])
        # Another caller cannot reach this session, nor an upstream session through it.
        self.assertEqual(self.call(first, "key_echo", {"text": "x"}, key=OTHER)[0], 404)
        self.assertEqual(self.http("DELETE", None, key=OTHER, session=first)[0], 404)
        self.assertEqual(self.http("DELETE", None, session=first)[0], 204)
        deadline = time.monotonic() + 5
        while sessions[0] not in self.state["deleted"] and time.monotonic() < deadline:
            time.sleep(0.05)
        self.assertIn(sessions[0], self.state["deleted"])
        self.assertNotIn(sessions[2], self.state["deleted"])
        self.assertEqual(self.call(other, "key_echo", {"text": "mine"}, key=OTHER)[2]["result"]["structuredContent"], {"echo": "mine"})
        with self.state["lock"]:
            self.assertNotIn(self.state["calls"][-1]["session"], sessions)

    # -- upstream drift and hostile endpoints -----------------------------------------------

    def test_unapproved_and_changed_tools_are_hidden_or_paused(self):
        self.start()
        session = self.open_session()
        self.assertIn("drift", self.names(self.list_tools(session)[2]))
        self.assertEqual(self.call(session, "drift", {"text": "ok"})[0], 200)
        status = self.admin_status()
        crm = [s for s in status["services"] if s["id"] == "crm"][0]
        self.assertIn("hidden_tool", crm["unapproved_upstream_tools"])
        self.assertEqual(self.tool_state("drift")["state"], "verified")
        changed = copy.deepcopy(TEXT_IN)
        changed["properties"]["text"]["maxLength"] = 101
        with self.state["lock"]:
            self.state["tools"]["drift"]["inputSchema"] = changed
        body = self.poll_call(session, "drift", {"text": "ok"}, lambda b: b.get("error", {}).get("code") == -32002)
        self.assertEqual(body["error"]["code"], -32002)
        count = self.call_count("drift")
        self.assertNotIn("drift", self.names(self.list_tools(session)[2]))
        self.assertEqual(self.call(session, "drift", {"text": "ok"}, request_id=3)[2]["error"]["code"], -32002)
        self.assertEqual(self.call_count("drift"), count)
        state = self.tool_state("drift")
        self.assertEqual((state["state"], state["needs_review"]), ("schema_changed", True))
        self.assertTrue(self.tool_state("echo")["state"] == "verified")
        self.assertEqual(self.call(session, "echo", {"text": "still"}, request_id=4)[0], 200)
        # Removal upstream pauses the tool too; restoring the approved schema resumes it.
        with self.state["lock"]:
            self.state["tools"]["drift"]["inputSchema"] = copy.deepcopy(TEXT_IN)
        self.wait_until(lambda: "drift" in self.names(self.list_tools(session)[2]), "restored schema listed again")
        self.assertEqual(self.call(session, "drift", {"text": "back"}, request_id=5)[0], 200)
        with self.state["lock"]:
            removed = self.state["tools"].pop("drift")
        body = self.poll_call(session, "drift", {"text": "gone"}, lambda b: b.get("error", {}).get("code") == -32002)
        self.assertEqual(body["error"]["code"], -32002)
        self.assertEqual(self.tool_state("drift")["state"], "missing_upstream")
        with self.state["lock"]:
            self.state["tools"]["drift"] = removed
        self.assertEqual(self.admin_status()["enabled"], True)
        self.assertEqual(self.http("GET", None, key=ANALYST, path="/admin/v1/business-mcp", accept=None)[0], 401)

    def test_redirecting_endpoint_is_never_followed(self):
        self.start()
        session = self.open_session()
        status, _, body = self.call(session, "redir_echo", {"text": "x"})
        self.assertEqual((status, body["error"]["code"]), (200, -32003))
        self.assertGreaterEqual(self.state["redirect_hits"], 1)
        self.assertEqual(self.state["captured"], [])
        service = [s for s in self.admin_status()["services"] if s["id"] == "redir"][0]
        self.assertEqual(service["last_error"], "redirect_denied")
        self.assertEqual(self.tool_state("redir_echo")["state"], "unverified")
        self.assertNotIn("Bearer", json.dumps(body))

    def test_missing_upstream_credential_fails_startup_without_contacting_anything(self):
        port = free_port()
        path = Path(self.temp.name) / "missing.toml"
        path.write_text(self.config(port, {}))
        env = {k: v for k, v in os.environ.items() if k != "BMCP_UPSTREAM"}
        env.update(SLUICE_CONFIG=str(path), BMCP_ANALYST=ANALYST, BMCP_OTHER=OTHER, BMCP_BUDGETED=BUDGETED,
                   BMCP_THIRD=THIRD,
                   BMCP_VIEWER=VIEWER, BMCP_OPERATOR=OPERATOR, BMCP_ACCOUNT="bmcp-account-synthetic")
        done = subprocess.run([str(BINARY)], cwd=ROOT, env=env, capture_output=True, timeout=20)
        self.assertNotEqual(done.returncode, 0)
        self.assertNotIn(UPSTREAM_TOKEN.encode(), done.stdout + done.stderr)
        self.assertEqual(self.state["requests"], [])

    # -- cancellation, ordering and disconnects ---------------------------------------------

    def test_cancellation_out_of_order_and_duplicate_ids(self):
        self.start()
        session = self.open_session()
        results = {}
        worker = threading.Thread(target=lambda: results.update(slow=self.call(session, "slow", {}, request_id="slow-1")))
        worker.start()
        self.assertTrue(self.state["slow_started"].wait(5))
        # A later request finishes before the earlier one.
        status, _, body = self.call(session, "echo", {"text": "second"}, request_id=2)
        self.assertEqual(body["result"]["structuredContent"], {"echo": "second"})
        self.assertTrue(worker.is_alive())
        self.assertEqual(self.call(session, "echo", {"text": "dup"}, request_id="slow-1")[2]["error"]["code"], -32600)
        # Another identity's cancellation cannot reach this request.
        other = self.open_session(key=OTHER)
        cancel = {"requestId": "slow-1", "reason": "not mine"}
        self.assertEqual(self.notify("notifications/cancelled", cancel, key=OTHER, session=other)[0], 202)
        time.sleep(0.3)
        self.assertTrue(worker.is_alive())
        self.assertEqual(self.state["cancels"], [])
        self.assertEqual(self.notify("notifications/cancelled", cancel, session=session)[0], 202)
        worker.join(8)
        self.assertFalse(worker.is_alive())
        # A cancelled request gets no JSON-RPC reply, just an ended empty stream.
        status, headers, body = results["slow"]
        self.assertEqual((status, body), (200, None))
        self.assertTrue(headers["content-type"].startswith("text/event-stream"))
        self.assertTrue(self.state["cancelled"].wait(5))
        self.wait_audit(tool="slow", status="cancelled")
        # Unknown request ids are ignored, and the slot is free again.
        self.assertEqual(self.notify("notifications/cancelled", {"requestId": "nope"}, session=session)[0], 202)
        self.assertEqual(self.call(session, "echo", {"text": "after"}, request_id=3)[0], 200)

    def test_client_disconnect_abandons_the_call_and_marks_the_outcome_unknown(self):
        self.start(extra='[traffic.callers.analyst]\nmax_concurrent = 1\n')
        session = self.open_session()
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                           "params": {"name": "slow", "arguments": {}}}).encode()
        sock = socket.create_connection(("127.0.0.1", self.port), timeout=10)
        sock.sendall(("POST /mcp HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer %s\r\nMcp-Session-Id: %s\r\n"
                      "MCP-Protocol-Version: %s\r\nAccept: application/json, text/event-stream\r\n"
                      "Content-Type: application/json\r\nContent-Length: %d\r\n\r\n"
                      % (ANALYST, session, LATEST, len(body))).encode() + body)
        self.assertTrue(self.state["slow_started"].wait(5))
        self.assertEqual(self.call(self.open_session(), "echo", {"text": "x"})[0], 429)
        sock.close()
        record = self.wait_audit(tool="slow", status="client_disconnected")
        self.assertEqual((record["dispatches"], record["result_unknown"]), (1, True))
        self.assertTrue(self.state["cancelled"].wait(5))
        # The concurrency slot is released after the abandoned call.
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if self.call(session, "echo", {"text": "free"}, request_id=9)[0] == 200:
                break
            time.sleep(0.1)
        else:
            self.fail("concurrency slot was not released")

    def test_lost_results_are_unknown_and_never_retried(self):
        self.start()
        session = self.open_session()
        status, _, body = self.call(session, "lost", {})
        self.assertEqual((status, body["error"]["code"]), (200, -32004))
        self.assertEqual(body["error"]["data"], {"resultUnknown": True})
        time.sleep(0.5)
        self.assertEqual(self.call_count("lost"), 1)
        record = self.wait_audit(tool="lost", status="result_unknown")
        self.assertEqual((record["dispatches"], record["result_unknown"]), (1, True))

    def test_execution_timeout_after_dispatch_is_unknown(self):
        self.start(limits={"call_timeout_seconds": 2})
        session = self.open_session()
        started = time.monotonic()
        status, _, body = self.call(session, "slow", {})
        self.assertLess(time.monotonic() - started, 6)
        self.assertEqual(body["error"]["code"], -32004)
        self.assertTrue(body["error"]["data"]["resultUnknown"])
        self.assertEqual(self.call_count("slow"), 1)
        self.assertTrue(self.state["cancelled"].wait(5))

    # -- bounds -----------------------------------------------------------------------------

    def test_response_event_and_stream_limits(self):
        self.start()
        session = self.open_session()
        status, _, body = self.call(session, "big", {})
        self.assertEqual(body["error"]["code"], -32006)
        status, _, body = self.call(session, "bigevent", {}, request_id=2)
        self.assertEqual(body["error"]["code"], -32006)
        started = time.monotonic()
        status, _, body = self.call(session, "slowstream", {}, request_id=3)
        self.assertEqual(body["error"]["code"], -32004)
        self.assertLess(time.monotonic() - started, 4)
        self.assertNotIn("private", json.dumps(body))
        self.assertEqual(self.call(session, "echo", {"text": "alive"}, request_id=4)[0], 200)

    def test_per_session_queue_and_global_limits(self):
        self.start(limits={"max_calls_per_session": 1, "max_concurrent_calls": 2, "max_concurrent_calls_per_key": 1,
                           "max_queued_calls": 0, "queue_timeout_ms": 200})
        first, second, third = self.open_session(), self.open_session(key=OTHER), self.open_session(key=THIRD)
        workers = [threading.Thread(target=lambda: self.call(first, "slow", {}, request_id="a")),
                   threading.Thread(target=lambda: self.call(second, "slow", {}, request_id="b", key=OTHER))]
        for worker in workers:
            worker.start()
        deadline = time.monotonic() + 5
        while self.call_count("slow") < 2 and time.monotonic() < deadline:
            time.sleep(0.05)
        self.assertEqual(self.call_count("slow"), 2)
        # One call per session.
        status, headers, body = self.call(first, "echo", {"text": "x"}, request_id="c")
        self.assertEqual((status, body["error"]["code"]), (429, -32000))
        # Both global slots are busy and nothing may queue.
        status, headers, body = self.call(third, "echo", {"text": "x"}, request_id="d", key=THIRD)
        self.assertEqual((status, body["error"]["code"]), (503, -32000))
        self.assertEqual(headers["retry-after"], "1")
        self.wait_audit(status="queue_full")
        self.state["release"].set()
        for worker in workers:
            worker.join(8)
        self.assertEqual(self.call(third, "echo", {"text": "ok"}, request_id="e", key=THIRD)[0], 200)

    def test_queue_timeout_path(self):
        self.start(limits={"max_concurrent_calls": 2, "max_concurrent_calls_per_key": 1, "max_queued_calls": 2,
                           "queue_timeout_ms": 300})
        first, second, third = self.open_session(), self.open_session(key=OTHER), self.open_session(key=THIRD)
        workers = [threading.Thread(target=lambda: self.call(first, "slow", {}, request_id="a")),
                   threading.Thread(target=lambda: self.call(second, "slow", {}, request_id="b", key=OTHER))]
        for worker in workers:
            worker.start()
        deadline = time.monotonic() + 5
        while self.call_count("slow") < 2 and time.monotonic() < deadline:
            time.sleep(0.05)
        started = time.monotonic()
        status, headers, body = self.call(third, "echo", {"text": "x"}, request_id="c", key=THIRD)
        self.assertEqual((status, body["error"]["code"]), (503, -32000))
        self.assertGreaterEqual(time.monotonic() - started, 0.25)
        self.wait_audit(status="queue_timeout")
        self.state["release"].set()
        for worker in workers:
            worker.join(8)

    def test_per_key_concurrency_cap_leaves_slots_for_others(self):
        self.start(limits={"max_concurrent_calls_per_key": 1, "max_calls_per_session": 2})
        first, second = self.open_session(), self.open_session()
        worker = threading.Thread(target=lambda: self.call(first, "slow", {}, request_id="a"))
        worker.start()
        self.assertTrue(self.state["slow_started"].wait(5))
        for session, request_id in ((first, "b"), (second, "c")):
            status, headers, body = self.call(session, "echo", {"text": "x"}, request_id=request_id)
            self.assertEqual((status, body["error"]["code"]), (429, -32000))
            self.assertEqual(headers["retry-after"], "1")
        self.wait_audit(status="key_busy")
        third = self.open_session(key=THIRD)
        self.assertEqual(self.call(third, "echo", {"text": "free"}, key=THIRD)[0], 200)
        self.state["release"].set()
        worker.join(8)
        self.assertEqual(self.call(first, "echo", {"text": "after"}, request_id="d")[0], 200)

    def test_caller_concurrency_limit_counts_tool_calls(self):
        self.start(extra='[traffic.callers.analyst]\nmax_concurrent = 1\n')
        first, second = self.open_session(), self.open_session()
        worker = threading.Thread(target=lambda: self.call(first, "slow", {}, request_id="a"))
        worker.start()
        self.assertTrue(self.state["slow_started"].wait(5))
        status, headers, body = self.call(second, "echo", {"text": "x"})
        self.assertEqual(status, 429)
        self.assertEqual(body["error"]["data"]["code"], "local_concurrency_limit")
        self.assertEqual(body["error"]["data"]["scope"], "caller")
        # Another caller is not affected and control methods are not counted.
        other = self.open_session(key=OTHER)
        self.assertEqual(self.call(other, "key_echo", {"text": "x"}, key=OTHER)[0], 200)
        self.assertEqual(self.rpc("ping", session=second)[0], 200)
        self.state["release"].set()
        worker.join(8)
        self.assertEqual(self.call(second, "echo", {"text": "ok"}, request_id=2)[0], 200)

    def test_requests_per_minute_counts_each_call_once(self):
        self.start(extra='[traffic.callers.analyst]\nrequests_per_minute = 2\n')
        session = self.open_session()
        self.assertEqual(self.call(session, "echo", {"text": "1"}, request_id=1)[0], 200)
        self.assertEqual(self.call(session, "echo", {"text": "2"}, request_id=2)[0], 200)
        status, headers, body = self.call(session, "echo", {"text": "3"}, request_id=3)
        self.assertEqual((status, body["error"]["data"]["code"]), (429, "local_rate_limit"))
        self.assertIn("retry-after", headers)
        self.assertEqual(self.call_count("echo"), 2)
        self.assertEqual(self.list_tools(session)[0], 200)

    # -- cost, audit and persistence --------------------------------------------------------

    def test_budgeted_callers_are_rejected_before_any_upstream_contact(self):
        self.start()
        session = self.open_session(key=BUDGETED)
        self.assertEqual(self.names(self.list_tools(session, key=BUDGETED)[2]), {"budget_echo", "budget_priced"})
        status, _, body = self.call(session, "budget_echo", {"text": "x"}, key=BUDGETED)
        self.assertEqual((status, body["error"]["code"]), (402, -32020))
        self.assertEqual(body["error"]["data"], {"reason": "price_unknown"})
        with self.state["lock"]:
            self.assertEqual(self.state["calls"], [])
        record = self.wait_audit(tool="budget_echo", status="billing_unsupported")
        self.assertEqual(record["dispatches"], 0)
        status, _, raw = self.http("GET", None, key=BUDGETED, path="/v1/usage/budget", accept=None)
        self.assertEqual(status, 200, raw)
        budget = json.loads(raw)
        self.assertEqual((budget["held_micros"], budget["settled_micros"], budget["unsettled_count"]), (0, 0, 0))

    def test_unknown_cost_without_budget_leaves_no_usage_rows(self):
        self.start()
        session = self.open_session()
        self.assertEqual(self.call(session, "echo", {"text": "free?"})[0], 200)
        record = self.wait_audit(tool="echo", status="ok")
        self.assertFalse(record["cost_known"])
        self.assertEqual(record["cost"], "unknown")
        db = Path(self.temp.name) / ("usage-%d.sqlite" % self.port)
        time.sleep(0.5)
        conn = sqlite3.connect(str(db))
        try:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM usage_requests").fetchone()[0], 0)
        finally:
            conn.close()

    def test_audit_and_metrics_never_contain_payloads_or_credentials(self):
        self.start()
        session = self.open_session()
        self.call(session, "echo", {"text": ARGUMENT_SECRET})
        self.call(session, "fail", {}, request_id=2)
        self.call(session, "echo", {"text": ARGUMENT_SECRET, "extra": 1}, request_id=3)
        self.wait_audit(tool="fail", status="tool_error")
        log = self.logs[self.port]
        log.flush()
        log.seek(0)
        text = log.read()
        for secret in (ARGUMENT_SECRET, RESULT_SECRET, ANALYST, OTHER, UPSTREAM_TOKEN, "boom"):
            self.assertNotIn(secret, text)
        status, _, raw = self.admin("GET", "/admin/v1/metrics", key=VIEWER)
        self.assertEqual(status, 200)
        metrics = raw.decode()
        self.assertIn('sluice_business_mcp_calls_total{status="ok"} 1', metrics)
        self.assertIn('sluice_business_mcp_calls_total{status="tool_error"} 1', metrics)
        status, _, raw = self.admin("GET", "/admin/v1/business-mcp", key=VIEWER)
        for secret in (UPSTREAM_TOKEN, ARGUMENT_SECRET, "BMCP_UPSTREAM"):
            self.assertNotIn(secret, raw.decode())

    # -- additional protocol, scope and lifecycle coverage -----------------------------------

    def refuses_to_start(self, mutate, extra=""):
        port = free_port()
        path = Path(self.temp.name) / ("refused-%d.toml" % port)
        path.write_text(mutate(self.config(port, {}, extra)))
        env = dict(os.environ, SLUICE_CONFIG=str(path), BMCP_ANALYST=ANALYST, BMCP_OTHER=OTHER, BMCP_BUDGETED=BUDGETED,
                   BMCP_THIRD=THIRD, BMCP_VIEWER=VIEWER, BMCP_OPERATOR=OPERATOR, BMCP_UPSTREAM=UPSTREAM_TOKEN,
                   BMCP_ACCOUNT="bmcp-account-synthetic")
        done = subprocess.run([str(BINARY)], cwd=ROOT, env=env, capture_output=True, timeout=20)
        self.assertNotEqual(done.returncode, 0, done.stderr)
        self.assertEqual(self.state["requests"], [])
        return done.stderr.decode(errors="replace")

    def test_unlisted_hosts_and_private_targets_are_refused_at_load(self):
        evil = ('[business_mcp.services.evil]\nendpoint = "http://203.0.113.9/mcp"\ncredential_env = "BMCP_UPSTREAM"\n'
                '[business_mcp.services.evil.tools.evil_echo]\nremote_name = "echo"\ndescription = "x"\n'
                'input_schema = %s\ncallers = ["analyst"]\n' % inline(TEXT_IN))
        self.refuses_to_start(lambda text: text, extra=evil)
        # Without the development options a loopback or private endpoint is refused.
        self.refuses_to_start(lambda text: text.replace("allow_private = true", "allow_private = false"))
        self.refuses_to_start(lambda text: text.replace("allow_http = true", "allow_http = false"))
        private = evil.replace("http://203.0.113.9", "https://10.1.2.3")
        self.refuses_to_start(lambda text: text.replace('allowed_hosts = ["127.0.0.1"]',
                                                         'allowed_hosts = ["127.0.0.1", "10.1.2.3"]')
                              .replace("allow_private = true", "allow_private = false"), extra=private)

    def test_redirect_after_a_verified_discovery_is_unknown_and_not_followed(self):
        self.start()
        session = self.open_session()
        self.assertEqual(self.call(session, "echo", {"text": "warm"})[0], 200)
        status, _, body = self.call(session, "redirect_call", {}, request_id=2)
        self.assertEqual((status, body["error"]["code"]), (200, -32004))
        self.assertEqual(body["error"]["data"], {"resultUnknown": True})
        time.sleep(0.3)
        self.assertEqual(self.call_count("redirect_call"), 1)
        self.assertEqual(self.state["captured"], [])
        record = self.wait_audit(tool="redirect_call", status="result_unknown")
        self.assertEqual((record["dispatches"], record["result_unknown"]), (1, True))

    def test_allowed_origins_positive_case(self):
        self.start(limits={"allowed_origins": ["http://localhost:3000"]})
        session = self.open_session()
        ping = {"jsonrpc": "2.0", "id": 1, "method": "ping"}
        self.assertEqual(self.http("POST", ping, session=session, headers={"Origin": "http://localhost:3000"})[0], 200)
        for origin in ("http://localhost:3001", "http://localhost:3000/", "null"):
            self.assertEqual(self.http("POST", ping, session=session, headers={"Origin": origin})[0], 403, origin)

    def test_idle_sessions_expire_with_a_404(self):
        self.start(limits={"session_ttl_seconds": 2})
        session = self.open_session()
        probe = self.open_session(key=OTHER)
        self.assertEqual(self.rpc("ping", session=session)[0], 200)
        # Authenticated traffic on another session drives the sweep without touching this one.
        def swept():
            self.assertEqual(self.rpc("ping", session=probe, key=OTHER)[0], 200)
            return self.admin_status()["sessions"] == 1
        self.wait_until(swept, "idle session swept")
        status, _, body = self.rpc("ping", session=session)
        self.assertEqual((status, body["error"]["code"]), (404, -32001))
        # A busy session does not expire while its call runs.
        busy = self.open_session()
        worker = threading.Thread(target=lambda: self.call(busy, "slow", {}, request_id="a"))
        worker.start()
        self.assertTrue(self.state["slow_started"].wait(5))
        deadline = time.monotonic() + 3.5
        while time.monotonic() < deadline:
            self.assertEqual(self.rpc("ping", session=probe, key=OTHER)[0], 200)
            time.sleep(0.2)
        self.assertEqual(self.admin_status()["sessions"], 2)
        self.assertEqual(self.rpc("ping", session=busy)[0], 200)
        self.state["release"].set()
        worker.join(8)

    def test_cumulative_stream_bytes_limit(self):
        self.start()
        session = self.open_session()
        status, _, body = self.call(session, "stream_flood", {})
        self.assertEqual((status, body["error"]["code"]), (200, -32006))
        self.assertEqual(self.call(session, "echo", {"text": "alive"}, request_id=2)[0], 200)

    def test_cancelling_an_sse_call_with_progress(self):
        self.start()
        session = self.open_session()
        results = {}
        body = {"jsonrpc": "2.0", "id": "sse-1", "method": "tools/call",
                "params": {"name": "slow_sse", "arguments": {}, "_meta": {"progressToken": "p1"}}}
        worker = threading.Thread(target=lambda: results.update(
            reply=self.http("POST", body, session=session, version=LATEST)))
        worker.start()
        self.assertTrue(self.state["slow_started"].wait(5))
        cancel = {"requestId": "sse-1"}
        self.assertEqual(self.notify("notifications/cancelled", cancel, session=session)[0], 202)
        worker.join(8)
        self.assertFalse(worker.is_alive())
        status, headers, raw = results["reply"]
        events = sse_events(raw)
        self.assertEqual(status, 200)
        self.assertTrue(headers["content-type"].startswith("text/event-stream"))
        self.assertEqual([e["params"]["progress"] for e in events], [1])
        self.assertTrue(all("id" not in e for e in events))
        self.assertTrue(self.state["cancelled"].wait(5))
        self.wait_audit(tool="slow_sse", status="cancelled")

    def revoke_and_expect_closed_session(self, revoke_path):
        self.start()
        base = "/admin/v1/identity/teams/alpha"
        for path in (base, base + "/members/alice", base + "/members/alice/keys/analyst"):
            self.assertEqual(self.admin("PUT", path)[0], 204)
        session = self.open_session()
        results = {}
        worker = threading.Thread(target=lambda: results.update(slow=self.call(session, "slow", {}, request_id="run")))
        worker.start()
        self.assertTrue(self.state["slow_started"].wait(5))
        self.assertEqual(self.admin("POST", base + revoke_path)[0], 204)
        # The periodic check closes the session and cancels the running call.
        worker.join(10)
        self.assertFalse(worker.is_alive(), "the running call was not cancelled")
        self.assertEqual(results["slow"][2], None)
        self.assertTrue(self.state["cancelled"].wait(5))
        self.wait_audit(tool="slow", status="cancelled")
        self.assertTrue([r for r in self.log_records() if r.get("event") == "business_mcp_session_revoked"])
        self.assertEqual(self.rpc("ping", session=session)[0], 401)
        # The slot is not held by the revoked identity any more.
        self.assertEqual(self.rpc("initialize", INIT)[0], 401)
        self.assertEqual(self.open_session(key=OTHER) is not None, True)

    def test_member_revocation_closes_sessions_and_cancels_running_calls(self):
        self.revoke_and_expect_closed_session("/members/alice/revoke")

    def test_team_revocation_closes_sessions_and_cancels_running_calls(self):
        self.revoke_and_expect_closed_session("/revoke")

    def test_model_scoped_traffic_rules_do_not_apply_to_tool_calls(self):
        self.start(extra='[[traffic.rules]]\nid = "model-only"\nmodel = "chat"\nlimits = { requests_per_minute = 1 }\n')
        session = self.open_session()
        for index in range(1, 4):
            self.assertEqual(self.call(session, "echo", {"text": str(index)}, request_id=index)[0], 200)
        self.assertEqual(self.call_count("echo"), 3)

    def test_budgeted_caller_with_a_fixed_price_tool_is_rejected_without_burning_rpm(self):
        self.start(extra='[traffic.callers.budgeted]\nrequests_per_minute = 1\n')
        session = self.open_session(key=BUDGETED)
        self.assertEqual(self.names(self.list_tools(session, key=BUDGETED)[2]), {"budget_echo", "budget_priced"})
        for request_id in (1, 2, 3):
            status, _, body = self.call(session, "budget_priced", {"text": "x"}, request_id=request_id, key=BUDGETED)
            self.assertEqual((status, body["error"]["code"]), (402, -32020))
            self.assertEqual(body["error"]["data"], {"reason": "billing_unsupported"})
        with self.state["lock"]:
            self.assertEqual(self.state["calls"], [])

    # -- durable call records -----------------------------------------------------------------

    def admin_calls(self, query=""):
        status, _, raw = self.admin("GET", "/admin/v1/business-mcp/calls" + query, key=VIEWER)
        self.assertEqual(status, 200, raw)
        return json.loads(raw)["data"]

    def wait_records(self, query, predicate):
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            found = [row for row in self.admin_calls(query) if predicate(row)]
            if found:
                return found
            time.sleep(0.1)
        self.fail("no matching call record: %r" % self.admin_calls(query))

    def test_durable_records_reconcile_unknown_results(self):
        self.start()
        session = self.open_session()
        self.assertEqual(self.call(session, "echo", {"text": ARGUMENT_SECRET})[0], 200)
        # The intent exists while a call is still running, already marked unknown.
        worker = threading.Thread(target=lambda: self.call(session, "slow", {}, request_id="slow"))
        worker.start()
        self.assertTrue(self.state["slow_started"].wait(5))
        running = self.wait_records("?caller=analyst&unknown=true", lambda r: r["tool"] == "slow")[0]
        self.assertEqual((running["state"], running["result_unknown"], running["dispatches"]), ("intent", True, 1))
        self.state["release"].set()
        worker.join(8)
        self.assertEqual(self.call(session, "lost", {}, request_id="lost")[2]["error"]["code"], -32004)
        lost = self.wait_records("?caller=analyst&unknown=true", lambda r: r["tool"] == "lost" and r["state"] == "finished")[0]
        self.assertEqual((lost["status"], lost["result_unknown"], lost["dispatches"]), ("result_unknown", True, 1))
        self.assertEqual((lost["service"], lost["cost_state"], lost["cost_micros"]), ("crm", "unknown", None))
        self.assertIsNone(lost["team"])
        done = self.wait_records("?caller=analyst", lambda r: r["tool"] == "echo" and r["state"] == "finished")[0]
        self.assertEqual((done["status"], done["result_unknown"]), ("ok", False))
        finished_slow = self.wait_records("?caller=analyst", lambda r: r["tool"] == "slow" and r["state"] == "finished")[0]
        self.assertEqual((finished_slow["status"], finished_slow["result_unknown"]), ("ok", False))
        self.assertNotIn("lost", [r["tool"] for r in self.admin_calls("?caller=other")])
        rows = json.dumps(self.admin_calls())
        for secret in (ARGUMENT_SECRET, RESULT_SECRET, ANALYST, UPSTREAM_TOKEN):
            self.assertNotIn(secret, rows)
        status, _, _ = self.admin("GET", "/admin/v1/business-mcp/calls?limit=0", key=VIEWER)
        self.assertEqual(status, 400)
        self.assertEqual(self.admin("GET", "/admin/v1/business-mcp/calls", key=ANALYST)[0], 401)
        # Priced tools record their explicit cost state; unpriced ones stay unknown.
        db = Path(self.temp.name) / ("usage-%d.sqlite" % self.port)
        conn = sqlite3.connect(str(db))
        try:
            columns = [row[1] for row in conn.execute("PRAGMA table_info(business_mcp_calls)")]
            self.assertNotIn("arguments", columns)
            self.assertNotIn("result", columns)
            self.assertNotIn("CHECK", conn.execute("SELECT sql FROM sqlite_master WHERE name='business_mcp_calls'").fetchone()[0].upper())
        finally:
            conn.close()

    def test_a_failed_intent_write_rejects_the_call_before_the_upstream_sees_it(self):
        self.start()
        session = self.open_session()
        self.assertEqual(self.call(session, "echo", {"text": "warm"})[0], 200)
        before = self.call_count("echo")
        db = Path(self.temp.name) / ("usage-%d.sqlite" % self.port)
        lock = sqlite3.connect(str(db), timeout=1, isolation_level=None)
        try:
            # A write lock keeps reads working but makes the intent insert fail.
            lock.execute("BEGIN IMMEDIATE")
            status, _, body = self.call(session, "echo", {"text": "blocked"}, request_id=2)
            self.assertEqual((status, body["error"]["code"]), (200, -32003))
            self.assertEqual(body["error"]["data"], {"resultUnknown": False})
            self.assertEqual(self.call_count("echo"), before)
            record = self.wait_audit(tool="echo", status="record_unavailable")
            self.assertEqual(record["dispatches"], 0)
        finally:
            lock.execute("ROLLBACK")
            lock.close()
        self.assertEqual(self.call(session, "echo", {"text": "again"}, request_id=3)[0], 200)

    def test_without_a_usage_store_calls_run_with_logs_and_metrics_only(self):
        self.start(identity=False)
        session = self.open_session()
        self.assertEqual(self.call(session, "echo", {"text": "x"})[0], 200)
        self.wait_audit(tool="echo", status="ok")
        status, _, _ = self.admin("GET", "/admin/v1/business-mcp/calls", key=VIEWER)
        self.assertIn(status, (401, 404))

    # -- result redaction ---------------------------------------------------------------------

    def test_results_are_rebuilt_without_annotations_or_meta(self):
        self.start()
        session = self.open_session()
        status, _, body = self.call(session, "annotated", {})
        self.assertEqual(status, 200, body)
        result = body["result"]
        self.assertEqual(result, {"content": [{"type": "text", "text": "visible"}], "structuredContent": {"k": "v"}})
        self.assertNotIn("annotations", json.dumps(result))
        self.assertNotIn("_meta", json.dumps(result))

    def test_credential_echoes_are_withheld_and_logged_without_the_value(self):
        self.start()
        session = self.open_session()
        status, _, body = self.call(session, "leaky", {})
        self.assertEqual(status, 200)
        self.assertEqual(body["result"]["isError"], True)
        self.assertNotIn(UPSTREAM_TOKEN, json.dumps(body))
        self.wait_audit(tool="leaky", status="result_redacted")
        events = [r for r in self.log_records() if r.get("event") == "business_mcp_redaction"]
        self.assertEqual(len(events), 1)
        log = self.logs[self.port]
        log.flush()
        log.seek(0)
        self.assertNotIn(UPSTREAM_TOKEN, log.read())

    # -- official SDK -----------------------------------------------------------------------

    def test_official_mcp_sdk_client(self):
        try:
            import asyncio
            import httpx
            from mcp import ClientSession
            from mcp.client.streamable_http import streamable_http_client
        except ImportError:
            self.skipTest("install the MCP Python SDK to exercise its client")
        self.start()

        async def run():
            async with httpx.AsyncClient(headers={"Authorization": "Bearer " + ANALYST}, trust_env=False) as client:
                url = "http://127.0.0.1:%d/mcp" % self.port
                async with streamable_http_client(url, http_client=client) as (read, write, _):
                    async with ClientSession(read, write) as session:
                        await session.initialize()
                        tools = await session.list_tools()
                        names = {tool.name for tool in tools.tools}
                        self.assertEqual(names, ANALYST_VISIBLE)
                        result = await session.call_tool("echo", {"text": "sdk"})
                        self.assertFalse(result.isError)
                        self.assertEqual(result.structuredContent, {"echo": "sdk"})
                        failed = await session.call_tool("fail", {})
                        self.assertTrue(failed.isError)
                        with self.assertRaises(Exception):
                            await session.call_tool("echo", {"text": 5})
        asyncio.run(run())


class BusinessMCPShared(dist.LocalRedis, Fixture, unittest.TestCase):
    """Two gateway nodes share caller admission through Redis."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.start_redis()
        self.start_mock()

    def test_caller_concurrency_is_shared_between_nodes(self):
        extra = '[traffic.callers.analyst]\nmax_concurrent = 1\n'
        ports = [self.start_gateway(extra=extra, distributed="bmcp-shared", identity=False, redis_port=self.redis_port)
                 for _ in range(2)]
        self.port = ports[0]
        first = self.open_session(port=ports[0])
        second = self.open_session(port=ports[1])
        worker = threading.Thread(target=lambda: self.call(first, "slow", {}, request_id="a", port=ports[0]))
        worker.start()
        self.assertTrue(self.state["slow_started"].wait(5))
        status, _, body = self.call(second, "echo", {"text": "x"}, port=ports[1])
        self.assertEqual(status, 429, body)
        self.assertEqual(body["error"]["data"]["code"], "local_concurrency_limit")
        # Sessions are node-local: node B cannot use node A's session id.
        self.assertEqual(self.rpc("ping", session=first, port=ports[1])[0], 404)
        self.state["release"].set()
        worker.join(8)
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            if self.call(second, "echo", {"text": "ok"}, request_id=2, port=ports[1])[0] == 200:
                return
            time.sleep(0.1)
        self.fail("the shared slot was not released")

    def test_redis_outage_fails_admission_closed(self):
        port = self.start_gateway(distributed="bmcp-down", identity=False, redis_port=self.redis_port)
        self.port = port
        session = self.open_session()
        self.assertEqual(self.call(session, "echo", {"text": "up"}, request_id=1)[0], 200)
        self.stop_redis()
        status, _, body = self.call(session, "echo", {"text": "down"}, request_id=2)
        self.assertEqual((status, body["error"]["code"]), (503, -32003))
        self.assertEqual(self.call_count("echo"), 1)
        self.wait_audit(tool="echo", status="admission_unavailable")

    def test_requests_per_minute_is_shared_between_nodes(self):
        extra = '[traffic.callers.analyst]\nrequests_per_minute = 2\n'
        ports = [self.start_gateway(extra=extra, distributed="bmcp-rate", identity=False, redis_port=self.redis_port)
                 for _ in range(2)]
        self.port = ports[0]
        sessions = [self.open_session(port=port) for port in ports]
        self.assertEqual(self.call(sessions[0], "echo", {"text": "1"}, request_id=1, port=ports[0])[0], 200)
        self.assertEqual(self.call(sessions[1], "echo", {"text": "2"}, request_id=1, port=ports[1])[0], 200)
        status, _, body = self.call(sessions[0], "echo", {"text": "3"}, request_id=2, port=ports[0])
        self.assertEqual((status, body["error"]["data"]["code"]), (429, "local_rate_limit"))
        status, _, body = self.call(sessions[1], "echo", {"text": "4"}, request_id=2, port=ports[1])
        self.assertEqual((status, body["error"]["data"]["code"]), (429, "local_rate_limit"))
        self.assertEqual(self.call_count("echo"), 2)


if __name__ == "__main__":
    unittest.main()
