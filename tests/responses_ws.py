"""Local Responses WebSocket acceptance with a combined mock WS/HTTP provider."""
import asyncio
import json
import os
import signal
import shutil
import sqlite3
from pathlib import Path
import subprocess
import tempfile
import unittest
import uuid
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import websockets
from websockets.exceptions import ConnectionClosed, InvalidStatus
from gateway_e2e import BINARY, ROOT, free_port
from distributed_traffic import LocalRedis

CALLER = "responses-ws-private-caller"
OTHER = "responses-ws-private-other"
ACCOUNT = "responses-ws-private-account"


class ResponsesWS(LocalRedis, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        scoped_pg_dsn = None
        if self._testMethodName.startswith("test_event_mode_redis_steer_pg_"):
            dsn = os.environ.get("TEST_PG_DSN")
            psql = shutil.which("psql")
            if not dsn or not psql:
                self.skipTest("TEST_PG_DSN and psql are required")
            parsed = urlsplit(dsn)
            params = parse_qsl(parsed.query, keep_blank_values=True)
            if parsed.scheme not in ("postgres", "postgresql") or parsed.hostname not in ("127.0.0.1", "localhost", "::1") or any(k in ("options", "host", "hostaddr", "service") for k, _ in params):
                self.skipTest("TEST_PG_DSN must be a loopback PostgreSQL URL without search_path overrides")
            schema = "sluice_test_" + uuid.uuid4().hex
            result = subprocess.run([psql, dsn, "-X", "-v", "ON_ERROR_STOP=1", "-c", f'CREATE SCHEMA "{schema}"'], capture_output=True, timeout=10)
            self.assertEqual(result.returncode, 0, "could not create isolated schema")
            params = [(k, v) for k, v in params if k != "sslmode"]
            params.extend([("sslmode", "disable"), ("options", "-csearch_path=" + schema)])
            scoped_pg_dsn = urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urlencode(params), parsed.fragment))
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        if self._testMethodName.startswith(("test_event_mode_redis_", "test_native_usage_redis_")):
            self.start_redis()
        self.handshakes = []
        self.traceparents = []
        self.tracestates = []
        self.frames = []
        self.http_calls = []
        self.accepted = asyncio.Queue()
        self.received = asyncio.Queue()
        self.disconnected = asyncio.Queue()
        self.sequence = 0
        self.token_usage = None
        self.bad_terminal = False
        self.wrong_lane = False
        self.unsolicited = False
        self.held_lane = None
        self.release_held = asyncio.Event()
        self.ws_server = await websockets.serve(self.provider, "127.0.0.1", 0, compression=None)
        self.ws_port = self.ws_server.sockets[0].getsockname()[1]
        self.proxy = await asyncio.start_server(self.route, "127.0.0.1", 0)
        self.addAsyncCleanup(self.stop_upstream)
        upstream = self.proxy.sockets[0].getsockname()[1]
        self.port = free_port()
        path = Path(self.temp.name) / "config.toml"
        path.write_text(f'''listen = "127.0.0.1:{self.port}"
[response_store]
path = {json.dumps(str(Path(self.temp.name) / "responses.sqlite"))}
[models]
voice = [{{ upstream = "provider", model = "responses-real" }}]
hidden = [{{ upstream = "provider", model = "responses-real" }}]
[upstreams.provider]
base_url = "http://127.0.0.1:{upstream}/v1"
[upstreams.provider.accounts]
a = "RESPONSES_WS_ACCOUNT"
[upstreams.provider.models.responses-real]
protocols = ["responses_websocket", "responses"]
inputs = ["text"]
tools = true
streaming = true
[callers.a]
key_env = "RESPONSES_WS_CALLER"
models = ["voice"]
[callers.b]
key_env = "RESPONSES_WS_OTHER"
models = ["hidden"]
[traffic.models.voice]
max_concurrent = 1
''')
        if self._testMethodName.startswith("test_event_mode_"):
            contents = path.read_text().replace('[traffic.models.voice]', '[traffic]\nwebsocket_events = true\n[traffic.models.voice]\nrequests_per_minute = 2')
            if self._testMethodName == "test_event_mode_out_of_order_lanes" or self._testMethodName.startswith(("test_event_mode_steer_two_", "test_event_mode_redis_steer_")):
                contents = contents.replace("requests_per_minute = 2\nmax_concurrent = 1", "requests_per_minute = 4\nmax_concurrent = 2")
            if self._testMethodName.startswith("test_event_mode_steer_capacity_"):
                contents = contents.replace("requests_per_minute = 2\nmax_concurrent = 1", "requests_per_minute = 100\nmax_concurrent = 40")
            if self._testMethodName.startswith("test_event_mode_usage_"):
                contents = contents.replace("requests_per_minute = 2", "requests_per_minute = 100", 1)
            if self._testMethodName == "test_event_mode_redis_revoke_during_pending_admission":
                contents = contents.replace("requests_per_minute = 2\n", "")
            path.write_text(contents)
        if self._testMethodName == "test_event_mode_ip_limit":
            with path.open("a") as config:
                config.write('\n[traffic.ip]\nrequests_per_minute = 1\n')
        if self._testMethodName.startswith("test_request_policy_"):
            with path.open("a") as config:
                config.write('''
[request_policy.voice]
protocols = ["responses_websocket"]
blocked_literals = ["blocked-ws-example"]
redacted_literals = ["secret-ws-example"]
''')
        if self._testMethodName == "test_event_mode_tokens_settle":
            self.token_usage = {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}
            with path.open("a") as config:
                config.write('\n[[traffic.rules]]\nid = "event-tokens"\ntokens = { input_per_minute = 5, reserve_input = 4, reserve_output = 1 }\n')
        if self._testMethodName == "test_event_mode_redis_steer_malformed_failed_retains_tokens":
            with path.open("a") as config:
                config.write('\n[[traffic.rules]]\nid = "event-tokens"\ntokens = { input_per_minute = 9, reserve_input = 4, reserve_output = 1 }\n')
        if self._testMethodName.startswith("test_event_mode_usage_"):
            with path.open("a") as config:
                config.write('\n[[traffic.rules]]\nid = "responses-usage-test"\ntokens = { input_per_minute = 7, reserve_input = 4, reserve_output = 1 }\n')
                config.write('\n[usage]\npath = ' + json.dumps(str(Path(self.temp.name) / "usage.sqlite")) + '\n[usage.pricing]\ncurrency = "USD"\n[usage.pricing.sales.voice]\nversion = "sale-1"\ntiers = [{ min_input_tokens = 0, input_micros_per_million = 1, output_micros_per_million = 1 }]\n[usage.budget.callers.a]\ndaily_limit_micros = 5\nreservation_micros = 5\n')
        if self._testMethodName.startswith("test_native_usage_"):
            with path.open("a") as config:
                config.write('\n[[traffic.rules]]\nid = "responses-usage-test"\ntokens = { input_per_minute = 7, reserve_input = 4, reserve_output = 1 }\n')
                config.write('\n[usage]\npath = ' + json.dumps(str(Path(self.temp.name) / "usage.sqlite")) + '\n[usage.pricing]\ncurrency = "USD"\n[usage.pricing.sales.voice]\nversion = "sale-1"\ntiers = [{ min_input_tokens = 0, input_micros_per_million = 1, output_micros_per_million = 1 }]\n')
        if self._testMethodName.startswith(("test_event_mode_redis_", "test_native_usage_redis_")):
            with path.open("a") as config:
                config.write('\n[distributed_traffic]\nurl_env = "TEST_WS_REDIS"\nnamespace = "ws-events"\n')
        if scoped_pg_dsn:
            contents = path.read_text().replace('[response_store]\npath = ' + json.dumps(str(Path(self.temp.name) / "responses.sqlite")), '[response_store]\nshared_postgres = true', 1)
            path.write_text(contents + '\n[usage]\nbackend = "postgres"\npostgres_url_env = "TEST_PG_DSN"\n')
        if hasattr(self, "telemetry_config"):
            with path.open("a") as config:
                config.write(self.telemetry_config)
        self.log = open(Path(self.temp.name) / "gateway.log", "w+")
        self.addCleanup(self.log.close)
        env = dict(os.environ, SLUICE_CONFIG=str(path), RESPONSES_WS_ACCOUNT=ACCOUNT,
                   RESPONSES_WS_CALLER=CALLER, RESPONSES_WS_OTHER=OTHER)
        if self._testMethodName.startswith(("test_event_mode_redis_", "test_native_usage_redis_")):
            env["TEST_WS_REDIS"] = f"redis://127.0.0.1:{self.redis_port}/0"
        if scoped_pg_dsn:
            env["TEST_PG_DSN"] = scoped_pg_dsn
        self.gateway_env = env
        self.gateway_config = path
        self.proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=self.log, stderr=self.log)
        self.addCleanup(self.stop_process)
        async def wait_ready():
            while True:
                if self.proc.poll() is not None:
                    self.log.flush()
                    self.log.seek(0)
                    self.fail("gateway exited: " + self.log.read())
                try:
                    reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
                    writer.write(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    await writer.drain()
                    raw = await reader.read()
                    writer.close()
                    await writer.wait_closed()
                    if b" 200 " in raw.split(b"\r\n", 1)[0]:
                        return
                except OSError:
                    pass
                await asyncio.sleep(0.05)
        await asyncio.wait_for(wait_ready(), 10)

    async def stop_upstream(self):
        self.proxy.close()
        await self.proxy.wait_closed()
        self.ws_server.close()
        await self.ws_server.wait_closed()

    def stop_process(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=3)

    async def route(self, reader, writer):
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            lines = head.decode("latin1").split("\r\n")
            method, path, _ = lines[0].split(" ", 2)
            headers = dict(line.split(": ", 1) for line in lines[1:] if ": " in line)
            normalized = {k.lower(): v for k, v in headers.items()}
            if normalized.get("upgrade", "").lower() == "websocket":
                remote_reader, remote_writer = await asyncio.open_connection("127.0.0.1", self.ws_port)
                remote_writer.write(head)
                await remote_writer.drain()
                async def pump(source, target):
                    try:
                        while data := await source.read(65536):
                            target.write(data)
                            await target.drain()
                    except (ConnectionError, OSError):
                        pass
                    finally:
                        target.close()
                await asyncio.gather(pump(reader, remote_writer), pump(remote_reader, writer))
            else:
                body = await reader.readexactly(int(normalized.get("content-length", "0")))
                value = json.loads(body) if body else None
                self.http_calls.append((method, path, normalized.get("authorization"), value))
                self.sequence += 1
                result = {"id": "provider_http_" + str(self.sequence), "object": "response", "model": "responses-real",
                          "created_at": 1, "status": "completed", "output": []}
                if method in ("GET", "DELETE"):
                    result["id"] = path.rsplit("/", 1)[-1]
                if method == "DELETE":
                    result = {"id": result["id"], "object": "response.deleted", "deleted": True}
                payload = json.dumps(result).encode()
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: " + str(len(payload)).encode() + b"\r\n\r\n" + payload)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError, OSError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except (ConnectionError, OSError):
                pass

    async def provider(self, ws):
        self.traceparents.append(ws.request.headers.get("traceparent"))
        self.tracestates.append(ws.request.headers.get("tracestate"))
        self.handshakes.append((ws.request.path, ws.request.headers.get("Authorization")))
        await self.accepted.put(True)
        try:
            async for raw in ws:
                frame = json.loads(raw)
                self.frames.append(frame)
                await self.received.put(frame)
                if frame["type"] == "response.steer":
                    continue
                self.sequence += 1
                upstream_id = "provider_ws_" + str(self.sequence)
                lane = frame.get("stream_id")
                item_id = "fc_" + str(self.sequence)
                response = {"id": upstream_id, "object": "response", "created_at": 1, "status": "in_progress",
                            "model": "responses-real", "output": [{"id": item_id, "type": "function_call", "call_id": "call_" + str(self.sequence)}]}
                events = [
                    {"type": "response.created", "response": response},
                    {"type": "response.function_call_arguments.delta", "item_id": item_id, "output_index": 0, "delta": "{}"},
                    {"type": "response.completed", "response": {**response, "status": "completed"}},
                ]
                if self.token_usage is not None:
                    events[-1]["response"]["usage"] = self.token_usage
                if self.bad_terminal:
                    events[-1]["response"]["id"] = "unknown-response"
                for event in events:
                    if lane is not None:
                        event["stream_id"] = lane
                if self.wrong_lane:
                    events[-1]["stream_id"] = "wrong-lane"
                if lane == self.held_lane:
                    await ws.send(json.dumps(events[0]))
                    async def finish_held(remaining):
                        await self.release_held.wait()
                        try:
                            for event in remaining:
                                await ws.send(json.dumps(event))
                        except ConnectionClosed:
                            pass
                    asyncio.create_task(finish_held(events[1:]))
                else:
                    for event in events:
                        await ws.send(json.dumps(event))
                    if self.unsolicited:
                        extra = {"type": "response.created", "stream_id": lane,
                                 "response": {**response, "id": "unsolicited", "previous_response_id": upstream_id}}
                        await ws.send(json.dumps(extra))
        except ConnectionClosed:
            pass
        finally:
            await self.disconnected.put(True)

    async def connect(self, key=CALLER):
        return await websockets.connect(f"ws://127.0.0.1:{self.port}/v1/responses",
                                        additional_headers={"Authorization": "Bearer " + key}, proxy=None,
                                        open_timeout=5, close_timeout=2)

    @staticmethod
    def frame(lane="main", **extra):
        return {"type": "response.create", "model": "voice", "input": "hello", "store": False, "stream_id": lane, **extra}

    async def result(self, ws):
        events = [json.loads(await asyncio.wait_for(ws.recv(), 4)) for _ in range(3)]
        self.assertEqual([e["type"] for e in events], ["response.created", "response.function_call_arguments.delta", "response.completed"])
        self.assertEqual(events[1]["delta"], "{}")
        first, last = events[0]["response"], events[-1]["response"]
        self.assertEqual(first["id"], last["id"])
        self.assertTrue(first["id"].startswith("resp_sluice_"), first["id"])
        self.assertEqual(last["status"], "completed")
        self.assertEqual(last["model"], "voice")
        self.assertNotIn("provider_ws_", json.dumps(events))
        return first["id"], events

    async def reject_frame(self, frame, key=CALLER):
        before = (len(self.handshakes), len(self.frames))
        ws = await self.connect(key)
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(frame))
        try:
            await asyncio.wait_for(ws.recv(), 4)
        except ConnectionClosed:
            pass
        self.assertEqual((len(self.handshakes), len(self.frames)), before)
        await ws.close()

    async def test_event_mode_each_response_consumes_rate(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        for lane in ("a", "b"):
            await ws.send(json.dumps(self.frame(lane)))
            await self.result(ws)
        before = len(self.frames)
        await ws.send(json.dumps(self.frame("c")))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "error")
        self.assertEqual(len(self.frames), before)

    async def test_event_mode_ip_limit(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        await self.result(ws)
        before = len(self.frames)
        await ws.send(json.dumps(self.frame("b")))
        error = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual(error["error"]["scope"], "ip")
        self.assertEqual(len(self.frames), before)

    async def test_event_mode_concurrency_rejection_preserves_active_lane(self):
        self.held_lane = "a"
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        before = len(self.frames)
        await ws.send(json.dumps(self.frame("b")))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "error")
        self.assertEqual(len(self.frames), before)
        self.release_held.set()
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.function_call_arguments.delta")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.completed")
        await ws.send(json.dumps(self.frame("b")))
        await self.result(ws)

    async def test_event_mode_tokens_settle(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        for lane in ("a", "b"):
            await ws.send(json.dumps(self.frame(lane)))
            await self.result(ws)
        self.assertEqual(len(self.frames), 2)

    async def test_event_mode_unknown_terminal_closes_and_releases(self):
        self.bad_terminal = True
        ws = await self.connect()
        await ws.send(json.dumps(self.frame("a")))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.function_call_arguments.delta")
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        await ws.close()
        self.bad_terminal = False
        replacement = await self.connect()
        self.addAsyncCleanup(replacement.close)
        await replacement.send(json.dumps(self.frame("b")))
        await self.result(replacement)

    async def test_event_mode_unsolicited_response_never_persists(self):
        self.unsolicited = True
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        frame = self.frame("a")
        frame["store"] = True
        await ws.send(json.dumps(frame))
        await self.result(ws)
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        with sqlite3.connect(Path(self.temp.name) / "responses.sqlite") as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM responses").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM responses WHERE upstream_id = ?", ("unsolicited",)).fetchone()[0], 0)

    async def test_event_mode_conflicting_terminal_lane_closes(self):
        self.wrong_lane = True
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.function_call_arguments.delta")
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)

    async def test_event_mode_out_of_order_lanes(self):
        self.held_lane = "a"
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        await ws.send(json.dumps(self.frame("b")))
        await self.result(ws)
        await ws.send(json.dumps(self.frame("c")))
        await self.result(ws)
        self.release_held.set()
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.function_call_arguments.delta")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.completed")

    async def test_event_mode_redis_unavailable_blocks_event(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        await self.result(ws)
        self.stop_redis()
        before = len(self.frames)
        await ws.send(json.dumps(self.frame("b")))
        error = json.loads(await asyncio.wait_for(ws.recv(), 8))
        self.assertEqual(error["status"], 503)
        self.assertEqual(error["error"]["type"], "server_error")
        self.assertEqual(error["error"]["code"], "distributed_traffic_unavailable")
        self.assertEqual(len(self.frames), before)

    async def test_event_mode_redis_revoke_during_pending_admission(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        await self.result(ws)

        reader, writer = await asyncio.open_connection("127.0.0.1", self.redis_port)
        writer.write(b"*4\r\n$6\r\nCLIENT\r\n$5\r\nPAUSE\r\n$4\r\n5000\r\n$5\r\nWRITE\r\n")
        await writer.drain()
        self.assertEqual(await reader.readline(), b"+OK\r\n")
        writer.close()
        await writer.wait_closed()
        admission_deadline = asyncio.get_running_loop().time() + 1.5
        before = len(self.frames)
        await ws.send(json.dumps(self.frame("b")))

        log_path = Path(self.temp.name) / "gateway.log"
        async def wait_log(event, count):
            while log_path.read_text().count(event) < count:
                await asyncio.sleep(0.01)
        await asyncio.wait_for(wait_log("websocket_event_admission_started", 2),
                               admission_deadline - asyncio.get_running_loop().time())
        original = self.gateway_config.read_text()
        source = original.replace('models = ["voice"]', 'models = ["hidden"]', 1)
        self.gateway_config.write_text(source)
        os.kill(self.proc.pid, signal.SIGHUP)

        async def wait_models(expected, excluded):
            while True:
                reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
                request = ("GET /v1/models HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer "
                           + CALLER + "\r\nConnection: close\r\n\r\n")
                writer.write(request.encode())
                await writer.drain()
                result = await reader.read()
                writer.close()
                await writer.wait_closed()
                if expected in result and excluded not in result:
                    return
                await asyncio.sleep(0.01)
        await asyncio.wait_for(wait_models(b'"hidden"', b'"voice"'),
                               admission_deadline - asyncio.get_running_loop().time())
        async def unpause_redis():
            reader, writer = await asyncio.open_connection("127.0.0.1", self.redis_port)
            try:
                writer.write(b"*2\r\n$6\r\nCLIENT\r\n$7\r\nUNPAUSE\r\n")
                await writer.drain()
                self.assertEqual(await reader.readline(), b"+OK\r\n")
            finally:
                writer.close()
                await writer.wait_closed()
        await asyncio.wait_for(unpause_redis(), admission_deadline - asyncio.get_running_loop().time())
        await asyncio.wait_for(wait_log('"event":"websocket_event_admitted"', 2), 2)
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 8)
        self.assertEqual(len(self.frames), before)
        self.gateway_config.write_text(original)
        os.kill(self.proc.pid, signal.SIGHUP)
        await asyncio.wait_for(wait_models(b'"voice"', b'"hidden"'), 5)
        replacement = await self.connect()
        self.addAsyncCleanup(replacement.close)
        await replacement.send(json.dumps(self.frame("c")))
        await self.result(replacement)

    async def test_event_mode_redis_two_nodes_share_event_limit(self):
        port = free_port()
        config = Path(self.temp.name) / "node2.toml"
        config.write_text(self.gateway_config.read_text().replace(
            f'listen = "127.0.0.1:{self.port}"', f'listen = "127.0.0.1:{port}"', 1))
        log = open(Path(self.temp.name) / "gateway2.log", "w+")
        self.addCleanup(log.close)
        env = dict(self.gateway_env, SLUICE_CONFIG=str(config))
        node = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=log, stderr=log)
        def stop_node():
            if node.poll() is None:
                node.terminate()
                node.wait(timeout=3)
        self.addCleanup(stop_node)
        async def wait_ready():
            while True:
                if node.poll() is not None:
                    log.flush()
                    log.seek(0)
                    self.fail("second gateway exited: " + log.read())
                try:
                    reader, writer = await asyncio.open_connection("127.0.0.1", port)
                    writer.write(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    await writer.drain()
                    reply = await reader.read()
                    writer.close()
                    await writer.wait_closed()
                    if b" 200 " in reply.split(b"\r\n", 1)[0]:
                        return
                except OSError:
                    pass
                await asyncio.sleep(0.05)
        await asyncio.wait_for(wait_ready(), 10)
        self.held_lane = "a"
        first = await self.connect()
        self.addAsyncCleanup(first.close)
        await first.send(json.dumps(self.frame("a")))
        self.assertEqual(json.loads(await asyncio.wait_for(first.recv(), 3))["type"], "response.created")
        second = await websockets.connect(f"ws://127.0.0.1:{port}/v1/responses",
            additional_headers={"Authorization": "Bearer " + CALLER}, proxy=None)
        self.addAsyncCleanup(second.close)
        await second.send(json.dumps(self.frame("b")))
        error = json.loads(await asyncio.wait_for(second.recv(), 3))
        self.assertEqual(error["error"]["scope"], "model")
        self.assertEqual(error["error"]["kind"], "concurrency")
        self.assertEqual(len(self.frames), 1)
        self.release_held.set()

    async def test_event_mode_redis_concurrency_released_on_terminal(self):
        self.held_lane = "a"
        first = await self.connect()
        self.addAsyncCleanup(first.close)
        await first.send(json.dumps(self.frame("a")))
        self.assertEqual(json.loads(await asyncio.wait_for(first.recv(), 3))["type"], "response.created")
        second = await self.connect()
        self.addAsyncCleanup(second.close)
        await second.send(json.dumps(self.frame("b")))
        self.assertEqual(json.loads(await asyncio.wait_for(second.recv(), 3))["type"], "error")
        self.assertEqual(len(self.frames), 1)
        self.release_held.set()
        for _ in range(2):
            await asyncio.wait_for(first.recv(), 3)
        # Redis release is asynchronous; retry on fresh connections until observed.
        async def retry():
            while True:
                ws = await self.connect()
                await ws.send(json.dumps(self.frame("b")))
                value = json.loads(await asyncio.wait_for(ws.recv(), 3))
                if value["type"] == "response.created":
                    await ws.close()
                    return
                await ws.close()
                await asyncio.sleep(0.05)
        await asyncio.wait_for(retry(), 3)

    async def test_event_mode_steer_is_not_forwarded(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        response_id, _ = await self.result(ws)
        before = len(self.frames)
        await ws.send(json.dumps({"type": "response.steer", "previous_response_id": response_id, "input": "next"}))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        self.assertEqual(len(self.frames), before)

    async def test_traceparent_propagates_to_upstream(self):
        trace_id = "12345678901234567890123456789012"
        ws = await websockets.connect(f"ws://127.0.0.1:{self.port}/v1/responses",
            additional_headers={"Authorization": "Bearer " + CALLER,
                "traceparent": f"00-{trace_id}-1234567890123456-01"}, proxy=None)
        self.addAsyncCleanup(ws.close)
        self.assertEqual(ws.response.headers.get("x-trace-id"), trace_id)
        await ws.send(json.dumps(self.frame()))
        await self.result(ws)
        self.assertRegex(self.traceparents[-1], rf"^00-{trace_id}-[0-9a-f]{{16}}-01$")

    async def test_request_policy_first_frame_blocks_before_upstream_handshake(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame(input=[{"type": "input_text", "text": "blocked-ws-example"}])))
        event = json.loads(await asyncio.wait_for(ws.recv(), 4))
        self.assertEqual((event["type"], event["status"], event["error"]["code"]),
                         ("error", 403, "request_policy_blocked"))
        self.assertNotIn("blocked-ws-example", json.dumps(event))
        self.assertEqual(self.handshakes, [])
        self.assertEqual(self.frames, [])

    async def test_request_policy_masks_each_create_and_blocks_subsequent_frame(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame(input="first secret-ws-example",
                                            instructions="use secret-ws-example")))
        await self.result(ws)
        first = await asyncio.wait_for(self.received.get(), 3)
        self.assertEqual(first["input"], "first [REDACTED]")
        self.assertEqual(first["instructions"], "use [REDACTED]")
        await ws.send(json.dumps(self.frame("next", input=[{"role": "user", "content": [
            {"type": "input_text", "text": "again secret-ws-example"}]}])))
        await self.result(ws)
        second = await asyncio.wait_for(self.received.get(), 3)
        self.assertEqual(second["input"][0]["content"][0]["text"], "again [REDACTED]")
        before = len(self.frames)
        await ws.send(json.dumps(self.frame("blocked", input=[{"type": "input_text", "text": "blocked-ws-example"}])))
        event = json.loads(await asyncio.wait_for(ws.recv(), 4))
        self.assertEqual((event["type"], event["status"], event["error"]["code"]),
                         ("error", 403, "request_policy_blocked"))
        self.assertNotIn("blocked-ws-example", json.dumps(event))
        self.assertEqual(len(self.frames), before)
        self.log.flush()
        self.log.seek(0)
        log = self.log.read()
        self.assertNotIn("secret-ws-example", log)
        self.assertNotIn("blocked-ws-example", log)

    async def test_request_policy_masks_and_blocks_steer(self):
        self.held_lane = "held"
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        self.addCleanup(self.release_held.set)
        await ws.send(json.dumps(self.frame("held")))
        created = json.loads(await asyncio.wait_for(ws.recv(), 4))
        self.assertEqual(created["type"], "response.created")
        public_id = created["response"]["id"]
        await asyncio.wait_for(self.received.get(), 3)
        steer = {"type": "response.steer", "stream_id": "held",
                 "previous_response_id": public_id, "input": "secret-ws-example"}
        await ws.send(json.dumps(steer))
        forwarded = await asyncio.wait_for(self.received.get(), 3)
        self.assertEqual(forwarded["input"], "[REDACTED]")
        before = len(self.frames)
        steer["input"] = "blocked-ws-example"
        await ws.send(json.dumps(steer))
        event = json.loads(await asyncio.wait_for(ws.recv(), 4))
        self.assertEqual((event["type"], event["status"], event["error"]["code"]),
                         ("error", 403, "request_policy_blocked"))
        self.assertNotIn("blocked-ws-example", json.dumps(event))
        self.assertEqual(len(self.frames), before)

    async def test_first_frame_validation_auth_and_resource_reference_no_upstream(self):
        with self.assertRaises(InvalidStatus) as error:
            await self.connect("incorrect")
        self.assertEqual(error.exception.response.status_code, 401)
        for frame in (self.frame(model="hidden"), self.frame(model="missing"),
                      self.frame(input=[{"type": "item_reference", "id": "item_other"}])):
            await self.reject_frame(frame)

    async def test_two_lanes_and_stateless_continuation_mapping_on_same_connection(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("main")))
        main_id, main_events = await self.result(ws)
        await asyncio.wait_for(self.accepted.get(), 3)
        first = await asyncio.wait_for(self.received.get(), 3)
        self.assertEqual(self.handshakes[0], ("/v1/responses", "Bearer " + ACCOUNT))
        self.assertEqual((first["model"], first["stream_id"]), ("responses-real", "main"))
        self.assertEqual([e.get("stream_id") for e in main_events], ["main"] * 3)
        await ws.send(json.dumps(self.frame("aux")))
        aux_id, aux_events = await self.result(ws)
        await asyncio.wait_for(self.received.get(), 3)
        self.assertNotEqual(main_id, aux_id)
        self.assertEqual([e.get("stream_id") for e in aux_events], ["aux"] * 3)
        await ws.send(json.dumps(self.frame("main", previous_response_id=main_id)))
        await self.result(ws)
        continuation = await asyncio.wait_for(self.received.get(), 3)
        self.assertEqual(continuation["previous_response_id"], "provider_ws_1")
        self.assertNotEqual(continuation["previous_response_id"], main_id)
        await ws.close()
        await asyncio.wait_for(self.disconnected.get(), 3)
        await self.reject_frame(self.frame(previous_response_id=main_id))

    async def http_response(self, body):
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        payload = json.dumps(body).encode()
        writer.write(b"POST /v1/responses HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer " + CALLER.encode() +
                     b"\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: " + str(len(payload)).encode() + b"\r\n\r\n" + payload)
        await writer.drain()
        raw = await reader.read()
        writer.close()
        await writer.wait_closed()
        header, body = raw.split(b"\r\n\r\n", 1)
        self.assertIn(b" 200 ", header.split(b"\r\n", 1)[0])
        return json.loads(body)

    async def test_managed_continuation_works_across_ws_and_http(self):
        ws = await self.connect()
        await ws.send(json.dumps(self.frame(store=True)))
        public_id, _ = await self.result(ws)
        first = await asyncio.wait_for(self.received.get(), 3)
        self.assertTrue(first["store"])
        await ws.close()
        await asyncio.wait_for(self.disconnected.get(), 3)
        ws = await self.connect()
        await ws.send(json.dumps(self.frame(store=True, previous_response_id=public_id)))
        second_id, _ = await self.result(ws)
        continuation = await asyncio.wait_for(self.received.get(), 3)
        self.assertEqual(continuation["previous_response_id"], "provider_ws_1")
        await ws.close()
        await asyncio.wait_for(self.disconnected.get(), 3)
        result = await self.http_response({"model": "voice", "input": "hello", "store": True, "previous_response_id": second_id})
        self.assertNotIn("provider_http_", result["id"])
        self.assertEqual(self.http_calls[-1][1:3], ("/v1/responses", "Bearer " + ACCOUNT))
        self.assertEqual(self.http_calls[-1][3]["previous_response_id"], "provider_ws_2")

    async def test_connection_limit_released_after_close(self):
        ws = await self.connect()
        await ws.send(json.dumps(self.frame()))
        await self.result(ws)
        await asyncio.wait_for(self.accepted.get(), 3)
        before = len(self.handshakes)
        second = await self.connect()
        await second.send(json.dumps(self.frame()))
        try:
            await asyncio.wait_for(second.recv(), 3)
        except ConnectionClosed:
            pass
        self.assertEqual(len(self.handshakes), before)
        await second.close()
        await ws.close()
        await asyncio.wait_for(self.disconnected.get(), 3)
        replacement = await self.connect()
        self.addAsyncCleanup(replacement.close)
        await replacement.send(json.dumps(self.frame()))
        await self.result(replacement)
        self.assertEqual(len(self.handshakes), before + 1)


if __name__ == "__main__":
    unittest.main()
