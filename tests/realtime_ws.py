"""Local Realtime WebSocket acceptance. Requires websockets and optional OpenAI SDK."""
import asyncio
import http.client
import json
import os
import signal
from pathlib import Path
import subprocess
import tempfile
import unittest
from urllib.parse import parse_qs, urlsplit

import websockets
from websockets.exceptions import ConnectionClosed, InvalidStatus
from gateway_e2e import BINARY, ROOT, free_port

CALLER = "realtime-private-caller"
OTHER = "realtime-private-other"
BUDGET = "realtime-private-budget"
ACCOUNT = "realtime-private-account"


class RealtimeWS(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        if self._testMethodName.startswith(("test_event_mode_redis_", "test_native_usage_redis_")):
            self.start_redis()
        self.handshakes = []
        self.traceparents = []
        self.tracestates = []
        self.frames = []
        self.accepted = asyncio.Queue()
        self.received = asyncio.Queue()
        self.disconnected = asyncio.Queue()
        self.abort_on_response = False
        self.hold_response = False
        self.server = await websockets.serve(self.upstream, "127.0.0.1", 0, compression=None)
        self.addAsyncCleanup(self.stop_server)
        upstream = self.server.sockets[0].getsockname()[1]
        self.port = free_port()
        path = Path(self.temp.name) / "config.toml"
        database = json.dumps(str(Path(self.temp.name) / "usage.sqlite"))
        path.write_text(f'''listen = "127.0.0.1:{self.port}"
[models]
voice = [{{ upstream = "provider", model = "voice-real" }}]
grok = [{{ upstream = "provider", model = "grok-voice-latest" }}]
text-only = [{{ upstream = "provider", model = "text-real" }}]
no-realtime = [{{ upstream = "provider", model = "chat-real" }}]
[upstreams.provider]
base_url = "http://127.0.0.1:{upstream}/v1"
[upstreams.provider.accounts]
a = "REALTIME_ACCOUNT"
[upstreams.provider.models.voice-real]
protocols = ["realtime"]
inputs = ["text", "audio"]
tools = true
streaming = true
[upstreams.provider.models.grok-voice-latest]
protocols = ["realtime"]
inputs = ["text", "audio"]
tools = true
streaming = true
binary_audio = true
[upstreams.provider.models.text-real]
protocols = ["realtime"]
inputs = ["text"]
tools = false
streaming = true
[upstreams.provider.models.chat-real]
protocols = ["chat_completions"]
inputs = ["text"]
tools = false
streaming = false
[callers.team]
key_env = "REALTIME_CALLER"
models = ["voice", "grok", "text-only", "no-realtime"]
[callers.other]
key_env = "REALTIME_OTHER"
models = ["text-only"]
[callers.budget]
key_env = "REALTIME_BUDGET"
models = ["voice"]
[traffic.models.voice]
max_concurrent = 1
[usage]
path = {database}
[usage.pricing]
currency = "USD"
[usage.pricing.sales.voice]
version = "sale-1"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1, output_micros_per_million = 1 }}]
[usage.budget.callers.budget]
daily_limit_micros = 5
reservation_micros = 5
''')
        if self._testMethodName.startswith("test_event_mode_"):
            contents = path.read_text().replace('[traffic.models.voice]', '[traffic]\nwebsocket_events = true\n[traffic.models.voice]\nrequests_per_minute = 2')
            if self._testMethodName.startswith("test_event_mode_usage_"):
                contents = contents.replace("requests_per_minute = 2", "requests_per_minute = 100", 1)
            path.write_text(contents)
        if self._testMethodName.startswith(("test_event_mode_usage_", "test_native_usage_")):
            with path.open("a") as config:
                config.write('\n[[traffic.rules]]\nid = "audio-usage-test"\ntokens = { input_per_minute = 7, reserve_input = 4, reserve_output = 1 }\n')
        if self._testMethodName == "test_event_mode_ip_limit":
            with path.open("a") as config:
                config.write('\n[traffic.ip]\nrequests_per_minute = 1\n')
        if self._testMethodName.startswith(("test_event_mode_redis_", "test_native_usage_redis_")):
            with path.open("a") as config:
                config.write('\n[distributed_traffic]\nurl_env = "TEST_WS_REDIS"\nnamespace = "audio-events"\n')
        if self._testMethodName.startswith("test_request_policy_"):
            with path.open("a") as config:
                config.write('''
[request_policy.voice]
protocols = ["realtime"]
blocked_literals = ["blocked-ws-example"]
redacted_literals = ["secret-ws-example"]
[request_policy.grok]
protocols = ["realtime"]
blocked_literals = ["blocked-ws-example"]
redacted_literals = ["secret-ws-example"]
''')
        if hasattr(self, "telemetry_config"):
            with path.open("a") as config:
                config.write(self.telemetry_config)
        self.log = open(Path(self.temp.name) / "gateway.log", "w+")
        self.addCleanup(self.log.close)
        env = dict(os.environ, SLUICE_CONFIG=str(path), REALTIME_ACCOUNT=ACCOUNT, REALTIME_CALLER=CALLER, REALTIME_OTHER=OTHER, REALTIME_BUDGET=BUDGET)
        if self._testMethodName.startswith(("test_event_mode_redis_", "test_native_usage_redis_")):
            env["TEST_WS_REDIS"] = f"redis://127.0.0.1:{self.redis_port}/0"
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
                    result = await reader.read()
                    writer.close()
                    await writer.wait_closed()
                    if b" 200 " in result.split(b"\r\n", 1)[0]:
                        break
                except OSError:
                    pass
                await asyncio.sleep(0.05)
        await asyncio.wait_for(wait_ready(), 10)

    async def stop_server(self):
        self.server.close()
        await self.server.wait_closed()

    def stop_process(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=3)

    async def upstream(self, ws):
        path = ws.request.path
        auth = ws.request.headers.get("Authorization")
        self.traceparents.append(ws.request.headers.get("traceparent"))
        self.tracestates.append(ws.request.headers.get("tracestate"))
        self.handshakes.append((path, auth))
        await self.accepted.put((path, auth))
        model = parse_qs(urlsplit(path).query).get("model", [""])[0]
        session = {"id": "sess_local", "object": "realtime.session", "model": model,
                   "turn_detection": {"type": "server_vad", "create_response": True, "interrupt_response": True},
                   "input_audio_transcription": None}
        turn = 0
        update_count = 0
        try:
            await ws.send(json.dumps({"type": "session.created", "event_id": "evt_1", "session": session}))
            async for raw in ws:
                if isinstance(raw, bytes):
                    self.frames.append(raw)
                    await self.received.put(raw)
                    await ws.send(raw)
                    continue
                event = json.loads(raw)
                self.frames.append(event)
                await self.received.put(event)
                if event["type"] == "session.update":
                    session.update(event.get("session", {}))
                    update_count += 1
                    await ws.send(json.dumps({"type": "session.updated", "event_id": f"evt_update_{update_count}", "session": session}))
                elif event["type"] == "response.create":
                    if self.abort_on_response:
                        ws.transport.abort()
                        break
                    turn += 1
                    await ws.send(json.dumps({"type": "response.created", "event_id": "evt_3", "response":
                                              {"id": f"resp_local_{turn}", "object": "realtime.response", "status": "in_progress", "model": model, "output": []}}))
                    if self.hold_response:
                        continue
                    if model == "grok-voice-latest":
                        await ws.send(json.dumps({"type": "response.function_call_arguments.done",
                                                  "call_id": "grok-call-local", "name": "lookup", "arguments": "{}"}))
                    await ws.send(json.dumps({"type": "response.done", "event_id": "evt_4", "response":
                                              {"id": f"resp_local_{turn}", "object": "realtime.response", "status": "completed", "model": model, "output": [],
                                               "usage": {"input_tokens": 2, "output_tokens": 3, "total_tokens": 5}}}))
        except ConnectionClosed:
            pass
        finally:
            await self.disconnected.put(True)

    def uri(self, query="model=voice"):
        return f"ws://127.0.0.1:{self.port}/v1/realtime?{query}"

    async def connect(self, query="model=voice", key=CALLER):
        return await websockets.connect(self.uri(query), additional_headers={"Authorization": "Bearer " + key},
                                        proxy=None, open_timeout=5, close_timeout=2)

    async def initial(self, ws, alias="voice"):
        event = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual(event["type"], "session.created")
        self.assertEqual(event["session"]["model"], alias)
        if self._testMethodName.startswith("test_event_mode_") and alias in ("voice", "grok"):
            control = await asyncio.wait_for(self.received.get(), 3)
            self.assertEqual(control["type"], "session.update")
            self.assertIs(control["session"]["turn_detection"]["create_response"], False)
            self.assertIs(control["session"]["turn_detection"]["interrupt_response"], False)
        return event

    async def test_event_mode_each_response_consumes_rate_and_handshake_is_free(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        for _ in range(2):
            await ws.send(json.dumps({"type": "response.create"}))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.done")
        before = len(self.frames)
        await ws.send(json.dumps({"type": "response.create"}))
        rejection = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual(rejection["type"], "error")
        self.assertEqual(rejection["status"], 429)
        self.assertEqual(rejection["error"]["type"], "rate_limit_error")
        self.assertEqual(rejection["error"]["scope"], "model")
        self.assertEqual(rejection["error"]["kind"], "rate")
        self.assertIn("retry_after", rejection["error"])
        self.assertEqual(len(self.frames), before)

    async def test_event_mode_catalog_reload_rechecks_model_permission(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        self.assertIn("voice-real", self.handshakes[0][0])
        path = Path(self.temp.name) / "config.toml"
        source = path.read_text().replace('model = "voice-real" }', 'model = "text-real" }', 1)
        source = source.replace('models = ["voice", "grok", "text-only", "no-realtime"]',
                                'models = ["grok", "text-only", "no-realtime"]')
        path.write_text(source)
        os.kill(self.proc.pid, signal.SIGHUP)

        def model_list():
            conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=2)
            try:
                conn.request("GET", "/v1/models", headers={"Authorization": "Bearer " + CALLER})
                return json.loads(conn.getresponse().read())
            finally:
                conn.close()

        async def revoked():
            while True:
                data = await asyncio.to_thread(model_list)
                if "voice" not in [entry["id"] for entry in data["data"]]:
                    return
                await asyncio.sleep(0.05)
        await asyncio.wait_for(revoked(), 5)
        before = len(self.frames)
        await ws.send(json.dumps({"type": "response.create"}))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        self.assertEqual(len(self.frames), before)

    async def test_event_mode_ip_limit(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "response.create"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.done")
        before = len(self.frames)
        await ws.send(json.dumps({"type": "response.create"}))
        error = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual(error["error"]["scope"], "ip")
        self.assertEqual(len(self.frames), before)

    async def test_event_mode_cancel_keeps_response_permit(self):
        self.hold_response = True
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "response.create"}))
        created = json.loads(await asyncio.wait_for(ws.recv(), 3))
        await ws.send(json.dumps({"type": "response.cancel", "response_id": created["response"]["id"]}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "response.create")
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "response.cancel")
        before = len(self.frames)
        await ws.send(json.dumps({"type": "response.create"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "error")
        self.assertEqual(len(self.frames), before)

    async def test_event_mode_repeated_cancel_does_not_extend_deadline(self):
        self.hold_response = True
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "response.create"}))
        created = json.loads(await asyncio.wait_for(ws.recv(), 3))
        cancel = json.dumps({"type": "response.cancel", "response_id": created["response"]["id"]})
        await ws.send(cancel)
        await asyncio.sleep(2)
        await ws.send(cancel)
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 4)

    async def test_event_mode_old_response_cancel_does_not_start_timeout(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "response.create"}))
        first = json.loads(await asyncio.wait_for(ws.recv(), 3))
        await asyncio.wait_for(ws.recv(), 3)
        self.hold_response = True
        await ws.send(json.dumps({"type": "response.create"}))
        await asyncio.wait_for(ws.recv(), 3)
        await ws.send(json.dumps({"type": "response.cancel", "response_id": first["response"]["id"]}))
        await asyncio.sleep(5.3)
        await ws.send(json.dumps({"type": "response.create"}))
        error = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual(error["error"]["code"], "realtime_response_in_progress")

    async def test_event_mode_rejects_invalid_audio_idle_and_binary(self):
        await self.check_blocked_frame("model=voice", {"type": "input_audio_buffer.append", "audio": "A==="}, "voice")
        await self.check_blocked_frame("model=voice", {"type": "session.update", "session": {"turn_detection": {"type": "server_vad", "idle_timeout_ms": 1000}}}, "voice")
        ws = await self.connect("model=grok")
        await self.initial(ws, "grok")
        before = len(self.frames)
        await ws.send(b"audio")
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        self.assertEqual(len(self.frames), before)
        await ws.close()

    async def test_traceparent_propagates_to_upstream(self):
        trace_id = "12345678901234567890123456789012"
        ws = await websockets.connect(self.uri(), additional_headers={
            "Authorization": "Bearer " + CALLER,
            "traceparent": f"00-{trace_id}-1234567890123456-01"}, proxy=None)
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        self.assertEqual(ws.response.headers.get("x-trace-id"), trace_id)
        self.assertRegex(self.traceparents[-1], rf"^00-{trace_id}-[0-9a-f]{{16}}-01$")

    async def test_request_policy_masks_session_response_and_conversation_text(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        update = {"type": "session.update", "session": {
            "type": "realtime", "instructions": "system secret-ws-example"}}
        await ws.send(json.dumps(update))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "session.updated")
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["session"]["instructions"],
                         "system [REDACTED]")
        create = {"type": "response.create", "response": {
            "instructions": "reply secret-ws-example",
            "input": [{"type": "message", "role": "user", "content": [
                {"type": "input_text", "text": "question secret-ws-example"}]}]}}
        await ws.send(json.dumps(create))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.done")
        forwarded = await asyncio.wait_for(self.received.get(), 3)
        self.assertEqual(forwarded["response"]["instructions"], "reply [REDACTED]")
        self.assertEqual(forwarded["response"]["input"][0]["content"][0]["text"],
                         "question [REDACTED]")
        item = {"type": "conversation.item.create", "item": {
            "type": "message", "role": "user", "content": [
                {"type": "input_text", "text": "message secret-ws-example"}]}}
        await ws.send(json.dumps(item))
        forwarded = await asyncio.wait_for(self.received.get(), 3)
        self.assertEqual(forwarded["item"]["content"][0]["text"], "message [REDACTED]")
        self.log.flush()
        self.log.seek(0)
        self.assertNotIn("secret-ws-example", self.log.read())

    async def test_request_policy_blocks_each_realtime_text_entry_before_forwarding(self):
        events = [
            {"type": "session.update", "session": {"type": "realtime", "instructions": "blocked-ws-example"}},
            {"type": "response.create", "response": {"instructions": "blocked-ws-example"}},
            {"type": "response.create", "response": {"input": [
                {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "blocked-ws-example"}]}]}},
            {"type": "conversation.item.create", "item": {"type": "message", "role": "user",
                "content": [{"type": "input_text", "text": "blocked-ws-example"}]}},
        ]
        for event in events:
            with self.subTest(kind=event["type"]):
                ws = await self.connect()
                try:
                    await self.initial(ws)
                    await asyncio.wait_for(self.accepted.get(), 3)
                    before = len(self.frames)
                    await ws.send(json.dumps(event))
                    error = json.loads(await asyncio.wait_for(ws.recv(), 4))
                    self.assertEqual((error["type"], error["status"], error["error"]["code"]),
                                     ("error", 403, "request_policy_blocked"))
                    self.assertNotIn("blocked-ws-example", json.dumps(error))
                    self.assertEqual(len(self.frames), before)
                finally:
                    await ws.close()
                await asyncio.wait_for(self.disconnected.get(), 3)

    async def test_request_policy_masks_and_blocks_realtime_tool_output(self):
        ws = await self.connect("model=grok")
        self.addAsyncCleanup(ws.close)
        await self.initial(ws, "grok")
        await ws.send(json.dumps({"type": "response.create"}))
        for kind in ("response.created", "response.function_call_arguments.done", "response.done"):
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], kind)
        await asyncio.wait_for(self.received.get(), 3)
        item = {"type": "conversation.item.create", "item": {
            "type": "function_call_output", "call_id": "grok-call-local",
            "output": "result secret-ws-example"}}
        await ws.send(json.dumps(item))
        forwarded = await asyncio.wait_for(self.received.get(), 3)
        self.assertEqual(forwarded["item"]["output"], "result [REDACTED]")
        before = len(self.frames)
        item["item"]["output"] = "blocked-ws-example"
        await ws.send(json.dumps(item))
        error = json.loads(await asyncio.wait_for(ws.recv(), 4))
        self.assertEqual((error["type"], error["status"], error["error"]["code"]),
                         ("error", 403, "request_policy_blocked"))
        self.assertNotIn("blocked-ws-example", json.dumps(error))
        self.assertEqual(len(self.frames), before)

    async def test_duplex_events_auth_upstream_model_and_public_alias(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        path, auth = await asyncio.wait_for(self.accepted.get(), 3)
        self.assertEqual((urlsplit(path).path, parse_qs(urlsplit(path).query), auth),
                         ("/v1/realtime", {"model": ["voice-real"]}, "Bearer " + ACCOUNT))
        update = {"type": "session.update", "session": {"type": "realtime", "instructions": "hello"}}
        audio = {"type": "input_audio_buffer.append", "audio": "AQID"}
        for event in (update, audio, {"type": "response.create"}):
            await ws.send(json.dumps(event))
            self.assertEqual(await asyncio.wait_for(self.received.get(), 3), event)
        responses = [json.loads(await asyncio.wait_for(ws.recv(), 3)) for _ in range(3)]
        self.assertEqual([event["type"] for event in responses], ["session.updated", "response.created", "response.done"])
        self.assertEqual(responses[0]["session"]["model"], "voice")
        self.assertEqual(responses[1]["response"]["model"], "voice")
        self.assertEqual(responses[2]["response"]["model"], "voice")
        self.assertNotIn("voice-real", json.dumps(responses))

    async def test_grok_voice_binary_and_standalone_function_call_reuse_realtime_session(self):
        ws = await self.connect("model=grok")
        self.addAsyncCleanup(ws.close)
        await self.initial(ws, "grok")
        path, auth = await asyncio.wait_for(self.accepted.get(), 3)
        self.assertEqual(parse_qs(urlsplit(path).query), {"model": ["grok-voice-latest"]})
        self.assertEqual(auth, "Bearer " + ACCOUNT)

        update = {"type": "session.update", "session": {
            "voice": "eve",
            "audio": {"input": {"format": {"type": "audio/pcm", "rate": 24000}, "transport": "binary"},
                      "output": {"format": {"type": "audio/pcm", "rate": 24000}, "transport": "binary"}},
            "tools": [{"type": "function", "name": "lookup", "parameters": {"type": "object"}}]}}
        await ws.send(json.dumps(update))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "session.updated")
        self.assertEqual(await asyncio.wait_for(self.received.get(), 3), update)
        sample = bytes([0, 1, 4, 255])
        await ws.send(sample)
        self.assertEqual(await asyncio.wait_for(ws.recv(), 3), sample)
        self.assertEqual(await asyncio.wait_for(self.received.get(), 3), sample)
        await ws.send(json.dumps({"type": "response.create"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        arguments = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual(arguments["type"], "response.function_call_arguments.done")
        self.assertEqual(arguments["call_id"], "grok-call-local")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.done")
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "response.create")

        output = {"type": "conversation.item.create", "item": {
            "type": "function_call_output", "call_id": "grok-call-local", "output": "{}"}}
        await ws.send(json.dumps(output))
        self.assertEqual(await asyncio.wait_for(self.received.get(), 3), output)
        before = len(self.frames)
        output["item"]["call_id"] = "not-issued-to-this-session"
        await ws.send(json.dumps(output))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        self.assertEqual(len(self.frames), before)

    async def test_bad_handshakes_never_reach_upstream(self):
        for query, key in (("model=voice", "wrong"), ("model=voice&call_id=private", CALLER),
                           ("model=voice&unknown=1", CALLER), ("model=voice", OTHER),
                           ("model=missing", CALLER), ("model=no-realtime", CALLER)):
            with self.subTest(query=query, key=key):
                before = len(self.handshakes)
                with self.assertRaises(InvalidStatus) as error:
                    await self.connect(query, key)
                self.assertTrue(400 <= error.exception.response.status_code < 500)
                self.assertEqual(len(self.handshakes), before)

    async def check_blocked_frame(self, query, event, alias):
        ws = await self.connect(query)
        self.addAsyncCleanup(ws.close)
        await self.initial(ws, alias)
        await asyncio.wait_for(self.accepted.get(), 3)
        before = len(self.frames)
        await ws.send(json.dumps(event))
        try:
            await asyncio.wait_for(ws.recv(), 3)
        except ConnectionClosed:
            pass
        self.assertEqual(len(self.frames), before)
        await ws.close()
        await asyncio.wait_for(self.disconnected.get(), 3)

    async def test_forbidden_session_model_override_and_reference(self):
        await self.check_blocked_frame("model=voice", {"type": "session.update", "session": {"type": "realtime", "model": "private-model"}}, "voice")
        await self.check_blocked_frame("model=voice", {"type": "conversation.item.create", "item": {"type": "item_reference", "id": "item_other_session"}}, "voice")

    async def test_audio_frame_rejected_for_text_only_profile(self):
        await self.check_blocked_frame("model=text-only", {"type": "input_audio_buffer.append", "audio": "AQID"}, "text-only")

    async def test_connection_limit_and_release_after_close_and_upstream_abort(self):
        ws = await self.connect()
        await self.initial(ws)
        await asyncio.wait_for(self.accepted.get(), 3)
        before = len(self.handshakes)
        with self.assertRaises(InvalidStatus) as error:
            await self.connect()
        self.assertEqual(error.exception.response.status_code, 429)
        self.assertEqual(len(self.handshakes), before)
        await ws.close()
        await asyncio.wait_for(self.disconnected.get(), 3)
        self.abort_on_response = True
        ws = await self.connect()
        await self.initial(ws)
        await asyncio.wait_for(self.accepted.get(), 3)
        await ws.send(json.dumps({"type": "response.create"}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "response.create")
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        await asyncio.wait_for(self.disconnected.get(), 3)
        self.abort_on_response = False
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)

    def usage(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=2)
        try:
            conn.request("GET", "/v1/usage", headers={"Authorization": "Bearer " + BUDGET})
            response = conn.getresponse()
            self.assertEqual(response.status, 200)
            return json.loads(response.read())["data"]
        finally:
            conn.close()

    async def test_usage_accumulates_and_budget_rejects_before_handshake(self):
        ws = await self.connect(key=BUDGET)
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        for _ in range(2):
            await ws.send(json.dumps({"type": "response.create"}))
            for kind in ("response.created", "response.done"):
                event = json.loads(await asyncio.wait_for(ws.recv(), 3))
                self.assertEqual(event["type"], kind)
        await ws.close()
        deadline = asyncio.get_running_loop().time() + 3
        while True:
            rows = await asyncio.to_thread(self.usage)
            if rows:
                break
            if asyncio.get_running_loop().time() >= deadline:
                self.fail("realtime usage was not persisted")
            await asyncio.sleep(0.03)
        row = rows[0]
        self.assertEqual((row["protocol"], row["prompt_tokens"], row["completion_tokens"], row["total_tokens"]),
                         ("realtime", 4, 6, 10))
        with self.assertRaises(InvalidStatus) as caught:
            await self.connect(key=BUDGET)
        self.assertEqual(caught.exception.response.status_code, 402)
        self.assertEqual(len(self.handshakes), 1)

    async def test_optional_openai_async_sdk_realtime(self):
        try:
            from openai import AsyncOpenAI
        except ImportError:
            self.skipTest("install openai to exercise official SDK")
        client = AsyncOpenAI(api_key=CALLER, base_url=f"http://127.0.0.1:{self.port}/v1", max_retries=0)
        self.addAsyncCleanup(client.close)
        async with client.realtime.connect(model="voice", max_retries=0) as ws:
            event = await asyncio.wait_for(ws.recv(), 3)
            self.assertEqual(event.type, "session.created")
            self.assertEqual(event.session.model, "voice")
            await ws.send({"type": "response.create"})
            self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "response.create")
            created = await asyncio.wait_for(ws.recv(), 3)
            done = await asyncio.wait_for(ws.recv(), 3)
            self.assertEqual((created.type, done.type), ("response.created", "response.done"))


if __name__ == "__main__":
    unittest.main()
