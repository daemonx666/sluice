"""Local fake-upstream checks for event-mode audio and steering."""
import asyncio
import base64
import http.client
import json
import os
import re
import signal
import shutil
import socket
import sqlite3
import subprocess
from pathlib import Path
import unittest

import websockets
from websockets.exceptions import ConnectionClosed, InvalidStatus

import realtime_ws
import responses_ws
import distributed_traffic
from gateway_e2e import BINARY, ROOT, free_port


async def assert_gateway_alive(case):
    case.assertIsNone(case.proc.poll(), "gateway process exited")
    reader, writer = await asyncio.open_connection("127.0.0.1", case.port)
    writer.write(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
    await writer.drain()
    result = await reader.read()
    writer.close()
    await writer.wait_closed()
    case.assertIn(b" 200 ", result.split(b"\r\n", 1)[0])


async def start_native_second_node(case):
    port = free_port()
    path = Path(case.temp.name) / "native-node2.toml"
    config = case.gateway_config.read_text().replace(f'listen = "127.0.0.1:{case.port}"', f'listen = "127.0.0.1:{port}"', 1)
    config = config.replace("usage.sqlite", "native-usage2.sqlite").replace("responses.sqlite", "native-responses2.sqlite")
    path.write_text(config)
    log = open(Path(case.temp.name) / "native-gateway2.log", "w+")
    case.addCleanup(log.close)
    node = subprocess.Popen([str(BINARY)], cwd=ROOT, env=dict(case.gateway_env, SLUICE_CONFIG=str(path)), stdout=log, stderr=log)
    def stop_node():
        if node.poll() is None:
            node.terminate()
            node.wait(timeout=3)
    case.addCleanup(stop_node)
    async def ready():
        while True:
            if node.poll() is not None:
                log.flush()
                log.seek(0)
                case.fail("second gateway exited: " + log.read())
            try:
                reader, writer = await asyncio.open_connection("127.0.0.1", port)
                writer.write(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                await writer.drain()
                data = await reader.read()
                writer.close()
                await writer.wait_closed()
                if b" 200 " in data.split(b"\r\n", 1)[0]:
                    return
            except OSError:
                pass
            await asyncio.sleep(0.05)
    await asyncio.wait_for(ready(), 10)
    return port


async def wait_partial_accounting(case, caller):
    async def wait():
        while True:
            with sqlite3.connect(Path(case.temp.name) / "usage.sqlite") as db:
                row = db.execute("SELECT prompt_tokens,completion_tokens,charge_json FROM usage_requests WHERE caller=? ORDER BY rowid DESC LIMIT 1", (caller,)).fetchone()
            if row:
                return row
            await asyncio.sleep(0.05)
    row = await asyncio.wait_for(wait(), 6)
    case.assertEqual(row[:2], (2, 3))
    case.assertTrue(row[2] is None or json.loads(row[2])["amount_micros"] is None)


class AudioAdmission(distributed_traffic.LocalRedis, realtime_ws.RealtimeWS):
    async def asyncTearDown(self):
        await assert_gateway_alive(self)

    async def upstream(self, ws):
        self.upstream_socket = ws
        async def delayed_send(gate, payload):
            try:
                await gate.wait()
                await ws.send(payload)
            except ConnectionClosed:
                pass

        if getattr(self, "ga_layout", False):
            session = {"id": "sess_local", "type": "realtime", "object": "realtime.session", "model": "voice-real", "audio": {"input": {"turn_detection": {"type": "server_vad"}, "transcription": None}}}
        else:
            session = {"id": "sess_local", "object": "realtime.session", "model": "voice-real",
                       "turn_detection": {"type": "server_vad"}, "input_audio_transcription": {"model": "asr"} if getattr(self, "asr_on_initial", False) else None}
        if getattr(self, "upstream_idle", False):
            session["turn_detection"]["idle_timeout_ms"] = 1000
        if getattr(self, "missing_session_id", False):
            session.pop("id", None)
        if getattr(self, "bad_session_type", False):
            session["type"] = "unexpected"
        created = {"type": "session.created", "event_id": "created-1", "session": session}
        if getattr(self, "missing_created_event_id", False):
            created.pop("event_id")
        await ws.send(json.dumps(created))
        n = 0
        update_count = 0
        clear_count = 0
        try:
            async for raw in ws:
                event = json.loads(raw)
                self.frames.append(event)
                await self.received.put(event)
                if event["type"] == "session.update":
                    update_count += 1
                    if getattr(self, "ga_layout", False):
                        session["audio"]["input"].update(event["session"].get("audio", {}).get("input", {}))
                    else:
                        session.update(event["session"])
                    if getattr(self, "violate_asr_ack", False):
                        session["input_audio_transcription"] = {"model": "asr"}
                    updated = {"type": "session.updated", "event_id": f"ack-{update_count}", "session": session}
                    if getattr(self, "missing_ack_event_id", False):
                        updated.pop("event_id")
                    payload = json.dumps(updated)
                    if getattr(self, "hold_update", False):
                        asyncio.create_task(delayed_send(self.release_update, payload))
                    else:
                        await ws.send(payload)
                elif event["type"] == "input_audio_buffer.commit":
                    payload = json.dumps({"type": "input_audio_buffer.committed", "item_id": "manual"})
                    if getattr(self, "hold_control", False):
                        asyncio.create_task(delayed_send(self.release_control, payload))
                    else:
                        await ws.send(payload)
                elif event["type"] == "input_audio_buffer.clear":
                    clear_count += 1
                    payload = json.dumps({"type": "input_audio_buffer.cleared", "event_id": f"clear-{clear_count}"})
                    if getattr(self, "hold_control", False):
                        asyncio.create_task(delayed_send(self.release_control, payload))
                    else:
                        await ws.send(payload)
                elif event["type"] == "response.create":
                    n += 1
                    if getattr(self, "hold_created", False):
                        await self.release_created.wait()
                    usages = getattr(self, "response_usages", None)
                    response_usage = usages[n - 1] if usages and n <= len(usages) else {"input_tokens": 2, "output_tokens": 3, "total_tokens": 5}
                    response = {"id": getattr(self, "response_id_override", f"response-{n}"), "model": "voice-real", "status": "completed",
                                "usage": response_usage}
                    await ws.send(json.dumps({"type": "response.created", "response": response}))
                    if not getattr(self, "hold_response", False):
                        status = getattr(self, "terminal_status", "completed")
                        if status is None:
                            response.pop("status", None)
                        else:
                            response["status"] = status
                        await ws.send(json.dumps({"type": "response.done", "response": response}))
        except ConnectionClosed:
            pass
        finally:
            await self.disconnected.put(True)

    async def test_event_mode_manual_then_vad_creates_once(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": "AQID"}))
        await ws.send(json.dumps({"type": "input_audio_buffer.commit"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.committed")
        self.assertFalse(any(frame["type"] == "response.create" for frame in self.frames))
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_stopped", "item_id": "vad-1"}))
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.committed", "item_id": "vad-1"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.speech_stopped")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.committed")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.done")
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.committed", "item_id": "vad-1"}))
        await asyncio.wait_for(ws.recv(), 3)
        self.assertEqual(sum(frame["type"] == "response.create" for frame in self.frames), 1)

    async def check_manual_during_active_speech(self, control):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": "AQID"}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.append")
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_started", "item_id": "old-vad"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.speech_started")
        await ws.send(json.dumps({"type": "input_audio_buffer." + control}))
        expected = "input_audio_buffer.committed" if control == "commit" else "input_audio_buffer.cleared"
        confirmed = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual(confirmed["type"], expected)
        if control == "commit":
            self.assertEqual(confirmed["item_id"], "manual")
            self.assertNotEqual(confirmed["item_id"], "old-vad")
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer." + control)
        await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": "AQID"}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.append")
        for kind in ("speech_started", "speech_stopped", "committed"):
            event = {"type": "input_audio_buffer." + kind, "item_id": "old-vad"}
            await self.upstream_socket.send(json.dumps(event))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], event["type"])
            if kind == "speech_stopped":
                await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": "BAUG"}))
                self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["audio"], "BAUG")
        self.assertFalse(any(frame["type"] == "response.create" for frame in self.frames))
        for kind in ("speech_started", "speech_stopped", "committed"):
            event = {"type": "input_audio_buffer." + kind, "item_id": "new-vad"}
            await self.upstream_socket.send(json.dumps(event))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], event["type"])
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.done")
        self.assertEqual(sum(frame["type"] == "response.create" for frame in self.frames), 1)

    async def test_event_mode_manual_commit_during_active_speech(self):
        await self.check_manual_during_active_speech("commit")

    async def test_event_mode_clear_during_active_speech(self):
        await self.check_manual_during_active_speech("clear")

    async def check_append_before_control_ack_waits_and_keeps_order(self, control):
        self.hold_control = True
        self.release_control = asyncio.Event()
        self.addCleanup(self.release_control.set)
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_started", "item_id": "old-vad"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.speech_started")
        await ws.send(json.dumps({"type": "input_audio_buffer." + control}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer." + control)
        await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": "AQID"}))
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.received.get(), 0.2)
        self.assertFalse(any(frame["type"] == "input_audio_buffer.append" for frame in self.frames))
        self.release_control.set()
        expected = "input_audio_buffer.committed" if control == "commit" else "input_audio_buffer.cleared"
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], expected)
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.append")

    async def test_event_mode_append_before_manual_ack_waits_and_keeps_order(self):
        await self.check_append_before_control_ack_waits_and_keeps_order("commit")

    async def test_event_mode_append_before_clear_ack_waits_and_keeps_order(self):
        await self.check_append_before_control_ack_waits_and_keeps_order("clear")

    async def test_event_mode_missing_manual_ack_times_out(self):
        self.hold_control = True
        self.release_control = asyncio.Event()
        self.addCleanup(self.release_control.set)
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_started", "item_id": "old-vad"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.speech_started")
        started = asyncio.get_running_loop().time()
        await ws.send(json.dumps({"type": "input_audio_buffer.commit"}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.commit")
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 7)
        self.assertLess(asyncio.get_running_loop().time() - started, 6.5)
        self.assertFalse(any(frame["type"] == "response.create" for frame in self.frames))
        self.release_control.set()

    async def test_event_mode_old_commit_does_not_confirm_new_manual_request(self):
        self.hold_control = False
        self.release_control = asyncio.Event()
        self.addCleanup(self.release_control.set)
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_started", "item_id": "old-vad"}))
        await asyncio.wait_for(ws.recv(), 3)
        await ws.send(json.dumps({"type": "input_audio_buffer.clear"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.cleared")
        await asyncio.wait_for(self.received.get(), 3)
        await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": "AQID"}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.append")
        self.hold_control = True
        await ws.send(json.dumps({"type": "input_audio_buffer.commit"}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.commit")
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.committed", "item_id": "old-vad"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.committed")
        before = len(self.frames)
        await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": "AQID"}))
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.received.get(), 0.2)
        self.assertEqual(len(self.frames), before)
        self.release_control.set()
        confirmed = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual((confirmed["type"], confirmed["item_id"]), ("input_audio_buffer.committed", "manual"))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.append")

    async def test_event_mode_dynamic_ack_blocks_audio(self):
        self.hold_update = False
        self.release_update = asyncio.Event()
        self.addCleanup(self.release_update.set)
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        self.hold_update = True
        await ws.send(json.dumps({"type": "session.update", "session": {"turn_detection": {"type": "semantic_vad"}}}))
        update = await asyncio.wait_for(self.received.get(), 3)
        self.assertIs(update["session"]["turn_detection"]["create_response"], False)
        self.assertIs(update["session"]["turn_detection"]["interrupt_response"], False)
        await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": "AQID"}))
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.received.get(), 0.2)
        self.assertFalse(any(frame["type"] == "input_audio_buffer.append" for frame in self.frames))
        self.release_update.set()
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "session.updated")
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.append")

    async def test_event_mode_continuous_append_waits_for_vad_commit(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": "AQID"}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["audio"], "AQID")
        for kind in ("speech_started", "speech_stopped"):
            await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer." + kind, "item_id": "vad"}))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer." + kind)
        for data in ("BAUG", "BwgJ"):
            await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": data}))
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.received.get(), 0.2)
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.committed", "item_id": "vad"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.committed")
        forwarded = [await asyncio.wait_for(self.received.get(), 3) for _ in range(3)]
        self.assertEqual(forwarded[0]["type"], "response.create")
        self.assertEqual([frame["audio"] for frame in forwarded[1:]], ["BAUG", "BwgJ"])
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.done")

    async def test_event_mode_vad_commit_timeout_is_not_extended_by_duplicate_stop(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        event = {"type": "input_audio_buffer.speech_stopped", "item_id": "vad"}
        started = asyncio.get_running_loop().time()
        await self.upstream_socket.send(json.dumps(event))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], event["type"])
        await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": "AQID"}))
        await asyncio.sleep(2)
        await self.upstream_socket.send(json.dumps(event))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], event["type"])
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 4.5)
        self.assertLess(asyncio.get_running_loop().time() - started, 6.5)
        self.assertFalse(any(frame["type"] == "input_audio_buffer.append" for frame in self.frames))

    async def test_event_mode_session_ack_does_not_release_vad_wait(self):
        self.hold_update = False
        self.release_update = asyncio.Event()
        self.addCleanup(self.release_update.set)
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        self.hold_update = True
        await ws.send(json.dumps({"type": "session.update", "session": {"voice": "new-voice"}}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "session.update")
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_stopped", "item_id": "vad"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.speech_stopped")
        self.release_update.set()
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "session.updated")
        await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": "AQID"}))
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.received.get(), 0.2)
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.committed", "item_id": "vad"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.committed")
        frames = [await asyncio.wait_for(self.received.get(), 3) for _ in range(2)]
        self.assertEqual([frame["type"] for frame in frames], ["response.create", "input_audio_buffer.append"])

    async def test_event_mode_same_vad_intent_update_is_local(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        before = len(self.frames)
        await ws.send(json.dumps({"type": "session.update", "session": {"turn_detection": {"type": "server_vad", "create_response": False, "interrupt_response": True}}}))
        updated = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual(updated["type"], "session.updated")
        self.assertIs(updated["session"]["turn_detection"]["create_response"], False)
        self.assertIs(updated["session"]["turn_detection"]["interrupt_response"], True)
        self.assertEqual(len(self.frames), before)
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_stopped", "item_id": "vad-off"}))
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.committed", "item_id": "vad-off"}))
        await asyncio.wait_for(ws.recv(), 3)
        await asyncio.wait_for(ws.recv(), 3)
        self.assertFalse(any(frame["type"] == "response.create" for frame in self.frames))

    async def test_event_mode_stale_ack_cannot_confirm_voice_change(self):
        self.hold_update = False
        self.release_update = asyncio.Event()
        self.addCleanup(self.release_update.set)
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        self.hold_update = True
        await ws.send(json.dumps({"type": "session.update", "session": {"voice": "new-voice"}}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "session.update")
        stale = {"type": "session.updated", "event_id": "ack-1", "session": {"object": "realtime.session", "model": "voice-real", "turn_detection": {"type": "server_vad", "create_response": False, "interrupt_response": False}, "input_audio_transcription": None}}
        await self.upstream_socket.send(json.dumps(stale))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        self.release_update.set()

    async def test_event_mode_missing_created_event_id_closes(self):
        self.missing_created_event_id = True
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        self.assertFalse(any(frame["type"] == "input_audio_buffer.append" for frame in self.frames))

    async def test_event_mode_missing_session_id_closes(self):
        self.missing_session_id = True
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)

    async def test_event_mode_invalid_session_type_closes(self):
        self.bad_session_type = True
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)

    async def test_event_mode_missing_updated_event_id_closes(self):
        self.missing_ack_event_id = True
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)

    async def test_event_mode_a_b_a_old_ack_cannot_confirm(self):
        self.hold_update = False
        self.release_update = asyncio.Event()
        self.addCleanup(self.release_update.set)
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "session.update", "session": {"turn_detection": {"type": "semantic_vad"}}}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "session.updated")
        await asyncio.wait_for(self.received.get(), 3)
        self.hold_update = True
        await ws.send(json.dumps({"type": "session.update", "session": {"turn_detection": {"type": "server_vad"}}}))
        await asyncio.wait_for(self.received.get(), 3)
        stale = {"type": "session.updated", "session": {"id": "sess_local", "object": "realtime.session", "model": "voice-real", "turn_detection": {"type": "server_vad", "create_response": False, "interrupt_response": False}, "input_audio_transcription": None}}
        await self.upstream_socket.send(json.dumps(stale))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        self.release_update.set()

    async def test_event_mode_auto_limit_sends_no_create(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        for _ in range(2):
            await ws.send(json.dumps({"type": "response.create"}))
            await asyncio.wait_for(ws.recv(), 3)
            await asyncio.wait_for(ws.recv(), 3)
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_stopped", "item_id": "vad"}))
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.committed", "item_id": "vad"}))
        await asyncio.wait_for(ws.recv(), 3)
        await asyncio.wait_for(ws.recv(), 3)
        rejection = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual(rejection["status"], 429)
        self.assertEqual(sum(frame["type"] == "response.create" for frame in self.frames), 2)

    async def test_event_mode_initial_ack_is_barrier(self):
        self.hold_update = True
        self.release_update = asyncio.Event()
        self.addCleanup(self.release_update.set)
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        update = await asyncio.wait_for(self.received.get(), 3)
        self.assertEqual(update["type"], "session.update")
        await ws.send(json.dumps({"type": "session.update", "session": {"instructions": "sdk first update"}}))
        await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": "AQID"}))
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.received.get(), 0.2)
        self.assertEqual(len(self.frames), 1)
        self.release_update.set()
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "session.created")
        forwarded = await asyncio.wait_for(self.received.get(), 3)
        self.assertEqual((forwarded["type"], forwarded["session"]["instructions"]), ("session.update", "sdk first update"))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "session.updated")
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.append")

    async def test_event_mode_initial_asr_is_disabled(self):
        self.asr_on_initial = True
        self.upstream_idle = True
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        initial = await self.initial(ws)
        self.assertIsNone(initial["session"]["input_audio_transcription"])
        self.assertIsNone(initial["session"]["turn_detection"]["idle_timeout_ms"])
        self.assertIs(initial["session"]["turn_detection"]["create_response"], True)
        self.assertIs(initial["session"]["turn_detection"]["interrupt_response"], True)
        self.assertIsNone(self.frames[0]["session"]["input_audio_transcription"])
        await ws.send(json.dumps({"type": "input_audio_buffer.commit"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.committed")

    async def test_event_mode_ga_initial_and_dynamic_ack(self):
        self.ga_layout = True
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "session.created")
        initial = await asyncio.wait_for(self.received.get(), 3)
        controlled = initial["session"]["audio"]["input"]
        self.assertIsNone(controlled["transcription"])
        self.assertIs(controlled["turn_detection"]["create_response"], False)
        update = {"type": "session.update", "session": {"audio": {"input": {"turn_detection": {"type": "semantic_vad", "create_response": True}}}}}
        await ws.send(json.dumps(update))
        updated = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual(updated["type"], "session.updated")
        self.assertIs(updated["session"]["audio"]["input"]["turn_detection"]["create_response"], True)
        self.assertIsNone(updated["session"]["audio"]["input"]["transcription"])
        forwarded = await asyncio.wait_for(self.received.get(), 3)
        self.assertIs(forwarded["session"]["audio"]["input"]["turn_detection"]["create_response"], False)

    async def test_event_mode_asr_ack_rejection_blocks_commit(self):
        self.violate_asr_ack = True
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        self.assertFalse(any(frame["type"] == "input_audio_buffer.commit" for frame in self.frames))

    async def test_event_mode_client_asr_enable_is_rejected(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        before = len(self.frames)
        await ws.send(json.dumps({"type": "session.update", "session": {"input_audio_transcription": {"model": "asr"}}}))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        self.assertEqual(len(self.frames), before)

    async def test_event_mode_unsolicited_asr_keeps_budget_unknown(self):
        ws = await self.connect(key=realtime_ws.BUDGET)
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "response.create"}))
        await asyncio.wait_for(ws.recv(), 3)
        await asyncio.wait_for(ws.recv(), 3)
        await self.upstream_socket.send(json.dumps({"type": "conversation.item.input_audio_transcription.completed", "item_id": "unknown", "transcript": "not logged"}))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        async def read_accounting():
            while True:
                with sqlite3.connect(Path(self.temp.name) / "usage.sqlite") as db:
                    row = db.execute("SELECT prompt_tokens, completion_tokens, charge_json FROM usage_requests WHERE caller='budget' ORDER BY rowid DESC LIMIT 1").fetchone()
                    held = db.execute("SELECT state FROM budget_reservations WHERE caller='budget' ORDER BY rowid DESC LIMIT 1").fetchone()
                if row and held:
                    return row, held
                await asyncio.sleep(0.05)
        row, held = await asyncio.wait_for(read_accounting(), 4)
        self.assertEqual(row[:2], (2, 3))
        self.assertTrue(row[2] is None or json.loads(row[2])["amount_micros"] is None)
        self.assertEqual(held[0], "held")

    async def assert_bad_usage_preserves_budget_and_tokens(self, invalid):
        self.response_usages = [{"input_tokens": 2, "output_tokens": 3, "total_tokens": 5}, invalid]
        ws = await self.connect(key=realtime_ws.BUDGET)
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        for _ in range(2):
            await ws.send(json.dumps({"type": "response.create"}))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.done")
        before = len(self.frames)
        await ws.send(json.dumps({"type": "response.create"}))
        rejection = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual((rejection["status"], rejection["error"]["kind"]), (429, "token"))
        self.assertEqual(len(self.frames), before)
        await ws.close()
        async def accounting():
            while True:
                with sqlite3.connect(Path(self.temp.name) / "usage.sqlite") as db:
                    row = db.execute("SELECT prompt_tokens, completion_tokens, charge_json FROM usage_requests WHERE caller='budget' ORDER BY rowid DESC LIMIT 1").fetchone()
                    held = db.execute("SELECT state FROM budget_reservations WHERE caller='budget' ORDER BY rowid DESC LIMIT 1").fetchone()
                if row and held:
                    return row, held
                await asyncio.sleep(0.05)
        row, held = await asyncio.wait_for(accounting(), 5)
        self.assertEqual(row[:2], (2, 3))
        self.assertTrue(row[2] is None or json.loads(row[2])["amount_micros"] is None)
        self.assertEqual(held[0], "held")

    async def test_event_mode_usage_contradictory_total_preserves_reservations(self):
        await self.assert_bad_usage_preserves_budget_and_tokens({"input_tokens": 0, "output_tokens": 0, "total_tokens": 5})

    async def test_event_mode_usage_overflow_preserves_reservations(self):
        await self.assert_bad_usage_preserves_budget_and_tokens({"input_tokens": 9223372036854775807, "output_tokens": 1})

    async def test_event_mode_usage_cached_exceeds_input_preserves_reservations(self):
        await self.assert_bad_usage_preserves_budget_and_tokens({"input_tokens": 2, "output_tokens": 0, "total_tokens": 2, "input_tokens_details": {"cached_tokens": 3}})

    async def test_event_mode_usage_missing_total_is_derived(self):
        self.response_usages = [{"input_tokens": 0, "output_tokens": 0}, {"input_tokens": 2, "output_tokens": 3, "total_tokens": 5}]
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        for _ in range(2):
            await ws.send(json.dumps({"type": "response.create"}))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.done")
        self.assertEqual(sum(frame["type"] == "response.create" for frame in self.frames), 2)

    async def assert_invalid_status_retains_token_reservation(self, status):
        self.terminal_status = status
        self.response_usages = [{"input_tokens": 0, "output_tokens": 0, "total_tokens": 0}]
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "response.create"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "response.create")
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        replacement = await self.connect()
        self.addAsyncCleanup(replacement.close)
        await self.initial(replacement)
        before = len(self.frames)
        await replacement.send(json.dumps({"type": "response.create"}))
        rejection = json.loads(await asyncio.wait_for(replacement.recv(), 3))
        self.assertEqual((rejection["status"], rejection["error"]["kind"]), (429, "token"))
        self.assertEqual(len(self.frames), before)

    async def test_event_mode_usage_nonterminal_status_retains_token_reservation(self):
        await self.assert_invalid_status_retains_token_reservation("in_progress")

    async def test_event_mode_usage_missing_status_retains_token_reservation(self):
        await self.assert_invalid_status_retains_token_reservation(None)

    async def test_event_mode_bad_output_audio_closes(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await self.upstream_socket.send(json.dumps({"type": "response.output_audio.delta", "delta": "A==="}))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        self.assertFalse(any(frame["type"] == "response.create" for frame in self.frames))

    async def test_event_mode_clear_confirmation_and_semantic_vad(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "session.update", "session": {"turn_detection": {"type": "semantic_vad"}}}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "session.updated")
        await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": "AQID"}))
        await ws.send(json.dumps({"type": "input_audio_buffer.clear"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.cleared")
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_stopped", "item_id": "semantic"}))
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.committed", "item_id": "semantic"}))
        for expected in ("input_audio_buffer.speech_stopped", "input_audio_buffer.committed", "response.created", "response.done"):
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], expected)
        self.assertEqual(sum(frame["type"] == "response.create" for frame in self.frames), 1)

    async def test_event_mode_buffer_limit_is_cumulative(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        chunk = base64.b64encode(bytes(512 * 1024)).decode()
        for _ in range(8):
            await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": chunk}))
            self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.append")
        for kind in ("speech_stopped", "committed"):
            await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer." + kind, "item_id": "limit-vad"}))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer." + kind)
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "response.create")
        for kind in ("response.created", "response.done"):
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], kind)
        for _ in range(9):
            await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": chunk}))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 5)
        self.assertEqual(sum(frame["type"] == "input_audio_buffer.append" for frame in self.frames), 16)

    async def test_event_mode_delayed_vad_commits_preserve_cumulative_limit(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        chunk = base64.b64encode(bytes(512 * 1024)).decode()
        for round_no in range(2):
            await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_started", "item_id": f"vad-{round_no}"}))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.speech_started")
            # Provider has committed the previous audio, but the stop/commit notices are in flight.
            for _ in range(8):
                await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": chunk}))
                self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.append")
            for kind in ("speech_stopped", "committed"):
                await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer." + kind, "item_id": f"vad-{round_no}"}))
                self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer." + kind)
            self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "response.create")
            for kind in ("response.created", "response.done"):
                self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], kind)
        await ws.send(json.dumps({"type": "input_audio_buffer.clear"}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.clear")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.cleared")
        for _ in range(16):
            await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": chunk}))
            self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.append")
        await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": chunk}))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 5)
        self.assertEqual(sum(frame["type"] == "input_audio_buffer.append" for frame in self.frames), 32)

    async def test_event_mode_manual_ack_interleaves_old_vad_commit(self):
        self.hold_control = True
        self.release_control = asyncio.Event()
        self.addCleanup(self.release_control.set)
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_started", "item_id": "old"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.speech_started")
        await ws.send(json.dumps({"type": "input_audio_buffer.commit"}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.commit")
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.committed", "item_id": "old"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["item_id"], "old")
        await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": "AQID"}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.append")
        self.release_control.set()
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["item_id"], "manual")
        self.assertFalse(any(frame["type"] == "response.create" for frame in self.frames))

    async def test_event_mode_replayed_clear_does_not_confirm_new_clear(self):
        self.release_control = asyncio.Event()
        self.addCleanup(self.release_control.set)
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "input_audio_buffer.clear"}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.clear")
        first = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual(first["event_id"], "clear-1")
        await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": "AQID"}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.append")
        self.hold_control = True
        await ws.send(json.dumps({"type": "input_audio_buffer.clear"}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.clear")
        await self.upstream_socket.send(json.dumps(first))
        await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": "BAUG"}))
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.received.get(), 0.2)
        self.release_control.set()
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["event_id"], "clear-2")
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["audio"], "BAUG")

    async def test_event_mode_clear_ack_without_event_id_closes(self):
        self.hold_control = True
        self.release_control = asyncio.Event()
        self.addCleanup(self.release_control.set)
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "input_audio_buffer.clear"}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "input_audio_buffer.clear")
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.cleared"}))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)

    async def test_event_mode_inline_audio_frame_sum_is_bounded(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        before = len(self.frames)
        chunk = base64.b64encode(bytes(256 * 1024 + 1)).decode()
        event = {"type": "conversation.item.create", "item": {"type": "message", "role": "user", "content": [{"type": "input_audio", "audio": chunk}, {"type": "input_audio", "audio": chunk}]}}
        self.assertLess(len(json.dumps(event)), 1024 * 1024)
        await ws.send(json.dumps(event))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        self.assertEqual(len(self.frames), before)

    async def test_event_mode_inline_output_audio_is_validated(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        event = {"type": "conversation.item.created", "item": {"id": "item", "type": "message", "content": [{"type": "output_audio", "audio": "A==="}]}}
        await self.upstream_socket.send(json.dumps(event))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)

    async def test_event_mode_auto_cancel_waits_for_terminal(self):
        self.hold_response = True
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "response.create"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_started", "item_id": "vad"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.speech_started")
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_stopped", "item_id": "vad"}))
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.committed", "item_id": "vad"}))
        await asyncio.wait_for(ws.recv(), 3)
        await asyncio.wait_for(ws.recv(), 3)
        async def wait_cancel():
            while not any(frame["type"] == "response.cancel" for frame in self.frames):
                await asyncio.sleep(0.01)
        await asyncio.wait_for(wait_cancel(), 3)
        self.assertEqual(sum(frame["type"] == "response.create" for frame in self.frames), 1)
        self.hold_response = False
        response = {"id": "response-1", "model": "voice-real", "status": "cancelled", "usage": {"input_tokens": 2, "output_tokens": 3, "total_tokens": 5}}
        await self.upstream_socket.send(json.dumps({"type": "response.done", "response": response}))
        for expected in ("response.done", "response.created", "response.done"):
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], expected)
        self.assertEqual(sum(frame["type"] == "response.create" for frame in self.frames), 2)

    async def test_event_mode_interrupts_on_speech_started_once(self):
        self.hold_response = True
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "response.create"}))
        created = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "response.create")
        event = {"type": "input_audio_buffer.speech_started", "item_id": "speech-1"}
        await self.upstream_socket.send(json.dumps(event))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.speech_started")
        cancel = await asyncio.wait_for(self.received.get(), 3)
        self.assertEqual((cancel["type"], cancel["response_id"]), ("response.cancel", created["response"]["id"]))
        await self.upstream_socket.send(json.dumps(event))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.speech_started")
        self.assertEqual(sum(frame["type"] == "response.cancel" for frame in self.frames), 1)
        self.assertFalse(any(frame["type"] == "input_audio_buffer.commit" for frame in self.frames))

    async def test_event_mode_interrupt_false_does_not_cancel(self):
        self.hold_response = True
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        update = {"type": "session.update", "session": {"turn_detection": {"type": "server_vad", "create_response": False, "interrupt_response": False}}}
        await ws.send(json.dumps(update))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "session.updated")
        await ws.send(json.dumps({"type": "response.create"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        for kind in ("speech_started", "speech_stopped"):
            await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer." + kind, "item_id": "speech-1"}))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer." + kind)
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.committed", "item_id": "speech-1"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.committed")
        self.assertFalse(any(frame["type"] == "response.cancel" for frame in self.frames))
        self.assertEqual(sum(frame["type"] == "response.create" for frame in self.frames), 1)

    async def test_event_mode_auto_false_interrupt_true_cancels_on_start(self):
        self.hold_response = True
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "session.update", "session": {"turn_detection": {"type": "server_vad", "create_response": False, "interrupt_response": True}}}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "session.updated")
        await ws.send(json.dumps({"type": "response.create"}))
        created = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "response.create")
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_started", "item_id": "speech-1"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.speech_started")
        cancel = await asyncio.wait_for(self.received.get(), 3)
        self.assertEqual((cancel["type"], cancel["response_id"]), ("response.cancel", created["response"]["id"]))
        self.assertEqual(sum(frame["type"] == "response.create" for frame in self.frames), 1)

    async def test_event_mode_unbound_response_waits_for_id_before_auto_cancel(self):
        self.hold_response = True
        self.hold_created = True
        self.release_created = asyncio.Event()
        self.addCleanup(self.release_created.set)
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "response.create"}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "response.create")
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_started", "item_id": "speech-1"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.speech_started")
        self.assertFalse(any(frame["type"] == "response.cancel" for frame in self.frames))
        self.release_created.set()
        created = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual(created["type"], "response.created")
        cancel = await asyncio.wait_for(self.received.get(), 3)
        self.assertEqual((cancel["type"], cancel["response_id"]), ("response.cancel", created["response"]["id"]))

    async def test_event_mode_realtime_delta_wrong_response_closes(self):
        self.hold_response = True
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "response.create"}))
        await asyncio.wait_for(ws.recv(), 3)
        await self.upstream_socket.send(json.dumps({"type": "response.output_audio.delta", "response_id": "other", "delta": "AQID"}))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)

    async def test_event_mode_realtime_long_response_id_closes(self):
        self.response_id_override = "x" * 257
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "response.create"}))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)

    async def test_event_mode_realtime_control_item_id_closes(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await self.upstream_socket.send(json.dumps({"type": "conversation.item.created", "item": {"id": "bad\u0001id", "type": "message", "content": []}}))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)

    async def test_event_mode_slow_client_write_timeout_releases_permit(self):
        self.hold_response = True
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        sock.connect(("127.0.0.1", self.port))
        sock.setblocking(False)
        ws = await websockets.connect(self.uri(), sock=sock, additional_headers={"Authorization": "Bearer " + realtime_ws.CALLER}, compression=None, max_queue=1, proxy=None, close_timeout=1)
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "response.create"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "response.create")
        event = json.dumps({"type": "response.output_text.delta", "response_id": "response-1", "delta": "x" * 700_000})
        async def flood():
            try:
                for _ in range(256):
                    await self.upstream_socket.send(event)
            except ConnectionClosed:
                pass
        sender = asyncio.create_task(flood())
        started = asyncio.get_running_loop().time()
        try:
            await asyncio.wait_for(self.disconnected.get(), 30)
        finally:
            sender.cancel()
            await asyncio.gather(sender, return_exceptions=True)
        self.assertGreaterEqual(asyncio.get_running_loop().time() - started, 4)
        log_path = Path(self.temp.name) / "gateway.log"
        async def wait_timeout_log():
            while "realtime_client_closed" not in log_path.read_text():
                await asyncio.sleep(0.05)
        await asyncio.wait_for(wait_timeout_log(), 5)
        self.hold_response = False
        replacement = await self.connect()
        self.addAsyncCleanup(replacement.close)
        await self.initial(replacement)
        await replacement.send(json.dumps({"type": "response.create"}))
        self.assertEqual(json.loads(await asyncio.wait_for(replacement.recv(), 5))["type"], "response.created")
        self.assertEqual(json.loads(await asyncio.wait_for(replacement.recv(), 5))["type"], "response.done")

    async def test_event_mode_cancel_deadline_bounds_late_slow_write(self):
        self.hold_response = True
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        sock.connect(("127.0.0.1", self.port))
        sock.setblocking(False)
        ws = await websockets.connect(self.uri(), sock=sock, additional_headers={"Authorization": "Bearer " + realtime_ws.CALLER}, compression=None, max_queue=1, proxy=None, close_timeout=1)
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "response.create"}))
        created = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "response.create")
        started = asyncio.get_running_loop().time()
        await ws.send(json.dumps({"type": "response.cancel", "response_id": created["response"]["id"]}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "response.cancel")
        await asyncio.sleep(4)
        event = json.dumps({"type": "response.output_text.delta", "response_id": "response-1", "delta": "x" * 700_000})
        async def flood():
            try:
                for _ in range(128):
                    await self.upstream_socket.send(event)
            except ConnectionClosed:
                pass
        sender = asyncio.create_task(flood())
        try:
            await asyncio.wait_for(self.disconnected.get(), 3)
        finally:
            sender.cancel()
            await asyncio.gather(sender, return_exceptions=True)
        self.assertLess(asyncio.get_running_loop().time() - started, 6.5)
        self.hold_response = False
        replacement = await self.connect()
        self.addAsyncCleanup(replacement.close)
        await self.initial(replacement)
        await replacement.send(json.dumps({"type": "response.create"}))
        self.assertEqual(json.loads(await asyncio.wait_for(replacement.recv(), 5))["type"], "response.created")
        self.assertEqual(json.loads(await asyncio.wait_for(replacement.recv(), 5))["type"], "response.done")

    async def test_event_mode_cancel_releases_permit_before_locked_ledger(self):
        self.hold_response = True
        first = await self.connect()
        self.addAsyncCleanup(first.close)
        await self.initial(first)
        await first.send(json.dumps({"type": "response.create"}))
        created = json.loads(await asyncio.wait_for(first.recv(), 3))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "response.create")
        second = await self.connect()
        self.addAsyncCleanup(second.close)
        await self.initial(second)
        database = sqlite3.connect(Path(self.temp.name) / "usage.sqlite", timeout=2)
        self.addCleanup(database.close)
        database.execute("BEGIN IMMEDIATE")
        try:
            started = asyncio.get_running_loop().time()
            await first.send(json.dumps({"type": "response.cancel", "response_id": created["response"]["id"]}))
            with self.assertRaises(ConnectionClosed):
                await asyncio.wait_for(first.recv(), 7)
            self.assertLess(asyncio.get_running_loop().time() - started, 6.5)
            self.hold_response = False
            await second.send(json.dumps({"type": "response.create"}))
            self.assertEqual(json.loads(await asyncio.wait_for(second.recv(), 3))["type"], "response.created")
            self.assertEqual(json.loads(await asyncio.wait_for(second.recv(), 3))["type"], "response.done")
            self.assertEqual(sum(frame["type"] == "response.create" for frame in self.frames), 2)
        finally:
            database.rollback()

    async def test_event_mode_output_audio_limit_is_cumulative(self):
        self.hold_response = True
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "response.create"}))
        await asyncio.wait_for(ws.recv(), 3)
        chunk = base64.b64encode(bytes(512 * 1024)).decode()
        for _ in range(128):
            await self.upstream_socket.send(json.dumps({"type": "response.output_audio.delta", "response_id": "response-1", "delta": chunk}))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 5))["type"], "response.output_audio.delta")
        await self.upstream_socket.send(json.dumps({"type": "response.output_audio.delta", "response_id": "response-1", "delta": "AQID"}))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 5)

    async def test_event_mode_redis_unavailable_blocks_auto(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        self.stop_redis()
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_stopped", "item_id": "vad"}))
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.committed", "item_id": "vad"}))
        await asyncio.wait_for(ws.recv(), 3)
        await asyncio.wait_for(ws.recv(), 3)
        rejection = json.loads(await asyncio.wait_for(ws.recv(), 8))
        self.assertEqual(rejection["status"], 503)
        self.assertFalse(any(frame["type"] == "response.create" for frame in self.frames))

    async def test_event_mode_auto_blocks_revoked_model(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        path = self.gateway_config
        source = path.read_text().replace('models = ["voice", "grok", "text-only", "no-realtime"]', 'models = ["grok", "text-only", "no-realtime"]', 1)
        path.write_text(source)
        os.kill(self.proc.pid, signal.SIGHUP)
        def aliases():
            conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=2)
            try:
                conn.request("GET", "/v1/models", headers={"Authorization": "Bearer " + realtime_ws.CALLER})
                return [item["id"] for item in json.loads(conn.getresponse().read())["data"]]
            finally:
                conn.close()
        async def wait_revoked():
            while "voice" in await asyncio.to_thread(aliases):
                await asyncio.sleep(0.05)
        await asyncio.wait_for(wait_revoked(), 5)
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_stopped", "item_id": "vad"}))
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.committed", "item_id": "vad"}))
        await asyncio.wait_for(ws.recv(), 3)
        await asyncio.wait_for(ws.recv(), 3)
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        self.assertFalse(any(frame["type"] == "response.create" for frame in self.frames))

    async def test_event_mode_auto_blocks_disabled_account(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        path = self.gateway_config
        source = path.read_text().replace('a = "REALTIME_ACCOUNT"', 'a = { enabled = false, key_env = "REALTIME_ACCOUNT" }', 1)
        path.write_text(source)
        os.kill(self.proc.pid, signal.SIGHUP)
        log_path = Path(self.temp.name) / "gateway.log"
        async def wait_reloaded():
            while '"event":"accounts_reloaded"' not in log_path.read_text():
                await asyncio.sleep(0.05)
        await asyncio.wait_for(wait_reloaded(), 5)
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_stopped", "item_id": "vad"}))
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.committed", "item_id": "vad"}))
        await asyncio.wait_for(ws.recv(), 3)
        await asyncio.wait_for(ws.recv(), 3)
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        self.assertFalse(any(frame["type"] == "response.create" for frame in self.frames))

    async def test_event_mode_redis_two_nodes_auto_respects_active_permit(self):
        port = free_port()
        path = Path(self.temp.name) / "node2.toml"
        config = self.gateway_config.read_text().replace(f'listen = "127.0.0.1:{self.port}"', f'listen = "127.0.0.1:{port}"', 1)
        config = config.replace("usage.sqlite", "usage2.sqlite")
        path.write_text(config)
        log = open(Path(self.temp.name) / "gateway2.log", "w+")
        self.addCleanup(log.close)
        env = dict(self.gateway_env, SLUICE_CONFIG=str(path))
        node = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=log, stderr=log)
        def stop_node():
            if node.poll() is None:
                node.terminate()
                node.wait(timeout=3)
        self.addCleanup(stop_node)
        async def ready():
            while True:
                if node.poll() is not None:
                    log.flush()
                    log.seek(0)
                    self.fail("second gateway exited: " + log.read())
                try:
                    reader, writer = await asyncio.open_connection("127.0.0.1", port)
                    writer.write(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    await writer.drain()
                    result = await reader.read()
                    writer.close()
                    await writer.wait_closed()
                    if b" 200 " in result.split(b"\r\n", 1)[0]:
                        return
                except OSError:
                    pass
                await asyncio.sleep(0.05)
        await asyncio.wait_for(ready(), 10)
        self.hold_response = True
        first = await self.connect()
        self.addAsyncCleanup(first.close)
        await self.initial(first)
        await first.send(json.dumps({"type": "response.create"}))
        await asyncio.wait_for(first.recv(), 3)
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "response.create")
        second = await websockets.connect(f"ws://127.0.0.1:{port}/v1/realtime?model=voice", additional_headers={"Authorization": "Bearer " + realtime_ws.CALLER}, proxy=None)
        self.addAsyncCleanup(second.close)
        await self.initial(second)
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.speech_stopped", "item_id": "vad"}))
        await self.upstream_socket.send(json.dumps({"type": "input_audio_buffer.committed", "item_id": "vad"}))
        await asyncio.wait_for(second.recv(), 3)
        await asyncio.wait_for(second.recv(), 3)
        rejection = json.loads(await asyncio.wait_for(second.recv(), 3))
        self.assertEqual(rejection["status"], 429)
        self.assertEqual(sum(frame["type"] == "response.create" for frame in self.frames), 1)


class NativeAudio(AudioAdmission):
    async def assert_native_token_block(self, port):
        async def rejected_by_tokens():
            while True:
                try:
                    probe = await websockets.connect(f"ws://127.0.0.1:{port}/v1/realtime?model=voice", additional_headers={"Authorization": "Bearer " + realtime_ws.CALLER}, proxy=None, open_timeout=5, close_timeout=1)
                except InvalidStatus as error:
                    self.assertEqual(error.response.status_code, 429)
                    code = json.loads(error.response.body)["error"]["code"]
                    if code == "local_token_limit":
                        return
                    self.assertEqual(code, "local_concurrency_limit")
                    await asyncio.sleep(0.05)
                else:
                    await probe.close()
                    self.fail("unknown connection usage incorrectly released its Token reservation")
        await asyncio.wait_for(rejected_by_tokens(), 5)

    async def check_connection_reservation(self, distributed):
        port = await start_native_second_node(self) if distributed else self.port
        self.response_usages = [{"input_tokens": 2, "output_tokens": 3, "total_tokens": 5}, {"input_tokens": 0, "output_tokens": 0, "total_tokens": 5}]
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        for _ in range(2):
            await ws.send(json.dumps({"type": "response.create"}))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.done")
        await ws.close()
        await wait_partial_accounting(self, "team")
        await self.assert_native_token_block(port)

    async def test_native_usage_local_partial_unknown_keeps_reservation(self):
        await self.check_connection_reservation(False)

    async def test_native_usage_redis_partial_unknown_keeps_reservation(self):
        await self.check_connection_reservation(True)

    async def send_asr_activity(self, ws, actual_event=False):
        await self.initial(ws)
        if actual_event:
            event = {"type": "conversation.item.input_audio_transcription.completed", "item_id": "local-item", "transcript": "recognized text"}
            await self.upstream_socket.send(json.dumps(event))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], event["type"])
        else:
            update = {"type": "session.update", "session": {"input_audio_transcription": {"language": "en"}}}
            await ws.send(json.dumps(update))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "session.updated")
            await ws.send(json.dumps({"type": "input_audio_buffer.append", "audio": "AQID"}))
            await ws.send(json.dumps({"type": "input_audio_buffer.commit"}))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "input_audio_buffer.committed")
        await ws.send(json.dumps({"type": "response.create"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.done")
        await ws.close()

    async def test_native_usage_asr_budget_remains_unknown(self):
        ws = await self.connect(key=realtime_ws.BUDGET)
        self.addAsyncCleanup(ws.close)
        await self.send_asr_activity(ws)
        await wait_partial_accounting(self, "budget")
        with sqlite3.connect(Path(self.temp.name) / "usage.sqlite") as db:
            state = db.execute("SELECT state FROM budget_reservations WHERE caller='budget' ORDER BY rowid DESC LIMIT 1").fetchone()
        self.assertEqual(state, ("held",))

    async def test_native_usage_asr_configuration_retains_token_reservation(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.send_asr_activity(ws)
        await wait_partial_accounting(self, "team")
        await self.assert_native_token_block(self.port)

    async def test_native_usage_asr_event_retains_token_reservation(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.send_asr_activity(ws, actual_event=True)
        await wait_partial_accounting(self, "team")
        await self.assert_native_token_block(self.port)

    async def test_native_usage_opaque_ids_and_missing_status_are_forwarded(self):
        response_id = "opaque-response-" + "x" * 1000 + "\u0001"
        item_id = "opaque-item-" + "y" * 1000 + "\u0002"
        call_id = "opaque-call-" + "z" * 1000 + "\u0003"
        self.response_id_override = response_id
        self.terminal_status = None
        self.response_usages = [{"input_tokens": 0, "output_tokens": 0, "total_tokens": 0}]
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await self.initial(ws)
        await ws.send(json.dumps({"type": "response.create"}))
        created = json.loads(await asyncio.wait_for(ws.recv(), 3))
        done = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual(created["response"]["id"], response_id)
        self.assertEqual(done["response"]["id"], response_id)
        self.assertNotIn("status", done["response"])
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["type"], "response.create")
        await self.upstream_socket.send(json.dumps({"type": "conversation.item.created", "item": {"id": item_id, "type": "message", "content": []}}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["item"]["id"], item_id)
        await ws.send(json.dumps({"type": "conversation.item.retrieve", "item_id": item_id}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["item_id"], item_id)
        await self.upstream_socket.send(json.dumps({"type": "response.function_call_arguments.done", "call_id": call_id, "arguments": "{}"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["call_id"], call_id)
        await ws.send(json.dumps({"type": "conversation.item.create", "item": {"type": "function_call_output", "call_id": call_id, "output": "ok"}}))
        self.assertEqual((await asyncio.wait_for(self.received.get(), 3))["item"]["call_id"], call_id)
        await ws.close()
        async def unknown_row():
            while True:
                with sqlite3.connect(Path(self.temp.name) / "usage.sqlite") as db:
                    row = db.execute("SELECT prompt_tokens,completion_tokens,charge_json FROM usage_requests WHERE caller='team' ORDER BY rowid DESC LIMIT 1").fetchone()
                if row: return row
                await asyncio.sleep(0.05)
        row = await asyncio.wait_for(unknown_row(), 6)
        self.assertIsNone(row[0])
        self.assertTrue(row[2] is None or json.loads(row[2])["amount_micros"] is None)


class SteerAdmission(responses_ws.ResponsesWS):
    async def asyncTearDown(self):
        await assert_gateway_alive(self)

    async def provider(self, ws):
        self.provider_socket = ws
        self.handshakes.append((ws.request.path, ws.request.headers.get("Authorization")))
        await self.accepted.put(True)
        response = {"id": "raw-parent", "object": "response", "model": "responses-real", "status": "in_progress", "output": []}
        parent_started = False
        steer_count = 0
        try:
            async for raw in ws:
                frame = json.loads(raw)
                self.frames.append(frame)
                await self.received.put(frame)
                if frame["type"] == "response.create":
                    if not parent_started:
                        parent_started = True
                        await ws.send(json.dumps({"type": "response.created", "stream_id": "a", "response": response}))
                    else:
                        child = {**response, "id": "raw-child", "previous_response_id": "raw-parent"}
                        usage = {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}
                        await ws.send(json.dumps({"type": "response.created", "stream_id": "a", "response": child}))
                        await ws.send(json.dumps({"type": "response.completed", "stream_id": "a", "response": {**child, "status": "completed", "usage": usage}}))
                elif frame["type"] == "response.steer":
                    steer_count += 1
                    steer = {"id": f"steer-{steer_count}", "previous_response_id": "raw-parent"}
                    await ws.send(json.dumps({"type": "response.steer.accepted", "stream_id": "a", "steer": steer}))
                    usage = {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}
                    if getattr(self, "scenario", "") == "wrong_id":
                        await ws.send(json.dumps({"type": "response.steer.failed", "stream_id": "a", "steer": {**steer, "id": "wrong", "input": frame["input"]}, "error": {"type": "invalid_request_error", "code": "successor_creation_failed", "message": "failed"}}))
                        continue
                    if getattr(self, "scenario", "") == "malformed_failed":
                        await ws.send(json.dumps({"type": "response.steer.failed", "stream_id": "a", "steer": {**steer, "input": frame["input"]}, "error": {"code": "successor_creation_failed"}}))
                        continue
                    if getattr(self, "scenario", "") == "failed":
                        await ws.send(json.dumps({"type": "response.steer.failed", "stream_id": "a", "steer": {**steer, "input": frame["input"]}, "error": {"type": "invalid_request_error", "code": "successor_creation_failed", "message": "failed"}}))
                        continue
                    terminal = "response.completed" if getattr(self, "scenario", "") in ("pending", "pending_early", "approval", "tool_item") else "response.incomplete"
                    terminal_response = {**response, "status": terminal.removeprefix("response."), "usage": usage}
                    if getattr(self, "scenario", "") == "excess_required":
                        terminal_response["output"] = [{"id": f"item-{n}", "type": "function_call", "call_id": f"call-{n}", "name": "lookup", "arguments": "{}"} for n in range(257)]
                    if getattr(self, "scenario", "") in ("pending", "pending_incomplete", "pending_early", "tool_item"):
                        terminal_response["output"] = [{"id": "call-item", "type": "function_call", "call_id": "call-1", "name": "lookup", "arguments": "{}"}]
                    if getattr(self, "scenario", "") == "tool_item":
                        item = {"id": "call-item", "type": "function_call", "call_id": "call-1", "name": "lookup", "arguments": ""}
                        await ws.send(json.dumps({"type": "response.output_item.added", "stream_id": "a", "output_index": 0, "item": item}))
                        await ws.send(json.dumps({"type": "response.function_call_arguments.delta", "stream_id": "a", "item_id": "call-item", "output_index": 0, "delta": "{}"}))
                    if getattr(self, "scenario", "") == "approval":
                        terminal_response["output"] = [{"id": "approval-1", "type": "mcp_approval_request"}]
                    await ws.send(json.dumps({"type": terminal, "stream_id": "a", "response": terminal_response}))
                    if getattr(self, "scenario", "") == "pending_early":
                        continue
                    if getattr(self, "scenario", "") in ("pending", "pending_incomplete", "approval", "tool_item"):
                        required = [{"type": "mcp_approval_response", "approval_request_id": "approval-1"}] if self.scenario == "approval" else [{"type": "function_call_output", "call_id": "call-1", "name": "lookup"}]
                        await ws.send(json.dumps({"type": "response.steer.pending", "stream_id": "a", "steer": steer, "reason": "waiting_for_required_input", "required_input": required}))
                        continue
                    child = {**response, "id": "raw-child", "previous_response_id": "raw-parent"}
                    await ws.send(json.dumps({"type": "response.created", "stream_id": "a", "response": child}))
                    if getattr(self, "scenario", "") != "child_hold":
                        await ws.send(json.dumps({"type": "response.completed", "stream_id": "a", "response": {**child, "status": "completed", "usage": usage}}))
        except ConnectionClosed:
            pass

    async def test_event_mode_out_of_order_lanes(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        created = json.loads(await asyncio.wait_for(ws.recv(), 3))
        public_parent = created["response"]["id"]
        await ws.send(json.dumps({"type": "response.steer", "previous_response_id": public_parent, "input": "next"}))
        accepted = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual(accepted["type"], "response.steer.accepted")
        self.assertEqual(accepted["steer"]["previous_response_id"], public_parent)
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.incomplete")
        successor = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual(successor["type"], "response.created")
        self.assertEqual(successor["response"]["previous_response_id"], public_parent)
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.completed")
        self.assertEqual([frame["type"] for frame in self.frames], ["response.create", "response.steer"])

    async def test_event_mode_steer_busy_rejects_before_send(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        parent = json.loads(await asyncio.wait_for(ws.recv(), 3))["response"]["id"]
        await ws.send(json.dumps({"type": "response.steer", "previous_response_id": parent, "input": "next"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["status"], 429)
        self.assertEqual([frame["type"] for frame in self.frames], ["response.create"])

    async def test_event_mode_steer_two_failed_releases_reservation(self):
        self.scenario = "failed"
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        parent = json.loads(await asyncio.wait_for(ws.recv(), 3))["response"]["id"]
        steer = {"type": "response.steer", "previous_response_id": parent, "input": "next"}
        await ws.send(json.dumps(steer))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.steer.accepted")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.steer.failed")
        await ws.send(json.dumps(steer))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.steer.accepted")
        self.assertEqual(sum(frame["type"] == "response.steer" for frame in self.frames), 2)

    async def test_event_mode_steer_two_pending_explicit_reuses(self):
        self.scenario = "pending"
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        parent = json.loads(await asyncio.wait_for(ws.recv(), 3))["response"]["id"]
        await ws.send(json.dumps({"type": "response.steer", "previous_response_id": parent, "input": "next"}))
        for expected in ("response.steer.accepted", "response.completed", "response.steer.pending"):
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], expected)
        for bad_input in (None, "user only", [{"type": "function_call_output", "call_id": "wrong", "output": "x"}], [{"type": "function_call_output", "call_id": "call-1", "output": "x"}, {"type": "function_call_output", "call_id": "call-1", "output": "duplicate"}]):
            bad = self.frame("a", input=bad_input)
            bad["previous_response_id"] = parent
            await ws.send(json.dumps(bad))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["status"], 429)
            self.assertEqual(len(self.frames), 2)
        tool_result = [{"type": "function_call_output", "call_id": "call-1", "output": "tool-result"}]
        wrong_lane = self.frame("b", input=tool_result)
        wrong_lane["previous_response_id"] = parent
        await ws.send(json.dumps(wrong_lane))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["status"], 429)
        self.assertEqual(len(self.frames), 2)
        continuation = self.frame("a", input=tool_result)
        continuation["previous_response_id"] = parent
        await ws.send(json.dumps(continuation))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.completed")
        self.assertEqual([frame["type"] for frame in self.frames], ["response.create", "response.steer", "response.create"])
        self.assertNotEqual(self.frames[-1]["input"], "next")

    async def test_event_mode_steer_two_tool_result_before_pending(self):
        self.scenario = "pending_early"
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        parent = json.loads(await asyncio.wait_for(ws.recv(), 3))["response"]["id"]
        await ws.send(json.dumps({"type": "response.steer", "previous_response_id": parent, "input": "next"}))
        for expected in ("response.steer.accepted", "response.completed"):
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], expected)
        continuation = self.frame("a", input=[{"type": "function_call_output", "call_id": "call-1", "output": "done"}, {"role": "user", "content": "additional request"}])
        continuation["previous_response_id"] = parent
        await ws.send(json.dumps(continuation))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.completed")
        self.assertEqual([frame["type"] for frame in self.frames], ["response.create", "response.steer", "response.create"])

    async def test_event_mode_steer_two_matching_approval_reuses(self):
        self.scenario = "approval"
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        parent = json.loads(await asyncio.wait_for(ws.recv(), 3))["response"]["id"]
        await ws.send(json.dumps({"type": "response.steer", "previous_response_id": parent, "input": "next"}))
        for expected in ("response.steer.accepted", "response.completed", "response.steer.pending"):
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], expected)
        bad = self.frame("a", input=[{"type": "mcp_approval_response", "approval_request_id": "other", "approve": True}])
        bad["previous_response_id"] = parent
        await ws.send(json.dumps(bad))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["status"], 429)
        valid = self.frame("a", input=[{"type": "mcp_approval_response", "approval_request_id": "approval-1", "approve": True}])
        valid["previous_response_id"] = parent
        await ws.send(json.dumps(valid))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.completed")
        self.assertEqual([frame["type"] for frame in self.frames], ["response.create", "response.steer", "response.create"])

    async def test_event_mode_steer_two_parent_tool_item_before_pending(self):
        self.scenario = "tool_item"
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        parent = json.loads(await asyncio.wait_for(ws.recv(), 3))["response"]["id"]
        await ws.send(json.dumps({"type": "response.steer", "previous_response_id": parent, "input": "next"}))
        for expected in ("response.steer.accepted", "response.output_item.added", "response.function_call_arguments.delta", "response.completed", "response.steer.pending"):
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], expected)
        continuation = self.frame("a", input=[{"type": "function_call_output", "call_id": "call-1", "output": "done"}])
        continuation["previous_response_id"] = parent
        await ws.send(json.dumps(continuation))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.completed")

    async def test_event_mode_steer_two_wrong_id_closes(self):
        self.scenario = "wrong_id"
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        parent = json.loads(await asyncio.wait_for(ws.recv(), 3))["response"]["id"]
        await ws.send(json.dumps({"type": "response.steer", "previous_response_id": parent, "input": "next"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.steer.accepted")
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        self.assertEqual(sum(frame["type"] == "response.steer" for frame in self.frames), 1)

    async def test_event_mode_steer_two_excess_parts_rejected(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        parent = json.loads(await asyncio.wait_for(ws.recv(), 3))["response"]["id"]
        parts = [{"type": "input_text", "text": "x"} for _ in range(256)]
        await ws.send(json.dumps({"type": "response.steer", "previous_response_id": parent, "input": [{"role": "user", "content": parts}]}))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        self.assertEqual([frame["type"] for frame in self.frames], ["response.create"])

    async def test_event_mode_steer_two_excess_required_items_close(self):
        self.scenario = "excess_required"
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        parent = json.loads(await asyncio.wait_for(ws.recv(), 3))["response"]["id"]
        await ws.send(json.dumps({"type": "response.steer", "previous_response_id": parent, "input": "next"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.steer.accepted")
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        self.assertEqual([frame["type"] for frame in self.frames], ["response.create", "response.steer"])

    async def test_event_mode_redis_steer_unavailable_blocks_send(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        parent = json.loads(await asyncio.wait_for(ws.recv(), 3))["response"]["id"]
        self.stop_redis()
        await ws.send(json.dumps({"type": "response.steer", "previous_response_id": parent, "input": "next"}))
        rejection = json.loads(await asyncio.wait_for(ws.recv(), 8))
        self.assertEqual(rejection["status"], 503)
        self.assertEqual([frame["type"] for frame in self.frames], ["response.create"])

    async def test_event_mode_redis_steer_malformed_failed_retains_tokens(self):
        self.scenario = "malformed_failed"
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        parent = json.loads(await asyncio.wait_for(ws.recv(), 3))["response"]["id"]
        await ws.send(json.dumps({"type": "response.steer", "previous_response_id": parent, "input": "next"}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.steer.accepted")
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)
        second = await self.connect()
        self.addAsyncCleanup(second.close)
        await second.send(json.dumps(self.frame("b")))
        rejection = json.loads(await asyncio.wait_for(second.recv(), 5))
        self.assertEqual(rejection["status"], 429)
        self.assertEqual(rejection["error"]["kind"], "token")
        self.assertEqual([frame["type"] for frame in self.frames], ["response.create", "response.steer"])

    async def test_event_mode_redis_steer_pg_resource_lock_survives_parent_terminal(self):
        self.scenario = "pending_incomplete"
        port = free_port()
        path = Path(self.temp.name) / "node2.toml"
        path.write_text(self.gateway_config.read_text().replace(f'listen = "127.0.0.1:{self.port}"', f'listen = "127.0.0.1:{port}"', 1))
        log = open(Path(self.temp.name) / "gateway2.log", "w+")
        self.addCleanup(log.close)
        env = dict(self.gateway_env, SLUICE_CONFIG=str(path))
        node = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=log, stderr=log)
        def stop_node():
            if node.poll() is None:
                node.terminate()
                node.wait(timeout=3)
        self.addCleanup(stop_node)
        async def ready():
            while True:
                if node.poll() is not None:
                    log.flush()
                    log.seek(0)
                    self.fail("second gateway exited: " + log.read())
                try:
                    reader, writer = await asyncio.open_connection("127.0.0.1", port)
                    writer.write(b"GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    await writer.drain()
                    result = await reader.read()
                    writer.close()
                    await writer.wait_closed()
                    if b" 200 " in result.split(b"\r\n", 1)[0]:
                        return
                except OSError:
                    pass
                await asyncio.sleep(0.05)
        await asyncio.wait_for(ready(), 15)
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a", store=True)))
        parent = json.loads(await asyncio.wait_for(ws.recv(), 5))["response"]["id"]
        await ws.send(json.dumps({"type": "response.steer", "previous_response_id": parent, "input": "next"}))
        for expected in ("response.steer.accepted", "response.incomplete", "response.steer.pending"):
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 5))["type"], expected)
        def delete_parent():
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
            try:
                conn.request("DELETE", "/v1/responses/" + parent, headers={"Authorization": "Bearer " + responses_ws.CALLER})
                reply = conn.getresponse()
                return reply.status, reply.read()
            finally:
                conn.close()
        deletion = asyncio.create_task(asyncio.to_thread(delete_parent))
        await asyncio.sleep(0.4)
        self.assertFalse(deletion.done(), "other node must wait on parent resource lease")
        self.assertFalse(any(call[0] == "DELETE" for call in self.http_calls))
        continuation = self.frame("a", input=[{"type": "function_call_output", "call_id": "call-1", "output": "tool-result"}], store=True)
        continuation["previous_response_id"] = parent
        await ws.send(json.dumps(continuation))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 5))["type"], "response.created")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 5))["type"], "response.completed")
        status, body = await asyncio.wait_for(deletion, 8)
        self.assertEqual(status, 200, body)
        self.assertEqual(sum(call[0] == "DELETE" for call in self.http_calls), 1)
        self.assertEqual([frame["type"] for frame in self.frames], ["response.create", "response.steer", "response.create"])

    async def test_event_mode_redis_steer_pg_lost_resource_lease_closes(self):
        self.scenario = "pending_incomplete"
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a", store=True)))
        parent = json.loads(await asyncio.wait_for(ws.recv(), 5))["response"]["id"]
        await ws.send(json.dumps({"type": "response.steer", "previous_response_id": parent, "input": "next"}))
        for expected in ("response.steer.accepted", "response.incomplete", "response.steer.pending"):
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 5))["type"], expected)
        redis_cli = shutil.which("redis-cli") or "/opt/homebrew/bin/redis-cli"
        prefix = [redis_cli, "-h", "127.0.0.1", "-p", str(self.redis_port), "--raw"]
        keys = await asyncio.to_thread(subprocess.check_output, [*prefix, "--scan", "--pattern", "sluice:*:managed-resource:*:lease"], text=True, timeout=3)
        leases = keys.splitlines()
        self.assertEqual(len(leases), 1)
        expired = await asyncio.to_thread(subprocess.check_output, [*prefix, "PEXPIRE", leases[0], "0"], text=True, timeout=3)
        self.assertEqual(expired.strip(), "1")
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 15)
        continuation = self.frame("a", input="tool-result", store=True)
        continuation["previous_response_id"] = parent
        with self.assertRaises(ConnectionClosed):
            await ws.send(json.dumps(continuation))
        log_path = Path(self.temp.name) / "gateway.log"
        self.assertIn("resource_lease_unavailable", log_path.read_text())
        self.assertEqual([frame["type"] for frame in self.frames], ["response.create", "response.steer"])

    async def test_event_mode_steer_two_unregistered_item_delta_closes(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        await asyncio.wait_for(ws.recv(), 3)
        await self.provider_socket.send(json.dumps({"type": "response.output_text.delta", "stream_id": "a", "item_id": "unannounced-item", "delta": "x"}))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)

    async def test_event_mode_steer_two_delta_without_item_closes(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        await asyncio.wait_for(ws.recv(), 3)
        await self.provider_socket.send(json.dumps({"type": "response.output_text.delta", "stream_id": "a", "delta": "unbound"}))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)

    async def test_event_mode_steer_two_old_parent_delta_closes(self):
        self.scenario = "child_hold"
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        parent = json.loads(await asyncio.wait_for(ws.recv(), 3))["response"]["id"]
        await ws.send(json.dumps({"type": "response.steer", "previous_response_id": parent, "input": "next"}))
        for expected in ("response.steer.accepted", "response.incomplete", "response.created"):
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], expected)
        await self.provider_socket.send(json.dumps({"type": "response.output_text.delta", "stream_id": "a", "response_id": "raw-parent", "item_id": "old", "delta": "x"}))
        with self.assertRaises(ConnectionClosed):
            await asyncio.wait_for(ws.recv(), 3)


class SteerCapacity(responses_ws.ResponsesWS):
    async def asyncTearDown(self):
        await assert_gateway_alive(self)

    async def provider(self, ws):
        self.provider_socket = ws
        self.parents = {}
        self.submissions = {}
        try:
            async for raw in ws:
                frame = json.loads(raw)
                self.frames.append(frame)
                if frame["type"] == "response.create":
                    lane = frame["stream_id"]
                    raw_id = "raw-" + lane
                    self.parents[raw_id] = lane
                    response = {"id": raw_id, "object": "response", "model": "responses-real", "status": "in_progress", "output": []}
                    await ws.send(json.dumps({"type": "response.created", "stream_id": lane, "response": response}))
                elif frame["type"] == "response.steer":
                    parent = frame["previous_response_id"]
                    lane = self.parents[parent]
                    steer = {"id": "steer-" + lane, "previous_response_id": parent, "input": frame["input"]}
                    self.submissions[lane] = steer
                    await ws.send(json.dumps({"type": "response.steer.accepted", "stream_id": lane, "steer": {k: v for k, v in steer.items() if k != "input"}}))
        except ConnectionClosed:
            pass

    async def parents_for(self, ws, count):
        result = []
        for n in range(count):
            await ws.send(json.dumps(self.frame(f"lane-{n}")))
            event = json.loads(await asyncio.wait_for(ws.recv(), 5))
            self.assertEqual(event["type"], "response.created")
            result.append(event["response"]["id"])
        return result

    async def steer(self, ws, parent, content):
        await ws.send(json.dumps({"type": "response.steer", "previous_response_id": parent, "input": content}))
        return json.loads(await asyncio.wait_for(ws.recv(), 8))

    async def fail(self, ws, lane):
        steer = self.submissions[lane]
        await self.provider_socket.send(json.dumps({"type": "response.steer.failed", "stream_id": lane, "steer": steer, "error": {"type": "invalid_request_error", "code": "successor_creation_failed", "message": "failed"}}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 5))["type"], "response.steer.failed")

    async def test_event_mode_steer_capacity_count_and_release(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        parents = await self.parents_for(ws, 18)
        for parent in parents[:16]:
            self.assertEqual((await self.steer(ws, parent, "x"))["type"], "response.steer.accepted")
        before = sum(frame["type"] == "response.steer" for frame in self.frames)
        log = Path(self.temp.name) / "gateway.log"
        admissions = log.read_text().count("websocket_event_admission_started")
        self.assertEqual((await self.steer(ws, parents[16], "x"))["error"]["code"], "responses_ws_steer_capacity")
        self.assertEqual(sum(frame["type"] == "response.steer" for frame in self.frames), before)
        self.assertEqual(log.read_text().count("websocket_event_admission_started"), admissions)
        await self.fail(ws, "lane-0")
        self.assertEqual((await self.steer(ws, parents[16], "x"))["type"], "response.steer.accepted")
        self.assertEqual(sum(frame["type"] == "response.steer" for frame in self.frames), 17)
        response = {"id": "raw-lane-1", "model": "responses-real", "status": "incomplete", "output": [], "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}}
        await self.provider_socket.send(json.dumps({"type": "response.incomplete", "stream_id": "lane-1", "response": response}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 5))["type"], "response.incomplete")
        child = {**response, "id": "raw-child-1", "previous_response_id": "raw-lane-1", "status": "in_progress"}
        await self.provider_socket.send(json.dumps({"type": "response.created", "stream_id": "lane-1", "response": child}))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 5))["type"], "response.created")
        self.assertEqual((await self.steer(ws, parents[17], "x"))["type"], "response.steer.accepted")
        self.assertEqual(sum(frame["type"] == "response.steer" for frame in self.frames), 18)

    async def test_event_mode_steer_capacity_bytes_and_release(self):
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        parents = await self.parents_for(ws, 5)
        content = "x" * 1_048_000
        for parent in parents[:4]:
            self.assertEqual((await self.steer(ws, parent, content))["type"], "response.steer.accepted")
        before = len(self.frames)
        log = Path(self.temp.name) / "gateway.log"
        admissions = log.read_text().count("websocket_event_admission_started")
        self.assertEqual((await self.steer(ws, parents[4], "x" * 3000))["error"]["code"], "responses_ws_steer_capacity")
        self.assertEqual(len(self.frames), before)
        self.assertEqual(log.read_text().count("websocket_event_admission_started"), admissions)
        await self.fail(ws, "lane-0")
        self.assertEqual((await self.steer(ws, parents[4], "x" * 3000))["type"], "response.steer.accepted")
        self.assertEqual(len(self.frames), before + 1)


class ResponsesUsage(responses_ws.ResponsesWS):
    async def asyncTearDown(self):
        await assert_gateway_alive(self)

    async def provider(self, ws):
        count = 0
        try:
            async for raw in ws:
                frame = json.loads(raw)
                self.frames.append(frame)
                count += 1
                lane = frame["stream_id"]
                response = {"id": f"usage-{count}", "object": "response", "model": "responses-real", "status": "in_progress", "output": []}
                await ws.send(json.dumps({"type": "response.created", "stream_id": lane, "response": response}))
                output = self.first_output if count == 1 and hasattr(self, "first_output") else []
                await ws.send(json.dumps({"type": "response.completed", "stream_id": lane, "response": {**response, "status": "completed", "output": output, "usage": self.response_usages[count - 1]}}))
        except ConnectionClosed:
            pass

    async def check_bad_usage(self, invalid):
        self.response_usages = [{"input_tokens": 2, "output_tokens": 3, "total_tokens": 5}, invalid]
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        for _ in range(2):
            await ws.send(json.dumps(self.frame("a")))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.completed")
        before = len(self.frames)
        await ws.send(json.dumps(self.frame("a")))
        rejection = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual((rejection["status"], rejection["error"]["kind"]), (429, "token"))
        self.assertEqual(len(self.frames), before)
        await ws.close()
        async def accounting():
            while True:
                with sqlite3.connect(Path(self.temp.name) / "usage.sqlite") as db:
                    row = db.execute("SELECT prompt_tokens, completion_tokens, charge_json FROM usage_requests WHERE caller='a' ORDER BY rowid DESC LIMIT 1").fetchone()
                    held = db.execute("SELECT state FROM budget_reservations WHERE caller='a' ORDER BY rowid DESC LIMIT 1").fetchone()
                if row and held:
                    return row, held
                await asyncio.sleep(0.05)
        row, held = await asyncio.wait_for(accounting(), 5)
        self.assertEqual(row[:2], (2, 3))
        self.assertTrue(row[2] is None or json.loads(row[2])["amount_micros"] is None)
        self.assertEqual(held[0], "held")

    async def test_event_mode_usage_contradictory_total_preserves_reservations(self):
        await self.check_bad_usage({"input_tokens": 0, "output_tokens": 0, "total_tokens": 5})

    async def test_event_mode_usage_overflow_preserves_reservations(self):
        await self.check_bad_usage({"input_tokens": 9223372036854775807, "output_tokens": 1})

    async def test_event_mode_usage_cached_exceeds_input_preserves_reservations(self):
        await self.check_bad_usage({"input_tokens": 2, "output_tokens": 0, "total_tokens": 2, "input_tokens_details": {"cached_tokens": 3}})

    async def test_event_mode_usage_cache_write_exceeds_input_preserves_reservations(self):
        await self.check_bad_usage({"input_tokens": 2, "output_tokens": 0, "total_tokens": 2, "cache_write_input_tokens": 3})

    async def test_event_mode_usage_missing_total_is_derived(self):
        self.response_usages = [{"input_tokens": 0, "output_tokens": 0}, {"input_tokens": 2, "output_tokens": 3, "total_tokens": 5}]
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        for _ in range(2):
            await ws.send(json.dumps(self.frame("a")))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.completed")
        self.assertEqual(len(self.frames), 2)


class NativeResponsesUsage(ResponsesUsage):
    async def check_connection_reservation(self, distributed):
        port = await start_native_second_node(self) if distributed else self.port
        self.response_usages = [{"input_tokens": 2, "output_tokens": 3, "total_tokens": 5}, {"input_tokens": 0, "output_tokens": 0, "total_tokens": 5}]
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        for _ in range(2):
            await ws.send(json.dumps(self.frame("a")))
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
            self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.completed")
        await ws.close()
        await wait_partial_accounting(self, "a")
        before = len(self.frames)
        async def rejected_by_tokens():
            while True:
                probe = await websockets.connect(f"ws://127.0.0.1:{port}/v1/responses", additional_headers={"Authorization": "Bearer " + responses_ws.CALLER}, proxy=None, open_timeout=5, close_timeout=1)
                try:
                    await probe.send(json.dumps(self.frame("b")))
                    event = json.loads(await asyncio.wait_for(probe.recv(), 3))
                    self.assertEqual(event["type"], "error")
                    self.assertEqual(event["status"], 429)
                    code = event["error"]["code"]
                    if code == "local_token_limit":
                        return
                    self.assertEqual(code, "local_concurrency_limit")
                finally:
                    await probe.close()
                await asyncio.sleep(0.05)
        await asyncio.wait_for(rejected_by_tokens(), 5)
        self.assertEqual(len(self.frames), before)

    async def test_native_usage_local_partial_unknown_keeps_reservation(self):
        await self.check_connection_reservation(False)

    async def test_native_usage_redis_partial_unknown_keeps_reservation(self):
        await self.check_connection_reservation(True)

    async def test_native_usage_many_tool_items_and_opaque_approval_reference(self):
        approval_id = "approval-" + "x" * 1000 + "\u0001"
        self.response_usages = [{"input_tokens": 2, "output_tokens": 3, "total_tokens": 5}] * 2
        self.first_output = [{"id": f"item-{n}", "type": "function_call", "call_id": f"call-{n}", "name": "lookup", "arguments": "{}"} for n in range(300)]
        self.first_output.append({"type": "mcp_approval_request", "id": approval_id})
        ws = await self.connect()
        self.addAsyncCleanup(ws.close)
        await ws.send(json.dumps(self.frame("a")))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        completed = json.loads(await asyncio.wait_for(ws.recv(), 3))
        self.assertEqual(completed["type"], "response.completed")
        self.assertEqual(len(completed["response"]["output"]), 301)
        self.assertEqual(completed["response"]["output"][-1]["id"], approval_id)
        continuation = self.frame("a", input=[{"type": "function_call_output", "call_id": "call-0", "output": "done"}, {"type": "mcp_approval_response", "approval_request_id": approval_id, "approve": True}])
        await ws.send(json.dumps(continuation))
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.created")
        self.assertEqual(json.loads(await asyncio.wait_for(ws.recv(), 3))["type"], "response.completed")
        self.assertEqual(self.frames[-1]["input"][1]["approval_request_id"], approval_id)


class LeaseDeadlineProof(unittest.TestCase):
    def test_session_lifetime_fits_token_lease_and_starts_before_admission(self):
        realtime = (ROOT / "src/realtime_transport.rs").read_text()
        responses = (ROOT / "src/responses_ws_transport.rs").read_text()
        distributed = (ROOT / "src/distributed_traffic.rs").read_text()
        audit = (ROOT / "src/audit.rs").read_text()
        ttl = int(re.search(r"local ttl = (\d+)", distributed).group(1))
        rt_seconds = int(re.search(r"const MAX_SESSION: Duration = Duration::from_secs\((\d+) \* 60\)", realtime).group(1)) * 60
        ws_seconds = int(re.search(r"const TOTAL: Duration = Duration::from_secs\((\d+) \* 60\)", responses).group(1)) * 60
        rt_write = int(re.search(r"const WRITE_TIMEOUT: Duration = Duration::from_secs\((\d+)\)", realtime).group(1))
        ws_write = int(re.search(r"const TIMEOUT: Duration = Duration::from_secs\((\d+)\)", responses).group(1))
        self.assertIn("Duration::from_secs(6), pending", audit)
        self.assertLess(max(rt_seconds + rt_write, ws_seconds + ws_write) * 1000 + 6500, ttl)
        rt = realtime[realtime.index("pub async fn relay("):]
        ws = responses[responses.index("pub async fn relay("):]
        self.assertLess(rt.index("let end = Instant::now() + MAX_SESSION"), rt.index("admit_websocket_event("))
        self.assertLess(ws.index("let deadline = Instant::now() + TOTAL"), ws.index("admit_websocket_event("))
        self.assertIn("Instant::now() >= phase_deadline", rt)
        self.assertIn("Instant::now() >= deadline", ws)
        self.assertIn("deadline_wait(phase_deadline(end,cancel_deadline,audio_ack_deadline,vad_deadline), upstream.send", rt)
        self.assertIn("deadline_wait(deadline,upstream.send", ws)


def load_tests(loader, tests, pattern):
    suite = unittest.TestSuite()
    for cls in (AudioAdmission, NativeAudio, SteerAdmission, SteerCapacity, ResponsesUsage, NativeResponsesUsage, LeaseDeadlineProof):
        for name in vars(cls):
            if name.startswith("test_"):
                suite.addTest(cls(name))
    return suite


if __name__ == "__main__":
    unittest.main()
