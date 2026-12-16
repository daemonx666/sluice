"""Disabling a relay user closes their open Realtime connection before the next
client event reaches the upstream, and their key stops working over HTTP.
Needs the websockets package (the SDK virtual environment in the README).

Build first. Every credential, key, identity and database here is a synthetic test value.
"""
import json
import threading
import unittest

import admin_api as fixture
import relay_users


class RelayRealtime(relay_users.RelayUsers):
    test_operator_created_user_calls_within_group_wallet_and_limits = None

    def test_disabling_a_user_closes_their_realtime_connection(self):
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
        threading.Thread(target=mock.serve_forever, daemon=True).start()
        self.addCleanup(mock.shutdown)
        self.stop_process()
        original = f"http://127.0.0.1:{self.server.server_address[1]}/v1"
        self.assertIn(original, self.base_config)
        self.base_config = self.base_config.replace(original, f"http://127.0.0.1:{mock.socket.getsockname()[1]}/v1")
        self.assertIn('protocols = ["chat_completions"]', self.base_config)
        self.base_config = self.base_config.replace('protocols = ["chat_completions"]',
                                                    'protocols = ["chat_completions", "realtime"]')
        self.start_process()

        user = self.admin("POST", "/admin/v1/users", {"username": "voice"}, expect=201)
        caller = user["caller"]
        session = self.signup(caller)
        status, _, raw = self.http("POST", "/v1/auth/keys", {"caller": caller, "label": "voice"}, session)
        self.assertEqual(status, 201, raw)
        key = json.loads(raw)["key"]
        self.admin("POST", "/admin/v1/wallet/adjustments",
                   {"caller": caller, "reference": "relay-voice-topup", "delta_micros": 5_000_000})

        with connect(f"ws://127.0.0.1:{self.port}/v1/realtime?model=chat",
                     additional_headers={"Authorization": "Bearer " + key}, proxy=None,
                     open_timeout=5, close_timeout=2) as ws:
            self.assertEqual(json.loads(ws.recv(timeout=5))["type"], "session.created")
            self.assertTrue(connected.wait(1))
            current = self.admin("GET", f"/admin/v1/users/{caller}", key=fixture.VIEWER)
            self.admin("PATCH", f"/admin/v1/users/{caller}",
                       {"expected_revision": current["revision"], "status": "disabled"})
            ws.send(json.dumps({"type": "response.create"}))
            with self.assertRaises(ConnectionClosed):
                while True:
                    ws.recv(timeout=5)
        self.assertTrue(disconnected.wait(5))
        self.assertEqual(frames, [], "an event from a disabled user reached the upstream")
        self.assertEqual(self.call(key)[0], 401)


if __name__ == "__main__":
    unittest.main()
