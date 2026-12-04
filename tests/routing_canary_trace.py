"""Local canary and trace acceptance. Build first: python3 tests/routing_canary_trace.py"""
import http.client
import json
import unittest

from admin_api import AdminAPI, OPERATOR
from usage_persistence import CALLER_A, CALLER_B, PROMPT, Upstream, UsagePersistence
from gateway_e2e import free_port


class CanaryTrace(unittest.TestCase):
    setUp = UsagePersistence.setUp
    stop_server = UsagePersistence.stop_server
    stop_process = UsagePersistence.stop_process
    request = UsagePersistence.request
    admin = AdminAPI.admin
    status = AdminAPI.status

    def start_process(self):
        if not hasattr(self, "canary_fixture"):
            source = self.path.read_text().replace(
                'chat = [{ upstream = "provider", model = "real-model" }]',
                'chat = [{ upstream = "provider", model = "real-model" }, '
                '{ upstream = "provider", model = "canary-model" }]')
            source = source.replace('[callers.a]', '[upstreams.provider.models.canary-model]\n'
                                    'protocols = ["chat_completions"]\ninputs = ["text"]\n'
                                    'tools = true\nstreaming = true\n[callers.a]')
            if self._testMethodName.startswith("test_session_connect_failure"):
                shared = self._testMethodName == "test_session_connect_failure_shared_group"
                group = ', context_group = "shared"' if shared else ''
                source = source.replace('model = "real-model" }', 'model = "real-model"' + group + ' }', 1)
                source = source.replace('upstream = "provider", model = "canary-model" }',
                                        'upstream = "unavailable", model = "canary-model"' + group + ' }', 1)
                source += f'''\n[upstreams.unavailable]
base_url = "http://127.0.0.1:{free_port()}/v1"
accounts = {{ a = "USAGE_ACCOUNT_A" }}
[upstreams.unavailable.models.canary-model]
protocols = ["chat_completions"]
inputs = ["text"]
tools = true
streaming = true
'''
            self.path.write_text(source)
            self.canary_fixture = True
            original = Upstream.do_POST
            def capture(handler):
                with handler.server.lock:
                    if not hasattr(handler.server, "traceparents"):
                        handler.server.traceparents = []
                    handler.server.traceparents.append(handler.headers.get("traceparent"))
                return original(handler)
            Upstream.do_POST = capture
            self.addCleanup(setattr, Upstream, "do_POST", original)
        AdminAPI.start_process(self)

    def chat_with(self, key=CALLER_A, session=None, traceparent=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = {"Authorization": "Bearer " + key, "Content-Type": "application/json"}
        if session:
            headers["X-Sluice-Session"] = session
        if traceparent:
            headers["traceparent"] = traceparent
        body = json.dumps({"model": "chat", "messages": [{"role": "user", "content": PROMPT}]})
        try:
            conn.request("POST", "/v1/chat/completions", body, headers)
            response = conn.getresponse()
            return response.status, dict((k.lower(), v) for k, v in response.getheaders()), response.read()
        finally:
            conn.close()

    def test_live_apply_rollback_session_and_trace(self):
        before = self.status()
        status, _, raw = self.chat_with(session="existing-stable")
        self.assertEqual(status, 200, raw)
        source = self.path.read_text()
        changed = source.replace('model = "canary-model" }',
            'model = "canary-model", canary = { percent = 100, keys = ["caller:a"] } }')
        self.assertNotEqual(source, changed)
        result, _, raw = self.admin("POST", "/admin/v1/config/apply",
                                    {"revision": before["revision"], "toml": changed}, OPERATOR)
        self.assertEqual(result, 200, raw)
        self.assertFalse(json.loads(raw)["restart_required"])
        current = self.status()
        self.assertEqual(current["canaries"]["chat"][1]["percent"], 100)
        self.chat_with(session="existing-stable")
        self.assertEqual(self.server.calls[-1][2]["model"], "real-model")
        trace_id = "12345678901234567890123456789012"
        status, headers, raw = self.chat_with(session="sticky", traceparent=f"00-{trace_id}-1234567890123456-01")
        self.assertEqual(status, 200, raw)
        self.assertEqual(headers["x-trace-id"], trace_id)
        self.assertEqual(self.server.calls[-1][2]["model"], "canary-model")
        self.assertRegex(self.server.traceparents[-1], rf"^00-{trace_id}-[0-9a-f]{{16}}-01$")
        self.chat_with(key=CALLER_B, session="other")
        self.assertEqual(self.server.calls[-1][2]["model"], "real-model")
        result, _, raw = self.admin("POST", "/admin/v1/config/rollback", {"revision": current["revision"]}, OPERATOR)
        self.assertEqual(result, 200, raw)
        self.chat_with(session="sticky")
        self.assertEqual(self.server.calls[-1][2]["model"], "canary-model")
        self.chat_with(session="new")
        self.assertEqual(self.server.calls[-1][2]["model"], "real-model")
        self.log.flush()
        self.log.seek(0)
        logs = self.log.read()
        self.assertIn(trace_id, logs)
        self.assertIn("trace_attempt_completed", logs)
        self.assertNotIn(CALLER_A, logs)
        self.assertNotIn(PROMPT, logs)

    def check_connect_failure(self, shared):
        current = self.status()
        source = self.path.read_text()
        marker = 'model = "canary-model"' + (', context_group = "shared"' if shared else '') + ' }'
        replacement = marker[:-2] + ', canary = { percent = 100 } }'
        changed = source.replace(marker, replacement, 1)
        self.assertNotEqual(changed, source)
        result, _, raw = self.admin("POST", "/admin/v1/config/apply",
                                    {"revision": current["revision"], "toml": changed}, OPERATOR)
        self.assertEqual(result, 200, raw)
        trace_id = "12345678901234567890123456789012"
        status, _, raw = self.chat_with(session="new-session", traceparent=f"00-{trace_id}-1234567890123456-01")
        self.assertEqual(status, 200 if shared else 503, raw)
        if shared:
            self.assertEqual(self.server.calls[-1][2]["model"], "real-model")
            self.log.flush()
            self.log.seek(0)
            rows = [json.loads(line) for line in self.log.read().splitlines()]
            starts = [row["fields"] for row in rows if row.get("fields", {}).get("event") == "trace_attempt_started" and row["fields"].get("trace_id") == trace_id]
            self.assertEqual(len(starts), 2)
            self.assertNotEqual(starts[0]["span_id"], starts[1]["span_id"])
            self.assertEqual(self.server.traceparents[-1].split("-")[2], starts[1]["span_id"])

    def test_session_connect_failure_shared_group(self):
        self.check_connect_failure(True)

    def test_session_connect_failure_without_shared_group(self):
        self.check_connect_failure(False)

    def test_unknown_action_keeps_trace(self):
        trace_id = "12345678901234567890123456789012"
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        conn.request("POST", "/v1beta/models/chat:invalid", headers={"traceparent": f"00-{trace_id}-1234567890123456-01"})
        response = conn.getresponse()
        self.assertEqual(response.status, 404)
        self.assertEqual(response.getheader("x-trace-id"), trace_id)
        response.read()
        conn.close()
        self.log.flush()
        self.log.seek(0)
        rows = [json.loads(line)["fields"] for line in self.log.read().splitlines()]
        completed = [row for row in rows if row.get("outcome") == "unknown_model_operation"]
        self.assertEqual(completed[-1]["trace_id"], trace_id)


if __name__ == "__main__":
    unittest.main()
