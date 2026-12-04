"""Local OTLP acceptance tests. Build first: python3 tests/telemetry.py"""
import http.client
import asyncio
import concurrent.futures
import re
import json
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import gateway_e2e as fixture
import realtime_ws
import responses_ws
import response_cache
import usage_persistence
import websockets
from websockets.exceptions import InvalidStatus


class Collector(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        with self.server.lock:
            self.server.requests.append((self.path, dict(self.headers), raw, time.monotonic()))
            status, body, headers = self.server.responses.pop(0) if self.server.responses else (200, b"{}", {})
        if self.server.hold.is_set():
            self.server.release.wait(15)
        self.send_response(status)
        for key, value in headers.items():
            self.send_header(key, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass


class Telemetry(fixture.GatewayFixture):
    def setUp(self):
        self.collector = ThreadingHTTPServer(("127.0.0.1", 0), Collector)
        self.collector.daemon_threads = True
        self.collector.lock = threading.Lock()
        self.collector.requests = []
        self.collector.responses = []
        self.collector.hold = threading.Event()
        self.collector.release = threading.Event()
        threading.Thread(target=self.collector.serve_forever, daemon=True).start()
        self.addCleanup(self.collector.server_close)
        self.addCleanup(self.collector.shutdown)
        super().setUp()

    def configure(self, config, _):
        ratio = 0.0 if self._testMethodName == "test_sampling_zero_and_remote_parent" else 1.0
        return config + f'''\n[management.admins.viewer]
role = "viewer"
key_env = "TEST_UPSTREAM_C"
[telemetry.otlp]
endpoint = "http://127.0.0.1:{self.collector.server_address[1]}/v1/traces"
root_sample_ratio = {ratio}
[telemetry.otlp.egress]
allowed_hosts = ["127.0.0.1"]
allow_private = true
allow_http = true
'''

    def spans(self, trace_id, minimum=3):
        end = time.monotonic() + 5
        spans = []
        while time.monotonic() < end:
            with self.collector.lock:
                requests = list(self.collector.requests)
            spans = [span for _, _, raw, _ in requests for resource in json.loads(raw)["resourceSpans"]
                     for scope in resource["scopeSpans"] for span in scope["spans"]
                     if span["traceId"] == trace_id]
            if len(spans) >= minimum:
                break
            time.sleep(0.05)
        return spans

    def test_schema_parent_attempts_and_private_data(self):
        self.state["actions"]["a"] = "account429"
        trace_id = "12345678901234567890123456789012"
        headers = {"traceparent": f"00-{trace_id}-1234567890123456-01", "tracestate": "vendor=one,other=two"}
        status, _, _ = self.request("POST", "/v1/chat/completions", {"model": "team-chat", "messages": [{"role": "user", "content": fixture.PROMPT}]}, headers=headers)
        self.assertEqual(status, 200)
        spans = self.spans(trace_id, 4)
        self.assertEqual(len(spans), 4)
        server = next(s for s in spans if s["kind"] == 2)
        internal = next(s for s in spans if s["kind"] == 1)
        clients = [s for s in spans if s["kind"] == 3]
        self.assertEqual(server["parentSpanId"], "1234567890123456")
        self.assertEqual(internal["parentSpanId"], server["spanId"])
        self.assertEqual(len(clients), 2)
        by_status = {next(a["value"]["stringValue"] for a in c["attributes"] if a["key"] == "status"): c for c in clients}
        self.assertEqual(by_status["429"]["status"]["code"], 2)
        self.assertNotIn("status", by_status["200"])
        self.assertNotIn("status", server)
        self.assertNotIn("status", internal)
        self.assertTrue(all(c["parentSpanId"] == internal["spanId"] for c in clients))
        self.assertEqual({c["spanId"] for c in clients}, {h["traceparent"].split("-")[2] for h in self.state["headers"]})
        self.assertTrue(all(s["traceState"] == "vendor=one,other=two" for s in spans))
        self.assertTrue(all(h["tracestate"] == "vendor=one,other=two" for h in self.state["headers"]))
        for s in spans:
            self.assertEqual(s["flags"], 1)
            self.assertEqual(len(s["spanId"]), 16)
            self.assertLessEqual(int(s["startTimeUnixNano"]), int(s["endTimeUnixNano"]))
            self.assertEqual(len(s["attributes"]), len({a["key"] for a in s["attributes"]}))
        raw = json.dumps(spans)
        for secret in (fixture.PROMPT, fixture.CALLER, "local-upstream-a", "private-upstream-error"):
            self.assertNotIn(secret, raw)
        with self.collector.lock:
            path, headers, body, _ = self.collector.requests[-1]
        self.assertEqual(path, "/v1/traces")
        self.assertEqual({key.lower(): value for key, value in headers.items()}["content-type"], "application/json")
        self.assertEqual(json.loads(body)["resourceSpans"][0]["resource"]["attributes"][0]["value"]["stringValue"], "sluice")

    def test_sampling_zero_and_remote_parent(self):
        status, headers, _ = self.chat()
        self.assertEqual(status, 200)
        root = next(value for key, value in headers.items() if key.lower() == "x-trace-id")
        sampled = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        unsampled = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
        body = {"model": "team-chat", "messages": []}
        for trace, flag in ((sampled, "01"), (unsampled, "00")):
            self.request("POST", "/v1/chat/completions", body, headers={"traceparent": f"00-{trace}-1234567890123456-{flag}"})
        self.assertEqual(len(self.spans(sampled)), 3)
        with self.collector.lock:
            raw = b"".join(row[2] for row in self.collector.requests)
        self.assertNotIn(root.encode(), raw)
        self.assertNotIn(unsampled.encode(), raw)

    def test_retry_and_partial_success(self):
        self.wait_requests_for_startup()
        with self.collector.lock:
            self.collector.responses.extend([(503, b"{}", {}), (200, b'{"partialSuccess":{"rejectedSpans":"1"}}', {})])
        trace = "cccccccccccccccccccccccccccccccc"
        self.request("GET", "/healthz", key=None, headers={"traceparent": f"00-{trace}-1234567890123456-01"})
        self.wait_requests(trace, 2)
        with self.collector.lock:
            requests = [json.loads(row[2]) for row in self.collector.requests if trace.encode() in row[2]]
        self.assertEqual(len(requests), 2)
        self.assertEqual(requests[0], requests[1])

    def test_nonretryable_response_is_not_replayed(self):
        self.wait_requests_for_startup()
        with self.collector.lock:
            self.collector.responses.append((400, b"{}", {}))
        trace = "dddddddddddddddddddddddddddddddd"
        self.request("GET", "/healthz", key=None, headers={"traceparent": f"00-{trace}-1234567890123456-01"})
        self.spans(trace, 1)
        time.sleep(0.7)
        with self.collector.lock:
            requests = [row for row in self.collector.requests if trace.encode() in row[2]]
        self.assertEqual(len(requests), 1)

    def test_shutdown_flushes_pending_span(self):
        trace = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
        self.request("GET", "/healthz", key=None, headers={"traceparent": f"00-{trace}-1234567890123456-01"})
        self.proc.terminate()
        self.proc.wait(timeout=8)
        with self.collector.lock:
            requests = [row for row in self.collector.requests if trace.encode() in row[2]]
        self.assertEqual(len(requests), 1)

    def test_retry_after_respected(self):
        self.wait_requests_for_startup()
        with self.collector.lock:
            self.collector.responses.extend([(429, b"{}", {"Retry-After": "1"}), (200, b"{}", {})])
        trace = "ffffffffffffffffffffffffffffffff"
        self.request("GET", "/healthz", key=None, headers={"traceparent": f"00-{trace}-1234567890123456-01"})
        requests = self.wait_requests(trace, 2)
        self.assertEqual(len(requests), 2)
        self.assertGreaterEqual(requests[1][3] - requests[0][3], 1.0)

    def test_retry_after_extreme_drops_batch_without_worker_panic(self):
        self.wait_requests_for_startup()
        for index, delay in enumerate(("18446744073709551615", "18446744073709551616", "9" * 40)):
            before = self.metrics()
            failed = self.metric_value(before, "failed")
            retries = self.metric_value(before, "retries")
            with self.collector.lock:
                self.collector.responses.append((429, b"{}", {"Retry-After": delay}))
            trace = f"{index + 30:032x}"
            self.request("GET", "/healthz", key=None, headers={"traceparent": f"00-{trace}-1234567890123456-01"})
            self.assertEqual(len(self.wait_requests(trace, 1)), 1)
            end = time.monotonic() + 5
            while time.monotonic() < end:
                after = self.metrics()
                if self.metric_value(after, "failed") == failed + 1:
                    break
                time.sleep(0.05)
            self.assertEqual(self.metric_value(after, "failed"), failed + 1)
            self.assertEqual(self.metric_value(after, "retries"), retries)
            self.assertEqual(len(self.wait_requests(trace, 1)), 1)
            self.assertIsNone(self.proc.poll())
        next_trace = "99999999999999999999999999999999"
        before_sent = self.metric_value(self.metrics(), "sent")
        self.request("GET", "/healthz", key=None, headers={"traceparent": f"00-{next_trace}-1234567890123456-01"})
        self.assertEqual(len(self.spans(next_trace, 1)), 1)
        end = time.monotonic() + 5
        while time.monotonic() < end and self.metric_value(self.metrics(), "sent") == before_sent:
            time.sleep(0.05)
        self.assertEqual(self.metric_value(self.metrics(), "sent"), before_sent + 1)

    def wait_requests(self, trace, count):
        end = time.monotonic() + 7
        while time.monotonic() < end:
            with self.collector.lock:
                requests = [row for row in self.collector.requests if trace.encode() in row[2]]
            if len(requests) >= count:
                return requests
            time.sleep(0.05)
        return requests

    def test_acl_rejection_finishes_without_attempt(self):
        trace = "11111111111111111111111111111111"
        status, _, _ = self.request("POST", "/v1/chat/completions", {"model": "private-chat", "messages": []}, headers={"traceparent": f"00-{trace}-1234567890123456-01"})
        self.assertEqual(status, 404)
        spans = self.spans(trace, 2)
        self.assertEqual(sorted(s["kind"] for s in spans), [1, 2])
        self.assertNotIn("status", next(s for s in spans if s["kind"] == 2))

    def test_stream_cancel_finishes_internal_span(self):
        self.state["stream_end"] = "observe_cancel"
        trace = "22222222222222222222222222222222"
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        payload = json.dumps({"model": "team-chat", "stream": True, "messages": [{"role": "user", "content": fixture.PROMPT}]})
        conn.request("POST", "/v1/chat/completions", payload, {"Authorization": "Bearer " + fixture.CALLER, "Content-Type": "application/json", "traceparent": f"00-{trace}-1234567890123456-01"})
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        self.assertTrue(response.readline().startswith(b"data: "))
        self.assertTrue(self.state["first_sent"].wait(2))
        response.close()
        conn.close()
        spans = self.spans(trace, 3)
        internal = next(s for s in spans if s["kind"] == 1)
        attrs = {a["key"]: a["value"]["stringValue"] for a in internal["attributes"]}
        self.assertEqual(attrs["outcome"], "cancelled")
        self.assertNotIn("status", internal)
        self.assertNotIn("status", next(s for s in spans if s["kind"] == 3))

    def metrics(self):
        status, _, raw = self.request("GET", "/admin/v1/metrics", key="local-upstream-c", headers={"traceparent": "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-1234567890123456-00"})
        self.assertEqual(status, 200)
        return raw.decode()

    def test_queue_full_and_bounded_shutdown(self):
        self.wait_requests_for_startup()
        self.collector.hold.set()
        self.addCleanup(self.collector.release.set)
        with self.collector.lock:
            baseline = len(self.collector.requests)
        self.request("GET", "/healthz", key=None)
        end = time.monotonic() + 3
        while time.monotonic() < end:
            with self.collector.lock:
                if len(self.collector.requests) > baseline:
                    break
            time.sleep(0.01)
        else:
            self.fail("collector did not receive the held batch")
        with concurrent.futures.ThreadPoolExecutor(max_workers=32) as pool:
            results = list(pool.map(lambda _: self.request("GET", "/healthz", key=None)[0], range(1400)))
        self.assertTrue(all(status == 200 for status in results))
        self.assertRegex(self.metrics(), r'sluice_telemetry_events_total\{event="drop_full"\} [1-9][0-9]*')
        started = time.monotonic()
        self.proc.terminate()
        self.proc.wait(timeout=8)
        self.assertLess(time.monotonic() - started, 8)

    def test_malformed_and_oversized_response_fail_without_retry(self):
        self.wait_requests_for_startup()
        for index, body in enumerate((b'[]', b'{"partialSuccess":{"rejectedSpans":"-1"}}', b'{"partialSuccess":{"errorMessage":123}}', b' ' * (4 * 1024 * 1024 + 1))):
            with self.collector.lock:
                self.collector.responses.append((200, body, {}))
            trace = f"{index + 7:032x}"
            before = self.metrics()
            before_failed = self.metric_value(before, "failed")
            before_sent = self.metric_value(before, "sent")
            self.request("GET", "/healthz", key=None, headers={"traceparent": f"00-{trace}-1234567890123456-01"})
            self.assertEqual(len(self.wait_requests(trace, 1)), 1)
            end = time.monotonic() + 5
            while time.monotonic() < end:
                after = self.metrics()
                if self.metric_value(after, "failed") > before_failed:
                    break
                time.sleep(0.05)
            self.assertEqual(self.metric_value(after, "failed"), before_failed + 1)
            self.assertEqual(self.metric_value(after, "sent"), before_sent)
            with self.collector.lock:
                self.assertEqual(len([r for r in self.collector.requests if trace.encode() in r[2]]), 1)

    def test_protojson_null_fields_are_accepted(self):
        self.wait_requests_for_startup()
        for index, body in enumerate((b'{"partialSuccess":null}', b'{"partialSuccess":{"rejectedSpans":null,"errorMessage":null}}')):
            before = self.metrics()
            sent = self.metric_value(before, "sent")
            failed = self.metric_value(before, "failed")
            with self.collector.lock:
                self.collector.responses.append((200, body, {}))
            trace = f"{index + 20:032x}"
            self.request("GET", "/healthz", key=None, headers={"traceparent": f"00-{trace}-1234567890123456-01"})
            self.assertEqual(len(self.wait_requests(trace, 1)), 1)
            end = time.monotonic() + 5
            while time.monotonic() < end:
                after = self.metrics()
                if self.metric_value(after, "sent") > sent:
                    break
                time.sleep(0.05)
            self.assertEqual(self.metric_value(after, "sent"), sent + 1)
            self.assertEqual(self.metric_value(after, "failed"), failed)

    @staticmethod
    def metric_value(metrics, event):
        match = re.search(r'sluice_telemetry_events_total\{event="' + event + r'"\} (\d+)', metrics)
        return int(match.group(1)) if match else 0

    def wait_requests_for_startup(self):
        end = time.monotonic() + 5
        while time.monotonic() < end:
            metrics = self.metrics()
            accepted = self.metric_value(metrics, "accepted")
            if accepted >= 1 and self.metric_value(metrics, "sent") == accepted:
                return
            time.sleep(0.05)
        self.fail("startup health span was not exported")


class WebSocketCollector:
    async def asyncSetUp(self):
        self.collector = ThreadingHTTPServer(("127.0.0.1", 0), Collector)
        self.collector.daemon_threads = True
        self.collector.lock = threading.Lock()
        self.collector.requests = []
        self.collector.responses = []
        self.collector.hold = threading.Event()
        self.collector.release = threading.Event()
        threading.Thread(target=self.collector.serve_forever, daemon=True).start()
        self.addCleanup(self.collector.server_close)
        self.addCleanup(self.collector.shutdown)
        self.telemetry_config = f'''\n[telemetry.otlp]
endpoint = "http://127.0.0.1:{self.collector.server_address[1]}/v1/traces"
[telemetry.otlp.egress]
allowed_hosts = ["127.0.0.1"]
allow_private = true
allow_http = true
'''
        await super().asyncSetUp()

    async def recorded(self, trace, count):
        for _ in range(100):
            with self.collector.lock:
                requests = list(self.collector.requests)
            spans = [span for _, _, raw, _ in requests for resource in json.loads(raw)["resourceSpans"] for scope in resource["scopeSpans"] for span in scope["spans"] if span["traceId"] == trace]
            if len(spans) >= count:
                return spans
            await asyncio.sleep(0.05)
        return spans

    def check_chain(self, spans):
        self.assertEqual(sorted(s["kind"] for s in spans), [1, 2, 3])
        server = next(s for s in spans if s["kind"] == 2)
        internal = next(s for s in spans if s["kind"] == 1)
        client = next(s for s in spans if s["kind"] == 3)
        self.assertEqual(internal["parentSpanId"], server["spanId"])
        self.assertEqual(client["parentSpanId"], internal["spanId"])
        self.assertEqual(client["spanId"], self.traceparents[-1].split("-")[2])
        self.assertEqual(self.tracestates[-1], "vendor=one")
        self.assertTrue(all(s["traceState"] == "vendor=one" for s in spans))


class RealtimeTelemetry(WebSocketCollector, realtime_ws.RealtimeWS):
    async def test_telemetry_realtime_lifecycle_and_rejection(self):
        trace = "33333333333333333333333333333333"
        ws = await websockets.connect(self.uri(), additional_headers={"Authorization": "Bearer " + realtime_ws.CALLER, "traceparent": f"00-{trace}-1234567890123456-01", "tracestate": "vendor=one"}, proxy=None)
        await self.initial(ws)
        await ws.close()
        self.check_chain(await self.recorded(trace, 3))
        rejected = "44444444444444444444444444444444"
        with self.assertRaises(InvalidStatus):
            await websockets.connect(self.uri(), additional_headers={"Authorization": "Bearer invalid", "traceparent": f"00-{rejected}-1234567890123456-01"}, proxy=None)
        spans = await self.recorded(rejected, 2)
        self.assertEqual(sorted(s["kind"] for s in spans), [1, 2])


class ResponsesTelemetry(WebSocketCollector, responses_ws.ResponsesWS):
    async def test_telemetry_responses_lifecycle_and_rejection(self):
        trace = "55555555555555555555555555555555"
        url = f"ws://127.0.0.1:{self.port}/v1/responses"
        ws = await websockets.connect(url, additional_headers={"Authorization": "Bearer " + responses_ws.CALLER, "traceparent": f"00-{trace}-1234567890123456-01", "tracestate": "vendor=one"}, proxy=None)
        await ws.send(json.dumps(self.frame()))
        await self.result(ws)
        await ws.close()
        self.check_chain(await self.recorded(trace, 3))
        rejected = "66666666666666666666666666666666"
        with self.assertRaises(InvalidStatus):
            await websockets.connect(url, additional_headers={"Authorization": "Bearer invalid", "traceparent": f"00-{rejected}-1234567890123456-01"}, proxy=None)
        spans = await self.recorded(rejected, 2)
        self.assertEqual(sorted(s["kind"] for s in spans), [1, 2])


class DurableTelemetry(response_cache.ExactResponseCache):
    def setUp(self):
        self.collector = ThreadingHTTPServer(("127.0.0.1", 0), Collector)
        self.collector.daemon_threads = True
        self.collector.lock = threading.Lock()
        self.collector.requests = []
        self.collector.responses = []
        self.collector.hold = threading.Event()
        self.collector.release = threading.Event()
        threading.Thread(target=self.collector.serve_forever, daemon=True).start()
        self.addCleanup(self.collector.server_close)
        self.addCleanup(self.collector.shutdown)
        super().setUp()

    def start_process(self):
        if not hasattr(self, "telemetry_configured"):
            with self.path.open("a") as config:
                config.write(f'''\n[telemetry.otlp]
endpoint = "http://127.0.0.1:{self.collector.server_address[1]}/v1/traces"
[telemetry.otlp.egress]
allowed_hosts = ["127.0.0.1"]
allow_private = true
allow_http = true
''')
            self.telemetry_configured = True
        super().start_process()

    def test_telemetry_durable_commit_failure(self):
        self.assertEqual(self.adjustment(delta=100)[0], 200)
        self.server.RequestHandlerClass = response_cache.FaultUpstream
        self.server.fault_mode = "locked"
        self.server.usage_db = self.db
        self.server.lock_acquired = threading.Event()
        self.server.release_lock = threading.Event()
        self.server.lock_released = threading.Event()
        self.addCleanup(self.server.release_lock.set)
        trace = "77777777777777777777777777777777"
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=12)
        try:
            body = json.dumps({"model": "chat", "messages": [{"role": "user", "content": usage_persistence.PROMPT}]})
            conn.request("POST", "/v1/chat/completions", body, {"Authorization": "Bearer " + usage_persistence.CALLER_A, "Content-Type": "application/json", "traceparent": f"00-{trace}-1234567890123456-01"})
            response = conn.getresponse()
            self.assertEqual(response.status, 503, response.read())
            self.assertTrue(self.server.lock_acquired.is_set())
        finally:
            conn.close()
            self.server.release_lock.set()
        spans = Telemetry.spans(self, trace, 3)
        internal = next(s for s in spans if s["kind"] == 1)
        server = next(s for s in spans if s["kind"] == 2)
        attrs = {a["key"]: a["value"]["stringValue"] for a in internal["attributes"]}
        self.assertEqual(attrs["status"], "503")
        self.assertEqual(attrs["outcome"], "usage_commit_failed")
        self.assertEqual(internal["status"]["code"], 2)
        self.assertEqual(server["status"]["code"], 2)
        self.assertGreater(int(internal["endTimeUnixNano"]) - int(internal["startTimeUnixNano"]), 1_000_000_000)


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(cls(name) for cls in (Telemetry, RealtimeTelemetry, ResponsesTelemetry, DurableTelemetry) for name in cls.__dict__ if name.startswith("test_"))


if __name__ == "__main__":
    unittest.main()
