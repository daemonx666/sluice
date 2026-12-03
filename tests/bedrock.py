"""Local Bedrock native HTTP/EventStream acceptance with synthetic AWS credentials."""
import csv
import hashlib
import hmac
import http.client
import io
import json
import os
from pathlib import Path
import select
import socket
import struct
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import quote, unquote, urlencode, urlsplit
import zlib

from gateway_e2e import BINARY, ROOT, free_port

CALLER = "bedrock-private-caller"
ACCESS = "AKIDEXAMPLELOCAL"
SECRET = "bedrock-local-secret-key"
SESSION = "bedrock-local-session-token"
ARN = "arn:aws:bedrock:us-east-1:123456789012:inference-profile/us.example-model"
TEXT_MODEL = "text-only-model"
MIME = "application/vnd.amazon.eventstream"


def event_frame(kind, payload):
    headers = b""
    for key, value in ((":message-type", "event"), (":event-type", kind), (":content-type", "application/json")):
        name, value = key.encode(), value.encode()
        headers += bytes([len(name)]) + name + bytes([7]) + struct.pack(">H", len(value)) + value
    body = json.dumps(payload, separators=(",", ":")).encode()
    prelude = struct.pack(">II", 16 + len(headers) + len(body), len(headers))
    message = prelude + struct.pack(">I", zlib.crc32(prelude) & 0xffffffff) + headers + body
    return message + struct.pack(">I", zlib.crc32(message) & 0xffffffff)


START = event_frame("messageStart", {"role": "assistant"})
DELTA = event_frame("contentBlockDelta", {"contentBlockIndex": 0, "delta": {"text": "hello"}})
STOP = event_frame("messageStop", {"stopReason": "end_turn"})
META = event_frame("metadata", {"usage": {"inputTokens": 3, "cacheReadInputTokens": 1, "cacheWriteInputTokens": 1, "outputTokens": 2, "totalTokens": 7}, "metrics": {"latencyMs": 7}})


INVOKE_START = event_frame("chunk", {"index": 0, "outputText": "hel"})
INVOKE_FINAL = event_frame("chunk", {"index": 1, "outputText": "lo", "inputTextTokenCount": 3,
                                     "totalOutputTextTokenCount": 2, "completionReason": "FINISHED"})


class BedrockMock(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def do_POST(self):
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        body = json.loads(raw)
        headers = {k.lower(): v for k, v in self.headers.items()}
        with self.server.lock:
            self.server.calls.append((self.path, headers, body, raw))
            mode = self.server.mode
        invoke = self.path.endswith("/invoke-with-response-stream")
        if invoke or self.path.endswith("/converse-stream"):
            first = INVOKE_START if invoke else START
            data = first + (INVOKE_FINAL if invoke else DELTA + STOP + META)
            if mode == "bad_crc":
                data = first[:-1] + bytes([first[-1] ^ 1])
            self.send_response(200)
            self.send_header("Content-Type", "application/json" if mode == "bad_mime" else MIME)
            if mode == "hold":
                self.send_header("Connection", "close")
                self.end_headers()
                try:
                    self.wfile.write(first)
                    self.wfile.flush()
                    self.server.first_sent.set()
                    readable, _, _ = select.select([self.connection], [], [], 8)
                    if readable and not self.connection.recv(1, socket.MSG_PEEK):
                        self.server.disconnected.set()
                except (BrokenPipeError, ConnectionResetError):
                    self.server.disconnected.set()
                self.close_connection = True
                return
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        if self.path.endswith("/count-tokens"):
            response = {"inputTokens": 3}
        elif self.path.endswith("/invoke"):
            if "anthropic_version" in body:
                response = {"type": "message", "content": [{"type": "text", "text": "claude reply"}],
                            "usage": {"input_tokens": 2, "output_tokens": 1}}
            elif "prompt" in body:
                response = {"generation": "llama reply", "prompt_token_count": 4, "generation_token_count": 1}
            else:
                response = {"inputTextTokenCount": 3, "results": [{"outputText": "titan reply", "tokenCount": 2}]}
        else:
            response = {"output": {"message": {"role": "assistant", "content": [{"text": "hello"}]}},
                        "stopReason": "end_turn", "usage": {"inputTokens": 3, "outputTokens": 2, "totalTokens": 5},
                        "metrics": {"latencyMs": 7}}
        data = json.dumps(response).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class Bedrock(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), BedrockMock)
        self.server.daemon_threads = True
        self.server.lock = threading.Lock()
        self.server.calls = []
        self.server.mode = "ok"
        self.server.first_sent = threading.Event()
        self.server.disconnected = threading.Event()
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.stop_server)
        self.port = free_port()
        upstream = self.server.server_address[1]
        path = Path(self.temp.name) / "config.toml"
        path.write_text(f'''listen = "127.0.0.1:{self.port}"
[models]
main = [{{ upstream = "provider", model = {json.dumps(ARN)} }}]
choice = [{{ upstream = "provider", model = "{TEXT_MODEL}" }}, {{ upstream = "provider", model = {json.dumps(ARN)} }}]
text-only = [{{ upstream = "provider", model = "{TEXT_MODEL}" }}]
[upstreams.provider]
base_url = "http://127.0.0.1:{upstream}"
[upstreams.provider.accounts]
a = {{ type = "aws_sigv4", region = "us-east-1", service = "bedrock", access_key_env = "BEDROCK_ACCESS", secret_key_env = "BEDROCK_SECRET", session_token_env = "BEDROCK_SESSION" }}
[upstreams.provider.models.{json.dumps(ARN)}]
protocols = ["bedrock_converse", "bedrock_invoke"]
inputs = ["text", "image"]
tools = true
streaming = true
[upstreams.provider.models.{json.dumps(TEXT_MODEL)}]
protocols = ["bedrock_converse"]
inputs = ["text"]
tools = false
streaming = false
[callers.team]
key_env = "BEDROCK_CALLER"
models = ["main", "choice", "text-only"]
[traffic.models.main]
max_concurrent = 1
[usage]
path = {json.dumps(str(Path(self.temp.name) / 'usage.sqlite'))}
[usage.pricing]
currency = "USD"
[usage.pricing.sales.main]
version = "local-price"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }}]
''')
        if self._testMethodName == "test_stream_cache_write_pricing_and_csv":
            original = path.read_text()
            self.assertIn('tiers = [{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }]', original)
            config = original.replace(
                'tiers = [{ min_input_tokens = 0, input_micros_per_million = 1000000, output_micros_per_million = 1000000 }]',
                'tiers = [{ min_input_tokens = 0, input_micros_per_million = 2000000, cached_input_micros_per_million = 1000000, cache_write_input_micros_per_million = 4000000, output_micros_per_million = 3000000 }]')
            config += f'''
[usage.pricing.costs.provider.{json.dumps(ARN)}]
version = "provider-cost"
tiers = [{{ min_input_tokens = 0, input_micros_per_million = 1000000, cached_input_micros_per_million = 2000000, cache_write_input_micros_per_million = 3000000, output_micros_per_million = 1000000 }}]
'''
            path.write_text(config)
        self.log = open(Path(self.temp.name) / "gateway.log", "w+")
        self.addCleanup(self.log.close)
        env = dict(os.environ, SLUICE_CONFIG=str(path), BEDROCK_ACCESS=ACCESS, BEDROCK_SECRET=SECRET,
                   BEDROCK_SESSION=SESSION, BEDROCK_CALLER=CALLER)
        self.proc = subprocess.Popen([str(BINARY)], cwd=ROOT, env=env, stdout=self.log, stderr=self.log)
        self.addCleanup(self.stop_process)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                self.log.flush()
                self.log.seek(0)
                self.fail("gateway exited: " + self.log.read())
            try:
                if self.request("GET", "/healthz", key=None)[0] == 200:
                    return
            except OSError:
                time.sleep(0.05)
        self.fail("gateway startup timed out")

    def stop_server(self):
        self.server.shutdown()
        self.server.server_close()

    def stop_process(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=3)

    def request(self, method, path, body=None, *, key=CALLER, accept=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = {} if key is None else {"Authorization": "Bearer " + key}
        if accept:
            headers["Accept"] = accept
        payload = None if body is None else json.dumps(body).encode()
        if payload is not None:
            headers["Content-Type"] = "application/json"
        try:
            conn.request(method, path, payload, headers)
            response = conn.getresponse()
            return response.status, {k.lower(): v for k, v in response.getheaders()}, response.read()
        finally:
            conn.close()

    def calls(self):
        with self.server.lock:
            return list(self.server.calls)

    def row(self, request_id):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            status, _, raw = self.request("GET", "/v1/usage?" + urlencode({"request_id": request_id}))
            self.assertEqual(status, 200, raw)
            rows = json.loads(raw)["data"]
            if rows:
                return rows[0]
            time.sleep(0.02)
        self.fail("Bedrock usage record not persisted")

    def verify_signature(self, call, model, operation, accept):
        path, headers, body, raw = call
        prefix, suffix = "/model/", "/" + operation
        self.assertTrue(path.startswith(prefix) and path.endswith(suffix), path)
        model_segment = path[len(prefix):-len(suffix)]
        self.assertEqual(unquote(model_segment), model)
        if "/" in model:
            self.assertIn("%2f", model_segment.lower())
            self.assertNotIn("/", model_segment)
        self.assertNotIn("model", body)
        auth = headers["authorization"]
        self.assertTrue(auth.startswith("AWS4-HMAC-SHA256 Credential=" + ACCESS + "/"), auth)
        parts = dict(item.strip().split("=", 1) for item in auth[len("AWS4-HMAC-SHA256 "):].split(","))
        credential = parts["Credential"].split("/")
        self.assertEqual(credential[2:], ["us-east-1", "bedrock", "aws4_request"])
        signed = parts["SignedHeaders"].split(";")
        self.assertIn("accept", signed)
        self.assertEqual(headers["accept"], accept)
        self.assertEqual(headers["x-amz-security-token"], SESSION)
        self.assertNotIn(CALLER, json.dumps(headers))
        self.assertNotIn(SECRET, json.dumps(headers))
        canonical_headers = "".join(name + ":" + " ".join(headers[name].split()) + "\n" for name in signed)
        # AWS SigV4 double-encodes percent escapes in the canonical URI for Bedrock.
        canonical_path = quote(urlsplit(path).path, safe="/-_.~")
        request = "\n".join(("POST", canonical_path, "", canonical_headers, parts["SignedHeaders"], hashlib.sha256(raw).hexdigest()))
        scope = "/".join(credential[1:])
        sign_string = "\n".join(("AWS4-HMAC-SHA256", headers["x-amz-date"], scope, hashlib.sha256(request.encode()).hexdigest()))
        def sign(key, data):
            return hmac.new(key, data.encode(), hashlib.sha256).digest()
        key = sign(("AWS4" + SECRET).encode(), credential[1])
        key = sign(sign(sign(key, "us-east-1"), "bedrock"), "aws4_request")
        self.assertEqual(parts["Signature"], hmac.new(key, sign_string.encode(), hashlib.sha256).hexdigest())

    @staticmethod
    def message():
        return [{"role": "user", "content": [{"text": "hello"}]}]

    def test_converse_and_count_native_bodies_and_sigv4(self):
        cases = [("converse", {"model": "main", "messages": self.message(), "inferenceConfig": {"maxTokens": 20}},
                  {"output": {"message": {"role": "assistant", "content": [{"text": "hello"}]}}, "stopReason": "end_turn",
                   "usage": {"inputTokens": 3, "outputTokens": 2, "totalTokens": 5}, "metrics": {"latencyMs": 7}}),
                 ("count-tokens", {"model": "main", "input": {"converse": {"messages": self.message()}}}, {"inputTokens": 3})]
        for operation, body, expected in cases:
            with self.subTest(operation=operation):
                status, _, raw = self.request("POST", "/v1/bedrock/" + operation, body, accept="application/json")
                self.assertEqual(status, 200, raw)
                self.assertEqual(json.loads(raw), expected)
                self.verify_signature(self.calls()[-1], ARN, operation, "application/json")
                self.assertEqual(self.calls()[-1][2], {key: value for key, value in body.items() if key != "model"})

    def test_native_invoke_selects_aws_model_and_preserves_payload_and_usage(self):
        endpoint = "/v1/bedrock/model/main/invoke"
        cases = [
            ({"inputText": "native titan", "textGenerationConfig": {"maxTokenCount": 12}},
             {"inputTextTokenCount": 3, "results": [{"outputText": "titan reply", "tokenCount": 2}]},
             (3, 2, 5)),
            ({"prompt": "native llama"},
             {"generation": "llama reply", "prompt_token_count": 4, "generation_token_count": 1},
             (4, 1, 5)),
            ({"anthropic_version": "bedrock-2023-05-31",
              "messages": [{"role": "user", "content": "native claude"}], "max_tokens": 12},
             {"type": "message", "content": [{"type": "text", "text": "claude reply"}],
              "usage": {"input_tokens": 2, "output_tokens": 1}}, (2, 1, 3)),
        ]
        for body, expected, tokens in cases:
            with self.subTest(body=body):
                status, headers, raw = self.request("POST", endpoint, body)
                self.assertEqual(status, 200, raw)
                self.assertEqual(json.loads(raw), expected)
                call = self.calls()[-1]
                self.verify_signature(call, ARN, "invoke", "application/json")
                self.assertEqual(call[2], body)
                row = self.row(headers["x-request-id"])
                self.assertEqual((row["prompt_tokens"], row["completion_tokens"], row["total_tokens"]), tokens)
                self.assertEqual(row["charge"]["amount_micros"], tokens[2])

    def test_native_invoke_rejects_ungranted_aliases_and_remote_media_before_dispatch(self):
        for endpoint, body, key, expected in [
            ("/v1/bedrock/model/main/invoke", {"inputText": "a"}, None, 401),
            ("/v1/bedrock/model/unknown/invoke", {"inputText": "a"}, CALLER, 404),
            ("/v1/bedrock/model/text-only/invoke", {"inputText": "a"}, CALLER, 400),
            ("/v1/bedrock/model/main/invoke", {"inputImage": {"s3Location": {"uri": "s3://private/image"}}}, CALLER, 400),
        ]:
            with self.subTest(endpoint=endpoint, body=body):
                before = len(self.calls())
                status, _, raw = self.request("POST", endpoint, body, key=key)
                self.assertEqual(status, expected, raw)
                self.assertEqual(len(self.calls()), before)

    def test_image_and_tools_select_capable_profile(self):
        body = {"model": "choice", "messages": [{"role": "user", "content": [
                    {"text": "describe"}, {"image": {"format": "png", "source": {"bytes": "AQID"}}}]}],
                "toolConfig": {"tools": [{"toolSpec": {"name": "lookup", "inputSchema": {"json": {"type": "object"}}}}]}}
        status, _, raw = self.request("POST", "/v1/bedrock/converse", body, accept="application/json")
        self.assertEqual(status, 200, raw)
        self.verify_signature(self.calls()[-1], ARN, "converse", "application/json")
        self.assertEqual(self.calls()[-1][2]["messages"], body["messages"])
        self.assertEqual(self.calls()[-1][2]["toolConfig"], body["toolConfig"])
        before = len(self.calls())
        status, _, _ = self.request("POST", "/v1/bedrock/converse", {**body, "model": "text-only"})
        self.assertEqual(status, 400)
        self.assertEqual(len(self.calls()), before)

    def test_external_media_and_nested_capability_bypass_never_dispatch(self):
        image = {"image": {"format": "png", "source": {"s3Location": {"uri": "s3://private/picture.png"}}}}
        inline = {"image": {"format": "png", "source": {"bytes": "AQID"}}}
        cases = [
            {"model": "main", "messages": [{"role": "user", "content": [image]}]},
            {"model": "text-only", "messages": [{"role": "user", "content": [inline]}],
             "input": {"converse": {"messages": self.message()}}},
        ]
        for body in cases:
            with self.subTest(model=body["model"]):
                before = len(self.calls())
                status, _, _ = self.request("POST", "/v1/bedrock/converse", body)
                self.assertEqual(status, 400)
                self.assertEqual(len(self.calls()), before)

    def test_stream_event_crc_and_usage_metadata(self):
        body = {"model": "main", "messages": self.message()}
        status, headers, raw = self.request("POST", "/v1/bedrock/converse-stream", body, accept=MIME)
        self.assertEqual(status, 200, raw)
        self.assertEqual(headers["content-type"].split(";")[0], MIME)
        self.assertEqual(raw, START + DELTA + STOP + META)
        self.verify_signature(self.calls()[-1], ARN, "converse-stream", "application/json")
        row = self.row(headers["x-request-id"])
        self.assertEqual((row["prompt_tokens"], row["completion_tokens"], row["total_tokens"], row["cached_input_tokens"]), (5, 2, 7, 1))
        self.assertEqual(row["cache_write_input_tokens"], 1)
        self.assertIsNone(row["charge"]["amount_micros"])
        self.assertEqual(row["charge"]["reason"], "unpriced_cache_write_tokens")

    def test_invalid_count_and_auth_never_reach_upstream(self):
        for body, key, expected in (({"model": "main", "input": {"invokeModel": {}}}, CALLER, 400),
                                    ({"model": "main", "input": {"converse": {"messages": self.message()}}}, None, 401),
                                    ({"model": "unknown", "input": {"converse": {"messages": self.message()}}}, CALLER, 404)):
            with self.subTest(body=body):
                before = len(self.calls())
                status, _, _ = self.request("POST", "/v1/bedrock/count-tokens", body, key=key)
                self.assertEqual(status, expected)
                self.assertEqual(len(self.calls()), before)

    def test_stream_cache_write_pricing_and_csv(self):
        status, headers, raw = self.request("POST", "/v1/bedrock/converse-stream",
                                             {"model": "main", "messages": self.message()}, accept=MIME)
        self.assertEqual(status, 200, raw)
        self.assertEqual(raw, START + DELTA + STOP + META)
        request_id = headers["x-request-id"]
        row = self.row(request_id)
        self.assertEqual((row["prompt_tokens"], row["cached_input_tokens"], row["cache_write_input_tokens"],
                          row["completion_tokens"], row["total_tokens"]), (5, 1, 1, 2, 7))
        self.assertEqual(row["currency"], "USD")
        charge, cost = row["charge"], row["attempts"][0]["cost"]
        fields = ("version", "tier_min_input_tokens", "input_micros_per_million", "cached_input_micros_per_million",
                  "cache_write_input_micros_per_million", "output_micros_per_million", "amount_micros")
        self.assertEqual(tuple(charge[field] for field in fields), ("local-price", 0, 2000000, 1000000, 4000000, 3000000, 17))
        self.assertEqual(tuple(cost[field] for field in fields), ("provider-cost", 0, 1000000, 2000000, 3000000, 1000000, 10))
        self.assertEqual(row["upstream_cost_micros"], 10)
        status, _, raw = self.request("GET", "/v1/usage/export?" + urlencode({"request_id": request_id}))
        self.assertEqual(status, 200, raw)
        records = list(csv.DictReader(io.StringIO(raw.decode())))
        self.assertEqual(len(records), 1)
        self.assertEqual((records[0]["request_id"], records[0]["cache_write_input_tokens"]), (request_id, "1"))

    def test_bad_stream_mime_or_checksum_fails(self):
        for mode in ("bad_mime", "bad_crc"):
            with self.subTest(mode=mode):
                self.server.mode = mode
                status, _, _ = self.request("POST", "/v1/bedrock/converse-stream", {"model": "main", "messages": self.message()}, accept=MIME)
                self.assertEqual(status, 502)

    def test_invoke_response_stream_relays_payload_chunks_and_meters_final_usage(self):
        endpoint = "/v1/bedrock/model/main/invoke-with-response-stream"
        body = {"inputText": "native stream"}
        status, headers, raw = self.request("POST", endpoint, body, accept=MIME)
        self.assertEqual(status, 200, raw)
        self.assertEqual(headers["content-type"].split(";")[0], MIME)
        self.assertEqual(headers["x-amzn-bedrock-content-type"], "application/json")
        self.assertEqual(raw, INVOKE_START + INVOKE_FINAL)
        call = self.calls()[-1]
        self.verify_signature(call, ARN, "invoke-with-response-stream", MIME)
        self.assertEqual(call[1]["x-amzn-bedrock-accept"], "application/json")
        self.assertIn("x-amzn-bedrock-accept", call[1]["authorization"].split("SignedHeaders=", 1)[-1])
        self.assertEqual(call[2], body)
        row = self.row(headers["x-request-id"])
        self.assertEqual((row["prompt_tokens"], row["completion_tokens"], row["total_tokens"]), (3, 2, 5))
        self.assertEqual(row["charge"]["amount_micros"], 5)

    def test_invoke_stream_rejects_wrong_event_mime_and_crc(self):
        endpoint = "/v1/bedrock/model/main/invoke-with-response-stream"
        for mode in ("bad_mime", "bad_crc"):
            with self.subTest(mode=mode):
                self.server.mode = mode
                status, _, raw = self.request("POST", endpoint, {"inputText": "hello"})
                self.assertEqual(status, 502, raw)

    def test_cancel_stream_releases_upstream_and_concurrency(self):
        self.cancel_stream("/v1/bedrock/converse-stream", {"model": "main", "messages": self.message()}, START)

    def test_cancel_invoke_stream_releases_upstream_and_concurrency(self):
        self.cancel_stream("/v1/bedrock/model/main/invoke-with-response-stream", {"inputText": "hello"}, INVOKE_START)

    def cancel_stream(self, endpoint, payload, first_frame):
        self.server.mode = "hold"
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        self.addCleanup(conn.close)
        body = json.dumps(payload)
        conn.request("POST", endpoint, body,
                     {"Authorization": "Bearer " + CALLER, "Content-Type": "application/json", "Accept": MIME})
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        self.assertEqual(response.read(len(first_frame)), first_frame)
        self.assertTrue(self.server.first_sent.wait(1))
        before = len(self.calls())
        status, _, raw = self.request("POST", "/v1/bedrock/converse", {"model": "main", "messages": self.message()})
        self.assertEqual(status, 429, raw)
        self.assertEqual(len(self.calls()), before)
        response.close()
        conn.close()
        self.assertTrue(self.server.disconnected.wait(5))
        self.server.mode = "ok"
        deadline = time.monotonic() + 3
        while True:
            status, _, raw = self.request("POST", "/v1/bedrock/converse", {"model": "main", "messages": self.message()})
            if status != 429 or time.monotonic() >= deadline:
                break
            time.sleep(0.02)
        self.assertEqual(status, 200, raw)
        self.assertEqual(len(self.calls()), before + 1)


if __name__ == "__main__":
    unittest.main()
