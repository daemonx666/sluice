"""Local OpenAI SDK compatibility check. Build Sluice before running this script."""
import json
import os
from pathlib import Path
import queue
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from openai import OpenAI, __version__ as sdk_version

ROOT = Path(__file__).resolve().parent.parent
BINARY = ROOT / "target/debug/sluice"
CALLER_KEY = "local-caller-test-key"
UPSTREAM_KEY = "local-upstream-test-key"
requests = queue.Queue()
release_stream = threading.Event()


def chunk(delta, finish_reason=None):
    return {
        "id": "chatcmpl-local", "object": "chat.completion.chunk", "created": 1,
        "model": "upstream-model", "choices": [{"index": 0, "delta": delta,
                                                    "finish_reason": finish_reason}],
    }


class Upstream(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        requests.put((self.path, self.headers.get("Authorization"), body))
        if body.get("stream"):
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Connection", "close")
            self.end_headers()
            events = [
                chunk({"role": "assistant", "tool_calls": [{"index": 0, "id": "call_1", "type": "function", "function": {"name": "weather", "arguments": '{"city":' }}]}),
                chunk({"tool_calls": [{"index": 0, "function": {"arguments": '"Paris"}' }}]}),
                chunk({}, "tool_calls"),
            ]
            # The gateway must expose the first event before the upstream finishes.
            self.wfile.write(("data: " + json.dumps(events[0]) + "\n\n").encode())
            self.wfile.flush()
            if not release_stream.wait(10):
                return
            for event in events[1:]:
                self.wfile.write(("data: " + json.dumps(event) + "\n\n").encode())
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()
            return
        result = {
            "id": "chatcmpl-local", "object": "chat.completion", "created": 1,
            "model": "upstream-model", "choices": [{"index": 0,
                "message": {"role": "assistant", "content": "hello"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 3, "completion_tokens": 1, "total_tokens": 4},
        }
        data = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_for_gateway(process, port):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"Sluice exited during startup: {process.returncode}")
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=0.5) as response:
                if response.status == 200:
                    return
        except (OSError, urllib.error.URLError):
            time.sleep(0.05)
    raise RuntimeError("Sluice did not become healthy")


def check_request(stream):
    path, authorization, body = requests.get(timeout=5)
    assert path == "/v1/chat/completions", path
    assert authorization == f"Bearer {UPSTREAM_KEY}", "incorrect upstream authorization"
    assert body["model"] == "upstream-model", body
    assert bool(body.get("stream")) == stream, body
    return body


def main():
    if not BINARY.is_file():
        raise RuntimeError(f"Missing {BINARY}; run cargo build first")
    upstream = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
    thread = threading.Thread(target=upstream.serve_forever, daemon=True)
    thread.start()
    process = None
    try:
        with tempfile.TemporaryDirectory(prefix="sluice-sdk-") as tmp:
            port = free_port()
            config = Path(tmp) / "sluice.toml"
            config.write_text(f'''listen = "127.0.0.1:{port}"
[models]
team-chat = [{{ upstream = "primary", model = "upstream-model" }}]
[upstreams.primary]
base_url = "http://127.0.0.1:{upstream.server_port}/v1"
[upstreams.primary.accounts]
team-a = "SLUICE_PRIMARY_KEY"
[callers.team-a]
key_env = "SLUICE_CALLER_KEY"
models = ["team-chat"]
''')
            env = os.environ.copy()
            env.update(SLUICE_CONFIG=str(config), SLUICE_CALLER_KEY=CALLER_KEY,
                       SLUICE_PRIMARY_KEY=UPSTREAM_KEY, NO_PROXY="127.0.0.1,localhost")
            process = subprocess.Popen([str(BINARY)], env=env, stdout=subprocess.DEVNULL,
                                       stderr=subprocess.DEVNULL)
            wait_for_gateway(process, port)
            with OpenAI(api_key=CALLER_KEY, base_url=f"http://127.0.0.1:{port}/v1",
                        max_retries=0, timeout=15) as client:
                assert [model.id for model in client.models.list().data] == ["team-chat"]
                response = client.chat.completions.create(
                    model="team-chat", messages=[{"role": "user", "content": "hello"}])
                assert response.model == "team-chat"
                assert response.choices[0].message.content == "hello"
                check_request(False)
                tools = [{"type": "function", "function": {"name": "weather", "parameters": {
                    "type": "object", "properties": {"city": {"type": "string"}}}}}]
                stream = client.chat.completions.create(model="team-chat", stream=True,
                    messages=[{"role": "user", "content": "weather"}], tools=tools)
                try:
                    first = next(stream)
                    assert first.model == "team-chat"
                    assert first.choices[0].delta.tool_calls[0].function.name == "weather"
                    release_stream.set()
                    rest = list(stream)
                finally:
                    release_stream.set()
                    stream.close()
                parts = [first] + rest
                calls = [choice.delta.tool_calls[0] for item in parts for choice in item.choices
                         if choice.delta.tool_calls]
                assert calls[0].id == "call_1"
                assert "".join(call.function.arguments or "" for call in calls) == '{"city":"Paris"}'
                assert parts[-1].choices[0].finish_reason == "tool_calls"
                assert check_request(True)["tools"][0]["function"]["name"] == "weather"
            print(f"OpenAI Python SDK {sdk_version}: models, chat and streaming tool calls passed")
    finally:
        release_stream.set()
        if process is not None:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        upstream.shutdown()
        upstream.server_close()
        thread.join(timeout=5)


if __name__ == "__main__":
    main()
