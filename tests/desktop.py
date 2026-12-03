"""Local desktop CLI and macOS packaging acceptance; never launches a GUI."""
import http.client
import ipaddress
import os
from pathlib import Path
import plistlib
import re
import select
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from urllib.parse import urlsplit

from gateway_e2e import BINARY, ROOT

SCRIPT = ROOT / "scripts/package-macos-desktop.sh"


class Desktop(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.config = self.root / "config.toml"
        self.config.write_text('''listen = "127.0.0.1:0"
[models]
chat = [{ upstream = "provider", model = "local-model" }]
[upstreams.provider]
base_url = "http://127.0.0.1:9/v1"
[upstreams.provider.accounts]
a = "DESKTOP_ACCOUNT"
[callers.team]
key_env = "DESKTOP_CALLER"
models = ["chat"]
''')
        self.env = dict(os.environ, SLUICE_CONFIG=str(self.config), DESKTOP_ACCOUNT="desktop-test-account",
                        DESKTOP_CALLER="desktop-test-caller")
        self.proc = None
        self.addCleanup(self.stop_process)

    def stop_process(self):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=3)
        if self.proc is not None and self.proc.stdout is not None:
            self.proc.stdout.close()

    def test_no_open_listens_on_ephemeral_loopback_and_serves_portal(self):
        preset = (ROOT / "examples" / "desktop-local.toml").read_text()
        self.config.write_text(preset.replace('listen = "127.0.0.1:8787"', 'listen = "127.0.0.1:0"'))
        self.env.update(SLUICE_UPSTREAM_KEY="desktop-test-account", SLUICE_CALLER_KEY="desktop-test-caller")
        self.proc = subprocess.Popen([str(BINARY), "desktop", "--no-open"], cwd=ROOT, env=self.env,
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        output = bytearray()
        deadline = time.monotonic() + 10
        match = None
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                self.fail("desktop exited before publishing its URL: " + output.decode(errors="replace"))
            ready, _, _ = select.select([self.proc.stdout], [], [], min(0.2, deadline - time.monotonic()))
            if ready:
                chunk = os.read(self.proc.stdout.fileno(), 4096)
                if not chunk:
                    break
                output.extend(chunk)
                match = re.search(rb"http://(?:127\.0\.0\.1|localhost|\[::1\]):[0-9]+/portal", output)
                if match:
                    break
        self.assertIsNotNone(match, output.decode(errors="replace"))
        url = urlsplit(match.group().decode())
        self.assertTrue(url.hostname == "localhost" or ipaddress.ip_address(url.hostname).is_loopback)
        self.assertGreater(url.port, 0)
        conn = http.client.HTTPConnection(url.hostname, url.port, timeout=5)
        try:
            conn.request("GET", url.path)
            response = conn.getresponse()
            html = response.read()
            self.assertEqual(response.status, 200)
            self.assertIn(b"<html", html.lower())
            conn.request("GET", "/portal/announcements")
            response = conn.getresponse()
            self.assertEqual(response.status, 200)
            self.assertIn("本地网关".encode(), response.read())
        finally:
            conn.close()

    def test_nonloopback_listen_is_rejected(self):
        self.config.write_text(self.config.read_text().replace('listen = "127.0.0.1:0"', 'listen = "0.0.0.0:0"'))
        result = subprocess.run([str(BINARY), "desktop", "--no-open"], cwd=ROOT, env=self.env,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=8)
        self.assertNotEqual(result.returncode, 0, result.stdout.decode(errors="replace"))

    @unittest.skipUnless(sys.platform == "darwin" and shutil.which("plutil"), "macOS and plutil are required for .app packaging")
    def test_package_uses_existing_binary_and_external_configuration(self):
        shell_check = subprocess.run(["sh", "-n", str(SCRIPT)], cwd=ROOT, capture_output=True, timeout=10)
        self.assertEqual(shell_check.returncode, 0, shell_check.stderr.decode(errors="replace"))
        bundle = self.root / "Sluice Local.app"
        result = subprocess.run(["sh", str(SCRIPT), str(BINARY), str(bundle), str(self.config.resolve())], cwd=ROOT,
                                capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr.decode(errors="replace"))
        info = bundle / "Contents/Info.plist"
        resources = bundle / "Contents/Resources"
        binary = resources / "sluice"
        launcher = bundle / "Contents/MacOS/launcher"
        self.assertTrue(binary.is_file())
        self.assertTrue(os.access(binary, os.X_OK))
        self.assertTrue(launcher.is_file())
        self.assertTrue(os.access(launcher, os.X_OK))
        self.assertEqual((resources / "config-path").read_text().strip(), str(self.config.resolve()))
        self.assertFalse((resources / self.config.name).exists())
        for path in bundle.rglob("*"):
            if path.is_file() and path.stat().st_size < 1024 * 1024:
                self.assertNotEqual(path.read_bytes(), self.config.read_bytes())
        with info.open("rb") as stream:
            plist = plistlib.load(stream)
        self.assertEqual(plist["CFBundleExecutable"], "launcher")
        check = subprocess.run(["plutil", "-lint", str(info)], capture_output=True, timeout=10)
        self.assertEqual(check.returncode, 0, check.stdout.decode(errors="replace"))
        check = subprocess.run(["sh", "-n", str(launcher)], capture_output=True, timeout=10)
        self.assertEqual(check.returncode, 0, check.stderr.decode(errors="replace"))
        sentinel = bundle / "preserve.txt"
        sentinel.write_text("do-not-overwrite")
        duplicate = subprocess.run(["sh", str(SCRIPT), str(BINARY), str(bundle), str(self.config.resolve())], cwd=ROOT,
                                   capture_output=True, timeout=10)
        self.assertNotEqual(duplicate.returncode, 0)
        self.assertEqual(sentinel.read_text(), "do-not-overwrite")
        self.assertEqual((resources / "config-path").read_text().strip(), str(self.config.resolve()))


if __name__ == "__main__":
    unittest.main()
