"""Docker Compose deployment acceptance for scripts/deploy.sh.

Needs Docker with the Compose v2 plugin (2.24+) and network access to pull base
images. The first run compiles Sluice in release mode inside the image build.
Every test uses its own Compose project, state directory and port, and removes
only the containers and volumes it created. All keys are generated test values.
"""
import http.client
import json
import os
import shutil
import stat
import subprocess
import tempfile
import time
import unittest
import uuid
from pathlib import Path

from gateway_e2e import ROOT, free_port

SCRIPT = ROOT / "scripts" / "deploy.sh"
DOCKER = shutil.which("docker")
IMAGE = "sluice:acceptance"
UPSTREAM = {"SLUICE_UPSTREAM_BASE_URL": "https://upstream.invalid/v1", "SLUICE_UPSTREAM_MODEL": "example-chat",
            "SLUICE_UPSTREAM_KEY": "upstream-acceptance-key"}


def compose_available():
    if not DOCKER:
        return False
    try:
        return subprocess.run([DOCKER, "compose", "version"], capture_output=True, timeout=30).returncode == 0 and \
            subprocess.run([DOCKER, "info"], capture_output=True, timeout=60).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


@unittest.skipUnless(compose_available(), "Docker with the compose plugin is required")
class ContainerDeployment(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.dir = Path(temp.name) / "state"
        self.config = self.dir / "config" / "sluice.toml"
        self.project = "sluice-acc-" + uuid.uuid4().hex[:10]
        self.port = free_port()
        self.mode = "sqlite"
        self.addCleanup(self.remove_project)

    def environment(self, timeout="240"):
        return dict(os.environ, SLUICE_IMAGE=IMAGE, SLUICE_DEPLOY_TIMEOUT=timeout)

    def deploy(self, *args, expect=0, timeout="240"):
        result = subprocess.run([str(SCRIPT), "--dir", str(self.dir), "--project", self.project, *args], cwd=ROOT,
                                env=self.environment(timeout), capture_output=True, text=True, timeout=3600)
        output = result.stdout + result.stderr
        self.assertEqual(result.returncode, expect, output)
        if (self.dir / ".env").exists():
            for secret in self.secrets():
                self.assertNotIn(secret, output)
        return output

    def secrets(self):
        names = ("SLUICE_CALLER_KEY", "SLUICE_OPERATOR_KEY", "SLUICE_UPSTREAM_KEY", "SLUICE_POSTGRES_PASSWORD",
                 "SLUICE_REDIS_PASSWORD")
        return [value for value in (self.env_value(name) for name in names) if value]

    def compose(self, *args, check=True):
        files = ["-f", str(ROOT / "deploy" / "compose.yaml")]
        if self.mode == "bundled":
            files += ["-f", str(ROOT / "deploy" / "compose.bundled.yaml")]
        env = dict(self.environment(), SLUICE_DEPLOY_DIR=str(self.dir))
        result = subprocess.run([DOCKER, "compose", "--project-name", self.project, "--env-file", str(self.dir / ".env"),
                                 *files, *args], cwd=ROOT, env=env, capture_output=True, text=True, timeout=600)
        if check:
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return result

    def remove_project(self):
        if (self.dir / ".env").exists() and (self.dir / "gateway.env").exists():
            self.compose("down", "--volumes", "--remove-orphans", check=False)

    def env_value(self, key):
        for line in (self.dir / ".env").read_text().splitlines():
            if line.startswith(key + "="):
                return line.split("=", 1)[1]
        return None

    def set_env(self, **values):
        path = self.dir / ".env"
        lines = path.read_text().splitlines()
        for key, value in values.items():
            replaced = [index for index, line in enumerate(lines) if line.startswith(key + "=")]
            if replaced:
                lines[replaced[0]] = f"{key}={value}"
            else:
                lines.append(f"{key}={value}")
        path.write_text("\n".join(lines) + "\n")

    def http(self, method, path, key=None, body=None):
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=15)
        headers = {"Authorization": "Bearer " + key} if key else {}
        payload = None
        if body is not None:
            payload = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        try:
            connection.request(method, path, payload, headers)
            response = connection.getresponse()
            return response.status, response.read()
        finally:
            connection.close()

    def wait_ready(self, seconds=120):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            try:
                if self.http("GET", "/readyz")[0] == 200:
                    return
            except OSError:
                pass
            time.sleep(1)
        self.fail("gateway did not become ready again")

    def inspect(self, service):
        container = self.compose("ps", "-q", service).stdout.strip()
        self.assertTrue(container, service)
        return json.loads(subprocess.run([DOCKER, "inspect", container], capture_output=True, text=True, check=True).stdout)[0]

    def prepare(self, mode):
        self.mode = mode
        output = self.deploy("--mode", mode, "init", expect=2)
        self.assertIn("SLUICE_UPSTREAM_BASE_URL", output)
        self.assertEqual(stat.S_IMODE((self.dir / ".env").stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(self.dir.stat().st_mode), 0o700)
        self.assertEqual(self.env_value("SLUICE_UID"), str(os.getuid()))
        self.assertFalse(self.config.exists())
        keys = {name: self.env_value(name) for name in ("SLUICE_CALLER_KEY", "SLUICE_OPERATOR_KEY")}
        for value in keys.values():
            self.assertRegex(value, r"^[0-9a-f]{64}$")
        self.deploy("init", expect=2)
        self.assertEqual({name: self.env_value(name) for name in keys}, keys)
        self.set_env(SLUICE_PORT=str(self.port), **UPSTREAM)
        return keys

    def assert_running(self, keys, output):
        self.assertIn("is running", output)
        self.assertEqual(self.http("GET", "/healthz")[0], 200)
        self.assertEqual(self.http("GET", "/readyz")[0], 200)
        self.assertEqual(self.http("GET", "/v1/models")[0], 401)
        status, raw = self.http("GET", "/v1/models", keys["SLUICE_CALLER_KEY"])
        self.assertEqual(status, 200, raw)
        self.assertIn("team-chat", [model["id"] for model in json.loads(raw)["data"]])
        status, raw = self.http("GET", "/admin/v1/status", keys["SLUICE_OPERATOR_KEY"])
        self.assertEqual(status, 200, raw)

    def assert_hardened(self):
        uid = self.compose("exec", "-T", "sluice", "id", "-u").stdout.strip()
        self.assertEqual(uid, str(os.getuid()))
        self.assertNotEqual(uid, "0")
        inspected = self.inspect("sluice")
        self.assertTrue(inspected["HostConfig"]["ReadonlyRootfs"])
        self.assertEqual(inspected["HostConfig"]["CapDrop"], ["ALL"])
        environment = "\n".join(inspected["Config"]["Env"])
        for name in ("SLUICE_POSTGRES_PASSWORD", "SLUICE_REDIS_PASSWORD", "SLUICE_UPSTREAM_BASE_URL", "SLUICE_UID"):
            self.assertNotIn(name + "=", environment)
        image = subprocess.run([DOCKER, "image", "inspect", IMAGE], capture_output=True, text=True, check=True).stdout
        history = subprocess.run([DOCKER, "history", "--no-trunc", IMAGE], capture_output=True, text=True, check=True).stdout
        for secret in self.secrets():
            self.assertNotIn(secret, image + history)

    def test_sqlite_lifecycle_console_writes_and_no_overwrite(self):
        keys = self.prepare("sqlite")
        self.assert_running(keys, self.deploy("up"))
        self.assert_hardened()
        config = self.config.read_text()
        self.assertIn('base_url = "https://upstream.invalid/v1"', config)
        self.assertEqual(stat.S_IMODE(self.config.stat().st_mode), 0o600)
        self.assertTrue((self.dir / "data" / "usage.sqlite").exists())
        published = self.compose("port", "sluice", "8787").stdout.strip()
        self.assertTrue(published.startswith("127.0.0.1:"), published)
        operator = keys["SLUICE_OPERATOR_KEY"]
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/alpha", operator)[0], 204)
        status, raw = self.http("GET", "/admin/v1/status", operator)
        revision = json.loads(raw)["revision"]
        changed = config.replace('primary = "SLUICE_UPSTREAM_KEY"', 'renamed = "SLUICE_UPSTREAM_KEY"')
        self.assertNotEqual(changed, config)
        status, raw = self.http("POST", "/admin/v1/config/preview", operator, {"revision": revision, "toml": changed})
        self.assertEqual(status, 200, raw)
        status, raw = self.http("POST", "/admin/v1/config/apply", operator, {"revision": revision, "toml": changed})
        self.assertEqual(status, 200, raw)
        self.assertIn('renamed = "SLUICE_UPSTREAM_KEY"', self.config.read_text())
        self.config.write_text(self.config.read_text() + "# operator note kept across deploys\n")
        self.assertIn("were kept", self.deploy("down"))
        self.assertEqual(self.compose("ps", "-q").stdout.strip(), "")
        self.assert_running(keys, self.deploy("up"))
        self.assertIn("# operator note kept across deploys", self.config.read_text())
        self.assertEqual(self.http("GET", "/admin/v1/identity/teams/alpha", operator)[0], 200)
        self.assertIn("use a new --dir", self.deploy("--mode", "bundled", "init", expect=1))
        self.assertIn("use a new --dir", self.deploy("--mode", "external", "up", expect=1))
        self.assertIn("sluice", self.deploy("status"))

    def test_bundled_databases_stay_on_loopback_and_survive_restarts(self):
        keys = self.prepare("bundled")
        self.assert_running(keys, self.deploy("up"))
        self.assert_hardened()
        operator = keys["SLUICE_OPERATOR_KEY"]
        self.assertEqual(self.http("PUT", "/admin/v1/identity/teams/alpha", operator)[0], 204)
        socket = ["exec", "-T", "postgres", "psql", "-U", "sluice", "-d", "sluice", "-XAt", "-c"]
        self.assertEqual(self.compose(*socket, "SELECT count(*) FROM sluice_usage_backend").stdout.strip(), "1")
        self.assertEqual(self.compose(*socket, "SELECT id FROM identity_teams").stdout.strip(), "alpha")
        self.assertEqual(self.compose(*socket, "SHOW listen_addresses").stdout.strip(), "127.0.0.1")
        tcp = ["exec", "-T", "postgres", "psql", "-h", "127.0.0.1", "-U", "sluice", "-d", "sluice", "-w", "-XAt", "-c", "SELECT 1"]
        denied = self.compose("exec", "-T", "-e", "PGPASSWORD=", *tcp[2:], check=False)
        self.assertNotEqual(denied.returncode, 0, denied.stdout)
        self.assertIn("password", denied.stderr.lower())
        password = self.env_value("SLUICE_POSTGRES_PASSWORD")
        allowed = self.compose("exec", "-T", "-e", "PGPASSWORD=" + password, *tcp[2:], check=False)
        self.assertEqual((allowed.returncode, allowed.stdout.strip()), (0, "1"), allowed.stderr)
        self.assertNotIn(password, allowed.stdout + allowed.stderr)
        unauthenticated = self.compose("exec", "-T", "-e", "REDISCLI_AUTH=", "redis", "redis-cli", "-h", "127.0.0.1",
                                       "ping", check=False)
        self.assertIn("NOAUTH", unauthenticated.stdout + unauthenticated.stderr)
        self.assertNotEqual(self.compose("exec", "-T", "redis", "id", "-u").stdout.strip(), "0")
        redis_args = " ".join(self.inspect("redis")["Args"])
        self.assertNotIn(self.env_value("SLUICE_REDIS_PASSWORD"), redis_args)
        published = self.inspect("net")["NetworkSettings"]["Ports"]
        self.assertEqual(list(published), ["8787/tcp"])
        self.assertTrue(all(binding["HostIp"] == "127.0.0.1" for binding in published["8787/tcp"]), published)
        postgres = self.inspect("postgres")["Id"]
        subprocess.run([DOCKER, "restart", postgres], capture_output=True, check=True, timeout=120)
        deadline = time.monotonic() + 120
        while self.inspect("postgres")["State"].get("Health", {}).get("Status") != "healthy":
            self.assertLess(time.monotonic(), deadline, "postgres did not become healthy after restart")
            time.sleep(1)
        self.wait_ready()
        # The gateway reconnects on a later request once the old connection is found closed.
        while self.http("GET", "/admin/v1/identity/teams/alpha", operator)[0] != 200:
            self.assertLess(time.monotonic(), deadline, "gateway did not recover after the PostgreSQL restart")
            time.sleep(1)
        self.deploy("down")
        self.assert_running(keys, self.deploy("up"))
        self.assertEqual(self.http("GET", "/admin/v1/identity/teams/alpha", operator)[0], 200)

    def test_external_mode_requires_urls_and_tls(self):
        self.mode = "external"
        self.deploy("--mode", "external", "init", expect=2)
        self.set_env(SLUICE_PORT=str(self.port), **UPSTREAM)
        output = self.deploy("init", expect=2)
        self.assertIn("SLUICE_USAGE_POSTGRES_URL", output)
        self.assertIn("SLUICE_REDIS_URL", output)
        self.set_env(SLUICE_USAGE_POSTGRES_URL='"postgresql://quoted"')
        self.assertIn("unquoted", self.deploy("init", expect=1))
        # A plaintext connection to a non-loopback database is refused before any connection attempt.
        self.set_env(SLUICE_USAGE_POSTGRES_URL="postgresql://sluice@db.example.invalid:5432/sluice?sslmode=disable",
                     SLUICE_REDIS_URL="redis://redis.example.invalid:6379/0")
        output = self.deploy("up", expect=1, timeout="60")
        self.assertIn("not rediss://", output)
        self.assertIn("PostgreSQL TLS is required", output + self.compose("logs", "--no-color", "sluice").stdout)
        try:
            status = self.http("GET", "/readyz")[0]
        except OSError:
            status = None
        self.assertNotEqual(status, 200)


if __name__ == "__main__":
    unittest.main()
