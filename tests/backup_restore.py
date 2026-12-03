"""Local SQLite snapshot/restore CLI acceptance; no gateway or provider is started."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import unittest

from gateway_e2e import BINARY, ROOT

SECRET = "backup-private-secret-must-not-be-packaged"


class BackupRestore(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.usage = self.root / "source-usage.sqlite"
        self.responses = self.root / "source-responses.sqlite"
        self.live = sqlite3.connect(self.usage)
        self.addCleanup(self.live.close)
        self.assertEqual(self.live.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower(), "wal")
        self.live.execute("PRAGMA wal_autocheckpoint=0")
        self.live.executescript('''
            CREATE TABLE usage_requests (
                request_id TEXT PRIMARY KEY NOT NULL, caller TEXT NOT NULL, alias TEXT NOT NULL,
                protocol TEXT NOT NULL, outcome TEXT NOT NULL, upstream TEXT NOT NULL, account TEXT NOT NULL,
                model TEXT NOT NULL, status INTEGER NOT NULL, started_at INTEGER NOT NULL,
                duration_ms INTEGER NOT NULL, first_byte_ms INTEGER, prompt_tokens INTEGER,
                completion_tokens INTEGER, total_tokens INTEGER
            );
            CREATE TABLE usage_attempts (
                request_id TEXT NOT NULL, attempt_index INTEGER NOT NULL, upstream TEXT NOT NULL,
                account TEXT NOT NULL, model TEXT NOT NULL, reason TEXT NOT NULL, status INTEGER,
                dispatched INTEGER NOT NULL, PRIMARY KEY(request_id, attempt_index)
            );
            PRAGMA user_version=1;
        ''')
        self.live.execute("INSERT INTO usage_requests VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                          ("request-wal", "team", "alias", "chat_completions", "success", "provider", "a", "model", 200, 100, 3, 1, 7, 4, 11))
        self.live.execute("INSERT INTO usage_attempts VALUES (?,?,?,?,?,?,?,?)", ("request-wal", 1, "provider", "a", "model", "success", 200, 1))
        self.live.commit()
        self.assertTrue(Path(str(self.usage) + "-wal").exists())
        with sqlite3.connect(self.responses) as connection:
            connection.executescript('''
                CREATE TABLE responses (
                    public_id TEXT PRIMARY KEY NOT NULL, upstream_id TEXT NOT NULL, caller TEXT NOT NULL,
                    alias TEXT NOT NULL, upstream TEXT NOT NULL, account TEXT NOT NULL,
                    model TEXT NOT NULL, base_url TEXT NOT NULL, expires_at INTEGER NOT NULL
                );
                PRAGMA user_version=1;
            ''')
            connection.execute("INSERT INTO responses VALUES (?,?,?,?,?,?,?,?,?)",
                               ("resp_public", "resp_provider", "team", "alias", "provider", "a", "model", "http://127.0.0.1:9/v1", 4102444800))
        self.config = self.root / "config.toml"
        self.config.write_text(f'''listen = "127.0.0.1:0"
[usage]
path = {json.dumps(str(self.usage))}
[response_store]
path = {json.dumps(str(self.responses))}
[models]
alias = [{{ upstream = "provider", model = "model" }}]
[upstreams.provider]
base_url = "http://127.0.0.1:9/v1"
[upstreams.provider.accounts]
a = "BACKUP_UNSET_ACCOUNT"
[callers.team]
key_env = "BACKUP_UNSET_CALLER"
models = ["alias"]
''')
        self.env = dict(os.environ, SLUICE_CONFIG=str(self.config), BACKUP_UNRELATED_SECRET=SECRET)
        self.env.pop("BACKUP_UNSET_ACCOUNT", None)
        self.env.pop("BACKUP_UNSET_CALLER", None)
        self.snapshot = self.root / "snapshot"
        self.restored = self.root / "restored"

    def run_cli(self, *args, ok=True):
        result = subprocess.run([str(BINARY), *map(str, args)], cwd=ROOT, env=self.env,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=20)
        if ok:
            self.assertEqual(result.returncode, 0, result.stdout.decode(errors="replace"))
        else:
            self.assertNotEqual(result.returncode, 0, result.stdout.decode(errors="replace"))
        self.assertNotIn(SECRET.encode(), result.stdout)
        return result

    def backup(self):
        self.run_cli("backup", self.snapshot)
        self.assertTrue((self.snapshot / "manifest.json").is_file())
        self.assertTrue((self.snapshot / "usage.sqlite").is_file())
        self.assertTrue((self.snapshot / "responses.sqlite").is_file())
        return json.loads((self.snapshot / "manifest.json").read_text())

    def assert_records(self, directory):
        with sqlite3.connect(directory / "usage.sqlite") as connection:
            self.assertEqual(connection.execute("PRAGMA integrity_check").fetchone()[0], "ok")
            self.assertEqual(connection.execute("SELECT request_id,prompt_tokens,completion_tokens,total_tokens FROM usage_requests").fetchall(),
                             [("request-wal", 7, 4, 11)])
            self.assertEqual(connection.execute("SELECT request_id,attempt_index,status FROM usage_attempts").fetchall(),
                             [("request-wal", 1, 200)])
        with sqlite3.connect(directory / "responses.sqlite") as connection:
            self.assertEqual(connection.execute("PRAGMA integrity_check").fetchone()[0], "ok")
            self.assertEqual(connection.execute("SELECT public_id,upstream_id FROM responses").fetchall(), [("resp_public", "resp_provider")])

    def test_online_wal_snapshot_restore_and_no_credentials(self):
        manifest = self.backup()
        self.assert_records(self.snapshot)
        self.assertEqual(manifest["version"], 1)
        self.assertGreater(manifest["created_at"], 0)
        files = {entry["name"]: entry for entry in manifest["files"]}
        self.assertEqual(set(files), {"usage.sqlite", "responses.sqlite"})
        for name, entry in files.items():
            data = (self.snapshot / name).read_bytes()
            self.assertEqual(entry["size_bytes"], len(data))
            self.assertEqual(entry["sha256"], hashlib.sha256(data).hexdigest())
        for path in self.snapshot.iterdir():
            self.assertTrue(path.is_file())
            self.assertNotIn(SECRET.encode(), path.read_bytes())
            self.assertNotIn(b"BACKUP_UNSET_ACCOUNT", path.read_bytes())
            self.assertNotIn(b"BACKUP_UNSET_CALLER", path.read_bytes())
        self.run_cli("restore", self.snapshot, self.restored)
        self.assert_records(self.restored)
        self.assertTrue(Path(str(self.usage) + "-wal").exists())
        self.assertEqual(self.live.execute("SELECT total_tokens FROM usage_requests").fetchone()[0], 11)

    def test_existing_destinations_are_never_modified(self):
        self.backup()
        for operation in ("backup", "restore"):
            target = self.root / ("existing-" + operation)
            target.mkdir()
            marker = target / "sentinel.txt"
            marker.write_text("preserve existing contents")
            args = ("backup", target) if operation == "backup" else ("restore", self.snapshot, target)
            self.run_cli(*args, ok=False)
            self.assertEqual(marker.read_text(), "preserve existing contents")
            self.assertEqual([item.name for item in target.iterdir()], ["sentinel.txt"])

    def test_tampered_database_is_rejected_without_creating_valid_restore(self):
        self.backup()
        altered = self.root / "altered"
        shutil.copytree(self.snapshot, altered)
        with sqlite3.connect(altered / "usage.sqlite") as connection:
            connection.execute("UPDATE usage_requests SET total_tokens=999 WHERE request_id='request-wal'")
        target = self.root / "tampered-output"
        self.run_cli("restore", altered, target, ok=False)
        self.assertFalse((target / "usage.sqlite").exists())
        self.assert_records(self.snapshot)

    def test_symlink_inputs_and_targets_are_rejected(self):
        self.backup()
        outside = self.root / "outside.sqlite"
        outside.write_bytes(b"outside-must-stay-unchanged")
        forged = self.root / "forged"
        forged.mkdir()
        for source in self.snapshot.iterdir():
            if source.name == "usage.sqlite":
                (forged / source.name).symlink_to(outside)
            else:
                shutil.copy2(source, forged / source.name)
        target = self.root / "forged-output"
        self.run_cli("restore", forged, target, ok=False)
        self.assertFalse((target / "usage.sqlite").exists())
        self.assertEqual(outside.read_bytes(), b"outside-must-stay-unchanged")
        existing = self.root / "existing-target"
        existing.mkdir()
        marker = existing / "sentinel.txt"
        marker.write_text("preserve")
        alias = self.root / "target-link"
        alias.symlink_to(existing, target_is_directory=True)
        self.run_cli("restore", self.snapshot, alias, ok=False)
        self.run_cli("backup", alias, ok=False)
        self.assertEqual(marker.read_text(), "preserve")
        self.assertEqual([item.name for item in existing.iterdir()], ["sentinel.txt"])

    def test_manifest_path_traversal_is_rejected(self):
        manifest = self.backup()
        def replace(value):
            if isinstance(value, str):
                return "../outside.sqlite" if value == "usage.sqlite" else value
            if isinstance(value, list):
                return [replace(item) for item in value]
            if isinstance(value, dict):
                return {replace(key): replace(item) for key, item in value.items()}
            return value
        altered = replace(manifest)
        self.assertNotEqual(altered, manifest)
        forged = self.root / "traversal"
        shutil.copytree(self.snapshot, forged)
        (forged / "manifest.json").write_text(json.dumps(altered))
        outside = self.root / "outside.sqlite"
        outside.write_bytes(b"outside-must-stay-unchanged")
        target = self.root / "traversal-output"
        self.run_cli("restore", forged, target, ok=False)
        self.assertFalse((target / "usage.sqlite").exists())
        self.assertEqual(outside.read_bytes(), b"outside-must-stay-unchanged")


if __name__ == "__main__":
    unittest.main()
