"""Business MCP call-record migration drills against real SQLite, PostgreSQL and Redis.

Build first. Set TEST_BUSINESS_MCP_LEGACY_BINARY to the previous release (the one before
business MCP call records, usage schema version 20). PostgreSQL drills also need TEST_PG_DSN
pointing at a disposable loopback database, psql in PATH and redis-server. Each test uses its
own schema and Redis instance; nothing is dropped. The helpers come from the local
authentication drill module, which is referenced as a module so its tests are not collected
twice. All data is synthetic.
"""
import os
import sqlite3
import subprocess
import unittest

import local_auth_migration as base
from gateway_e2e import BINARY, ROOT, free_port

LEGACY = os.environ.get("TEST_BUSINESS_MCP_LEGACY_BINARY")
ROW = ("migration-call-1", "a", "alpha", "alice", "crm", "echo", "finished", "ok", 1, 0, "unknown", None, 1700000000,
       1700000001, 5)
COLUMNS = ("request_id,caller,team_id,member_id,service,tool,state,status,dispatches,result_unknown,"
           "cost_state,cost_micros,started_at,finished_at,duration_ms")


def sqlite_insert(db):
    with sqlite3.connect(db) as connection:
        connection.execute("INSERT INTO business_mcp_calls(%s) VALUES (%s)" % (COLUMNS, ",".join("?" * len(ROW))), ROW)


def sqlite_rows(db):
    with sqlite3.connect(db) as connection:
        return connection.execute("SELECT %s FROM business_mcp_calls" % COLUMNS).fetchall()


@unittest.skipUnless(LEGACY, "set TEST_BUSINESS_MCP_LEGACY_BINARY to the release before business MCP records")
class SqliteMigration(base.Drill):
    def test_upgrade_old_binary_refusal_and_rollback(self):
        db = self.root / "usage.sqlite"
        legacy, port = self.start(LEGACY, db=db, local_auth=False)
        self.assertEqual(self.chat(port)[0], 200)
        self.stop(legacy)
        with sqlite3.connect(db) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 20)
            self.assertIsNone(connection.execute("SELECT name FROM sqlite_master WHERE name='business_mcp_calls'").fetchone())
        backup = self.root / "pre-upgrade"
        legacy_config = self.root / ("config-%d.toml" % port)
        result = subprocess.run([LEGACY, "backup", str(backup)], cwd=ROOT, env=self.environment(legacy_config),
                                capture_output=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr.decode(errors="replace"))
        current, port = self.start(BINARY, db=db, local_auth=False)
        with sqlite3.connect(db) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 21)
            sql = connection.execute("SELECT sql FROM sqlite_master WHERE name='business_mcp_calls'").fetchone()[0]
            self.assertNotIn("CHECK", sql.upper())
            self.assertIsNotNone(connection.execute(
                "SELECT name FROM sqlite_master WHERE name='business_mcp_calls_caller'").fetchone())
        self.assertEqual(self.chat(port)[0], 200)
        self.stop(current)
        sqlite_insert(db)
        process, port, log, _ = self.launch(LEGACY, db=db, local_auth=False)
        self.assertFalse(self.wait_ready(process, port, log), "the previous release opened an upgraded database")
        self.assertNotEqual(process.returncode, 0)
        self.assertEqual(sqlite_rows(db), [ROW])
        with sqlite3.connect(db) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 21)
        restored = self.root / "restored"
        result = subprocess.run([LEGACY, "restore", str(backup), str(restored)], cwd=ROOT,
                                env=self.environment(legacy_config), capture_output=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr.decode(errors="replace"))
        rollback, port = self.start(LEGACY, db=restored / "usage.sqlite", local_auth=False)
        self.assertEqual(self.chat(port)[0], 200)
        self.stop(rollback)
        again, port = self.start(BINARY, db=restored / "usage.sqlite", local_auth=False)
        self.assertEqual(self.chat(port)[0], 200)
        with sqlite3.connect(restored / "usage.sqlite") as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 21)


class PostgresMigration(base.PostgresDrill):
    def assert_calls_schema(self):
        self.assertEqual(self.sql("SELECT string_agg(version::text, ',') FROM sluice_business_mcp_schema"), "1")
        self.assertEqual(self.sql("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=current_schema() "
                                  "AND table_name='business_mcp_calls'"), "1")
        checks = self.sql("SELECT COUNT(*) FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid "
                          "JOIN pg_namespace n ON n.oid=t.relnamespace WHERE n.nspname=current_schema() "
                          "AND c.contype='c' AND t.relname='business_mcp_calls'")
        self.assertEqual(checks, "0")
        self.assertEqual(self.sql("SELECT COUNT(*) FROM pg_indexes WHERE schemaname=current_schema() "
                                  "AND indexname='business_mcp_calls_caller'"), "1")

    def insert_row(self):
        values = ",".join("NULL" if v is None else ("'%s'" % v if isinstance(v, str) else str(v)) for v in ROW)
        self.sql("INSERT INTO business_mcp_calls(%s) VALUES (%s)" % (COLUMNS, values))

    @unittest.skipUnless(LEGACY, "set TEST_BUSINESS_MCP_LEGACY_BINARY to the release before business MCP records")
    def test_incremental_upgrade_with_two_nodes_starting_together(self):
        legacy, port = self.start(LEGACY, namespace=self.namespace, local_auth=False)
        self.assertEqual(self.chat(port)[0], 200)
        self.stop(legacy)
        self.assertEqual(self.sql("SELECT to_regclass('sluice_business_mcp_schema') IS NULL "
                                  "AND to_regclass('business_mcp_calls') IS NULL"), "t")
        (first, a), (second, b) = self.start_many(2, BINARY, namespace=self.namespace, local_auth=False)
        self.assert_calls_schema()
        for port in (a, b):
            self.assertEqual(self.chat(port)[0], 200)
        self.insert_row()
        self.stop(first)
        self.stop(second)
        marker = self.sql("SELECT string_agg(version::text, ',') FROM sluice_business_mcp_schema")
        before = self.sql("SELECT COUNT(*) FROM usage_requests")
        process, port, log, _ = self.launch(LEGACY, namespace=self.namespace, local_auth=False)
        shared = self.wait_ready(process, port, log)
        if shared:
            # If the previous release shares the upgraded schema it must still serve its data.
            self.assertEqual(self.chat(port)[0], 200)
            self.stop(process)
            self.assertGreaterEqual(int(self.sql("SELECT COUNT(*) FROM usage_requests")), int(before))
        else:
            self.assertNotEqual(process.returncode, 0)
        print("previous release on upgraded PostgreSQL schema:", "starts" if shared else "refuses")
        self.assertEqual(marker, "1")
        self.assertEqual(self.sql("SELECT string_agg(version::text, ',') FROM sluice_business_mcp_schema"), marker)
        self.assertEqual(self.sql("SELECT COUNT(*) FROM business_mcp_calls"), "1")
        (third, c), (fourth, d) = self.start_many(2, BINARY, namespace=self.namespace, local_auth=False)
        self.assert_calls_schema()
        self.assertEqual(self.sql("SELECT COUNT(*) FROM business_mcp_calls"), "1")

    def test_fresh_schema_and_sqlite_snapshot_import_include_call_records(self):
        nodes = self.start_many(2, BINARY, namespace=self.namespace, local_auth=False)
        self.assert_calls_schema()
        for process, _ in nodes:
            self.stop(process)
        db = self.root / "source.sqlite"
        source, port = self.start(BINARY, db=db, local_auth=False)
        self.assertEqual(self.chat(port)[0], 200)
        self.stop(source)
        sqlite_insert(db)
        snapshot = self.root / "snapshot.sqlite"
        with sqlite3.connect(db) as src, sqlite3.connect(snapshot) as dst:
            src.backup(dst)
        self.pg_dsn = self.schema_dsn()
        # A Redis namespace belongs to one usage authority, so the new schema gets its own.
        self.namespace = self.namespace + "-import"
        path = self.root / "import.toml"
        path.write_text(self.config(free_port(), namespace=self.namespace, local_auth=False))
        result = subprocess.run([str(BINARY), "migrate-usage-postgres", str(snapshot)], cwd=ROOT,
                                env=self.environment(path), capture_output=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr.decode(errors="replace"))
        self.assert_calls_schema()
        self.assertEqual(self.sql("SELECT COUNT(*) FROM business_mcp_calls"), "1")
        self.assertEqual(self.sql("SELECT request_id||'|'||caller||'|'||state||'|'||result_unknown||'|'||cost_state "
                                  "FROM business_mcp_calls"), "migration-call-1|a|finished|0|unknown")
        target, port = self.start(BINARY, namespace=self.namespace, local_auth=False)
        self.assertEqual(self.chat(port)[0], 200)


if __name__ == "__main__":
    unittest.main()
