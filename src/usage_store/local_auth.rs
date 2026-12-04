// Local authentication data is separated from the legacy OIDC binding and
// session columns so old binaries cannot mistake a local session for OIDC.
pub(super) const SCHEMA: &str = "
CREATE UNIQUE INDEX identity_login_session_owner ON identity_login_sessions(digest,team_id,member_id);
CREATE TABLE identity_oidc_reauth (
    digest BLOB PRIMARY KEY NOT NULL, team_id TEXT NOT NULL, member_id TEXT NOT NULL, auth_time INTEGER NOT NULL,
    FOREIGN KEY(digest,team_id,member_id) REFERENCES identity_login_sessions(digest,team_id,member_id) ON DELETE CASCADE,
    FOREIGN KEY(team_id,member_id) REFERENCES identity_members(team_id,id)
);
CREATE TABLE identity_local_credentials (
    team_id TEXT NOT NULL, member_id TEXT NOT NULL, password_hash TEXT NOT NULL,
    credential_version INTEGER NOT NULL, policy_version INTEGER NOT NULL,
    PRIMARY KEY(team_id,member_id),
    FOREIGN KEY(team_id,member_id) REFERENCES identity_members(team_id,id)
);
CREATE TABLE identity_local_session_state (
    digest BLOB PRIMARY KEY NOT NULL, team_id TEXT NOT NULL, member_id TEXT NOT NULL,
    provider TEXT NOT NULL, authenticated_at INTEGER NOT NULL, method TEXT NOT NULL,
    credential_version INTEGER NOT NULL, policy_version INTEGER NOT NULL, passkey_id BLOB,
    FOREIGN KEY(digest,team_id,member_id) REFERENCES identity_login_sessions(digest,team_id,member_id) ON DELETE CASCADE,
    FOREIGN KEY(team_id,member_id) REFERENCES identity_members(team_id,id)
);
CREATE INDEX identity_local_session_member ON identity_local_session_state(team_id,member_id);
CREATE TABLE identity_local_totp (
    team_id TEXT NOT NULL, member_id TEXT NOT NULL, factor_id TEXT NOT NULL,
    key_id TEXT NOT NULL, nonce BLOB NOT NULL, ciphertext BLOB NOT NULL,
    factor_version INTEGER NOT NULL, last_step INTEGER, confirmed INTEGER NOT NULL,
    PRIMARY KEY(team_id,member_id,factor_id),
    FOREIGN KEY(team_id,member_id) REFERENCES identity_members(team_id,id)
);
CREATE TABLE identity_local_passkeys (
    credential_id BLOB PRIMARY KEY NOT NULL, team_id TEXT NOT NULL, member_id TEXT NOT NULL,
    credential_json TEXT NOT NULL, credential_version INTEGER NOT NULL,
    FOREIGN KEY(team_id,member_id) REFERENCES identity_members(team_id,id)
);
CREATE INDEX identity_local_passkeys_member ON identity_local_passkeys(team_id,member_id);
CREATE TABLE identity_local_challenges (
    digest BLOB PRIMARY KEY NOT NULL, team_id TEXT NOT NULL, member_id TEXT NOT NULL,
    purpose TEXT NOT NULL, state TEXT NOT NULL, credential_version INTEGER NOT NULL, policy_version INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    FOREIGN KEY(team_id,member_id) REFERENCES identity_members(team_id,id)
);
CREATE INDEX identity_local_challenges_expiry ON identity_local_challenges(expires_at);
CREATE TABLE identity_local_recovery_codes (
    team_id TEXT NOT NULL, member_id TEXT NOT NULL, digest BLOB NOT NULL,
    PRIMARY KEY(team_id,member_id,digest),
    FOREIGN KEY(team_id,member_id) REFERENCES identity_members(team_id,id)
);
CREATE TABLE identity_local_recovery_tokens (
    digest BLOB PRIMARY KEY NOT NULL, team_id TEXT NOT NULL, member_id TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    FOREIGN KEY(team_id,member_id) REFERENCES identity_members(team_id,id)
);
CREATE INDEX identity_local_recovery_tokens_expiry ON identity_local_recovery_tokens(expires_at);
";

pub(super) fn migrate(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch(SCHEMA)
}

#[cfg(test)]
mod tests {
    use rusqlite::{Connection, params};

    fn store() -> Connection {
        let mut db = Connection::open_in_memory().unwrap();
        super::super::Store::migrate_sqlite(&mut db).unwrap();
        db.execute_batch(
            "INSERT INTO identity_teams(id) VALUES('alpha'),('beta');
             INSERT INTO identity_members(team_id,id) VALUES('alpha','alice'),('beta','alice');
             INSERT INTO identity_login_sessions(digest,team_id,member_id,expires_at) VALUES(x'01','alpha','alice',4102444800);",
        )
        .unwrap();
        db
    }

    #[test]
    fn schema_is_current_and_adds_no_check_constraints() {
        assert!(!super::SCHEMA.to_ascii_uppercase().contains("CHECK"));
        let db = store();
        let version: i64 = db
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(version, 20);
        let added: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND (name LIKE 'identity_local_%' OR name='identity_oidc_reauth') AND upper(sql) NOT LIKE '%CHECK%'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(added, 8);
    }

    #[test]
    fn session_state_follows_its_session_and_owner() {
        let db = store();
        db.execute(
            "INSERT INTO identity_local_session_state(digest,team_id,member_id,provider,authenticated_at,method,credential_version,policy_version) VALUES(x'01','alpha','alice','local',1,'password_totp',1,1)",
            [],
        )
        .unwrap();
        // The composite key keeps state from pointing at another member's session.
        assert!(db.execute(
            "INSERT INTO identity_oidc_reauth(digest,team_id,member_id,auth_time) VALUES(x'01','beta','alice',1)",
            [],
        ).is_err());
        db.execute("DELETE FROM identity_login_sessions WHERE digest=x'01'", [])
            .unwrap();
        let remaining: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM identity_local_session_state",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(remaining, 0);
    }

    #[test]
    fn credential_ids_are_unique_across_teams_and_owned_by_members() {
        let db = store();
        let insert = "INSERT INTO identity_local_passkeys(credential_id,team_id,member_id,credential_json,credential_version) VALUES(?1,?2,?3,'{}',1)";
        db.execute(insert, params![b"same".as_slice(), "alpha", "alice"])
            .unwrap();
        assert!(
            db.execute(insert, params![b"same".as_slice(), "beta", "alice"])
                .is_err()
        );
        assert!(
            db.execute(insert, params![b"other".as_slice(), "gamma", "alice"])
                .is_err()
        );
    }
}
