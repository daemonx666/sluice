use super::database::{Queries, Transaction};
use super::{IdentityError, Store, TeamRole, valid_identity_id};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::Serialize;
use std::{
    sync::{Arc, atomic::Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

const MAX_SESSIONS: i64 = 100_000;
const MAX_BINDINGS: i64 = 100_000;

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct LoginSession {
    pub team: String,
    pub member: String,
    pub expires_at: u64,
    pub role: TeamRole,
}

pub struct VerifiedLogin {
    pub team: String,
    pub issuer: String,
    pub subject: String,
    pub invitation: Option<[u8; 32]>,
    pub session: [u8; 32],
    pub assurance: Option<[u8; 32]>,
    pub now: u64,
    pub expires_at: u64,
    pub expected_member: Option<String>,
    pub expected_session: Option<[u8; 32]>,
    pub auth_time: Option<u64>,
}

pub(super) fn migrate(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch("CREATE TABLE identity_invitations (
        team_id TEXT NOT NULL, member_id TEXT NOT NULL, digest BLOB NOT NULL UNIQUE, expires_at INTEGER NOT NULL,
        PRIMARY KEY(team_id,member_id), FOREIGN KEY(team_id,member_id) REFERENCES identity_members(team_id,id)
    );
    CREATE TABLE identity_login_bindings (
        team_id TEXT NOT NULL, issuer TEXT NOT NULL, subject TEXT NOT NULL, member_id TEXT NOT NULL,
        PRIMARY KEY(team_id,issuer,subject), UNIQUE(team_id,member_id),
        FOREIGN KEY(team_id,member_id) REFERENCES identity_members(team_id,id)
    );
    CREATE TABLE identity_login_sessions (
        digest BLOB PRIMARY KEY NOT NULL, team_id TEXT NOT NULL, member_id TEXT NOT NULL, expires_at INTEGER NOT NULL,
        FOREIGN KEY(team_id,member_id) REFERENCES identity_members(team_id,id)
    );
    CREATE INDEX identity_login_sessions_expiry ON identity_login_sessions(expires_at);
    CREATE INDEX identity_login_sessions_member ON identity_login_sessions(team_id,member_id);")
}
fn valid_claim(s: &str) -> bool {
    !s.is_empty() && s.len() <= 2048 && !s.chars().any(char::is_control)
}
fn sql(_: rusqlite::Error) -> IdentityError {
    IdentityError::Unavailable
}
fn now() -> Result<u64, IdentityError> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| IdentityError::Unavailable)?
        .as_secs())
}
fn time(value: u64) -> Result<i64, IdentityError> {
    i64::try_from(value).map_err(|_| IdentityError::Invalid)
}
fn active(tx: &Transaction<'_>, team: &str, member: &str) -> Result<(), IdentityError> {
    let row: Option<(Option<i64>,Option<i64>)> = tx.query_row("SELECT t.revoked_at,m.revoked_at FROM identity_members m JOIN identity_teams t ON t.id=m.team_id WHERE m.team_id=?1 AND m.id=?2",params![team,member],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(sql)?;
    match row {
        None => Err(IdentityError::NotFound),
        Some((None, None)) => Ok(()),
        Some((a, b)) if a.is_some_and(|v| v < 0) || b.is_some_and(|v| v < 0) => {
            Err(IdentityError::Unavailable)
        }
        Some(_) => Err(IdentityError::Conflict),
    }
}
pub(super) fn issue_invitation(
    tx: &Transaction<'_>,
    team: &str,
    member: &str,
    digest: [u8; 32],
    expires: i64,
) -> Result<(), IdentityError> {
    active(tx, team, member)?;
    let already_bound: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM identity_login_bindings WHERE team_id=?1 AND member_id=?2 UNION ALL SELECT 1 FROM identity_local_credentials WHERE team_id=?1 AND member_id=?2)",
                params![team,member], |row| row.get(0),
            ).map_err(sql)?;
    if already_bound {
        return Err(IdentityError::Conflict);
    }
    let existing: Option<(String, String)> = tx
        .query_row(
            "SELECT team_id,member_id FROM identity_invitations WHERE digest=?1",
            [digest.as_slice()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(sql)?;
    if existing.is_some_and(|(t, m)| t != team || m != member) {
        return Err(IdentityError::Conflict);
    }
    tx.execute("INSERT INTO identity_invitations(team_id,member_id,digest,expires_at) VALUES(?1,?2,?3,?4) ON CONFLICT(team_id,member_id) DO UPDATE SET digest=excluded.digest,expires_at=excluded.expires_at",params![team,member,digest.as_slice(),expires]).map_err(sql)?;
    Ok(())
}

impl Store {
    pub async fn issue_login_invitation(
        &self,
        team: &str,
        member: &str,
        digest: [u8; 32],
        expires_at: u64,
    ) -> Result<(), IdentityError> {
        if !valid_identity_id(team) || !valid_identity_id(member) || expires_at <= now()? {
            return Err(IdentityError::Invalid);
        }
        let expires = time(expires_at)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        let team = team.to_owned();
        let member = member.to_owned();
        tokio::task::spawn_blocking(move || {
            let mut db = connection.lock().map_err(|_| IdentityError::Unavailable)?;
            let tx = db
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql)?;
            issue_invitation(&tx, &team, &member, digest, expires)?;
            tx.commit().map_err(sql)
        })
        .await
        .map_err(|_| IdentityError::Unavailable)?
    }
    pub async fn complete_verified_login(
        &self,
        login: VerifiedLogin,
    ) -> Result<LoginSession, IdentityError> {
        if !valid_identity_id(&login.team)
            || !valid_claim(&login.issuer)
            || !valid_claim(&login.subject)
            || login.expires_at <= login.now
        {
            return Err(IdentityError::Invalid);
        }
        let now = time(login.now)?;
        let expires = time(login.expires_at)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let tx=db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?;
            let bound:Option<String>=tx.query_row("SELECT member_id FROM identity_login_bindings WHERE team_id=?1 AND issuer=?2 AND subject=?3",params![login.team,login.issuer,login.subject],|r|r.get(0)).optional().map_err(sql)?;
            let member=if let Some(invite)=login.invitation {
                let invitation:Option<(String,String,i64)>=tx.query_row("SELECT team_id,member_id,expires_at FROM identity_invitations WHERE digest=?1",[invite.as_slice()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(sql)?;
                let (team,member,expiry)=invitation.ok_or(IdentityError::NotFound)?;
                if expiry<0 {return Err(IdentityError::Unavailable);}
                if team!=login.team||expiry<=now {return Err(IdentityError::NotFound);}
                if !valid_identity_id(&member) {return Err(IdentityError::Unavailable);}
                active(&tx,&team,&member)?;
                let local_bound:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM identity_local_credentials WHERE team_id=?1 AND member_id=?2)",params![team,member],|r|r.get(0)).map_err(sql)?;
                if local_bound {return Err(IdentityError::Conflict);}
                if bound.as_ref().is_some_and(|b|b!=&member) {return Err(IdentityError::Conflict);}
                if bound.is_none() {
                    let count:i64=tx.query_row("SELECT COUNT(*) FROM identity_login_bindings",rusqlite::params![],|r|r.get(0)).map_err(sql)?;
                    if count>=MAX_BINDINGS {return Err(IdentityError::Unavailable);}
                    tx.execute("INSERT INTO identity_login_bindings(team_id,issuer,subject,member_id) VALUES(?1,?2,?3,?4)",params![login.team,login.issuer,login.subject,member]).map_err(sql)?;
                }
                tx.execute("DELETE FROM identity_invitations WHERE digest=?1",[invite.as_slice()]).map_err(sql)?;
                member
            } else { bound.ok_or(IdentityError::NotFound)? };
            if !valid_identity_id(&member) {return Err(IdentityError::Unavailable);}
            if login.expected_member.as_ref().is_some_and(|expected| expected != &member) {return Err(IdentityError::Conflict);}
            active(&tx,&login.team,&member)?;
            if let Some(previous)=login.expected_session {
                let exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM identity_login_sessions WHERE digest=?1 AND team_id=?2 AND member_id=?3 AND expires_at>?4)",params![previous.as_slice(),login.team,member,now],|r|r.get(0)).map_err(sql)?;
                if !exists {return Err(IdentityError::NotFound);}
                tx.execute("DELETE FROM identity_login_sessions WHERE digest=?1",[previous.as_slice()]).map_err(sql)?;
            }
            tx.execute("DELETE FROM identity_login_sessions WHERE expires_at<=?1",[now]).map_err(sql)?;
            let count:i64=tx.query_row("SELECT COUNT(*) FROM identity_login_sessions",rusqlite::params![],|r|r.get(0)).map_err(sql)?;
            if count>=MAX_SESSIONS {return Err(IdentityError::Unavailable);}
            let duplicate:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM identity_login_sessions WHERE digest=?1)",[login.session.as_slice()],|r|r.get(0)).map_err(sql)?;
            if duplicate {return Err(IdentityError::Conflict);}
            let role:String=tx.query_row("SELECT role FROM identity_members WHERE team_id=?1 AND id=?2",params![login.team,member],|r|r.get(0)).map_err(sql)?;
            let role=TeamRole::parse(&role)?;
            tx.execute("INSERT INTO identity_login_sessions(digest,team_id,member_id,expires_at,assurance) VALUES(?1,?2,?3,?4,?5)",params![login.session.as_slice(),login.team,member,expires,login.assurance.as_ref().map(|x|x.as_slice())]).map_err(sql)?;
            if let Some(auth_time)=login.auth_time {
                let auth_time=i64::try_from(auth_time).map_err(|_|IdentityError::Invalid)?;
                if auth_time>now {return Err(IdentityError::Invalid);}
                tx.execute("INSERT INTO identity_oidc_reauth(digest,team_id,member_id,auth_time) VALUES(?1,?2,?3,?4)",params![login.session.as_slice(),login.team,member,auth_time]).map_err(sql)?;
            }
            tx.commit().map_err(sql)?;
            Ok(LoginSession { team:login.team,member,expires_at:login.expires_at,role })
        }).await.map_err(|_|IdentityError::Unavailable)?
    }
    pub async fn lookup_login_session(
        &self,
        digest: [u8; 32],
        now: u64,
        assurance: Option<[u8; 32]>,
    ) -> Result<Option<LoginSession>, IdentityError> {
        let now = time(now)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let db=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            type SessionRow = (String, String, i64, Option<i64>, Option<i64>, String, Option<Vec<u8>>);
            let row: Option<SessionRow> = db.query_row("SELECT s.team_id,s.member_id,s.expires_at,t.revoked_at,m.revoked_at,m.role,s.assurance FROM identity_login_sessions s JOIN identity_members m ON m.team_id=s.team_id AND m.id=s.member_id JOIN identity_teams t ON t.id=s.team_id WHERE s.digest=?1 AND NOT EXISTS (SELECT 1 FROM relay_users r WHERE r.team_id=s.team_id AND r.member_id=s.member_id AND r.status<>'active')",[digest.as_slice()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?))).optional().map_err(sql)?;
            let Some((team,member,expires,tr,mr,role,stored_assurance))=row else {return Ok(None);};
            if !valid_identity_id(&team)||!valid_identity_id(&member)||expires<0||tr.is_some_and(|v|v<0)||mr.is_some_and(|v|v<0) {return Err(IdentityError::Unavailable);}
            if stored_assurance.as_ref().is_some_and(|v|v.len()!=32) {return Err(IdentityError::Unavailable);}
            let role=TeamRole::parse(&role)?;
            if expires<=now||tr.is_some()||mr.is_some()||stored_assurance.as_deref()!=assurance.as_ref().map(|v|v.as_slice()) {return Ok(None);}
            Ok(Some(LoginSession {team,member,expires_at:expires as u64,role}))
        }).await.map_err(|_|IdentityError::Unavailable)?
    }
    pub async fn revoke_login_session(&self, digest: [u8; 32]) -> Result<(), IdentityError> {
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db = connection.lock().map_err(|_| IdentityError::Unavailable)?;
            let tx = db
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql)?;
            tx.execute(
                "DELETE FROM identity_login_sessions WHERE digest=?1",
                [digest.as_slice()],
            )
            .map_err(sql)?;
            tx.commit().map_err(sql)
        })
        .await
        .map_err(|_| IdentityError::Unavailable)?
    }
}
