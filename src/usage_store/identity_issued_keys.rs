use super::database::{Queries, Row, Transaction};
use super::{IdentityError, Store, valid_identity_caller, valid_identity_id};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::Serialize;
use std::sync::{Arc, atomic::Ordering};

const MAX_ACTIVE_KEYS: i64 = 1024;
const KEY_PAGE_SIZE: i64 = 1024;
pub const MAX_ISSUED_KEY_DAYS: u64 = 90;
const MAX_TTL: u64 = MAX_ISSUED_KEY_DAYS * 24 * 60 * 60;

#[derive(Clone, Debug, Serialize)]
pub struct IssuedKey {
    pub id: String,
    pub caller: String,
    pub label: String,
    pub created_at: u64,
    pub expires_at: u64,
    pub revoked_at: Option<u64>,
}
#[derive(Clone, Debug)]
pub struct KeyOwner {
    pub team: String,
    pub member: String,
    pub session: [u8; 32],
    pub now: u64,
}
pub struct IssueKey {
    pub owner: KeyOwner,
    pub caller: String,
    pub label: String,
    pub id: String,
    pub digest: [u8; 32],
    pub expires_at: u64,
}

pub(super) fn migrate(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch("CREATE UNIQUE INDEX identity_keys_ownership ON identity_keys(caller,team_id,member_id);
    CREATE TABLE identity_issued_keys (
        id TEXT PRIMARY KEY NOT NULL, caller TEXT NOT NULL, team_id TEXT NOT NULL, member_id TEXT NOT NULL,
        label TEXT NOT NULL, digest BLOB NOT NULL UNIQUE, created_at INTEGER NOT NULL, expires_at INTEGER NOT NULL, revoked_at INTEGER,
        FOREIGN KEY(caller,team_id,member_id) REFERENCES identity_keys(caller,team_id,member_id)
    );
    CREATE INDEX identity_issued_keys_member ON identity_issued_keys(team_id,member_id,created_at,id);")
}
fn sql(_: rusqlite::Error) -> IdentityError {
    IdentityError::Unavailable
}
fn valid_label(s: &str) -> bool {
    s.chars().count() <= 128 && !s.chars().any(char::is_control)
}
fn valid_owner(owner: &KeyOwner) -> Result<i64, IdentityError> {
    if !valid_identity_id(&owner.team) || !valid_identity_id(&owner.member) {
        return Err(IdentityError::Invalid);
    }
    i64::try_from(owner.now).map_err(|_| IdentityError::Invalid)
}
fn authorize(tx: &Transaction<'_>, owner: &KeyOwner, now: i64) -> Result<(), IdentityError> {
    let valid:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM identity_login_sessions s JOIN identity_members m ON m.team_id=s.team_id AND m.id=s.member_id JOIN identity_teams t ON t.id=s.team_id WHERE s.digest=?1 AND s.team_id=?2 AND s.member_id=?3 AND s.expires_at>max(?4,unixepoch()) AND m.revoked_at IS NULL AND t.revoked_at IS NULL AND NOT EXISTS (SELECT 1 FROM relay_users r WHERE r.team_id=s.team_id AND r.member_id=s.member_id AND r.status<>'active'))",params![owner.session.as_slice(),owner.team,owner.member,now],|r|r.get(0)).map_err(sql)?;
    if valid && super::local_auth_store::session_current(tx, &owner.session)? {
        Ok(())
    } else {
        Err(IdentityError::NotFound)
    }
}
type KeyRow = (String, String, String, i64, i64, Option<i64>);
fn row(r: &Row<'_>) -> rusqlite::Result<KeyRow> {
    Ok((
        r.get(0)?,
        r.get(1)?,
        r.get(2)?,
        r.get(3)?,
        r.get(4)?,
        r.get(5)?,
    ))
}
fn decode(
    (id, caller, label, created, expires, revoked): KeyRow,
) -> Result<IssuedKey, IdentityError> {
    if !valid_identity_id(&id)
        || !valid_identity_caller(&caller)
        || !valid_label(&label)
        || created < 0
        || expires <= created
        || revoked.is_some_and(|v| v < 0)
    {
        return Err(IdentityError::Unavailable);
    }
    Ok(IssuedKey {
        id,
        caller,
        label,
        created_at: created as u64,
        expires_at: expires as u64,
        revoked_at: revoked.map(|v| v as u64),
    })
}
pub(super) fn resolve_at(
    db: &impl Queries,
    digest: &[u8; 32],
    now: i64,
) -> Result<Option<String>, IdentityError> {
    let caller:Option<String>=db.query_row("SELECT k.caller FROM identity_issued_keys k JOIN identity_keys c ON c.caller=k.caller AND c.team_id=k.team_id AND c.member_id=k.member_id JOIN identity_members m ON m.team_id=k.team_id AND m.id=k.member_id JOIN identity_teams t ON t.id=k.team_id WHERE k.digest=?1 AND k.expires_at>max(?2,unixepoch()) AND k.revoked_at IS NULL AND c.revoked_at IS NULL AND m.revoked_at IS NULL AND t.revoked_at IS NULL AND NOT EXISTS (SELECT 1 FROM relay_users r WHERE r.team_id=k.team_id AND r.member_id=k.member_id AND r.status<>'active')",params![digest.as_slice(),now],|r|r.get(0)).optional().map_err(sql)?;
    if caller.as_ref().is_some_and(|s| !valid_identity_caller(s)) {
        return Err(IdentityError::Unavailable);
    }
    Ok(caller)
}

impl Store {
    pub async fn member_key_callers(&self, owner: &KeyOwner) -> Result<Vec<String>, IdentityError> {
        let now = valid_owner(owner)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let owner = owner.clone();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let tx=db.transaction().map_err(sql)?; authorize(&tx,&owner,now)?;
            let mut stmt=tx.prepare("SELECT caller FROM identity_keys WHERE team_id=?1 AND member_id=?2 AND revoked_at IS NULL ORDER BY caller LIMIT 4097").map_err(sql)?;
            let rows=stmt.query_map(params![owner.team,owner.member],|r|r.get::<_,String>(0)).map_err(sql)?;
            let mut out=Vec::new(); for row in rows {let caller=row.map_err(sql)?; if !valid_identity_caller(&caller){return Err(IdentityError::Unavailable);} out.push(caller);}
            if out.len()>4096 {return Err(IdentityError::Unavailable);} Ok(out)
        }).await.map_err(|_|IdentityError::Unavailable)?
    }
    pub async fn list_member_keys(
        &self,
        owner: &KeyOwner,
    ) -> Result<Vec<IssuedKey>, IdentityError> {
        let now = valid_owner(owner)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let owner = owner.clone();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let tx=db.transaction().map_err(sql)?; authorize(&tx,&owner,now)?;
            let mut stmt=tx.prepare("SELECT k.id,k.caller,k.label,k.created_at,k.expires_at,COALESCE(k.revoked_at,c.revoked_at)
                 FROM identity_issued_keys k JOIN identity_keys c ON c.caller=k.caller
                 WHERE k.team_id=?1 AND k.member_id=?2
                 ORDER BY (k.revoked_at IS NULL AND c.revoked_at IS NULL AND k.expires_at>?3) DESC,
                          k.created_at DESC,k.id DESC LIMIT ?4").map_err(sql)?;
            let rows=stmt.query_map(params![owner.team,owner.member,now,KEY_PAGE_SIZE],row).map_err(sql)?;
            let mut out=Vec::new(); for item in rows {out.push(decode(item.map_err(sql)?)?);}
            Ok(out)
        }).await.map_err(|_|IdentityError::Unavailable)?
    }
    pub async fn issue_member_key(&self, issue: IssueKey) -> Result<IssuedKey, IdentityError> {
        let now = valid_owner(&issue.owner)?;
        if !valid_identity_caller(&issue.caller)
            || !valid_identity_id(&issue.id)
            || !valid_label(&issue.label)
            || issue.expires_at <= issue.owner.now
            || issue.expires_at - issue.owner.now > MAX_TTL
        {
            return Err(IdentityError::Invalid);
        }
        let expires = i64::try_from(issue.expires_at).map_err(|_| IdentityError::Invalid)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let tx=db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?; authorize(&tx,&issue.owner,now)?;
            let owns:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM identity_keys WHERE caller=?1 AND team_id=?2 AND member_id=?3 AND revoked_at IS NULL)",params![issue.caller,issue.owner.team,issue.owner.member],|r|r.get(0)).map_err(sql)?;
            if !owns{return Err(IdentityError::NotFound);}
            let count:i64=tx.query_row("SELECT COUNT(*) FROM identity_issued_keys k JOIN identity_keys c ON c.caller=k.caller
                 WHERE k.team_id=?1 AND k.member_id=?2 AND k.revoked_at IS NULL AND c.revoked_at IS NULL AND k.expires_at>?3",params![issue.owner.team,issue.owner.member,now],|r|r.get(0)).map_err(sql)?;
            if count>=MAX_ACTIVE_KEYS{return Err(IdentityError::Conflict);}
            let exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM identity_issued_keys WHERE id=?1 OR digest=?2)",params![issue.id,issue.digest.as_slice()],|r|r.get(0)).map_err(sql)?;
            if exists{return Err(IdentityError::Conflict);}
            tx.execute("INSERT INTO identity_issued_keys(id,caller,team_id,member_id,label,digest,created_at,expires_at,revoked_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,NULL)",params![issue.id,issue.caller,issue.owner.team,issue.owner.member,issue.label,issue.digest.as_slice(),now,expires]).map_err(sql)?;
            tx.commit().map_err(sql)?;
            Ok(IssuedKey{id:issue.id,caller:issue.caller,label:issue.label,created_at:issue.owner.now,expires_at:issue.expires_at,revoked_at:None})
        }).await.map_err(|_|IdentityError::Unavailable)?
    }
    pub async fn revoke_member_key(&self, owner: &KeyOwner, id: &str) -> Result<(), IdentityError> {
        let now = valid_owner(owner)?;
        if !valid_identity_id(id) {
            return Err(IdentityError::Invalid);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let owner = owner.clone();
        let id = id.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let tx=db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?; authorize(&tx,&owner,now)?;
            let changed=tx.execute("UPDATE identity_issued_keys SET revoked_at=COALESCE(revoked_at,?4) WHERE id=?1 AND team_id=?2 AND member_id=?3",params![id,owner.team,owner.member,now]).map_err(sql)?;
            if changed==0{return Err(IdentityError::NotFound);} tx.commit().map_err(sql)
        }).await.map_err(|_|IdentityError::Unavailable)?
    }
    pub async fn resolve_issued_key(
        &self,
        digest: [u8; 32],
        now: u64,
    ) -> Result<Option<String>, IdentityError> {
        let now = i64::try_from(now).map_err(|_| IdentityError::Invalid)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let db = connection.lock().map_err(|_| IdentityError::Unavailable)?;
            resolve_at(&*db, &digest, now)
        })
        .await
        .map_err(|_| IdentityError::Unavailable)?
    }
}
