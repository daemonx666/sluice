use super::database::{Queries, Transaction};
use super::{Store, TeamRole};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::Serialize;
use std::{
    sync::{Arc, atomic::Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

const MAX_TEAMS: i64 = 1024;
pub(super) const MAX_MEMBERS: i64 = 1024;
const MAX_KEYS: i64 = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdentityError {
    Invalid,
    NotFound,
    Conflict,
    Unavailable,
}
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct IdentityOwner {
    pub team: String,
    pub member: String,
}
#[derive(Clone, Debug, Serialize)]
pub struct IdentityTeam {
    pub id: String,
    pub revoked_at: Option<u64>,
    pub member_count: u64,
    pub key_count: u64,
}
#[derive(Clone, Debug, Serialize)]
pub struct IdentityKey {
    pub caller: String,
    pub revoked_at: Option<u64>,
}
#[derive(Clone, Debug, Serialize)]
pub struct IdentityMember {
    pub id: String,
    pub role: TeamRole,
    pub revoked_at: Option<u64>,
    pub keys: Vec<IdentityKey>,
}
#[derive(Clone, Debug, Serialize)]
pub struct IdentityTeamDetails {
    pub id: String,
    pub revoked_at: Option<u64>,
    pub members: Vec<IdentityMember>,
}

pub(crate) fn valid_identity_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value != "."
        && value != ".."
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}
pub(crate) fn valid_identity_caller(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 1024
        && value.trim() == value
        && !value.chars().any(char::is_control)
}
fn timestamp() -> Result<i64, IdentityError> {
    let seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| IdentityError::Unavailable)?
        .as_secs();
    i64::try_from(seconds).map_err(|_| IdentityError::Unavailable)
}
fn read_time(value: Option<i64>) -> Result<Option<u64>, IdentityError> {
    value
        .map(|v| u64::try_from(v).map_err(|_| IdentityError::Unavailable))
        .transpose()
}
fn database(error: rusqlite::Error) -> IdentityError {
    match error {
        rusqlite::Error::SqliteFailure(code, _)
            if code.code == rusqlite::ErrorCode::ConstraintViolation =>
        {
            IdentityError::Conflict
        }
        _ => IdentityError::Unavailable,
    }
}
pub(super) fn migrate(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch("CREATE TABLE identity_teams (
        id TEXT PRIMARY KEY NOT NULL, revoked_at INTEGER
    );
    CREATE TABLE identity_members (
        team_id TEXT NOT NULL REFERENCES identity_teams(id), id TEXT NOT NULL, revoked_at INTEGER,
        PRIMARY KEY(team_id,id)
    );
    CREATE TABLE identity_keys (
        caller TEXT PRIMARY KEY NOT NULL, team_id TEXT NOT NULL, member_id TEXT NOT NULL, revoked_at INTEGER,
        FOREIGN KEY(team_id,member_id) REFERENCES identity_members(team_id,id)
    );
    CREATE INDEX identity_keys_member ON identity_keys(team_id,member_id);
    ")
}
fn team_revoked(tx: &Transaction<'_>, team: &str) -> Result<Option<u64>, IdentityError> {
    let value: Option<Option<i64>> = tx
        .query_row(
            "SELECT revoked_at FROM identity_teams WHERE id=?1",
            [team],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| IdentityError::Unavailable)?;
    read_time(value.ok_or(IdentityError::NotFound)?)
}
fn member_revoked(
    tx: &Transaction<'_>,
    team: &str,
    member: &str,
) -> Result<Option<u64>, IdentityError> {
    let value: Option<Option<i64>> = tx
        .query_row(
            "SELECT revoked_at FROM identity_members WHERE team_id=?1 AND id=?2",
            params![team, member],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| IdentityError::Unavailable)?;
    read_time(value.ok_or(IdentityError::NotFound)?)
}
fn active_parent(tx: &Transaction<'_>, team: &str, member: &str) -> Result<(), IdentityError> {
    if team_revoked(tx, team)?.is_some() || member_revoked(tx, team, member)?.is_some() {
        return Err(IdentityError::Conflict);
    }
    Ok(())
}
fn owner(tx: &impl Queries, caller: &str) -> Result<Option<(IdentityOwner, bool)>, IdentityError> {
    type Row = (
        String,
        String,
        Option<i64>,
        Option<String>,
        Option<i64>,
        Option<String>,
        Option<i64>,
    );
    // A disabled relay user keeps its member row; the relay status decides.
    let result:Option<(Row, Option<String>)>=tx.query_row(
        "SELECT k.team_id,k.member_id,k.revoked_at,t.id,t.revoked_at,m.id,m.revoked_at,r.status FROM identity_keys k
         LEFT JOIN identity_teams t ON t.id=k.team_id LEFT JOIN identity_members m ON m.team_id=k.team_id AND m.id=k.member_id
         LEFT JOIN relay_users r ON r.team_id=k.team_id AND r.member_id=k.member_id
         WHERE k.caller=?1",[caller],|r|Ok(((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?),r.get(7)?))
    ).optional().map_err(|_|IdentityError::Unavailable)?;
    let Some(((team, member, key_rev, team_found, team_rev, member_found, member_rev), relay)) =
        result
    else {
        return Ok(None);
    };
    if !valid_identity_id(&team)
        || !valid_identity_id(&member)
        || team_found.as_deref() != Some(team.as_str())
        || member_found.as_deref() != Some(member.as_str())
    {
        return Err(IdentityError::Unavailable);
    }
    let allowed = read_time(key_rev)?.is_none()
        && read_time(team_rev)?.is_none()
        && read_time(member_rev)?.is_none()
        && relay.as_deref().is_none_or(|status| status == "active");
    Ok(Some((IdentityOwner { team, member }, allowed)))
}
pub(super) fn caller_allowed(db: &impl Queries, caller: &str) -> Result<bool, IdentityError> {
    Ok(owner(db, caller)?.is_none_or(|(_, allowed)| allowed))
}

pub(super) fn create_member(
    tx: &Transaction<'_>,
    team: &str,
    member: &str,
) -> Result<(), IdentityError> {
    if team_revoked(tx, team)?.is_some() {
        return Err(IdentityError::Conflict);
    }
    let existing: Option<Option<i64>> = tx
        .query_row(
            "SELECT revoked_at FROM identity_members WHERE team_id=?1 AND id=?2",
            params![team, member],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| IdentityError::Unavailable)?;
    if let Some(revoked) = existing {
        return if read_time(revoked)?.is_some() {
            Err(IdentityError::Conflict)
        } else {
            Ok(())
        };
    }
    let count: i64 = tx
        .query_row(
            "SELECT COUNT(*) FROM identity_members WHERE team_id=?1",
            [team],
            |r| r.get(0),
        )
        .map_err(|_| IdentityError::Unavailable)?;
    if count >= MAX_MEMBERS {
        return Err(IdentityError::Conflict);
    }
    tx.execute(
        "INSERT INTO identity_members(team_id,id,revoked_at) VALUES (?1,?2,NULL)",
        params![team, member],
    )
    .map_err(database)?;
    Ok(())
}

pub(super) fn revoke_member(
    tx: &Transaction<'_>,
    team: &str,
    member: &str,
) -> Result<(), IdentityError> {
    team_revoked(tx, team)?;
    if member_revoked(tx, team, member)?.is_none() {
        tx.execute("UPDATE identity_members SET revoked_at=?3 WHERE team_id=?1 AND id=?2 AND revoked_at IS NULL",
            params![team, member, timestamp()?]).map_err(|_| IdentityError::Unavailable)?;
    }
    Ok(())
}

impl Store {
    pub(super) async fn identity_write<F>(&self, operation: F) -> Result<(), IdentityError>
    where
        F: FnOnce(&Transaction<'_>) -> Result<(), IdentityError> + Send + 'static,
    {
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn = connection.lock().map_err(|_| IdentityError::Unavailable)?;
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| IdentityError::Unavailable)?;
            operation(&tx)?;
            tx.commit().map_err(|_| IdentityError::Unavailable)
        })
        .await
        .map_err(|_| IdentityError::Unavailable)?
    }

    pub fn has_identity_bindings(&self) -> Result<bool, String> {
        if self.failed.load(Ordering::Acquire) {
            return Err("identity store unavailable".into());
        }
        let conn = self
            .connection
            .lock()
            .map_err(|_| "identity store unavailable".to_string())?;
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM identity_keys)",
            rusqlite::params![],
            |r| r.get(0),
        )
        .map_err(|_| "identity store unavailable".into())
    }
    pub async fn identity_allows(&self, caller: &str) -> Result<bool, IdentityError> {
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let caller = caller.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let conn = connection.lock().map_err(|_| IdentityError::Unavailable)?;
            caller_allowed(&*conn, &caller)
        })
        .await
        .map_err(|_| IdentityError::Unavailable)?
    }
    pub async fn identity_owner(
        &self,
        caller: &str,
    ) -> Result<Option<IdentityOwner>, IdentityError> {
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let caller = caller.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let conn = connection.lock().map_err(|_| IdentityError::Unavailable)?;
            Ok(owner(&*conn, &caller)?.map(|(value, _)| value))
        })
        .await
        .map_err(|_| IdentityError::Unavailable)?
    }
    pub async fn create_identity_team(&self, team: &str) -> Result<(), IdentityError> {
        if !valid_identity_id(team) {
            return Err(IdentityError::Invalid);
        }
        let team = team.to_owned();
        self.identity_write(move |tx| {
            let existing: Option<Option<i64>> = tx
                .query_row(
                    "SELECT revoked_at FROM identity_teams WHERE id=?1",
                    [&team],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|_| IdentityError::Unavailable)?;
            if let Some(revoked) = existing {
                return if read_time(revoked)?.is_some() {
                    Err(IdentityError::Conflict)
                } else {
                    Ok(())
                };
            }
            let count: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM identity_teams",
                    rusqlite::params![],
                    |r| r.get(0),
                )
                .map_err(|_| IdentityError::Unavailable)?;
            if count >= MAX_TEAMS {
                return Err(IdentityError::Conflict);
            }
            tx.execute(
                "INSERT INTO identity_teams(id,revoked_at) VALUES (?1,NULL)",
                [team],
            )
            .map_err(database)?;
            Ok(())
        })
        .await
    }
    pub async fn create_identity_member(
        &self,
        team: &str,
        member: &str,
    ) -> Result<(), IdentityError> {
        if !valid_identity_id(team) || !valid_identity_id(member) {
            return Err(IdentityError::Invalid);
        }
        let team = team.to_owned();
        let member = member.to_owned();
        self.identity_write(move |tx| create_member(tx, &team, &member))
            .await
    }
    pub async fn bind_identity_key(
        &self,
        team: &str,
        member: &str,
        caller: &str,
    ) -> Result<(), IdentityError> {
        if !valid_identity_id(team) || !valid_identity_id(member) || !valid_identity_caller(caller)
        {
            return Err(IdentityError::Invalid);
        }
        let team = team.to_owned();
        let member = member.to_owned();
        let caller = caller.to_owned();
        self.identity_write(move |tx| {
            active_parent(tx,&team,&member)?;
            let existing:Option<(String,String,Option<i64>)>=tx.query_row("SELECT team_id,member_id,revoked_at FROM identity_keys WHERE caller=?1",[&caller],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(|_|IdentityError::Unavailable)?;
            if let Some((existing_team,existing_member,revoked))=existing {
                return if existing_team==team && existing_member==member && read_time(revoked)?.is_none() {Ok(())} else {Err(IdentityError::Conflict)};
            }
            let count:i64=tx.query_row("SELECT COUNT(*) FROM identity_keys WHERE team_id=?1",[&team],|r|r.get(0)).map_err(|_|IdentityError::Unavailable)?;
            if count>=MAX_KEYS {return Err(IdentityError::Conflict);}
            tx.execute("INSERT INTO identity_keys(caller,team_id,member_id,revoked_at) VALUES (?1,?2,?3,NULL)",params![caller,team,member]).map_err(database)?;
            Ok(())
        }).await
    }
    pub async fn revoke_identity_team(&self, team: &str) -> Result<(), IdentityError> {
        if !valid_identity_id(team) {
            return Err(IdentityError::Invalid);
        }
        let team = team.to_owned();
        self.identity_write(move |tx| {
            if team_revoked(tx, &team)?.is_none() {
                tx.execute(
                    "UPDATE identity_teams SET revoked_at=?2 WHERE id=?1 AND revoked_at IS NULL",
                    params![team, timestamp()?],
                )
                .map_err(|_| IdentityError::Unavailable)?;
            }
            Ok(())
        })
        .await
    }
    pub async fn revoke_identity_member(
        &self,
        team: &str,
        member: &str,
    ) -> Result<(), IdentityError> {
        if !valid_identity_id(team) || !valid_identity_id(member) {
            return Err(IdentityError::Invalid);
        }
        let team = team.to_owned();
        let member = member.to_owned();
        self.identity_write(move |tx| revoke_member(tx, &team, &member))
            .await
    }
    pub async fn revoke_identity_key(
        &self,
        team: &str,
        member: &str,
        caller: &str,
    ) -> Result<(), IdentityError> {
        if !valid_identity_id(team) || !valid_identity_id(member) || !valid_identity_caller(caller)
        {
            return Err(IdentityError::Invalid);
        }
        let team = team.to_owned();
        let member = member.to_owned();
        let caller = caller.to_owned();
        self.identity_write(move |tx| {
            let value:Option<Option<i64>>=tx.query_row("SELECT revoked_at FROM identity_keys WHERE team_id=?1 AND member_id=?2 AND caller=?3",params![team,member,caller],|r|r.get(0)).optional().map_err(|_|IdentityError::Unavailable)?;
            if read_time(value.ok_or(IdentityError::NotFound)?)?.is_none() {tx.execute("UPDATE identity_keys SET revoked_at=?4 WHERE team_id=?1 AND member_id=?2 AND caller=?3 AND revoked_at IS NULL",params![team,member,caller,timestamp()?]).map_err(|_|IdentityError::Unavailable)?;}
            Ok(())
        }).await
    }
    pub async fn identity_teams(&self) -> Result<Vec<IdentityTeam>, IdentityError> {
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let conn=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let mut stmt=conn.prepare("SELECT t.id,t.revoked_at,(SELECT COUNT(*) FROM identity_members m WHERE m.team_id=t.id),(SELECT COUNT(*) FROM identity_keys k WHERE k.team_id=t.id) FROM identity_teams t WHERE NOT EXISTS (SELECT 1 FROM relay_users r WHERE r.team_id=t.id) ORDER BY t.id LIMIT 1025").map_err(|_|IdentityError::Unavailable)?;
            let rows=stmt.query_map(rusqlite::params![],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Option<i64>>(1)?,r.get::<_,i64>(2)?,r.get::<_,i64>(3)?))).map_err(|_|IdentityError::Unavailable)?;
            let mut result=Vec::new();
            for row in rows {
                let (id,revoked,members,keys)=row.map_err(|_|IdentityError::Unavailable)?;
                if !valid_identity_id(&id)
                    || !(0..=MAX_MEMBERS).contains(&members)
                    || !(0..=MAX_KEYS).contains(&keys)
                {
                    return Err(IdentityError::Unavailable);
                }
                result.push(IdentityTeam {id,revoked_at:read_time(revoked)?,member_count:members as u64,key_count:keys as u64});
            }
            if result.len()>MAX_TEAMS as usize {return Err(IdentityError::Unavailable);}
            Ok(result)
        }).await.map_err(|_|IdentityError::Unavailable)?
    }
    pub async fn identity_team(&self, team: &str) -> Result<IdentityTeamDetails, IdentityError> {
        if !valid_identity_id(team) {
            return Err(IdentityError::Invalid);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let team = team.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut conn=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let tx=conn.transaction().map_err(|_|IdentityError::Unavailable)?;
            let revoked_at=team_revoked(&tx,&team)?;
            let mut members=Vec::new(); let mut total_keys=0usize;
            let mut stmt=tx.prepare("SELECT id,revoked_at,role FROM identity_members WHERE team_id=?1 ORDER BY id LIMIT 1025").map_err(|_|IdentityError::Unavailable)?;
            let rows=stmt.query_map([&team],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Option<i64>>(1)?,r.get::<_,String>(2)?))).map_err(|_|IdentityError::Unavailable)?;
            for member in rows {
                let (id,revoked,role)=member.map_err(|_|IdentityError::Unavailable)?;
                if !valid_identity_id(&id) {return Err(IdentityError::Unavailable);}
                let mut keys=Vec::new();
                let mut key_stmt=tx.prepare("SELECT caller,revoked_at FROM identity_keys WHERE team_id=?1 AND member_id=?2 ORDER BY caller LIMIT 4097").map_err(|_|IdentityError::Unavailable)?;
                let key_rows=key_stmt.query_map(params![team,id],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Option<i64>>(1)?))).map_err(|_|IdentityError::Unavailable)?;
                for key in key_rows {
                    let (caller,revoked)=key.map_err(|_|IdentityError::Unavailable)?;
                    if !valid_identity_caller(&caller) {return Err(IdentityError::Unavailable);}
                    keys.push(IdentityKey {caller,revoked_at:read_time(revoked)?});
                }
                total_keys=total_keys.checked_add(keys.len()).ok_or(IdentityError::Unavailable)?;
                if total_keys>MAX_KEYS as usize {return Err(IdentityError::Unavailable);}
                members.push(IdentityMember {id,role:TeamRole::parse(&role)?,revoked_at:read_time(revoked)?,keys});
            }
            if members.len()>MAX_MEMBERS as usize {return Err(IdentityError::Unavailable);}
            Ok(IdentityTeamDetails {id:team,revoked_at,members})
        }).await.map_err(|_|IdentityError::Unavailable)?
    }
}
