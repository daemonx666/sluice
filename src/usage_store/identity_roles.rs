use super::database::{Queries, Transaction};
use super::{IdentityError, KeyOwner, Store, valid_identity_id};
use super::{
    identity::{MAX_MEMBERS, create_member, revoke_member},
    identity_login::issue_invitation,
};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, atomic::Ordering};

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TeamRole {
    #[default]
    Member,
    Manager,
}
impl TeamRole {
    pub(super) fn parse(s: &str) -> Result<Self, IdentityError> {
        match s {
            "member" => Ok(Self::Member),
            "manager" => Ok(Self::Manager),
            _ => Err(IdentityError::Unavailable),
        }
    }
    fn value(self) -> &'static str {
        match self {
            Self::Member => "member",
            Self::Manager => "manager",
        }
    }
}
#[derive(Serialize)]
pub struct TeamMemberView {
    pub id: String,
    pub role: TeamRole,
    pub revoked_at: Option<u64>,
}
pub(super) fn migrate(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch("ALTER TABLE identity_members ADD COLUMN role TEXT NOT NULL DEFAULT 'member'; ALTER TABLE identity_login_sessions ADD COLUMN assurance BLOB;")
}
fn sql(_: rusqlite::Error) -> IdentityError {
    IdentityError::Unavailable
}
fn actor(tx: &Transaction<'_>, owner: &KeyOwner) -> Result<(), IdentityError> {
    if !valid_identity_id(&owner.team) || !valid_identity_id(&owner.member) {
        return Err(IdentityError::Invalid);
    }
    let now = i64::try_from(owner.now).map_err(|_| IdentityError::Invalid)?;
    let role:Option<String>=tx.query_row("SELECT m.role FROM identity_login_sessions s JOIN identity_members m ON m.team_id=s.team_id AND m.id=s.member_id JOIN identity_teams t ON t.id=s.team_id WHERE s.digest=?1 AND s.team_id=?2 AND s.member_id=?3 AND s.expires_at>max(?4,unixepoch()) AND t.revoked_at IS NULL AND m.revoked_at IS NULL",params![owner.session.as_slice(),owner.team,owner.member,now],|r|r.get(0)).optional().map_err(sql)?;
    if !super::local_auth_store::session_current(tx, &owner.session)? {
        return Err(IdentityError::NotFound);
    }
    match role {
        None => Err(IdentityError::NotFound),
        Some(role) if TeamRole::parse(&role)? == TeamRole::Manager => Ok(()),
        Some(_) => Err(IdentityError::Conflict),
    }
}
fn target(tx: &Transaction<'_>, owner: &KeyOwner, member: &str) -> Result<(), IdentityError> {
    let row: Option<(String, Option<i64>)> = tx
        .query_row(
            "SELECT role,revoked_at FROM identity_members WHERE team_id=?1 AND id=?2",
            params![owner.team, member],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(sql)?;
    let (role, revoked) = row.ok_or(IdentityError::NotFound)?;
    if revoked.is_some_and(|v| v < 0) {
        return Err(IdentityError::Unavailable);
    }
    if TeamRole::parse(&role)? == TeamRole::Manager && member != owner.member {
        return Err(IdentityError::Conflict);
    }
    Ok(())
}
impl Store {
    pub async fn set_identity_member_role(
        &self,
        team: &str,
        member: &str,
        role: TeamRole,
    ) -> Result<(), IdentityError> {
        if !valid_identity_id(team) || !valid_identity_id(member) {
            return Err(IdentityError::Invalid);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let team = team.to_owned();
        let member = member.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db=connection.lock().map_err(|_|IdentityError::Unavailable)?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?;
            let previous:Option<(String,Option<i64>,Option<i64>)>=tx.query_row("SELECT m.role,m.revoked_at,t.revoked_at FROM identity_members m JOIN identity_teams t ON t.id=m.team_id WHERE m.team_id=?1 AND m.id=?2",params![team,member],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(sql)?;
            let (old,mrev,trev)=previous.ok_or(IdentityError::NotFound)?;TeamRole::parse(&old)?;
            if mrev.is_some()||trev.is_some(){return Err(IdentityError::Conflict);}
            tx.execute("UPDATE identity_members SET role=?3 WHERE team_id=?1 AND id=?2",params![team,member,role.value()]).map_err(sql)?;tx.commit().map_err(sql)
        }).await.map_err(|_|IdentityError::Unavailable)?
    }
    pub async fn manager_members(
        &self,
        owner: &KeyOwner,
    ) -> Result<Vec<TeamMemberView>, IdentityError> {
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let owner = owner.clone();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db=connection.lock().map_err(|_|IdentityError::Unavailable)?;let tx=db.transaction().map_err(sql)?;actor(&tx,&owner)?;
            let mut st=tx.prepare("SELECT id,role,revoked_at FROM identity_members WHERE team_id=?1 ORDER BY id LIMIT ?2").map_err(sql)?;
            let rows=st.query_map(params![owner.team, MAX_MEMBERS + 1],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<i64>>(2)?))).map_err(sql)?;
            let mut out=Vec::new();for row in rows {let (id,role,revoked)=row.map_err(sql)?;if !valid_identity_id(&id)||revoked.is_some_and(|v|v<0){return Err(IdentityError::Unavailable);}out.push(TeamMemberView{id,role:TeamRole::parse(&role)?,revoked_at:revoked.map(|v|v as u64)});}
            if out.len()>MAX_MEMBERS as usize{return Err(IdentityError::Unavailable);}Ok(out)
        }).await.map_err(|_|IdentityError::Unavailable)?
    }
    pub async fn manager_create_member(
        &self,
        owner: &KeyOwner,
        member: &str,
    ) -> Result<(), IdentityError> {
        if !valid_identity_id(member) {
            return Err(IdentityError::Invalid);
        }
        let owner = owner.clone();
        let member = member.to_owned();
        self.identity_write(move |tx| {
            actor(tx, &owner)?;
            create_member(tx, &owner.team, &member)
        })
        .await
    }

    pub async fn manager_revoke_member(
        &self,
        owner: &KeyOwner,
        member: &str,
    ) -> Result<(), IdentityError> {
        if !valid_identity_id(member) {
            return Err(IdentityError::Invalid);
        }
        let owner = owner.clone();
        let member = member.to_owned();
        self.identity_write(move |tx| {
            actor(tx, &owner)?;
            target(tx, &owner, &member)?;
            revoke_member(tx, &owner.team, &member)
        })
        .await
    }

    pub async fn manager_issue_invitation(
        &self,
        owner: &KeyOwner,
        member: &str,
        digest: [u8; 32],
        expires_at: u64,
    ) -> Result<(), IdentityError> {
        if !valid_identity_id(member) || expires_at <= owner.now {
            return Err(IdentityError::Invalid);
        }
        let expires = i64::try_from(expires_at).map_err(|_| IdentityError::Invalid)?;
        let owner = owner.clone();
        let member = member.to_owned();
        self.identity_write(move |tx| {
            actor(tx, &owner)?;
            target(tx, &owner, &member)?;
            issue_invitation(tx, &owner.team, &member, digest, expires)
        })
        .await
    }
}
