use super::database::{Queries, Transaction};
use super::{IdentityError, Store};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use std::sync::{Arc, atomic::Ordering};

fn sql(_: rusqlite::Error) -> IdentityError {
    IdentityError::Unavailable
}
enum Action {
    Password(String),
    RemoveTotp,
    RemovePasskey(Vec<u8>),
}
pub(super) fn recent_owner(
    tx: &Transaction<'_>,
    session: &[u8; 32],
    now: i64,
) -> Result<(String, String, i64), IdentityError> {
    let row:Option<(String,String,i64)>=tx.query_row("SELECT a.team_id,a.member_id,c.credential_version FROM identity_local_session_state a JOIN identity_login_sessions s ON s.digest=a.digest JOIN identity_local_credentials c ON c.team_id=a.team_id AND c.member_id=a.member_id JOIN identity_members m ON m.team_id=a.team_id AND m.id=a.member_id JOIN identity_teams t ON t.id=a.team_id WHERE a.digest=?1 AND a.provider='local' AND a.authenticated_at>=?2 AND a.authenticated_at<=?3 AND s.expires_at>?3 AND a.credential_version=c.credential_version AND a.policy_version=c.policy_version AND m.revoked_at IS NULL AND t.revoked_at IS NULL",params![session.as_slice(),now.saturating_sub(300),now],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(sql)?;
    let owner = row.ok_or(IdentityError::NotFound)?;
    if !super::valid_identity_id(&owner.0)
        || !super::valid_identity_id(&owner.1)
        || owner.2 <= 0
        || !super::local_auth_store::session_current(tx, session)?
    {
        return Err(IdentityError::NotFound);
    }
    Ok(owner)
}
impl Store {
    pub async fn add_local_password_from_oidc(
        &self,
        session: [u8; 32],
        now: u64,
        hash: String,
    ) -> Result<(String, String), IdentityError> {
        if hash.len() > 512 {
            return Err(IdentityError::Invalid);
        }
        let now = i64::try_from(now).map_err(|_| IdentityError::Invalid)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move||{
            let mut db=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let tx=db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?;
            let row:Option<(String,String)>=tx.query_row("SELECT r.team_id,r.member_id FROM identity_oidc_reauth r JOIN identity_login_sessions s ON s.digest=r.digest JOIN identity_members m ON m.team_id=r.team_id AND m.id=r.member_id JOIN identity_teams t ON t.id=r.team_id JOIN identity_login_bindings b ON b.team_id=r.team_id AND b.member_id=r.member_id WHERE r.digest=?1 AND r.auth_time>=?2 AND r.auth_time<=?3 AND s.expires_at>?3 AND m.revoked_at IS NULL AND t.revoked_at IS NULL",params![session.as_slice(),now.saturating_sub(300),now],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(sql)?;
            let (team,member)=row.ok_or(IdentityError::NotFound)?;
            if !super::valid_identity_id(&team)||!super::valid_identity_id(&member){return Err(IdentityError::Unavailable);}
            let existing:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM identity_local_credentials WHERE team_id=?1 AND member_id=?2)",params![team,member],|r|r.get(0)).map_err(sql)?;
            if existing{return Err(IdentityError::Conflict);}
            tx.execute("INSERT INTO identity_local_credentials(team_id,member_id,password_hash,credential_version,policy_version) VALUES(?1,?2,?3,1,1)",params![team,member,hash]).map_err(sql)?;
            tx.execute("DELETE FROM identity_login_sessions WHERE team_id=?1 AND member_id=?2",params![team,member]).map_err(sql)?;
            tx.commit().map_err(sql)?;Ok((team,member))
        }).await.map_err(|_|IdentityError::Unavailable)?
    }
    async fn security_change(
        &self,
        session: [u8; 32],
        now: u64,
        action: Action,
    ) -> Result<(), IdentityError> {
        let now = i64::try_from(now).map_err(|_| IdentityError::Invalid)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move||{
            let mut db=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let tx=db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?;
            let (team,member,version)=recent_owner(&tx,&session,now)?;
            let next=version.checked_add(1).ok_or(IdentityError::Unavailable)?;
            match action {
                Action::Password(hash)=>{
                    if hash.len()>512{return Err(IdentityError::Invalid);}
                    tx.execute("UPDATE identity_local_credentials SET password_hash=?1 WHERE team_id=?2 AND member_id=?3",params![hash,team,member]).map_err(sql)?;
                }
                Action::RemoveTotp=>{
                    let remaining:i64=tx.query_row("SELECT COUNT(*) FROM identity_local_passkeys WHERE team_id=?1 AND member_id=?2",params![team,member],|r|r.get(0)).map_err(sql)?;
                    if remaining==0{return Err(IdentityError::Conflict);}
                    if tx.execute("DELETE FROM identity_local_totp WHERE team_id=?1 AND member_id=?2 AND confirmed=1",params![team,member]).map_err(sql)?!=1{return Err(IdentityError::NotFound);}
                    tx.execute("DELETE FROM identity_local_recovery_codes WHERE team_id=?1 AND member_id=?2",params![team,member]).map_err(sql)?;
                }
                Action::RemovePasskey(id)=>{
                    let count:i64=tx.query_row("SELECT (SELECT COUNT(*) FROM identity_local_passkeys WHERE team_id=?1 AND member_id=?2)+(SELECT COUNT(*) FROM identity_local_totp WHERE team_id=?1 AND member_id=?2 AND confirmed=1)",params![team,member],|r|r.get(0)).map_err(sql)?;
                    if count<=1{return Err(IdentityError::Conflict);}
                    if tx.execute("DELETE FROM identity_local_passkeys WHERE team_id=?1 AND member_id=?2 AND credential_id=?3",params![team,member,id]).map_err(sql)?!=1{return Err(IdentityError::NotFound);}
                    tx.execute("DELETE FROM identity_local_recovery_codes WHERE team_id=?1 AND member_id=?2",params![team,member]).map_err(sql)?;
                }
            }
            tx.execute("UPDATE identity_local_credentials SET credential_version=?1 WHERE team_id=?2 AND member_id=?3",params![next,team,member]).map_err(sql)?;
            tx.execute("DELETE FROM identity_login_sessions WHERE team_id=?1 AND member_id=?2",params![team,member]).map_err(sql)?;
            tx.commit().map_err(sql)
        }).await.map_err(|_|IdentityError::Unavailable)?
    }
    pub async fn change_local_password(
        &self,
        session: [u8; 32],
        now: u64,
        hash: String,
    ) -> Result<(), IdentityError> {
        self.security_change(session, now, Action::Password(hash))
            .await
    }
    pub async fn remove_local_totp(
        &self,
        session: [u8; 32],
        now: u64,
    ) -> Result<(), IdentityError> {
        self.security_change(session, now, Action::RemoveTotp).await
    }
    pub async fn remove_local_passkey(
        &self,
        session: [u8; 32],
        now: u64,
        id: Vec<u8>,
    ) -> Result<(), IdentityError> {
        if id.is_empty() || id.len() > 1024 {
            return Err(IdentityError::Invalid);
        }
        self.security_change(session, now, Action::RemovePasskey(id))
            .await
    }
}
