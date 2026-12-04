use super::database::Queries;
use super::{IdentityError, LoginSession, Store, TeamRole, valid_identity_id};
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use std::sync::{Arc, atomic::Ordering};

fn sql(_: rusqlite::Error) -> IdentityError {
    IdentityError::Unavailable
}
impl Store {
    pub async fn reset_recovery_codes(
        &self,
        session: [u8; 32],
        digests: Vec<[u8; 32]>,
        now: u64,
    ) -> Result<(), IdentityError> {
        if digests.len() != 10 {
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
            let row:Option<(String,String,i64)>=tx.query_row("SELECT a.team_id,a.member_id,c.credential_version FROM identity_local_session_state a JOIN identity_login_sessions s ON s.digest=a.digest JOIN identity_local_credentials c ON c.team_id=a.team_id AND c.member_id=a.member_id JOIN identity_members m ON m.team_id=a.team_id AND m.id=a.member_id JOIN identity_teams t ON t.id=a.team_id WHERE a.digest=?1 AND a.authenticated_at>=?2 AND a.authenticated_at<=?3 AND s.expires_at>?3 AND a.credential_version=c.credential_version AND a.policy_version=c.policy_version AND m.revoked_at IS NULL AND t.revoked_at IS NULL",params![session.as_slice(),now.saturating_sub(300),now],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(sql)?;
            let (team,member,version)=row.ok_or(IdentityError::NotFound)?;
            if !super::local_auth_store::session_current(&tx,&session)? {return Err(IdentityError::NotFound);}
            let next=version.checked_add(1).ok_or(IdentityError::Unavailable)?;
            tx.execute("DELETE FROM identity_local_recovery_codes WHERE team_id=?1 AND member_id=?2",params![team,member]).map_err(sql)?;
            for digest in digests {tx.execute("INSERT INTO identity_local_recovery_codes(team_id,member_id,digest) VALUES(?1,?2,?3)",params![team,member,digest.as_slice()]).map_err(sql)?;}
            tx.execute("UPDATE identity_local_credentials SET credential_version=?1 WHERE team_id=?2 AND member_id=?3",params![next,team,member]).map_err(sql)?;
            tx.execute("DELETE FROM identity_login_sessions WHERE team_id=?1 AND member_id=?2",params![team,member]).map_err(sql)?;
            tx.commit().map_err(sql)
        }).await.map_err(|_|IdentityError::Unavailable)?
    }

    pub async fn finish_recovery_code(
        &self,
        challenge: [u8; 32],
        code: [u8; 32],
        session: [u8; 32],
        now: u64,
        expires: u64,
    ) -> Result<LoginSession, IdentityError> {
        if expires <= now || expires - now > 28_800 {
            return Err(IdentityError::Invalid);
        }
        let now = i64::try_from(now).map_err(|_| IdentityError::Invalid)?;
        let expires = i64::try_from(expires).map_err(|_| IdentityError::Invalid)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move||{
            let mut db=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let tx=db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?;
            let row:Option<(String,String,i64,i64,String)>=tx.query_row("SELECT q.team_id,q.member_id,q.credential_version,q.policy_version,m.role FROM identity_local_challenges q JOIN identity_local_credentials c ON c.team_id=q.team_id AND c.member_id=q.member_id JOIN identity_members m ON m.team_id=q.team_id AND m.id=q.member_id JOIN identity_teams t ON t.id=q.team_id WHERE q.digest=?1 AND q.purpose='login' AND q.expires_at>?2 AND c.credential_version=q.credential_version AND c.policy_version=q.policy_version AND m.revoked_at IS NULL AND t.revoked_at IS NULL AND (EXISTS(SELECT 1 FROM identity_local_totp f WHERE f.team_id=q.team_id AND f.member_id=q.member_id AND f.confirmed=1) OR EXISTS(SELECT 1 FROM identity_local_passkeys p WHERE p.team_id=q.team_id AND p.member_id=q.member_id))",params![challenge.as_slice(),now],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional().map_err(sql)?;
            let (team,member,version,policy,role)=row.ok_or(IdentityError::NotFound)?;
            if tx.execute("DELETE FROM identity_local_recovery_codes WHERE team_id=?1 AND member_id=?2 AND digest=?3",params![team,member,code.as_slice()]).map_err(sql)?!=1{return Err(IdentityError::NotFound);}
            if tx.execute("DELETE FROM identity_local_challenges WHERE digest=?1",[challenge.as_slice()]).map_err(sql)?!=1{return Err(IdentityError::Conflict);}
            tx.execute("DELETE FROM identity_login_sessions WHERE expires_at<=?1",[now]).map_err(sql)?;
            let count:i64=tx.query_row("SELECT COUNT(*) FROM identity_login_sessions",rusqlite::params![],|r|r.get(0)).map_err(sql)?;if count>=100_000{return Err(IdentityError::Unavailable);}
            let assurance=crate::auth::secret_digest("sluice-local-authentication-mfa-v1");
            tx.execute("INSERT INTO identity_login_sessions(digest,team_id,member_id,expires_at,assurance) VALUES(?1,?2,?3,?4,?5)",params![session.as_slice(),team,member,expires,assurance.as_slice()]).map_err(sql)?;
            tx.execute("INSERT INTO identity_local_session_state(digest,team_id,member_id,provider,authenticated_at,method,credential_version,policy_version) VALUES(?1,?2,?3,'local',?4,'password_recovery',?5,?6)",params![session.as_slice(),team,member,now,version,policy]).map_err(sql)?;
            tx.commit().map_err(sql)?;Ok(LoginSession {team,member,expires_at:expires as u64,role:TeamRole::parse(&role)?})
        }).await.map_err(|_|IdentityError::Unavailable)?
    }
    pub async fn issue_local_recovery(
        &self,
        team: &str,
        member: &str,
        digest: [u8; 32],
        now: u64,
        expires: u64,
    ) -> Result<(), IdentityError> {
        if !valid_identity_id(team)
            || !valid_identity_id(member)
            || expires <= now
            || expires - now > 900
        {
            return Err(IdentityError::Invalid);
        }
        let now = i64::try_from(now).map_err(|_| IdentityError::Invalid)?;
        let expires = i64::try_from(expires).map_err(|_| IdentityError::Invalid)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let team = team.to_owned();
        let member = member.to_owned();
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move||{
            let mut db=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let tx=db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?;
            let active:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM identity_local_credentials c JOIN identity_members m ON m.team_id=c.team_id AND m.id=c.member_id JOIN identity_teams t ON t.id=c.team_id WHERE c.team_id=?1 AND c.member_id=?2 AND m.revoked_at IS NULL AND t.revoked_at IS NULL)",params![team,member],|r|r.get(0)).map_err(sql)?;
            if !active{return Err(IdentityError::NotFound);}
            tx.execute("DELETE FROM identity_local_recovery_tokens WHERE expires_at<=?1 OR (team_id=?2 AND member_id=?3)",params![now,team,member]).map_err(sql)?;
            let count:i64=tx.query_row("SELECT COUNT(*) FROM identity_local_recovery_tokens",rusqlite::params![],|r|r.get(0)).map_err(sql)?;
            if count>=10_000{return Err(IdentityError::Unavailable);}
            tx.execute("INSERT INTO identity_local_recovery_tokens(digest,team_id,member_id,expires_at) VALUES(?1,?2,?3,?4)",params![digest.as_slice(),team,member,expires]).map_err(sql)?;
            tx.commit().map_err(sql)
        }).await.map_err(|_|IdentityError::Unavailable)?
    }

    pub async fn complete_local_recovery(
        &self,
        digest: [u8; 32],
        hash: String,
        now: u64,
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
            let row:Option<(String,String,i64,i64)>=tx.query_row("SELECT r.team_id,r.member_id,c.credential_version,c.policy_version FROM identity_local_recovery_tokens r JOIN identity_local_credentials c ON c.team_id=r.team_id AND c.member_id=r.member_id JOIN identity_members m ON m.team_id=r.team_id AND m.id=r.member_id JOIN identity_teams t ON t.id=r.team_id WHERE r.digest=?1 AND r.expires_at>?2 AND m.revoked_at IS NULL AND t.revoked_at IS NULL",params![digest.as_slice(),now],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional().map_err(sql)?;
            let (team,member,version,policy)=row.ok_or(IdentityError::NotFound)?;
            if !valid_identity_id(&team)||!valid_identity_id(&member)||version<=0||policy<=0{return Err(IdentityError::Unavailable);}
            let version=version.checked_add(1).ok_or(IdentityError::Unavailable)?;let policy=policy.checked_add(1).ok_or(IdentityError::Unavailable)?;
            tx.execute("DELETE FROM identity_login_sessions WHERE team_id=?1 AND member_id=?2",params![team,member]).map_err(sql)?;
            tx.execute("DELETE FROM identity_local_challenges WHERE team_id=?1 AND member_id=?2",params![team,member]).map_err(sql)?;
            tx.execute("DELETE FROM identity_local_totp WHERE team_id=?1 AND member_id=?2",params![team,member]).map_err(sql)?;
            tx.execute("DELETE FROM identity_local_passkeys WHERE team_id=?1 AND member_id=?2",params![team,member]).map_err(sql)?;
            tx.execute("DELETE FROM identity_local_recovery_codes WHERE team_id=?1 AND member_id=?2",params![team,member]).map_err(sql)?;
            tx.execute("UPDATE identity_local_credentials SET password_hash=?1,credential_version=?2,policy_version=?3 WHERE team_id=?4 AND member_id=?5",params![hash,version,policy,team,member]).map_err(sql)?;
            if tx.execute("DELETE FROM identity_local_recovery_tokens WHERE digest=?1",[digest.as_slice()]).map_err(sql)?!=1{return Err(IdentityError::Conflict);}
            tx.commit().map_err(sql)?;Ok((team,member))
        }).await.map_err(|_|IdentityError::Unavailable)?
    }
}
