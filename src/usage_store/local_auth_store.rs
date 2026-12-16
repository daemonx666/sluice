use super::database::{Queries, Transaction};
use super::{IdentityError, LoginSession, Store, TeamRole, valid_identity_id};
use crate::local_auth_crypto::SealedSecret;
use rusqlite::{OptionalExtension, TransactionBehavior, params};
use std::sync::{Arc, atomic::Ordering};
use webauthn_rs::prelude::{AuthenticationResult, Credential, Passkey};

const MAX_PENDING: i64 = 10_000;

#[derive(Clone)]
pub(crate) struct PasswordRecord {
    pub hash: String,
    pub credential_version: i64,
    pub policy_version: i64,
}

pub(crate) struct LocalChallenge {
    pub team: String,
    pub member: String,
    pub purpose: String,
    pub state: String,
}

pub(crate) struct StoredTotp {
    pub sealed: SealedSecret,
    pub version: u64,
    pub last_step: Option<u64>,
    pub confirmed: bool,
}

/// A short-lived challenge bound to the credential and policy versions read
/// before it was issued; any later security change makes it unusable.
pub(crate) struct ChallengeStart<'a> {
    pub team: &'a str,
    pub member: &'a str,
    pub record: &'a PasswordRecord,
    pub digest: [u8; 32],
    pub purpose: &'a str,
    pub state: &'a str,
    pub now: u64,
    pub expires: u64,
}

/// The verified TOTP step is consumed against the exact stored ciphertext.
/// `resealed`, when present, replaces that ciphertext under the active key in
/// the same transaction so retired keys can be removed after members sign in.
pub(crate) struct TotpCompletion {
    pub challenge: [u8; 32],
    pub snapshot: StoredTotp,
    pub step: u64,
    pub resealed: Option<SealedSecret>,
    pub session: [u8; 32],
    pub actor: Option<[u8; 32]>,
    pub now: u64,
    pub expires: u64,
}

// Unauthenticated passkey starts can create challenges, so each member keeps
// only its newest few and cannot exhaust the global pending capacity alone.
const MAX_MEMBER_PENDING: i64 = 8;

type TotpRow = (String, Vec<u8>, Vec<u8>, i64, Option<i64>, i64);

fn sql(_: rusqlite::Error) -> IdentityError {
    IdentityError::Unavailable
}

pub(super) fn session_current(
    tx: &Transaction<'_>,
    digest: &[u8; 32],
) -> Result<bool, IdentityError> {
    tx.query_row("SELECT NOT EXISTS(SELECT 1 FROM identity_local_session_state WHERE digest=?1) OR EXISTS(SELECT 1 FROM identity_local_session_state a JOIN identity_local_credentials c ON c.team_id=a.team_id AND c.member_id=a.member_id WHERE a.digest=?1 AND a.provider='local' AND a.credential_version=c.credential_version AND a.policy_version=c.policy_version AND ((a.method IN ('password_totp','mfa_totp') AND a.passkey_id IS NULL AND EXISTS(SELECT 1 FROM identity_local_totp f WHERE f.team_id=a.team_id AND f.member_id=a.member_id AND f.confirmed=1)) OR (a.method='passkey' AND EXISTS(SELECT 1 FROM identity_local_passkeys p WHERE p.team_id=a.team_id AND p.member_id=a.member_id AND p.credential_id=a.passkey_id)) OR (a.method='password_recovery' AND a.passkey_id IS NULL AND (EXISTS(SELECT 1 FROM identity_local_totp f WHERE f.team_id=a.team_id AND f.member_id=a.member_id AND f.confirmed=1) OR EXISTS(SELECT 1 FROM identity_local_passkeys p WHERE p.team_id=a.team_id AND p.member_id=a.member_id)))))",[digest.as_slice()],|r|r.get(0)).map_err(sql)
}

impl Store {
    pub async fn recent_local_session(
        &self,
        digest: [u8; 32],
        now: u64,
    ) -> Result<Option<(String, String)>, IdentityError> {
        let now = i64::try_from(now).map_err(|_| IdentityError::Invalid)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let db=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let owner:Option<(String,String)>=db.query_row("SELECT a.team_id,a.member_id FROM identity_local_session_state a JOIN identity_login_sessions s ON s.digest=a.digest JOIN identity_local_credentials c ON c.team_id=a.team_id AND c.member_id=a.member_id JOIN identity_members m ON m.team_id=a.team_id AND m.id=a.member_id JOIN identity_teams t ON t.id=a.team_id WHERE a.digest=?1 AND a.provider='local' AND a.authenticated_at>=?2 AND a.authenticated_at<=?3 AND s.expires_at>?3 AND a.credential_version=c.credential_version AND a.policy_version=c.policy_version AND m.revoked_at IS NULL AND t.revoked_at IS NULL",params![digest.as_slice(),now.saturating_sub(300),now],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(sql)?;
            if owner.as_ref().is_some_and(|(team,member)|!valid_identity_id(team)||!valid_identity_id(member)){return Err(IdentityError::Unavailable);}
            Ok(owner)
        }).await.map_err(|_|IdentityError::Unavailable)?
    }

    pub async fn local_passkeys(
        &self,
        team: &str,
        member: &str,
    ) -> Result<Vec<Passkey>, IdentityError> {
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
            let db=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let mut stmt=db.prepare("SELECT credential_id,credential_json FROM identity_local_passkeys WHERE team_id=?1 AND member_id=?2 LIMIT 33").map_err(sql)?;
            let rows=stmt.query_map(params![team,member],|r|Ok((r.get::<_,Vec<u8>>(0)?,r.get::<_,String>(1)?))).map_err(sql)?.collect::<rusqlite::Result<Vec<_>>>().map_err(sql)?;
            if rows.len()>32{return Err(IdentityError::Unavailable);}
            rows.into_iter().map(|(id,json)| {
                if id.is_empty()||id.len()>1024||json.len()>32768{return Err(IdentityError::Unavailable);}
                let key:Passkey=serde_json::from_str(&json).map_err(|_|IdentityError::Unavailable)?;
                if key.cred_id().as_slice()!=id.as_slice(){return Err(IdentityError::Unavailable);}
                Ok(key)
            }).collect()
        }).await.map_err(|_|IdentityError::Unavailable)?
    }

    pub async fn register_local_passkey(
        &self,
        challenge: [u8; 32],
        session: [u8; 32],
        passkey: Passkey,
        now: u64,
    ) -> Result<(), IdentityError> {
        let id: Vec<u8> = passkey.cred_id().clone();
        let json = serde_json::to_string(&passkey).map_err(|_| IdentityError::Unavailable)?;
        if id.is_empty() || id.len() > 1024 || json.len() > 32768 {
            return Err(IdentityError::Invalid);
        }
        let now = i64::try_from(now).map_err(|_| IdentityError::Invalid)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let tx=db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?;
            let row:Option<(String,String,i64)>=tx.query_row("SELECT q.team_id,q.member_id,q.credential_version FROM identity_local_challenges q JOIN identity_local_credentials c ON c.team_id=q.team_id AND c.member_id=q.member_id JOIN identity_local_session_state a ON a.team_id=q.team_id AND a.member_id=q.member_id AND a.digest=?2 JOIN identity_login_sessions s ON s.digest=a.digest JOIN identity_members m ON m.team_id=q.team_id AND m.id=q.member_id JOIN identity_teams t ON t.id=q.team_id WHERE q.digest=?1 AND q.purpose='webauthn_registration' AND q.expires_at>?3 AND c.credential_version=q.credential_version AND c.policy_version=q.policy_version AND a.credential_version=c.credential_version AND a.policy_version=c.policy_version AND a.authenticated_at>=?4 AND a.authenticated_at<=?3 AND s.expires_at>?3 AND m.revoked_at IS NULL AND t.revoked_at IS NULL",params![challenge.as_slice(),session.as_slice(),now,now.saturating_sub(300)],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(sql)?;
            let (team,member,version)=row.ok_or(IdentityError::NotFound)?;
            if !session_current(&tx,&session)? {return Err(IdentityError::NotFound);}
            let count:i64=tx.query_row("SELECT COUNT(*) FROM identity_local_passkeys WHERE team_id=?1 AND member_id=?2",params![team,member],|r|r.get(0)).map_err(sql)?;
            let duplicate:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM identity_local_passkeys WHERE credential_id=?1)",[id.as_slice()],|r|r.get(0)).map_err(sql)?;
            if count>=32||duplicate{return Err(IdentityError::Conflict);}
            let next=version.checked_add(1).ok_or(IdentityError::Unavailable)?;
            tx.execute("INSERT INTO identity_local_passkeys(credential_id,team_id,member_id,credential_json,credential_version) VALUES(?1,?2,?3,?4,1)",params![id,team,member,json]).map_err(sql)?;
            tx.execute("UPDATE identity_local_credentials SET credential_version=?1 WHERE team_id=?2 AND member_id=?3",params![next,team,member]).map_err(sql)?;
            tx.execute("DELETE FROM identity_local_challenges WHERE digest=?1",[challenge.as_slice()]).map_err(sql)?;
            tx.execute("DELETE FROM identity_login_sessions WHERE team_id=?1 AND member_id=?2",params![team,member]).map_err(sql)?;
            tx.commit().map_err(sql)
        }).await.map_err(|_|IdentityError::Unavailable)?
    }

    pub async fn finish_local_passkey(
        &self,
        challenge: [u8; 32],
        result: AuthenticationResult,
        session: [u8; 32],
        now: u64,
        expires: u64,
    ) -> Result<LoginSession, IdentityError> {
        if !result.user_verified() || expires <= now || expires - now > 28_800 {
            return Err(IdentityError::Invalid);
        }
        let now = i64::try_from(now).map_err(|_| IdentityError::Invalid)?;
        let expires = i64::try_from(expires).map_err(|_| IdentityError::Invalid)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let tx=db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?;
            let id:Vec<u8>=result.cred_id().clone();
            let row:Option<(String,String,i64,i64,String,String,i64)>=tx.query_row("SELECT q.team_id,q.member_id,q.credential_version,q.policy_version,m.role,p.credential_json,p.credential_version FROM identity_local_challenges q JOIN identity_local_credentials c ON c.team_id=q.team_id AND c.member_id=q.member_id JOIN identity_members m ON m.team_id=q.team_id AND m.id=q.member_id JOIN identity_teams t ON t.id=q.team_id JOIN identity_local_passkeys p ON p.team_id=q.team_id AND p.member_id=q.member_id AND p.credential_id=?2 WHERE q.digest=?1 AND q.purpose='webauthn_authentication' AND q.expires_at>?3 AND c.credential_version=q.credential_version AND c.policy_version=q.policy_version AND m.revoked_at IS NULL AND t.revoked_at IS NULL",params![challenge.as_slice(),id.as_slice(),now],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?))).optional().map_err(sql)?;
            let (team,member,version,policy,role,json,key_version)=row.ok_or(IdentityError::NotFound)?;
            if !valid_identity_id(&team)||!valid_identity_id(&member)||version<=0||policy<=0||key_version<=0||json.len()>32768{return Err(IdentityError::Unavailable);}
            let mut key:Passkey=serde_json::from_str(&json).map_err(|_|IdentityError::Unavailable)?;
            if key.cred_id().as_slice()!=id.as_slice(){return Err(IdentityError::Unavailable);}
            let current:Credential=key.clone().into();
            if (current.counter>0||result.counter()>0)&&result.counter()<=current.counter{return Err(IdentityError::Conflict);}
            if current.backup_eligible&&!result.backup_eligible() || result.backup_state()&&!result.backup_eligible(){return Err(IdentityError::Conflict);}
            if key.update_credential(&result).is_none(){return Err(IdentityError::Conflict);}
            let updated=serde_json::to_string(&key).map_err(|_|IdentityError::Unavailable)?;
            let next=key_version.checked_add(1).ok_or(IdentityError::Unavailable)?;
            if tx.execute("UPDATE identity_local_passkeys SET credential_json=?1,credential_version=?2 WHERE credential_id=?3 AND credential_version=?4",params![updated,next,id.as_slice(),key_version]).map_err(sql)?!=1{return Err(IdentityError::Conflict);}
            if tx.execute("DELETE FROM identity_local_challenges WHERE digest=?1",[challenge.as_slice()]).map_err(sql)?!=1{return Err(IdentityError::Conflict);}
            tx.execute("DELETE FROM identity_login_sessions WHERE expires_at<=?1",[now]).map_err(sql)?;
            let count:i64=tx.query_row("SELECT COUNT(*) FROM identity_login_sessions",rusqlite::params![],|r|r.get(0)).map_err(sql)?;
            if count>=100_000{return Err(IdentityError::Unavailable);}
            let assurance=crate::auth::secret_digest("sluice-local-authentication-mfa-v1");
            tx.execute("INSERT INTO identity_login_sessions(digest,team_id,member_id,expires_at,assurance) VALUES(?1,?2,?3,?4,?5)",params![session.as_slice(),team,member,expires,assurance.as_slice()]).map_err(sql)?;
            tx.execute("INSERT INTO identity_local_session_state(digest,team_id,member_id,provider,authenticated_at,method,credential_version,policy_version,passkey_id) VALUES(?1,?2,?3,'local',?4,'passkey',?5,?6,?7)",params![session.as_slice(),team,member,now,version,policy,id]).map_err(sql)?;
            tx.commit().map_err(sql)?;
            Ok(LoginSession {team,member,expires_at:expires as u64,role:TeamRole::parse(&role)?})
        }).await.map_err(|_|IdentityError::Unavailable)?
    }
    pub async fn finish_local_totp(
        &self,
        completion: TotpCompletion,
    ) -> Result<LoginSession, IdentityError> {
        let TotpCompletion {
            challenge,
            snapshot,
            step,
            resealed,
            session,
            actor,
            now,
            expires,
        } = completion;
        let replacement = resealed.unwrap_or_else(|| SealedSecret {
            key_id: snapshot.sealed.key_id.clone(),
            nonce: snapshot.sealed.nonce,
            ciphertext: snapshot.sealed.ciphertext.clone(),
        });
        if !(32..=144).contains(&replacement.ciphertext.len())
            || replacement.key_id.is_empty()
            || replacement.key_id.len() > 64
        {
            return Err(IdentityError::Invalid);
        }
        if expires <= now
            || expires - now > 28_800
            || step > now / 30 + 1
            || step.saturating_add(1) < now / 30
        {
            return Err(IdentityError::Invalid);
        }
        let now = i64::try_from(now).map_err(|_| IdentityError::Invalid)?;
        let expires = i64::try_from(expires).map_err(|_| IdentityError::Invalid)?;
        let step = i64::try_from(step).map_err(|_| IdentityError::Invalid)?;
        let factor_version = i64::try_from(snapshot.version).map_err(|_| IdentityError::Invalid)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let tx=db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?;
            let row:Option<(String,String,i64,i64,String,String)>=tx.query_row("SELECT q.team_id,q.member_id,q.credential_version,q.policy_version,m.role,q.purpose FROM identity_local_challenges q JOIN identity_local_credentials c ON c.team_id=q.team_id AND c.member_id=q.member_id JOIN identity_members m ON m.team_id=q.team_id AND m.id=q.member_id JOIN identity_teams t ON t.id=q.team_id WHERE q.digest=?1 AND q.purpose IN ('login','enroll') AND q.expires_at>?2 AND c.credential_version=q.credential_version AND c.policy_version=q.policy_version AND m.revoked_at IS NULL AND t.revoked_at IS NULL",params![challenge.as_slice(),now],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional().map_err(sql)?;
            let (team,member,mut version,policy,role,purpose)=row.ok_or(IdentityError::NotFound)?;
            if purpose=="enroll" {
                let actor=actor.ok_or(IdentityError::NotFound)?;
                let owner=super::local_auth_security::recent_owner(&tx,&actor,now)?;
                if owner.0!=team||owner.1!=member||snapshot.confirmed{return Err(IdentityError::Conflict);}
            }
            if !valid_identity_id(&team) || !valid_identity_id(&member) || version<=0 || policy<=0 {return Err(IdentityError::Unavailable);}
            let role=TeamRole::parse(&role)?;
            let updated=tx.execute("UPDATE identity_local_totp SET last_step=?1,confirmed=1,key_id=?9,nonce=?10,ciphertext=?11 WHERE team_id=?2 AND member_id=?3 AND factor_id='totp' AND factor_version=?4 AND key_id=?5 AND nonce=?6 AND ciphertext=?7 AND confirmed=?8 AND (last_step IS NULL OR last_step<?1)",params![step,team,member,factor_version,snapshot.sealed.key_id,snapshot.sealed.nonce.as_slice(),snapshot.sealed.ciphertext,i64::from(snapshot.confirmed),replacement.key_id,replacement.nonce.as_slice(),replacement.ciphertext]).map_err(sql)?;
            if updated!=1 {return Err(IdentityError::Conflict);}
            if !snapshot.confirmed {
                version=version.checked_add(1).ok_or(IdentityError::Unavailable)?;
                tx.execute("UPDATE identity_local_credentials SET credential_version=?1 WHERE team_id=?2 AND member_id=?3",params![version,team,member]).map_err(sql)?;
                tx.execute("DELETE FROM identity_login_sessions WHERE team_id=?1 AND member_id=?2",params![team,member]).map_err(sql)?;
            }
            if tx.execute("DELETE FROM identity_local_challenges WHERE digest=?1",[challenge.as_slice()]).map_err(sql)?!=1 {return Err(IdentityError::Conflict);}
            tx.execute("DELETE FROM identity_login_sessions WHERE expires_at<=?1",[now]).map_err(sql)?;
            let count:i64=tx.query_row("SELECT COUNT(*) FROM identity_login_sessions",rusqlite::params![],|r|r.get(0)).map_err(sql)?;
            if count>=100_000 {return Err(IdentityError::Unavailable);}
            let assurance=crate::auth::secret_digest("sluice-local-authentication-mfa-v1");
            tx.execute("INSERT INTO identity_login_sessions(digest,team_id,member_id,expires_at,assurance) VALUES(?1,?2,?3,?4,?5)",params![session.as_slice(),team,member,expires,assurance.as_slice()]).map_err(sql)?;
            let method=if purpose=="enroll" {"mfa_totp"} else {"password_totp"};
            tx.execute("INSERT INTO identity_local_session_state(digest,team_id,member_id,provider,authenticated_at,method,credential_version,policy_version) VALUES(?1,?2,?3,'local',?4,?5,?6,?7)",params![session.as_slice(),team,member,now,method,version,policy]).map_err(sql)?;
            tx.commit().map_err(sql)?;
            Ok(LoginSession {team,member,expires_at:expires as u64,role})
        }).await.map_err(|_|IdentityError::Unavailable)?
    }

    pub async fn lookup_local_session(
        &self,
        digest: [u8; 32],
        now: u64,
    ) -> Result<Option<LoginSession>, IdentityError> {
        let now = i64::try_from(now).map_err(|_| IdentityError::Invalid)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let db=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let assurance=crate::auth::secret_digest("sluice-local-authentication-mfa-v1");
            let row:Option<(String,String,i64,String)>=db.query_row("SELECT s.team_id,s.member_id,s.expires_at,m.role FROM identity_login_sessions s JOIN identity_local_session_state a ON a.digest=s.digest AND a.team_id=s.team_id AND a.member_id=s.member_id JOIN identity_local_credentials c ON c.team_id=s.team_id AND c.member_id=s.member_id JOIN identity_members m ON m.team_id=s.team_id AND m.id=s.member_id JOIN identity_teams t ON t.id=s.team_id WHERE s.digest=?1 AND s.assurance=?2 AND s.expires_at>?3 AND a.provider='local' AND a.authenticated_at>=0 AND a.credential_version=c.credential_version AND a.policy_version=c.policy_version AND m.revoked_at IS NULL AND t.revoked_at IS NULL AND NOT EXISTS (SELECT 1 FROM relay_users r WHERE r.team_id=s.team_id AND r.member_id=s.member_id AND r.status<>'active') AND ((a.method IN ('password_totp','mfa_totp') AND a.passkey_id IS NULL AND EXISTS(SELECT 1 FROM identity_local_totp f WHERE f.team_id=s.team_id AND f.member_id=s.member_id AND f.confirmed=1)) OR (a.method='passkey' AND EXISTS(SELECT 1 FROM identity_local_passkeys p WHERE p.team_id=s.team_id AND p.member_id=s.member_id AND p.credential_id=a.passkey_id)) OR (a.method='password_recovery' AND a.passkey_id IS NULL AND (EXISTS(SELECT 1 FROM identity_local_totp f WHERE f.team_id=s.team_id AND f.member_id=s.member_id AND f.confirmed=1) OR EXISTS(SELECT 1 FROM identity_local_passkeys p WHERE p.team_id=s.team_id AND p.member_id=s.member_id))))",params![digest.as_slice(),assurance.as_slice(),now],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional().map_err(sql)?;
            row.map(|(team,member,expires,role)| {
                if !valid_identity_id(&team) || !valid_identity_id(&member) || expires<0 {return Err(IdentityError::Unavailable);}
                Ok(LoginSession {team,member,expires_at:expires as u64,role:TeamRole::parse(&role)?})
            }).transpose()
        }).await.map_err(|_|IdentityError::Unavailable)?
    }
    /// Cheap pre-check so password hashing is spent only on live invitation or
    /// recovery tokens. The consuming transaction re-validates everything.
    pub async fn local_token_active(
        &self,
        digest: [u8; 32],
        now: u64,
        recovery: bool,
    ) -> Result<bool, IdentityError> {
        let now = i64::try_from(now).map_err(|_| IdentityError::Invalid)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let db = connection.lock().map_err(|_| IdentityError::Unavailable)?;
            let query = if recovery {
                "SELECT EXISTS(SELECT 1 FROM identity_local_recovery_tokens WHERE digest=?1 AND expires_at>?2)"
            } else {
                "SELECT EXISTS(SELECT 1 FROM identity_invitations WHERE digest=?1 AND expires_at>?2)"
            };
            db.query_row(query, params![digest.as_slice(), now], |r| r.get(0)).map_err(sql)
        })
        .await
        .map_err(|_| IdentityError::Unavailable)?
    }

    /// Drops a challenge after a failed verification so a captured or forged
    /// response cannot be retried against it.
    pub async fn discard_local_challenge(&self, digest: [u8; 32]) -> Result<(), IdentityError> {
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let db = connection.lock().map_err(|_| IdentityError::Unavailable)?;
            db.execute(
                "DELETE FROM identity_local_challenges WHERE digest=?1",
                [digest.as_slice()],
            )
            .map_err(sql)?;
            Ok(())
        })
        .await
        .map_err(|_| IdentityError::Unavailable)?
    }

    pub async fn local_challenge(
        &self,
        digest: [u8; 32],
        now: u64,
    ) -> Result<Option<LocalChallenge>, IdentityError> {
        let now = i64::try_from(now).map_err(|_| IdentityError::Invalid)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let db=connection.lock().map_err(|_| IdentityError::Unavailable)?;
            let row:Option<(String,String,String,String,i64,i64)>=db.query_row("SELECT q.team_id,q.member_id,q.purpose,q.state,q.credential_version,q.policy_version FROM identity_local_challenges q JOIN identity_local_credentials c ON c.team_id=q.team_id AND c.member_id=q.member_id JOIN identity_members m ON m.team_id=q.team_id AND m.id=q.member_id JOIN identity_teams t ON t.id=q.team_id WHERE q.digest=?1 AND q.expires_at>?2 AND c.credential_version=q.credential_version AND c.policy_version=q.policy_version AND m.revoked_at IS NULL AND t.revoked_at IS NULL",params![digest.as_slice(),now],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional().map_err(sql)?;
            row.map(|(team,member,purpose,state,credential_version,policy_version)| {
                if !valid_identity_id(&team) || !valid_identity_id(&member) || !matches!(purpose.as_str(), "login" | "enroll" | "webauthn_registration" | "webauthn_authentication" | "stepup" | "recovery") || state.len()>32768 || credential_version<=0 || policy_version<=0 {return Err(IdentityError::Unavailable);}
                Ok(LocalChallenge {team,member,purpose,state})
            }).transpose()
        }).await.map_err(|_| IdentityError::Unavailable)?
    }

    pub async fn local_totp(
        &self,
        team: &str,
        member: &str,
    ) -> Result<Option<StoredTotp>, IdentityError> {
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
            let db=connection.lock().map_err(|_| IdentityError::Unavailable)?;
            let row:Option<TotpRow>=db.query_row("SELECT key_id,nonce,ciphertext,factor_version,last_step,confirmed FROM identity_local_totp WHERE team_id=?1 AND member_id=?2 AND factor_id='totp'",params![team,member],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional().map_err(sql)?;
            row.map(|(key_id,nonce,ciphertext,version,last,confirmed)| {
                let nonce=<[u8;12]>::try_from(nonce).map_err(|_|IdentityError::Unavailable)?;
                if version<=0 || last.is_some_and(|v|v<0) || !matches!(confirmed,0|1) {return Err(IdentityError::Unavailable);}
                Ok(StoredTotp {sealed:SealedSecret {key_id,nonce,ciphertext},version:version as u64,last_step:last.map(|v|v as u64),confirmed:confirmed==1})
            }).transpose()
        }).await.map_err(|_|IdentityError::Unavailable)?
    }

    pub async fn create_pending_totp(
        &self,
        challenge: [u8; 32],
        sealed: SealedSecret,
        actor: Option<[u8; 32]>,
        now: u64,
    ) -> Result<(), IdentityError> {
        let now = i64::try_from(now).map_err(|_| IdentityError::Invalid)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db=connection.lock().map_err(|_|IdentityError::Unavailable)?;
            let tx=db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?;
            let owner:Option<(String,String,String)>=tx.query_row("SELECT q.team_id,q.member_id,q.purpose FROM identity_local_challenges q JOIN identity_local_credentials c ON c.team_id=q.team_id AND c.member_id=q.member_id JOIN identity_members m ON m.team_id=q.team_id AND m.id=q.member_id JOIN identity_teams t ON t.id=q.team_id WHERE q.digest=?1 AND q.purpose IN ('login','enroll') AND q.expires_at>?2 AND c.credential_version=q.credential_version AND c.policy_version=q.policy_version AND m.revoked_at IS NULL AND t.revoked_at IS NULL",params![challenge.as_slice(),now],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(sql)?;
            let (team,member,purpose)=owner.ok_or(IdentityError::NotFound)?;
            if purpose=="enroll" {
                let actor=actor.ok_or(IdentityError::NotFound)?;
                let owner=super::local_auth_security::recent_owner(&tx,&actor,now)?;
                if owner.0!=team||owner.1!=member{return Err(IdentityError::Conflict);}
            }
            let exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM identity_local_totp WHERE team_id=?1 AND member_id=?2 AND confirmed=1)",params![team,member],|r|r.get(0)).map_err(sql)?;
            if exists {return Err(IdentityError::Conflict);}
            if purpose=="login" {
                let has_passkey:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM identity_local_passkeys WHERE team_id=?1 AND member_id=?2)",params![team,member],|r|r.get(0)).map_err(sql)?;
                if has_passkey{return Err(IdentityError::Conflict);}
            }
            tx.execute("INSERT INTO identity_local_totp(team_id,member_id,factor_id,key_id,nonce,ciphertext,factor_version,last_step,confirmed) VALUES(?1,?2,'totp',?3,?4,?5,1,NULL,0) ON CONFLICT(team_id,member_id,factor_id) DO UPDATE SET key_id=excluded.key_id,nonce=excluded.nonce,ciphertext=excluded.ciphertext,factor_version=1,last_step=NULL,confirmed=0",params![team,member,sealed.key_id,sealed.nonce.as_slice(),sealed.ciphertext]).map_err(sql)?;
            tx.commit().map_err(sql)
        }).await.map_err(|_|IdentityError::Unavailable)?
    }
    pub async fn local_password(
        &self,
        team: &str,
        member: &str,
    ) -> Result<Option<PasswordRecord>, IdentityError> {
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
            let db = connection.lock().map_err(|_| IdentityError::Unavailable)?;
            let record: Option<(String, i64, i64)> = db.query_row("SELECT c.password_hash,c.credential_version,c.policy_version FROM identity_local_credentials c JOIN identity_members m ON m.team_id=c.team_id AND m.id=c.member_id JOIN identity_teams t ON t.id=c.team_id WHERE c.team_id=?1 AND c.member_id=?2 AND m.revoked_at IS NULL AND t.revoked_at IS NULL", params![team,member], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(sql)?;
            record.map(|(hash,credential_version,policy_version)| {
                if hash.len() > 512 || credential_version <= 0 || policy_version <= 0 { return Err(IdentityError::Unavailable); }
                Ok(PasswordRecord { hash, credential_version, policy_version })
            }).transpose()
        }).await.map_err(|_| IdentityError::Unavailable)?
    }

    pub async fn register_local_password(
        &self,
        invite: [u8; 32],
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
        tokio::task::spawn_blocking(move || {
            let mut db = connection.lock().map_err(|_| IdentityError::Unavailable)?;
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?;
            let row: Option<(String,String,i64)> = tx.query_row("SELECT i.team_id,i.member_id,i.expires_at FROM identity_invitations i JOIN identity_members m ON m.team_id=i.team_id AND m.id=i.member_id JOIN identity_teams t ON t.id=i.team_id WHERE i.digest=?1 AND m.revoked_at IS NULL AND t.revoked_at IS NULL", [invite.as_slice()], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(sql)?;
            let (team,member,expires) = row.ok_or(IdentityError::NotFound)?;
            if !valid_identity_id(&team) || !valid_identity_id(&member) || expires < 0 { return Err(IdentityError::Unavailable); }
            if expires <= now { return Err(IdentityError::NotFound); }
            let bound: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM identity_login_bindings WHERE team_id=?1 AND member_id=?2 UNION ALL SELECT 1 FROM identity_local_credentials WHERE team_id=?1 AND member_id=?2)", params![team,member], |r| r.get(0)).map_err(sql)?;
            if bound { return Err(IdentityError::Conflict); }
            tx.execute("INSERT INTO identity_local_credentials(team_id,member_id,password_hash,credential_version,policy_version) VALUES(?1,?2,?3,1,1)", params![team,member,hash]).map_err(sql)?;
            if tx.execute("DELETE FROM identity_invitations WHERE digest=?1", [invite.as_slice()]).map_err(sql)? != 1 { return Err(IdentityError::Conflict); }
            tx.commit().map_err(sql)?;
            Ok((team,member))
        }).await.map_err(|_| IdentityError::Unavailable)?
    }

    pub async fn start_local_challenge(
        &self,
        start: ChallengeStart<'_>,
    ) -> Result<(), IdentityError> {
        let ChallengeStart {
            team,
            member,
            record,
            digest,
            purpose,
            state,
            now,
            expires,
        } = start;
        if !valid_identity_id(team)
            || !valid_identity_id(member)
            || !matches!(
                purpose,
                "login"
                    | "enroll"
                    | "webauthn_registration"
                    | "webauthn_authentication"
                    | "stepup"
                    | "recovery"
            )
            || state.len() > 32768
            || expires <= now
            || expires - now > 600
        {
            return Err(IdentityError::Invalid);
        }
        let team = team.to_owned();
        let member = member.to_owned();
        let purpose = purpose.to_owned();
        let state = state.to_owned();
        let version = record.credential_version;
        let policy = record.policy_version;
        let now = i64::try_from(now).map_err(|_| IdentityError::Invalid)?;
        let expires = i64::try_from(expires).map_err(|_| IdentityError::Invalid)?;
        if self.failed.load(Ordering::Acquire) {
            return Err(IdentityError::Unavailable);
        }
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || {
            let mut db=connection.lock().map_err(|_| IdentityError::Unavailable)?;
            let tx=db.transaction_with_behavior(TransactionBehavior::Immediate).map_err(sql)?;
            let valid:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM identity_local_credentials c JOIN identity_members m ON m.team_id=c.team_id AND m.id=c.member_id JOIN identity_teams t ON t.id=c.team_id WHERE c.team_id=?1 AND c.member_id=?2 AND c.credential_version=?3 AND c.policy_version=?4 AND m.revoked_at IS NULL AND t.revoked_at IS NULL)",params![team,member,version,policy],|r|r.get(0)).map_err(sql)?;
            if !valid { return Err(IdentityError::NotFound); }
            tx.execute("DELETE FROM identity_local_challenges WHERE expires_at<=?1",[now]).map_err(sql)?;
            let own:i64=tx.query_row("SELECT COUNT(*) FROM identity_local_challenges WHERE team_id=?1 AND member_id=?2",params![team,member],|r|r.get(0)).map_err(sql)?;
            if own>=MAX_MEMBER_PENDING {
                tx.execute("DELETE FROM identity_local_challenges WHERE digest IN (SELECT digest FROM identity_local_challenges WHERE team_id=?1 AND member_id=?2 ORDER BY expires_at ASC,digest ASC LIMIT ?3)",params![team,member,own-MAX_MEMBER_PENDING+1]).map_err(sql)?;
            }
            let count:i64=tx.query_row("SELECT COUNT(*) FROM identity_local_challenges",rusqlite::params![],|r|r.get(0)).map_err(sql)?;
            // At capacity the oldest challenges give way, so a flood can delay sign-ins but not stop them.
            if count>=MAX_PENDING {
                tx.execute("DELETE FROM identity_local_challenges WHERE digest IN (SELECT digest FROM identity_local_challenges ORDER BY expires_at ASC,digest ASC LIMIT ?1)",[count-MAX_PENDING+1]).map_err(sql)?;
            }
            tx.execute("INSERT INTO identity_local_challenges(digest,team_id,member_id,purpose,state,credential_version,policy_version,expires_at) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![digest.as_slice(),team,member,purpose,state,version,policy,expires]).map_err(sql)?;
            tx.commit().map_err(sql)
        }).await.map_err(|_| IdentityError::Unavailable)?
    }
}
