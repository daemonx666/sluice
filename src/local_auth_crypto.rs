use ring::{
    aead, hmac,
    rand::{SecureRandom, SystemRandom},
};
use std::collections::BTreeMap;
use subtle::ConstantTimeEq;

pub(crate) struct Keyring {
    active: String,
    keys: BTreeMap<String, [u8; 32]>,
}

#[derive(Clone)]
pub(crate) struct SealedSecret {
    pub key_id: String,
    pub nonce: [u8; 12],
    pub ciphertext: Vec<u8>,
}

impl Keyring {
    pub fn new(active: String, keys: BTreeMap<String, [u8; 32]>) -> Result<Self, &'static str> {
        if keys.is_empty()
            || keys.len() > 16
            || !keys.contains_key(&active)
            || keys.keys().any(|id| {
                id.is_empty()
                    || id.len() > 64
                    || !id
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            })
        {
            return Err("invalid local authentication keyring");
        }
        Ok(Self { active, keys })
    }

    pub fn seal(
        &self,
        team: &str,
        member: &str,
        factor: &str,
        version: u64,
        secret: &[u8],
    ) -> Result<SealedSecret, &'static str> {
        if !(16..=128).contains(&secret.len()) {
            return Err("invalid TOTP secret");
        }
        let mut nonce = [0; 12];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| "random unavailable")?;
        let key = self.key(&self.active)?;
        let mut ciphertext = secret.to_vec();
        key.seal_in_place_append_tag(
            aead::Nonce::assume_unique_for_key(nonce),
            aead::Aad::from(aad(team, member, factor, version)?),
            &mut ciphertext,
        )
        .map_err(|_| "secret encryption failed")?;
        Ok(SealedSecret {
            key_id: self.active.clone(),
            nonce,
            ciphertext,
        })
    }

    pub fn open(
        &self,
        team: &str,
        member: &str,
        factor: &str,
        version: u64,
        sealed: &SealedSecret,
    ) -> Result<Vec<u8>, &'static str> {
        if !(32..=144).contains(&sealed.ciphertext.len()) {
            return Err("invalid encrypted secret");
        }
        let key = self.key(&sealed.key_id)?;
        let mut ciphertext = sealed.ciphertext.clone();
        let value = key
            .open_in_place(
                aead::Nonce::assume_unique_for_key(sealed.nonce),
                aead::Aad::from(aad(team, member, factor, version)?),
                &mut ciphertext,
            )
            .map_err(|_| "secret decryption failed")?;
        if !(16..=128).contains(&value.len()) {
            return Err("invalid TOTP secret");
        }
        Ok(value.to_vec())
    }

    pub fn active_key_id(&self) -> &str {
        &self.active
    }

    /// Seals an operator-entered secret (an upstream key, an OAuth client secret)
    /// bound to the record that stores it, so a ciphertext copied to another row
    /// or purpose does not open.
    pub fn seal_bound(
        &self,
        purpose: &str,
        id: &str,
        secret: &[u8],
    ) -> Result<SealedSecret, &'static str> {
        if !(1..=MAX_BOUND_SECRET).contains(&secret.len()) {
            return Err("invalid secret length");
        }
        let mut nonce = [0; 12];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| "random unavailable")?;
        let mut ciphertext = secret.to_vec();
        self.key(&self.active)?
            .seal_in_place_append_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(bound_aad(purpose, id)?),
                &mut ciphertext,
            )
            .map_err(|_| "secret encryption failed")?;
        Ok(SealedSecret {
            key_id: self.active.clone(),
            nonce,
            ciphertext,
        })
    }

    pub fn open_bound(
        &self,
        purpose: &str,
        id: &str,
        sealed: &SealedSecret,
    ) -> Result<Vec<u8>, &'static str> {
        let tag = aead::AES_256_GCM.tag_len();
        if !(1 + tag..=MAX_BOUND_SECRET + tag).contains(&sealed.ciphertext.len()) {
            return Err("invalid encrypted secret");
        }
        let mut ciphertext = sealed.ciphertext.clone();
        let value = self
            .key(&sealed.key_id)?
            .open_in_place(
                aead::Nonce::assume_unique_for_key(sealed.nonce),
                aead::Aad::from(bound_aad(purpose, id)?),
                &mut ciphertext,
            )
            .map_err(|_| "secret decryption failed")?;
        Ok(value.to_vec())
    }

    /// Re-encrypts under the active key; None when it already uses it.
    pub fn reseal_bound(
        &self,
        purpose: &str,
        id: &str,
        sealed: &SealedSecret,
    ) -> Result<Option<SealedSecret>, &'static str> {
        if sealed.key_id == self.active {
            return Ok(None);
        }
        let plain = self.open_bound(purpose, id, sealed)?;
        self.seal_bound(purpose, id, &plain).map(Some)
    }

    fn key(&self, id: &str) -> Result<aead::LessSafeKey, &'static str> {
        let bytes = self.keys.get(id).ok_or("unknown encryption key")?;
        let key = aead::UnboundKey::new(&aead::AES_256_GCM, bytes)
            .map_err(|_| "invalid encryption key")?;
        Ok(aead::LessSafeKey::new(key))
    }
}

/// Upper bound for a sealed operator secret; a cloud service-account JSON fits.
pub(crate) const MAX_BOUND_SECRET: usize = 16 * 1024;

fn bound_aad(purpose: &str, id: &str) -> Result<Vec<u8>, &'static str> {
    if purpose.is_empty() || purpose.len() > 64 || id.is_empty() || id.len() > 256 {
        return Err("invalid secret binding");
    }
    let mut bytes = b"sluice-bound-secret-v1\0".to_vec();
    for value in [purpose, id] {
        bytes.extend_from_slice(&(value.len() as u32).to_be_bytes());
        bytes.extend_from_slice(value.as_bytes());
    }
    Ok(bytes)
}

/// Parses a keyring env value: a JSON object of key ID to base64 32-byte keys.
pub(crate) fn parse_keyring(raw: &str) -> Result<BTreeMap<String, [u8; 32]>, &'static str> {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    if raw.len() > 8192 {
        return Err("invalid keyring");
    }
    let encoded: BTreeMap<String, String> =
        serde_json::from_str(raw).map_err(|_| "invalid keyring")?;
    let mut keys = BTreeMap::new();
    for (id, value) in encoded {
        let bytes = STANDARD.decode(value).map_err(|_| "invalid keyring")?;
        keys.insert(
            id,
            <[u8; 32]>::try_from(bytes).map_err(|_| "invalid keyring")?,
        );
    }
    Ok(keys)
}

fn aad(team: &str, member: &str, factor: &str, version: u64) -> Result<Vec<u8>, &'static str> {
    if !crate::usage_store::valid_identity_id(team)
        || !crate::usage_store::valid_identity_id(member)
        || !crate::usage_store::valid_identity_id(factor)
        || version == 0
    {
        return Err("invalid factor identity");
    }
    let mut bytes = b"sluice-totp-v1\0".to_vec();
    for value in [team, member, factor] {
        bytes.extend_from_slice(&(value.len() as u32).to_be_bytes());
        bytes.extend_from_slice(value.as_bytes());
    }
    bytes.extend_from_slice(&version.to_be_bytes());
    Ok(bytes)
}

fn hotp(secret: &[u8], step: u64) -> u32 {
    let mac = hmac::sign(
        &hmac::Key::new(hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY, secret),
        &step.to_be_bytes(),
    );
    let bytes = mac.as_ref();
    let offset = usize::from(bytes[19] & 15);
    let value = u32::from_be_bytes([
        bytes[offset],
        bytes[offset + 1],
        bytes[offset + 2],
        bytes[offset + 3],
    ]) & 0x7fff_ffff;
    value % 1_000_000
}

pub(crate) fn matching_totp_step(
    secret: &[u8],
    now: u64,
    code: &str,
    last_step: Option<u64>,
) -> Option<u64> {
    if !(16..=128).contains(&secret.len())
        || code.len() != 6
        || !code.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let current = now / 30;
    let mut matched = None;
    for step in [
        current.checked_sub(1),
        Some(current),
        current.checked_add(1),
    ]
    .into_iter()
    .flatten()
    {
        let expected = format!("{:06}", hotp(secret, step));
        if bool::from(expected.as_bytes().ct_eq(code.as_bytes()))
            && last_step.is_none_or(|last| step > last)
        {
            matched = Some(step);
        }
    }
    matched
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc6238_sha1_vectors_and_replay() {
        let secret = b"12345678901234567890";
        for (seconds, code) in [
            (59, "287082"),
            (1111111109, "081804"),
            (1111111111, "050471"),
            (1234567890, "005924"),
            (2000000000, "279037"),
            (20000000000, "353130"),
        ] {
            let step = seconds / 30;
            assert_eq!(matching_totp_step(secret, seconds, code, None), Some(step));
            assert_eq!(matching_totp_step(secret, seconds, code, Some(step)), None);
        }
    }

    #[test]
    fn bound_secrets_open_only_where_sealed_and_rotate() {
        let a = [7; 32];
        let b = [8; 32];
        let original = Keyring::new("a".into(), BTreeMap::from([("a".into(), a)])).unwrap();
        let sealed = original
            .seal_bound("channel_key", "c1/k1", b"sk-test")
            .unwrap();
        assert!(!sealed.ciphertext.windows(7).any(|w| w == b"sk-test"));
        assert_eq!(
            original
                .open_bound("channel_key", "c1/k1", &sealed)
                .unwrap(),
            b"sk-test"
        );
        assert!(
            original
                .open_bound("channel_key", "c1/k2", &sealed)
                .is_err()
        );
        assert!(original.open_bound("setting", "c1/k1", &sealed).is_err());
        assert!(original.seal_bound("x", "y", b"").is_err());
        assert!(
            original
                .seal_bound("x", "y", &vec![1; MAX_BOUND_SECRET + 1])
                .is_err()
        );
        assert!(
            original
                .seal_bound("x", "y", &vec![1; MAX_BOUND_SECRET])
                .is_ok()
        );

        let rotated = Keyring::new(
            "b".into(),
            BTreeMap::from([("a".into(), a), ("b".into(), b)]),
        )
        .unwrap();
        let resealed = rotated
            .reseal_bound("channel_key", "c1/k1", &sealed)
            .unwrap()
            .unwrap();
        assert_eq!(resealed.key_id, "b");
        assert!(
            rotated
                .reseal_bound("channel_key", "c1/k1", &resealed)
                .unwrap()
                .is_none()
        );
        let only_new = Keyring::new("b".into(), BTreeMap::from([("b".into(), b)])).unwrap();
        assert_eq!(
            only_new
                .open_bound("channel_key", "c1/k1", &resealed)
                .unwrap(),
            b"sk-test"
        );
        assert!(
            only_new
                .open_bound("channel_key", "c1/k1", &sealed)
                .is_err()
        );
    }

    #[test]
    fn ciphertext_is_bound_to_identity_and_key_rotation() {
        let a = [7; 32];
        let b = [8; 32];
        let original = Keyring::new("a".into(), BTreeMap::from([("a".into(), a)])).unwrap();
        let sealed = original
            .seal("team", "member", "factor", 1, b"12345678901234567890")
            .unwrap();
        let rotated = Keyring::new(
            "b".into(),
            BTreeMap::from([("a".into(), a), ("b".into(), b)]),
        )
        .unwrap();
        assert_eq!(
            rotated
                .open("team", "member", "factor", 1, &sealed)
                .unwrap(),
            b"12345678901234567890"
        );
        assert!(
            rotated
                .open("other", "member", "factor", 1, &sealed)
                .is_err()
        );
        assert!(
            rotated
                .open("team", "member", "factor", 2, &sealed)
                .is_err()
        );
    }
}
