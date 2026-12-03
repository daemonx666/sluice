use super::{DistributedTraffic, OP_TIMEOUT, SharedError, valid_revision};
use redis::Script;
use serde::Serialize;
use tokio::time::timeout;

// Browser clients can read the generation as an exact JSON integer.
pub(crate) const MAX_GENERATION: u64 = (1 << 53) - 1;
const SET: &str = r#"
local current=redis.call('GET',KEYS[1]) or '0:'
local generation,revision=string.match(current,'^(%d+):([0-9a-f]*)$')
if not generation or (#generation > 1 and string.sub(generation,1,1) == '0') then
  return redis.error_reply('invalid desired state')
end
local number=tonumber(generation)
if number > 9007199254740991
   or (revision ~= '' and (#revision ~= 64 or number == 0)) then
  return redis.error_reply('invalid desired state')
end
if generation ~= ARGV[1] then return {1,current} end
if revision == ARGV[2] then return {0,current} end
if number == 9007199254740991 then return redis.error_reply('generation overflow') end
local next=string.format('%.0f',number+1)..':'..ARGV[2]
redis.call('SET',KEYS[1],next)
return {0,next}
"#;

#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub(crate) struct DesiredRevision {
    pub(crate) generation: u64,
    pub(crate) revision: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RevisionConflict {
    Stale,
    Unavailable,
}

fn parse(stored: &str) -> Result<DesiredRevision, ()> {
    let (generation, revision) = stored.split_once(':').ok_or(())?;
    let number = generation.parse::<u64>().map_err(|_| ())?;
    if number > MAX_GENERATION || number.to_string() != generation {
        return Err(());
    }
    let revision = if revision.is_empty() {
        None
    } else if number != 0 && valid_revision(revision) {
        Some(revision.to_owned())
    } else {
        return Err(());
    };
    Ok(DesiredRevision {
        generation: number,
        revision,
    })
}

impl DistributedTraffic {
    fn desired_revision_key(&self) -> String {
        self.key("cluster", &["desired-config"], "revision")
    }

    pub async fn desired_revision(&self) -> Result<DesiredRevision, SharedError> {
        let mut manager = self.manager().await?;
        let stored = timeout(
            OP_TIMEOUT,
            redis::cmd("GET")
                .arg(self.desired_revision_key())
                .query_async::<Option<String>>(&mut manager),
        )
        .await
        .map_err(|_| SharedError::Unavailable)?
        .map_err(|_| SharedError::Unavailable)?;
        stored
            .as_deref()
            .map_or(Ok(DesiredRevision::default()), |value| {
                parse(value).map_err(|_| SharedError::Unavailable)
            })
    }

    pub async fn set_desired_revision(
        &self,
        expected_generation: u64,
        revision: Option<&str>,
    ) -> Result<DesiredRevision, RevisionConflict> {
        if expected_generation > MAX_GENERATION
            || revision.is_some_and(|value| !valid_revision(value))
        {
            return Err(RevisionConflict::Unavailable);
        }
        let mut manager = self
            .manager()
            .await
            .map_err(|_| RevisionConflict::Unavailable)?;
        let result = timeout(
            OP_TIMEOUT,
            Script::new(SET)
                .key(self.desired_revision_key())
                .arg(expected_generation.to_string())
                .arg(revision.unwrap_or(""))
                .invoke_async::<(u8, String)>(&mut manager),
        )
        .await
        .map_err(|_| RevisionConflict::Unavailable)?
        .map_err(|_| RevisionConflict::Unavailable)?;
        match result {
            (0, stored) => parse(&stored).map_err(|_| RevisionConflict::Unavailable),
            (1, _) => Err(RevisionConflict::Stale),
            _ => Err(RevisionConflict::Unavailable),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_only_valid_canonical_state() {
        assert_eq!(parse("0:").unwrap(), DesiredRevision::default());
        assert_eq!(
            parse(&format!("7:{}", "a".repeat(64))).unwrap().generation,
            7
        );
        for invalid in ["", "0", "-1:", "01:", "9007199254740992:", "1:secret"] {
            assert!(parse(invalid).is_err());
        }
        assert!(parse(&format!("1:{}", "A".repeat(64))).is_err());
        assert!(parse(&format!("0:{}", "a".repeat(64))).is_err());
    }
}
