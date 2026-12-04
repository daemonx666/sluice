use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::collections::HashSet;

const FRAME: usize = 512 * 1024;
const BUFFER: usize = 8 * 1024 * 1024;
const INPUT: usize = 64 * 1024 * 1024;
const OUTPUT: usize = 64 * 1024 * 1024;
const IDS: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layout {
    Ga,
    Legacy,
}

#[derive(Clone, Copy, Default)]
struct Intent {
    auto: bool,
    interrupt: bool,
}

struct Confirmation {
    intent: Intent,
    turn: Value,
    patch: Value,
}

pub struct Audio {
    layout: Option<Layout>,
    intent: Intent,
    awaiting: Option<Confirmation>,
    confirmed_turn: Option<Value>,
    confirmed_session: Option<Value>,
    session_id: Option<String>,
    ready: bool,
    input: usize,
    buffer: usize,
    output: usize,
    manual_commit: bool,
    pending_clear: bool,
    started: HashSet<String>,
    stopped: HashSet<String>,
    retired: HashSet<String>,
    manual_turns: HashSet<String>,
    committed: HashSet<String>,
    transcription: bool,
}

impl Audio {
    pub fn new() -> Self {
        Self {
            layout: None,
            intent: Intent::default(),
            awaiting: None,
            confirmed_turn: None,
            confirmed_session: None,
            session_id: None,
            ready: false,
            input: 0,
            buffer: 0,
            output: 0,
            manual_commit: false,
            pending_clear: false,
            started: HashSet::new(),
            stopped: HashSet::new(),
            retired: HashSet::new(),
            manual_turns: HashSet::new(),
            committed: HashSet::new(),
            transcription: false,
        }
    }

    fn turn(session: &Value, layout: Layout) -> Option<&Value> {
        match layout {
            Layout::Ga => session.pointer("/audio/input/turn_detection"),
            Layout::Legacy => session.get("turn_detection"),
        }
    }

    fn layout(session: &Value) -> Result<Layout, ()> {
        let marker = session.get("type");
        let object = session.get("object");
        if object.is_some_and(|v| v.as_str() != Some("realtime.session")) {
            return Err(());
        }
        let ga = session.pointer("/audio/input/turn_detection").is_some()
            || session.pointer("/audio/input/transcription").is_some();
        let legacy = session.get("turn_detection").is_some()
            || session.get("input_audio_transcription").is_some();
        match marker {
            Some(Value::String(kind)) if kind == "realtime" && !legacy => Ok(Layout::Ga),
            None if object.and_then(Value::as_str) == Some("realtime.session") && !ga => {
                Ok(Layout::Legacy)
            }
            _ => Err(()),
        }
    }

    fn parse_turn(turn: &Value) -> Result<Intent, ()> {
        if turn.is_null() {
            return Ok(Intent::default());
        }
        let object = turn.as_object().ok_or(())?;
        if !matches!(
            object.get("type").and_then(Value::as_str),
            Some("server_vad" | "semantic_vad")
        ) || object.get("idle_timeout_ms").is_some_and(|v| !v.is_null())
        {
            return Err(());
        }
        let flag = |name| match object.get(name) {
            None => Ok(true),
            Some(Value::Bool(v)) => Ok(*v),
            _ => Err(()),
        };
        Ok(Intent {
            auto: flag("create_response")?,
            interrupt: flag("interrupt_response")?,
        })
    }

    fn disabled(turn: &Value) -> bool {
        turn.is_null()
            || (turn.get("create_response") == Some(&json!(false))
                && turn.get("interrupt_response") == Some(&json!(false))
                && turn.get("idle_timeout_ms").is_none_or(Value::is_null)
                && matches!(
                    turn.get("type").and_then(Value::as_str),
                    Some("server_vad" | "semantic_vad")
                ))
    }

    fn force_off(turn: &mut Value) -> Result<(), ()> {
        if turn.is_null() {
            return Ok(());
        }
        let obj = turn.as_object_mut().ok_or(())?;
        obj.insert("create_response".into(), json!(false));
        obj.insert("interrupt_response".into(), json!(false));
        if obj.contains_key("idle_timeout_ms") {
            obj.insert("idle_timeout_ms".into(), Value::Null);
        }
        Ok(())
    }

    fn contains_patch(actual: &Value, patch: &Value) -> bool {
        match (actual, patch) {
            (Value::Object(actual), Value::Object(patch)) => patch.iter().all(|(key, expected)| {
                actual
                    .get(key)
                    .is_some_and(|value| Self::contains_patch(value, expected))
            }),
            _ => actual == patch,
        }
    }

    pub fn initial(&mut self, session: &Value) -> Result<Value, ()> {
        if self.layout.is_some() {
            return Err(());
        }
        let layout = Self::layout(session)?;
        let default = json!({"type":"server_vad"});
        let turn = Self::turn(session, layout).unwrap_or(&default);
        let mut turn = turn.clone();
        if let Some(object) = turn.as_object_mut() {
            object.remove("idle_timeout_ms");
        }
        let intent = Self::parse_turn(&turn)?;
        if Self::turn(session, layout)
            .and_then(|v| v.get("idle_timeout_ms"))
            .is_some_and(|v| !v.is_null())
        {
            turn["idle_timeout_ms"] = Value::Null;
        }
        Self::force_off(&mut turn)?;
        self.session_id = match session.get("id") {
            Some(Value::String(id))
                if !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control) =>
            {
                Some(id.clone())
            }
            _ => return Err(()),
        };
        self.layout = Some(layout);
        let update = match layout {
            Layout::Ga => {
                json!({"type":"session.update","session":{"type":"realtime","audio":{"input":{"turn_detection":turn.clone(),"transcription":null}}}})
            }
            Layout::Legacy => {
                json!({"type":"session.update","session":{"turn_detection":turn.clone(),"input_audio_transcription":null}})
            }
        };
        self.awaiting = Some(Confirmation {
            intent,
            turn,
            patch: update["session"].clone(),
        });
        Ok(update)
    }

    pub fn update(&mut self, session: &mut Value) -> Result<bool, ()> {
        if !self.ready || self.awaiting.is_some() || self.manual_commit || self.pending_clear {
            return Err(());
        }
        let layout = self.layout.ok_or(())?;
        let other = match layout {
            Layout::Ga => Layout::Legacy,
            Layout::Legacy => Layout::Ga,
        };
        if Self::turn(session, other).is_some() {
            return Err(());
        }
        if session
            .pointer("/audio/input/transcription")
            .is_some_and(|v| !v.is_null())
            || session
                .get("input_audio_transcription")
                .is_some_and(|v| !v.is_null())
        {
            return Err(());
        }
        let intent = match Self::turn(session, layout) {
            Some(turn) => Self::parse_turn(turn)?,
            None => self.intent,
        };
        let turn = match layout {
            Layout::Ga => session.pointer_mut("/audio/input/turn_detection"),
            Layout::Legacy => session.get_mut("turn_detection"),
        };
        let expected = if let Some(turn) = turn {
            Self::force_off(turn)?;
            turn.clone()
        } else {
            self.confirmed_turn.clone().ok_or(())?
        };
        if self
            .confirmed_session
            .as_ref()
            .is_some_and(|current| Self::contains_patch(current, session))
        {
            self.intent = intent;
            return Ok(false);
        }
        self.awaiting = Some(Confirmation {
            intent,
            turn: expected,
            patch: session.clone(),
        });
        self.ready = false;
        Ok(true)
    }

    pub fn ack(&mut self, session: &Value) -> Result<(), ()> {
        let confirmation = self.awaiting.take().ok_or(())?;
        if Self::layout(session)? != self.layout.ok_or(())? {
            return Err(());
        }
        if self
            .session_id
            .as_ref()
            .is_some_and(|id| session.get("id").and_then(Value::as_str) != Some(id.as_str()))
        {
            return Err(());
        }
        let transcription = match self.layout.ok_or(())? {
            Layout::Ga => session.pointer("/audio/input/transcription"),
            Layout::Legacy => session.get("input_audio_transcription"),
        };
        if !transcription.is_some_and(Value::is_null) {
            self.transcription = true;
            return Err(());
        }
        let turn = Self::turn(session, self.layout.ok_or(())?).ok_or(())?;
        if !Self::disabled(turn) {
            return Err(());
        }
        let matches = match (&confirmation.turn, turn) {
            (Value::Null, Value::Null) => true,
            (Value::Object(expected), Value::Object(actual)) => expected
                .iter()
                .all(|(key, value)| actual.get(key) == Some(value)),
            _ => false,
        };
        if !matches || !Self::contains_patch(session, &confirmation.patch) {
            return Err(());
        }
        self.intent = confirmation.intent;
        self.confirmed_turn = Some(turn.clone());
        self.confirmed_session = Some(session.clone());
        self.ready = true;
        Ok(())
    }
    pub fn ready(&self) -> bool {
        self.ready
    }
    pub fn buffer_control_pending(&self) -> bool {
        self.manual_commit || self.pending_clear
    }
    pub fn client_blocked(&self) -> bool {
        !self.ready || self.buffer_control_pending() || !self.stopped.is_empty()
    }
    pub fn vad_commit_pending(&self) -> bool {
        !self.stopped.is_empty()
    }
    pub fn public_session(&self, initial: Option<&Value>) -> Option<Value> {
        fn merge(target: &mut Value, source: &Value) {
            match (target, source) {
                (Value::Object(target), Value::Object(source)) => {
                    for (key, value) in source {
                        if let Some(existing) = target.get_mut(key) {
                            merge(existing, value);
                        } else {
                            target.insert(key.clone(), value.clone());
                        }
                    }
                }
                (target, source) => *target = source.clone(),
            }
        }
        let confirmed = self.confirmed_session.as_ref()?;
        let mut session = initial.cloned().unwrap_or_else(|| confirmed.clone());
        if initial.is_some() {
            merge(&mut session, confirmed);
        }
        let turn = match self.layout? {
            Layout::Ga => session.pointer_mut("/audio/input/turn_detection"),
            Layout::Legacy => session.get_mut("turn_detection"),
        }?;
        if let Some(turn) = turn.as_object_mut() {
            turn.insert("create_response".into(), json!(self.intent.auto));
            turn.insert("interrupt_response".into(), json!(self.intent.interrupt));
            if turn.contains_key("idle_timeout_ms") {
                turn.insert("idle_timeout_ms".into(), Value::Null);
            }
        }
        Some(session)
    }
    pub fn transcription(&self) -> bool {
        self.transcription
    }
    pub fn unexpected_transcription(&mut self) {
        self.transcription = true;
    }

    fn bytes(value: &Value) -> Result<usize, ()> {
        let text = value.as_str().ok_or(())?;
        if text.len() > FRAME.div_ceil(3) * 4 {
            return Err(());
        }
        let data = STANDARD.decode(text).map_err(|_| ())?;
        if data.len() > FRAME {
            return Err(());
        }
        Ok(data.len())
    }
    pub fn input(&mut self, value: &Value, buffered: bool) -> Result<(), ()> {
        if !self.ready
            || (buffered && (self.manual_commit || self.pending_clear || !self.stopped.is_empty()))
        {
            return Err(());
        }
        let n = Self::bytes(value)?;
        self.input = self
            .input
            .checked_add(n)
            .filter(|v| *v <= INPUT)
            .ok_or(())?;
        if buffered {
            self.buffer = self
                .buffer
                .checked_add(n)
                .filter(|v| *v <= BUFFER)
                .ok_or(())?;
        }
        Ok(())
    }
    pub fn input_parts(&mut self, values: &[&Value]) -> Result<(), ()> {
        if !self.ready {
            return Err(());
        }
        let bytes = values.iter().try_fold(0usize, |sum, value| {
            sum.checked_add(Self::bytes(value)?)
                .filter(|v| *v <= FRAME)
                .ok_or(())
        })?;
        self.input = self
            .input
            .checked_add(bytes)
            .filter(|v| *v <= INPUT)
            .ok_or(())?;
        Ok(())
    }
    pub fn output_parts(&mut self, values: &[&Value]) -> Result<(), ()> {
        let bytes = values.iter().try_fold(0usize, |sum, value| {
            sum.checked_add(Self::bytes(value)?)
                .filter(|v| *v <= FRAME)
                .ok_or(())
        })?;
        self.output = self
            .output
            .checked_add(bytes)
            .filter(|v| *v <= OUTPUT)
            .ok_or(())?;
        Ok(())
    }
    pub fn output(&mut self, value: &Value) -> Result<(), ()> {
        let n = Self::bytes(value)?;
        self.output = self
            .output
            .checked_add(n)
            .filter(|v| *v <= OUTPUT)
            .ok_or(())?;
        Ok(())
    }
    pub fn manual(&mut self) -> Result<(), ()> {
        if self.manual_commit || self.pending_clear || self.ids_len() >= IDS {
            return Err(());
        }
        self.manual_turns = self.started.union(&self.stopped).cloned().collect();
        self.retire_turns();
        self.manual_commit = true;
        Ok(())
    }
    pub fn request_clear(&mut self) -> Result<(), ()> {
        if self.pending_clear || self.manual_commit {
            return Err(());
        }
        self.retire_turns();
        self.pending_clear = true;
        Ok(())
    }
    fn ids_len(&self) -> usize {
        self.started.len() + self.stopped.len() + self.retired.len() + self.committed.len()
    }
    fn retire_turns(&mut self) {
        self.retired.extend(self.started.drain());
        self.retired.extend(self.stopped.drain());
    }
    fn retire_late(&mut self, id: &str) -> Result<(), ()> {
        if !self.retired.contains(id) {
            let reserved = usize::from(self.manual_commit);
            if self.ids_len().saturating_add(reserved) >= IDS {
                return Err(());
            }
            self.retired.insert(id.to_owned());
        }
        Ok(())
    }
    pub fn clear(&mut self) -> Result<(), ()> {
        if !self.pending_clear {
            return Err(());
        }
        self.pending_clear = false;
        self.buffer = 0;
        Ok(())
    }
    pub fn start(&mut self, id: &str) -> Result<bool, ()> {
        if id.is_empty() || id.len() > 256 || id.chars().any(char::is_control) {
            return Err(());
        }
        if self.stopped.contains(id)
            || self.committed.contains(id)
            || self.retired.contains(id)
            || self.started.contains(id)
        {
            return Ok(false);
        }
        if self.manual_commit || self.pending_clear {
            self.retire_late(id)?;
            return Ok(false);
        }
        if self.ids_len() >= IDS {
            return Err(());
        }
        self.started.insert(id.to_owned());
        Ok(self.intent.interrupt)
    }
    pub fn stop(&mut self, id: &str) -> Result<bool, ()> {
        if id.is_empty() || id.len() > 256 || id.chars().any(char::is_control) {
            return Err(());
        }
        if self.committed.contains(id) || self.retired.contains(id) {
            return Ok(false);
        }
        if self.manual_commit || self.pending_clear {
            self.retire_late(id)?;
            return Ok(false);
        }
        if !self.started.contains(id) && !self.stopped.contains(id) && self.ids_len() >= IDS {
            return Err(());
        }
        self.started.remove(id);
        Ok(self.stopped.insert(id.to_owned()))
    }
    pub fn commit(&mut self, id: &str) -> Result<bool, ()> {
        if id.is_empty() || id.len() > 256 || id.chars().any(char::is_control) {
            return Err(());
        }
        if self.committed.contains(id) {
            return Ok(false);
        }
        if self.pending_clear {
            self.retire_late(id)?;
            return Ok(false);
        }
        if self.manual_commit {
            if self.retired.contains(id) && !self.manual_turns.contains(id) {
                return Ok(false);
            }
            self.manual_commit = false;
            self.manual_turns.clear();
            self.retired.remove(id);
            self.committed.insert(id.to_owned());
            return Ok(false);
        }
        if self.retired.contains(id) {
            return Ok(false);
        }
        if !self.stopped.contains(id) && !self.started.contains(id) && self.ids_len() >= IDS {
            return Err(());
        }
        let stopped = self.stopped.remove(id);
        self.started.remove(id);
        self.committed.insert(id.to_owned());
        Ok(stopped && self.intent.auto)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn initial(a: &mut Audio, mut value: Value) -> Result<Value, ()> {
        if value.get("id").is_none() {
            value["id"] = json!("session-1");
        }
        if value.get("type").is_none() && value.get("object").is_none() {
            if value.pointer("/audio/input").is_some() {
                value["type"] = json!("realtime");
            } else {
                value["object"] = json!("realtime.session");
            }
        }
        a.initial(&value)
    }
    fn ack(a: &mut Audio, mut value: Value) -> Result<(), ()> {
        if value.get("id").is_none() {
            value["id"] = json!("session-1");
        }
        if value.get("type").is_none() && value.get("object").is_none() {
            match a.layout {
                Some(Layout::Ga) => value["type"] = json!("realtime"),
                _ => value["object"] = json!("realtime.session"),
            }
        }
        a.ack(&value)
    }
    #[test]
    fn ack_requires_explicit_disabled_flags() {
        let mut a = Audio::new();
        let update = initial(&mut a, json!({"turn_detection":{"type":"server_vad"}})).unwrap();
        assert_eq!(
            update["session"]["turn_detection"]["create_response"],
            false
        );
        assert!(ack(&mut a, json!({"turn_detection":{"type":"server_vad"}})).is_err());
    }
    #[test]
    fn vad_commit_is_once_and_manual_is_not_auto() {
        let mut a = Audio::new();
        initial(
            &mut a,
            json!({"audio":{"input":{"turn_detection":{"type":"semantic_vad"}}}}),
        )
        .unwrap();
        ack(&mut a, json!({"type":"realtime","audio":{"input":{"turn_detection":{"type":"semantic_vad","create_response":false,"interrupt_response":false},"transcription":null}}})).unwrap();
        assert!(a.stop("one").unwrap());
        assert!(a.commit("one").unwrap());
        assert!(!a.commit("one").unwrap());
        a.manual().unwrap();
        assert!(!a.commit("two").unwrap());
    }
    #[test]
    fn invalid_base64_and_limits_are_rejected() {
        let mut a = Audio::new();
        a.ready = true;
        assert!(a.input(&json!("A==="), true).is_err());
        assert!(a.input(&json!("YWJj"), true).is_ok());
        assert_eq!(a.buffer, 3);
        assert!(a.output(&json!("AAAA".repeat(FRAME)),).is_err());
    }
    #[test]
    fn updates_require_matching_ack_and_reject_idle() {
        let mut a = Audio::new();
        initial(&mut a, json!({"type":"realtime","audio":{"input":{"turn_detection":null,"transcription":null}}})).unwrap();
        ack(&mut a, json!({"type":"realtime","audio":{"input":{"turn_detection":null,"transcription":null}}}))
            .unwrap();
        let mut idle = json!({"audio":{"input":{"turn_detection":{"type":"server_vad","idle_timeout_ms":100}}}});
        assert!(a.update(&mut idle).is_err());
        let mut update = json!({"audio":{"input":{"turn_detection":{"type":"semantic_vad","create_response":true}}}});
        a.update(&mut update).unwrap();
        assert!(!a.ready());
        assert_eq!(
            update.pointer("/audio/input/turn_detection/create_response"),
            Some(&json!(false))
        );
        assert!(a.input(&json!("AQID"), true).is_err());
        ack(&mut a, json!({"audio":{"input":{"turn_detection":{"type":"semantic_vad","create_response":false,"interrupt_response":false},"transcription":null}}})).unwrap();
        assert!(a.stop("vad").unwrap());
        assert!(a.commit("vad").unwrap());
    }
    #[test]
    fn only_confirmed_clear_releases_buffer() {
        let mut a = Audio::new();
        a.ready = true;
        a.input(&json!("AQID"), true).unwrap();
        assert!(!a.commit("unmatched").unwrap());
        assert_eq!(a.buffer, 3);
        assert!(a.clear().is_err());
        a.request_clear().unwrap();
        assert!(a.input(&json!("AQID"), true).is_err());
        a.clear().unwrap();
        assert_eq!(a.buffer, 0);
        assert_eq!(a.input, 3);
    }
    #[test]
    fn default_session_and_upstream_idle_are_disabled_explicitly() {
        let mut a = Audio::new();
        let update = initial(&mut a, json!({"type":"realtime"})).unwrap();
        assert_eq!(
            update.pointer("/session/audio/input/turn_detection/create_response"),
            Some(&json!(false))
        );
        let mut b = Audio::new();
        let update = initial(
            &mut b,
            json!({"turn_detection":{"type":"server_vad","idle_timeout_ms":5000}}),
        )
        .unwrap();
        assert_eq!(
            update.pointer("/session/turn_detection/idle_timeout_ms"),
            Some(&Value::Null)
        );
    }
    #[test]
    fn cumulative_limits_are_not_per_frame_only() {
        let mut a = Audio::new();
        a.ready = true;
        a.input = INPUT - 2;
        assert!(a.input(&json!("AQID"), true).is_err());
        let mut b = Audio::new();
        b.output = OUTPUT - 2;
        assert!(b.output(&json!("AQID")).is_err());
        let mut c = Audio::new();
        c.ready = true;
        c.buffer = BUFFER - 2;
        assert!(c.input(&json!("AQID"), true).is_err());
        let part = json!(STANDARD.encode(vec![0; FRAME / 2 + 1]));
        assert!(c.input_parts(&[&part, &part]).is_err());
        assert!(c.output_parts(&[&part, &part]).is_err());
    }
    #[test]
    fn committed_ids_are_bounded_and_cannot_retrigger() {
        let mut a = Audio::new();
        for id in 0..IDS {
            assert!(!a.commit(&format!("item-{id}")).unwrap());
        }
        assert!(a.commit("another").is_err());
        assert!(!a.stop("item-0").unwrap());
        assert!(a.manual().is_err());
    }
    #[test]
    fn speech_start_interrupts_once_independently_of_auto_create() {
        let mut audio = Audio::new();
        audio.intent = Intent {
            auto: false,
            interrupt: true,
        };
        assert!(audio.start("one").unwrap());
        assert!(!audio.start("one").unwrap());
        assert!(audio.stop("one").unwrap());
        assert!(!audio.commit("one").unwrap());
        assert!(!audio.start("one").unwrap());
        let mut no_interrupt = Audio::new();
        no_interrupt.intent = Intent {
            auto: true,
            interrupt: false,
        };
        assert!(!no_interrupt.start("two").unwrap());
    }
    #[test]
    fn manual_commit_during_speech_retires_old_ids_and_preserves_new_buffer() {
        let mut audio = Audio::new();
        audio.ready = true;
        audio.intent = Intent {
            auto: true,
            interrupt: false,
        };
        audio.input(&json!("AQID"), true).unwrap();
        assert!(!audio.start("vad-old").unwrap());
        audio.manual().unwrap();
        assert!(audio.buffer_control_pending());
        assert!(audio.client_blocked());
        assert!(audio.input(&json!("AQID"), true).is_err());
        assert!(!audio.stop("vad-old").unwrap());
        assert!(!audio.commit("manual-other-id").unwrap());
        assert!(!audio.buffer_control_pending());
        assert!(!audio.client_blocked());
        assert_eq!(audio.buffer, 3);
        audio.input(&json!("AQID"), true).unwrap();
        assert!(!audio.commit("vad-old").unwrap());
        assert_eq!(audio.buffer, 6);
        assert!(!audio.start("vad-new").unwrap());
        assert!(audio.stop("vad-new").unwrap());
        assert!(audio.client_blocked());
        assert!(audio.commit("vad-new").unwrap());
        assert!(!audio.client_blocked());
        assert_eq!(audio.buffer, 6);
    }
    #[test]
    fn clear_during_speech_retires_old_turn_until_confirmation() {
        let mut audio = Audio::new();
        audio.ready = true;
        audio.intent = Intent {
            auto: true,
            interrupt: false,
        };
        audio.input(&json!("AQID"), true).unwrap();
        assert!(!audio.start("old").unwrap());
        audio.request_clear().unwrap();
        assert!(audio.input(&json!("AQID"), true).is_err());
        assert!(!audio.stop("old").unwrap());
        assert!(!audio.commit("old").unwrap());
        assert_eq!(audio.buffer, 3);
        audio.clear().unwrap();
        audio.input(&json!("AQID"), true).unwrap();
        assert!(!audio.commit("old").unwrap());
        assert_eq!(audio.buffer, 3);
        assert!(!audio.start("new").unwrap());
        assert!(audio.stop("new").unwrap());
        assert!(audio.commit("new").unwrap());
    }
    #[test]
    fn manual_confirmation_may_reuse_the_started_id() {
        let mut audio = Audio::new();
        audio.ready = true;
        audio.input(&json!("AQID"), true).unwrap();
        audio.start("same-id").unwrap();
        audio.manual().unwrap();
        assert!(!audio.commit("same-id").unwrap());
        assert!(!audio.buffer_control_pending());
        audio.input(&json!("AQID"), true).unwrap();
        assert!(!audio.commit("same-id").unwrap());
        assert_eq!(audio.buffer, 6);
    }
    #[test]
    fn historical_commit_cannot_confirm_a_later_manual_request() {
        let mut audio = Audio::new();
        audio.ready = true;
        audio.input(&json!("AQID"), true).unwrap();
        audio.start("old").unwrap();
        audio.request_clear().unwrap();
        audio.clear().unwrap();
        audio.input(&json!("AQID"), true).unwrap();
        audio.manual().unwrap();
        assert!(!audio.commit("old").unwrap());
        assert!(audio.buffer_control_pending());
        assert_eq!(audio.buffer, 3);
        assert!(!audio.commit("new-manual").unwrap());
        assert!(!audio.buffer_control_pending());
        assert_eq!(audio.buffer, 3);
    }
    #[test]
    fn delayed_vad_commit_and_manual_ack_keep_all_buffered_bytes() {
        let mut audio = Audio::new();
        audio.ready = true;
        audio.intent = Intent {
            auto: true,
            interrupt: false,
        };
        audio.input(&json!("AQID"), true).unwrap();
        audio.start("old").unwrap();
        // The provider committed old audio before this append, but its events are delayed.
        audio.input(&json!("AQID"), true).unwrap();
        audio.stop("old").unwrap();
        assert!(audio.commit("old").unwrap());
        assert_eq!(audio.buffer, 6);
        audio.start("overlap").unwrap();
        audio.manual().unwrap();
        assert!(!audio.commit("overlap").unwrap());
        audio.input(&json!("AQID"), true).unwrap();
        assert!(!audio.commit("manual-actual").unwrap());
        assert!(!audio.stop("manual-actual").unwrap());
        assert_eq!(audio.buffer, 9);
        assert_eq!(audio.input, 9);
        audio.request_clear().unwrap();
        audio.clear().unwrap();
        assert_eq!(audio.buffer, 0);
        assert_eq!(audio.input, 9);
        audio.input = INPUT - 2;
        assert!(audio.input(&json!("AQID"), true).is_err());
    }
    #[test]
    fn transcription_requires_disable_ack_and_cannot_be_enabled() {
        let mut a = Audio::new();
        let update = initial(&mut a, json!({"turn_detection":{"type":"server_vad"},"input_audio_transcription":{"model":"asr"}})).unwrap();
        assert_eq!(
            update.pointer("/session/input_audio_transcription"),
            Some(&Value::Null)
        );
        assert!(ack(&mut a, json!({"turn_detection":{"type":"server_vad","create_response":false,"interrupt_response":false},"input_audio_transcription":{"model":"asr"}})).is_err());
        assert!(a.transcription());
        let mut b = Audio::new();
        initial(&mut b, json!({"turn_detection":null})).unwrap();
        ack(
            &mut b,
            json!({"turn_detection":null,"input_audio_transcription":null}),
        )
        .unwrap();
        let mut update = json!({"input_audio_transcription":{"model":"asr"}});
        assert!(b.update(&mut update).is_err());
    }
    #[test]
    fn stale_and_wrong_session_ack_are_rejected() {
        let mut a = Audio::new();
        initial(
            &mut a,
            json!({"id":"session-1","turn_detection":{"type":"server_vad","threshold":0.7}}),
        )
        .unwrap();
        let disabled = json!({"type":"server_vad","threshold":0.7,"create_response":false,"interrupt_response":false});
        ack(
            &mut a,
            json!({"id":"session-1","turn_detection":disabled,"input_audio_transcription":null}),
        )
        .unwrap();
        let mut update = json!({"turn_detection":{"type":"semantic_vad","eagerness":"high"}});
        a.update(&mut update).unwrap();
        assert!(a.update(&mut update).is_err());
        assert!(ack(&mut a, json!({"id":"session-1","turn_detection":{"type":"server_vad","threshold":0.7,"create_response":false,"interrupt_response":false},"input_audio_transcription":null})).is_err());
        let mut b = Audio::new();
        initial(&mut b, json!({"id":"session-1","turn_detection":null})).unwrap();
        assert!(
            ack(
                &mut b,
                json!({"id":"other","turn_detection":null,"input_audio_transcription":null})
            )
            .is_err()
        );
        let mut c = Audio::new();
        initial(
            &mut c,
            json!({"turn_detection":{"type":"server_vad","threshold":0.7}}),
        )
        .unwrap();
        assert!(ack(&mut c, json!({"turn_detection":{"type":"server_vad","threshold":0.5,"create_response":false,"interrupt_response":false},"input_audio_transcription":null})).is_err());
    }
    #[test]
    fn same_physical_vad_update_changes_intent_without_new_ack() {
        let mut a = Audio::new();
        initial(&mut a, json!({"turn_detection":{"type":"server_vad"}})).unwrap();
        ack(&mut a, json!({"turn_detection":{"type":"server_vad","create_response":false,"interrupt_response":false},"input_audio_transcription":null})).unwrap();
        let mut update = json!({"turn_detection":{"type":"server_vad","create_response":false,"interrupt_response":true}});
        assert!(!a.update(&mut update).unwrap());
        assert!(a.ready());
        assert!(a.stop("vad").unwrap());
        assert!(!a.commit("vad").unwrap());
    }
    #[test]
    fn ack_must_include_all_explicit_session_settings() {
        for patch in [
            json!({"voice":"new-voice"}),
            json!({"instructions":"new instruction"}),
            json!({"tools":[{"type":"function","name":"lookup"}]}),
        ] {
            let mut a = Audio::new();
            initial(&mut a, json!({"turn_detection":null})).unwrap();
            ack(
                &mut a,
                json!({"turn_detection":null,"input_audio_transcription":null}),
            )
            .unwrap();
            let mut patch = patch;
            assert!(a.update(&mut patch).unwrap());
            assert!(
                ack(
                    &mut a,
                    json!({"turn_detection":null,"input_audio_transcription":null})
                )
                .is_err()
            );
        }
    }

    #[test]
    fn public_session_shows_gateway_intent_and_disabled_auxiliary_features() {
        let initial = json!({"id":"sess-1","object":"realtime.session","turn_detection":{"type":"server_vad","idle_timeout_ms":1000},"input_audio_transcription":{"model":"asr"}});
        let mut audio = Audio::new();
        audio.initial(&initial).unwrap();
        ack(&mut audio, json!({"id":"sess-1","turn_detection":{"type":"server_vad","create_response":false,"interrupt_response":false,"idle_timeout_ms":null},"input_audio_transcription":null})).unwrap();
        let public = audio.public_session(Some(&initial)).unwrap();
        assert_eq!(public["object"], "realtime.session");
        assert_eq!(public["turn_detection"]["create_response"], true);
        assert_eq!(public["turn_detection"]["interrupt_response"], true);
        assert!(public["turn_detection"]["idle_timeout_ms"].is_null());
        assert!(public["input_audio_transcription"].is_null());
        let mut update = json!({"turn_detection":{"type":"server_vad","create_response":false,"interrupt_response":true}});
        assert!(!audio.update(&mut update).unwrap());
        let public = audio.public_session(None).unwrap();
        assert_eq!(public["turn_detection"]["create_response"], false);
        assert_eq!(public["turn_detection"]["interrupt_response"], true);
    }

    #[test]
    fn session_requires_valid_identity_and_matching_layout() {
        assert!(
            Audio::new()
                .initial(&json!({"object":"realtime.session","turn_detection":null}))
                .is_err()
        );
        assert!(Audio::new().initial(&json!({"id":"id","type":"unknown","object":"realtime.session","turn_detection":null})).is_err());
        assert!(Audio::new().initial(&json!({"id":"id","type":"realtime","object":"realtime.session","turn_detection":null,"audio":{"input":{"turn_detection":null}}})).is_err());
        let mut ga = Audio::new();
        ga.initial(&json!({"id":"id","type":"realtime","object":"realtime.session","audio":{"input":{"turn_detection":null}}})).unwrap();
        assert!(ga.ack(&json!({"id":"id","type":"wrong","object":"realtime.session","audio":{"input":{"turn_detection":null,"transcription":null}}})).is_err());
    }
}
