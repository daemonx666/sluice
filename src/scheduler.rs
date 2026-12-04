use crate::capabilities::Protocol;
use std::collections::BTreeMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};

const CAPACITY: usize = 16_384;
const TTL: Duration = Duration::from_secs(300);

type AccountKey = (String, String);
type SampleKey = (String, String, u64, String, Protocol);

#[derive(Default)]
struct Sample {
    millis: f64,
    at: Option<Instant>,
    penalty_until: Option<Instant>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn active_is_shared_and_epoch_separates_samples() {
        let mut scheduler = Scheduler::default();
        let mut guard = scheduler
            .reserve("u", "a", 1, "m", Protocol::ChatCompletions, true)
            .unwrap();
        assert_eq!(scheduler.active("u", "a"), 1);
        guard.dispatch();
        guard.first_content();
        assert!(
            scheduler
                .latency("u", "a", 1, "m", Protocol::ChatCompletions)
                .is_some()
        );
        assert!(
            scheduler
                .latency("u", "a", 2, "m", Protocol::ChatCompletions)
                .is_none()
        );
        drop(guard);
        assert_eq!(scheduler.active("u", "a"), 0);
    }

    #[test]
    fn exploration_is_bounded_and_expired_sample_is_ignored() {
        let mut scheduler = Scheduler::default();
        let mut sequence = 0;
        assert_eq!((0..32).filter(|_| explore(&mut sequence)).count(), 2);
        let mut guard = scheduler
            .reserve("u", "a", 1, "m", Protocol::ChatCompletions, true)
            .unwrap();
        guard.dispatch();
        guard.first_content();
        guard.sample.as_ref().unwrap().lock().unwrap().at = Some(Instant::now() - TTL);
        assert!(
            scheduler
                .latency("u", "a", 1, "m", Protocol::ChatCompletions)
                .is_none()
        );
    }

    #[test]
    fn failure_penalty_is_separate_from_observed_samples() {
        let mut scheduler = Scheduler::default();
        let mut guard = scheduler
            .reserve("u", "a", 1, "m", Protocol::ChatCompletions, true)
            .unwrap();
        guard.dispatch();
        guard.failure();
        assert_eq!(scheduler.status()["valid_samples"], 0);
        assert_eq!(
            scheduler.latency("u", "a", 1, "m", Protocol::ChatCompletions),
            None
        );
        assert_eq!(scheduler.status()["penalized_samples"], 1);
        guard.sample.as_ref().unwrap().lock().unwrap().penalty_until = Some(Instant::now());
        assert!(
            scheduler
                .latency("u", "a", 1, "m", Protocol::ChatCompletions)
                .is_none()
        );
        guard.dispatch();
        guard.first_content();
        let observed = scheduler.latency("u", "a", 1, "m", Protocol::ChatCompletions);
        guard.failure();
        assert_eq!(scheduler.status()["valid_samples"], 1);
        assert_eq!(
            scheduler.latency("u", "a", 1, "m", Protocol::ChatCompletions),
            observed
        );
        assert_eq!(scheduler.status()["penalized_samples"], 1);
    }

    #[test]
    fn concurrent_success_does_not_clear_another_attempts_penalty() {
        let mut scheduler = Scheduler::default();
        let mut failed = scheduler
            .reserve("u", "a", 1, "m", Protocol::ChatCompletions, true)
            .unwrap();
        let mut successful = scheduler
            .reserve("u", "a", 1, "m", Protocol::ChatCompletions, true)
            .unwrap();
        failed.dispatch();
        successful.dispatch();
        failed.failure();
        successful.first_content();
        assert_eq!(scheduler.status()["valid_samples"], 1);
        assert_eq!(scheduler.status()["penalized_samples"], 1);
        assert!(
            scheduler
                .latency("u", "a", 1, "m", Protocol::ChatCompletions)
                .is_some()
        );
        successful
            .sample
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .penalty_until = Some(Instant::now());
        assert!(
            scheduler
                .latency("u", "a", 1, "m", Protocol::ChatCompletions)
                .unwrap()
                < 60_000.0
        );
    }

    #[test]
    fn capacity_falls_back_until_untracked_request_finishes() {
        let mut scheduler = Scheduler::default();
        let mut guards = Vec::new();
        for index in 0..CAPACITY {
            guards.push(
                scheduler
                    .reserve(
                        "u",
                        &index.to_string(),
                        1,
                        "m",
                        Protocol::ChatCompletions,
                        false,
                    )
                    .unwrap(),
            );
        }
        let extra = scheduler
            .reserve("u", "overflow", 1, "m", Protocol::ChatCompletions, false)
            .unwrap();
        assert!(!scheduler.prepare());
        assert_eq!(scheduler.status()["entries"], CAPACITY);
        drop(extra);
        drop(guards);
    }
}

#[derive(Default)]
pub struct Scheduler {
    active: BTreeMap<AccountKey, Arc<AtomicUsize>>,
    samples: BTreeMap<SampleKey, Arc<Mutex<Sample>>>,
    untracked: Arc<AtomicUsize>,
    last_sweep: Option<Instant>,
}

pub struct Guard {
    active: Arc<AtomicUsize>,
    sample: Option<Arc<Mutex<Sample>>>,
    started: Option<Instant>,
    dispatched: bool,
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
        crate::metrics::scheduler_active(false);
    }
}

impl Guard {
    #[cfg(test)]
    pub(crate) fn seed_sample(&mut self, millis: f64, age: Duration) {
        let mut sample = self.sample.as_ref().unwrap().lock().unwrap();
        sample.millis = millis;
        sample.at = Some(Instant::now() - age);
    }
    pub fn suppress_failure(&mut self) {
        self.dispatched = false;
    }
    pub fn dispatch(&mut self) {
        self.started = Some(Instant::now());
        self.dispatched = true;
    }
    pub fn first_content(&mut self) {
        let Some(started) = self.started.take() else {
            return;
        };
        let elapsed = started.elapsed();
        crate::metrics::first_content(u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX));
        let millis = (elapsed.as_secs_f64() * 1000.0).clamp(1.0, 60_000.0);
        let Some(sample) = &self.sample else { return };
        let mut sample = sample.lock().unwrap_or_else(|e| e.into_inner());
        sample.millis = if sample.at.is_some_and(|at| at.elapsed() < TTL) {
            sample.millis * 0.75 + millis * 0.25
        } else {
            millis
        };
        sample.at = Some(Instant::now());
    }
    pub fn failure(&mut self) {
        if !self.dispatched {
            return;
        }
        if let Some(sample) = &self.sample {
            let mut sample = sample.lock().unwrap_or_else(|e| e.into_inner());
            sample.penalty_until = Some(Instant::now() + Duration::from_secs(30));
        }
        self.started = None;
    }
}

impl Scheduler {
    pub fn status(&self) -> serde_json::Value {
        let active: usize = self
            .active
            .values()
            .map(|v| v.load(Ordering::Acquire))
            .sum::<usize>()
            + self.untracked.load(Ordering::Acquire);
        let valid_samples = self
            .samples
            .values()
            .filter(|sample| {
                sample
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .at
                    .is_some_and(|at| at.elapsed() < TTL)
            })
            .count();
        let penalized_samples = self
            .samples
            .values()
            .filter(|sample| {
                sample
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .penalty_until
                    .is_some_and(|until| until > Instant::now())
            })
            .count();
        serde_json::json!({"stats_scope":"local", "active":active, "accounts":self.active.len(), "valid_samples":valid_samples, "penalized_samples":penalized_samples, "entries":self.active.len() + self.samples.len(), "capacity":CAPACITY})
    }
    pub fn prepare(&mut self) -> bool {
        if self.active.len() + self.samples.len() + 2 > CAPACITY
            && self
                .last_sweep
                .is_none_or(|at| at.elapsed() >= Duration::from_secs(1))
        {
            self.last_sweep = Some(Instant::now());
            self.samples.retain(|_, sample| {
                let sample_value = sample.lock().unwrap_or_else(|e| e.into_inner());
                Arc::strong_count(sample) > 1
                    || sample_value.at.is_some_and(|at| at.elapsed() < TTL)
                    || sample_value
                        .penalty_until
                        .is_some_and(|until| until > Instant::now())
            });
            self.active.retain(|_, active| {
                active.load(Ordering::Acquire) > 0 || Arc::strong_count(active) > 1
            });
        }
        self.untracked.load(Ordering::Acquire) == 0
            && self.active.len() + self.samples.len() + 2 <= CAPACITY
    }
    pub fn active(&self, upstream: &str, account: &str) -> usize {
        self.active
            .get(&(upstream.into(), account.into()))
            .map_or(0, |v| v.load(Ordering::Acquire))
    }
    pub fn latency(
        &self,
        upstream: &str,
        account: &str,
        epoch: u64,
        model: &str,
        protocol: Protocol,
    ) -> Option<f64> {
        let sample = self.samples.get(&(
            upstream.into(),
            account.into(),
            epoch,
            model.into(),
            protocol,
        ))?;
        let sample = sample.lock().unwrap_or_else(|e| e.into_inner());
        sample
            .at
            .filter(|at| at.elapsed() < TTL)
            .map(|_| sample.millis)
    }
    pub fn penalized(
        &self,
        upstream: &str,
        account: &str,
        epoch: u64,
        model: &str,
        protocol: Protocol,
    ) -> bool {
        self.samples
            .get(&(
                upstream.into(),
                account.into(),
                epoch,
                model.into(),
                protocol,
            ))
            .is_some_and(|sample| {
                sample
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .penalty_until
                    .is_some_and(|until| until > Instant::now())
            })
    }
    pub fn reserve(
        &mut self,
        upstream: &str,
        account: &str,
        epoch: u64,
        model: &str,
        protocol: Protocol,
        sample_enabled: bool,
    ) -> Option<Guard> {
        self.prepare();
        let account_key = (upstream.into(), account.into());
        let sample_key = (
            upstream.into(),
            account.into(),
            epoch,
            model.into(),
            protocol,
        );
        let needed = usize::from(!self.active.contains_key(&account_key))
            + usize::from(sample_enabled && !self.samples.contains_key(&sample_key));
        if self.active.len() + self.samples.len() + needed > CAPACITY {
            self.untracked.fetch_add(1, Ordering::AcqRel);
            crate::metrics::scheduler_active(true);
            return Some(Guard {
                active: Arc::clone(&self.untracked),
                sample: None,
                started: None,
                dispatched: false,
            });
        }
        let active = Arc::clone(self.active.entry(account_key).or_default());
        active.fetch_add(1, Ordering::AcqRel);
        crate::metrics::scheduler_active(true);
        let sample =
            sample_enabled.then(|| Arc::clone(self.samples.entry(sample_key).or_default()));
        Some(Guard {
            active,
            sample,
            started: None,
            dispatched: false,
        })
    }
}

pub fn explore(sequence: &mut u64) -> bool {
    *sequence = sequence.wrapping_add(1);
    (*sequence).is_multiple_of(16)
}
