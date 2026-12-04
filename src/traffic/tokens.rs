use serde::Deserialize;
use std::{
    num::NonZeroU32,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct TokenLimits {
    pub input_per_minute: Option<NonZeroU32>,
    pub output_per_minute: Option<NonZeroU32>,
    pub total_per_minute: Option<NonZeroU32>,
    pub reserve_input: NonZeroU32,
    pub reserve_output: NonZeroU32,
}

impl TokenLimits {
    pub fn valid(&self) -> bool {
        self.input_per_minute.is_some()
            || self.output_per_minute.is_some()
            || self.total_per_minute.is_some()
    }
    pub fn reserves(&self) -> [u64; 3] {
        let input = u64::from(self.reserve_input.get());
        let output = u64::from(self.reserve_output.get());
        [input, output, input + output]
    }
    pub fn maximums(&self) -> [u64; 3] {
        [
            self.input_per_minute,
            self.output_per_minute,
            self.total_per_minute,
        ]
        .map(|v| v.map_or(0, |v| u64::from(v.get())))
    }
}

pub(super) struct Charge {
    amounts: [u64; 3],
    finished: Option<Instant>,
}

#[derive(Default)]
pub(super) struct TokenWindow(Vec<Arc<Mutex<Charge>>>);

impl TokenWindow {
    pub fn check(
        &mut self,
        limits: &TokenLimits,
        now: Instant,
        scope: &'static str,
    ) -> Result<(), super::Limited> {
        self.0.retain(|charge| {
            charge
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .finished
                .is_none_or(|end| now.duration_since(end) < Duration::from_secs(60))
        });
        let mut totals = limits.reserves();
        for charge in &self.0 {
            let charge = charge.lock().unwrap_or_else(|e| e.into_inner());
            for (total, amount) in totals.iter_mut().zip(charge.amounts) {
                *total = total.saturating_add(amount);
            }
        }
        if totals
            .into_iter()
            .zip(limits.maximums())
            .any(|(used, max)| max > 0 && used > max)
        {
            return Err(super::Limited {
                scope,
                kind: "token",
                retry_after: Some(60),
            });
        }
        Ok(())
    }
    pub fn reserve(&mut self, limits: &TokenLimits) -> TokenPermit {
        let charge = Arc::new(Mutex::new(Charge {
            amounts: limits.reserves(),
            finished: None,
        }));
        self.0.push(Arc::clone(&charge));
        TokenPermit(charge)
    }
}

pub(super) struct TokenPermit(Arc<Mutex<Charge>>);
impl TokenPermit {
    pub fn settle(&self, input: Option<u64>, output: Option<u64>) {
        let mut charge = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let (Some(input), Some(output)) = (input, output) {
            charge.amounts = [input, output, input.saturating_add(output)];
        }
    }
}
impl Drop for TokenPermit {
    fn drop(&mut self) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).finished = Some(Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn limits() -> TokenLimits {
        TokenLimits {
            input_per_minute: NonZeroU32::new(10),
            output_per_minute: NonZeroU32::new(10),
            total_per_minute: NonZeroU32::new(20),
            reserve_input: NonZeroU32::new(6).unwrap(),
            reserve_output: NonZeroU32::new(6).unwrap(),
        }
    }
    #[test]
    fn pending_reservations_survive_minutes_and_unknown_usage_keeps_reserve() {
        let mut window = TokenWindow::default();
        let limits = limits();
        let permit = window.reserve(&limits);
        assert!(
            window
                .check(&limits, Instant::now() + Duration::from_secs(120), "team")
                .is_err()
        );
        drop(permit);
        assert_eq!(
            window
                .check(&limits, Instant::now(), "team")
                .unwrap_err()
                .kind,
            "token"
        );
        assert!(
            window
                .check(&limits, Instant::now() + Duration::from_secs(61), "team")
                .is_ok()
        );
    }
    #[test]
    fn measured_usage_reconciles_and_overshoot_is_charged() {
        let mut window = TokenWindow::default();
        let limits = limits();
        let permit = window.reserve(&limits);
        permit.settle(Some(2), Some(2));
        drop(permit);
        assert!(window.check(&limits, Instant::now(), "key").is_ok());
        let permit = window.reserve(&limits);
        permit.settle(Some(20), Some(1));
        drop(permit);
        assert!(window.check(&limits, Instant::now(), "key").is_err());
    }
}
