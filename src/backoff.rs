use std::time::Duration;

/// exponential backoff with "equal jitter": half the delay is fixed, the other
/// half is random. retries from a burst of failures spread out instead of all
/// coming back at the same instant and failing together again.
#[derive(Clone, Copy, Debug)]
pub struct Backoff {
    pub base: Duration,
    pub max: Duration,
}

impl Default for Backoff {
    fn default() -> Self {
        Self {
            base: Duration::from_secs(1),
            max: Duration::from_secs(600),
        }
    }
}

impl Backoff {
    /// delay before the next try, given how many attempts have run so far (1 = first try failed)
    pub fn delay(&self, attempts: i32) -> Duration {
        let exp = attempts.saturating_sub(1).clamp(0, 30) as u32;
        let full = self.base.saturating_mul(1u32 << exp.min(31)).min(self.max);
        let half = full / 2;
        half + half.mul_f64(fastrand::f64())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grows_and_stays_in_band() {
        let b = Backoff {
            base: Duration::from_secs(1),
            max: Duration::from_secs(60),
        };
        for attempt in 1..=10 {
            let full = Duration::from_secs((1u64 << (attempt - 1)).min(60));
            for _ in 0..200 {
                let d = b.delay(attempt);
                assert!(
                    d >= full / 2 && d <= full,
                    "attempt {attempt}: {d:?} outside {full:?}"
                );
            }
        }
    }

    #[test]
    fn huge_attempt_counts_dont_overflow() {
        let b = Backoff::default();
        assert!(b.delay(i32::MAX) <= b.max);
        assert!(b.delay(0) <= b.base);
    }
}
