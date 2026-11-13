//! Per-user throttling primitives.
//!
//! [`Limiter`] is an in-memory token bucket keyed by an arbitrary string
//! (callers compose a scope and a user id). Counters reset on restart —
//! persisted LLM budgets live in the state store instead.
//!
//! A bucket holds at most `max` tokens and refills at `max / window` per
//! second, so a user may burst `max` executions and then proceeds at the
//! configured average rate. Unlike a fixed window it cannot be doubled by
//! straddling a window boundary.
//!
//! Memory stays bounded: a fully refilled bucket is indistinguishable from a
//! missing one, so [`Limiter`] prunes idle buckets (the previous
//! `(user, window)` map grew forever).
//!
//! [`Concurrency`] holds the parallel-work limits (Airflow pools): a cap on
//! simultaneous pipeline runs and per datasource-type caps on simultaneous
//! calls.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Reply sent when a user exceeds the rate limit (unless `rate.message`
/// overrides it).
pub const RATE_LIMITED_TEXT: &str = "⏳ Too many requests. Try again shortly.";

/// Bucket suffix for scheduled runs, which have no user identity.
pub const SYSTEM_BUCKET: &str = "system";

/// Prune cadence: every `PRUNE_EVERY` operations, and whenever a map grows
/// past `PRUNE_THRESHOLD` entries.
const PRUNE_EVERY: u64 = 1024;
const PRUNE_THRESHOLD: usize = 4096;

/// Upper bound for a reported retry wait, so an absurdly long window can
/// never overflow the `Duration` conversion.
const MAX_RETRY_AFTER_SECS: f64 = 86_400.0;

/// Tolerance for "one token is available": accumulating `max / window`
/// refills in floating point can land a hair below 1.0 exactly when the
/// wait is over, and denying that request would be wrong.
const TOKEN_EPSILON: f64 = 1e-9;

#[derive(Default)]
pub struct Limiter {
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    buckets: HashMap<String, Bucket>,
    /// key → instant until which a repeat notice stays suppressed.
    notices: HashMap<String, Instant>,
    ops: u64,
}

struct Bucket {
    tokens: f64,
    /// Refill rate in tokens per second.
    rate: f64,
    /// Burst size (and the per-window budget).
    capacity: f64,
    last: Instant,
}

impl Bucket {
    fn refill(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.last).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.rate).min(self.capacity);
        self.last = now;
    }

    /// A full bucket can be dropped without changing any decision.
    fn is_full(&self, now: Instant) -> bool {
        let elapsed = now.saturating_duration_since(self.last).as_secs_f64();
        self.tokens + elapsed * self.rate >= self.capacity
    }
}

impl Limiter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Spend one token from `key`'s bucket; `false` when it is empty.
    pub fn check(&self, key: &str, window: Duration, max: u32) -> bool {
        self.check_at(key, Instant::now(), window, max)
    }

    /// [`check`](Self::check) with an explicit clock (used by tests).
    pub fn check_at(&self, key: &str, now: Instant, window: Duration, max: u32) -> bool {
        if max == 0 || window.is_zero() {
            // Spec validation rejects both; fail closed if one slips through.
            return false;
        }
        let capacity = f64::from(max);
        let rate = capacity / window.as_secs_f64();
        let mut inner = self.inner.lock().expect("limiter lock poisoned");
        let allowed = match inner.buckets.get_mut(key) {
            Some(bucket) => {
                if bucket.capacity != capacity || bucket.rate != rate {
                    // The limit changed (config reload): start from full.
                    *bucket = Bucket { tokens: capacity, rate, capacity, last: now };
                } else {
                    bucket.refill(now);
                }
                if bucket.tokens + TOKEN_EPSILON >= 1.0 {
                    bucket.tokens = (bucket.tokens - 1.0).max(0.0);
                    true
                } else {
                    false
                }
            }
            None => {
                // A new bucket starts full; this call spends the first token.
                inner.buckets.insert(
                    key.to_string(),
                    Bucket { tokens: capacity - 1.0, rate, capacity, last: now },
                );
                true
            }
        };
        inner.ops += 1;
        if inner.ops % PRUNE_EVERY == 0 || inner.buckets.len() > PRUNE_THRESHOLD {
            prune(&mut inner, now);
        }
        allowed
    }

    /// `true` at most once per `suppress_for` for `key` — repeat notices are
    /// dropped so a flood of updates cannot become a flood of replies.
    pub fn should_notify(&self, key: &str, suppress_for: Duration) -> bool {
        self.should_notify_at(key, Instant::now(), suppress_for)
    }

    /// [`should_notify`](Self::should_notify) with an explicit clock.
    pub fn should_notify_at(&self, key: &str, now: Instant, suppress_for: Duration) -> bool {
        let mut inner = self.inner.lock().expect("limiter lock poisoned");
        if inner.notices.get(key).is_some_and(|until| *until > now) {
            return false;
        }
        inner.notices.insert(key.to_string(), now + suppress_for);
        inner.ops += 1;
        if inner.ops % PRUNE_EVERY == 0 || inner.notices.len() > PRUNE_THRESHOLD {
            prune(&mut inner, now);
        }
        true
    }

    /// How long until `key`'s bucket can spend a token; zero when it can now
    /// (or when the key is unknown).
    pub fn retry_after(&self, key: &str) -> Duration {
        self.retry_after_at(key, Instant::now())
    }

    /// [`retry_after`](Self::retry_after) with an explicit clock.
    pub fn retry_after_at(&self, key: &str, now: Instant) -> Duration {
        let inner = self.inner.lock().expect("limiter lock poisoned");
        let Some(bucket) = inner.buckets.get(key) else {
            return Duration::ZERO;
        };
        let elapsed = now.saturating_duration_since(bucket.last).as_secs_f64();
        let tokens = (bucket.tokens + elapsed * bucket.rate).min(bucket.capacity);
        if tokens + TOKEN_EPSILON >= 1.0 {
            return Duration::ZERO;
        }
        let wait = ((1.0 - tokens) / bucket.rate).clamp(0.0, MAX_RETRY_AFTER_SECS);
        Duration::from_secs_f64(wait)
    }

    /// Live bucket count (diagnostics and tests).
    pub fn bucket_count(&self) -> usize {
        self.inner.lock().expect("limiter lock poisoned").buckets.len()
    }

    /// Live notice-suppression entries (diagnostics and tests).
    pub fn notice_count(&self) -> usize {
        self.inner.lock().expect("limiter lock poisoned").notices.len()
    }
}

fn prune(inner: &mut Inner, now: Instant) {
    inner.buckets.retain(|_, bucket| !bucket.is_full(now));
    inner.notices.retain(|_, until| *until > now);
}

/// Parallel-work limits (Airflow pools).
///
/// `max_runs` caps the number of pipeline runs in flight; the per-datasource
/// caps limit how many calls of one datasource type may run at the same
/// time (e.g. two LLM calls, so a burst of messages cannot burn the whole
/// provider budget at once). A limit of `0` or an absent limit means
/// unlimited.
#[derive(Debug, Default)]
pub struct Concurrency {
    runs: Option<Arc<Semaphore>>,
    per_type: HashMap<String, Arc<Semaphore>>,
}

impl Concurrency {
    pub fn new(cfg: Option<&crate::spec::ConcurrencySpec>) -> Self {
        let mut per_type = HashMap::new();
        if let Some(cfg) = cfg {
            for (kind, max) in &cfg.per_datasource {
                if *max > 0 {
                    per_type.insert(kind.clone(), Arc::new(Semaphore::new(*max as usize)));
                }
            }
        }
        let runs = cfg
            .and_then(|c| c.max_runs)
            .filter(|m| *m > 0)
            .map(|m| Arc::new(Semaphore::new(m as usize)));
        Concurrency { runs, per_type }
    }

    /// Wait for a free run slot. `None` = unlimited.
    pub async fn acquire_run(&self) -> Option<OwnedSemaphorePermit> {
        let sem = self.runs.clone()?;
        Some(
            sem.acquire_owned()
                .await
                .expect("the run semaphore is never closed"),
        )
    }

    /// The semaphore of a datasource type. `None` = unlimited.
    pub fn for_type(&self, kind: &str) -> Option<Arc<Semaphore>> {
        self.per_type.get(kind).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_allows_max_then_denies() {
        let limiter = Limiter::new();
        let t0 = Instant::now();
        let window = Duration::from_secs(60);
        for _ in 0..3 {
            assert!(limiter.check_at("u1", t0, window, 3));
        }
        assert!(!limiter.check_at("u1", t0, window, 3));
        // Other keys have their own buckets.
        assert!(limiter.check_at("u2", t0, window, 3));
    }

    #[test]
    fn refills_at_the_configured_rate() {
        // 10 per 60s → one token every 6s.
        let limiter = Limiter::new();
        let window = Duration::from_secs(60);
        let t0 = Instant::now();
        for _ in 0..10 {
            assert!(limiter.check_at("u", t0, window, 10));
        }
        assert!(!limiter.check_at("u", t0 + Duration::from_secs(1), window, 10));
        assert!(limiter.check_at("u", t0 + Duration::from_secs(6), window, 10));
        assert!(!limiter.check_at("u", t0 + Duration::from_secs(7), window, 10));
    }

    #[test]
    fn no_burst_across_a_window_boundary() {
        // A fixed window would allow 10 at t=59s and 10 more at t=61s.
        let limiter = Limiter::new();
        let window = Duration::from_secs(60);
        let t = Instant::now() + Duration::from_secs(59);
        for _ in 0..10 {
            assert!(limiter.check_at("u", t, window, 10));
        }
        // Two seconds later only 2/60 of a token has refilled.
        assert!(!limiter.check_at("u", t + Duration::from_secs(2), window, 10));
    }

    #[test]
    fn idle_buckets_are_pruned() {
        let limiter = Limiter::new();
        let t0 = Instant::now();
        let window = Duration::from_secs(1);
        for i in 0..10 {
            limiter.check_at(&format!("u{i}"), t0, window, 5);
        }
        assert_eq!(limiter.bucket_count(), 10);
        // Long after they refilled, the next prune drops them; only the
        // probe key survives (it just spent a token).
        let later = t0 + Duration::from_secs(10);
        for _ in 0..PRUNE_EVERY {
            limiter.check_at("probe", later, window, 5);
        }
        assert_eq!(limiter.bucket_count(), 1);
    }

    #[test]
    fn changed_limits_reset_the_bucket() {
        let limiter = Limiter::new();
        let window = Duration::from_secs(60);
        let t0 = Instant::now();
        for _ in 0..5 {
            assert!(limiter.check_at("u", t0, window, 5));
        }
        assert!(!limiter.check_at("u", t0, window, 5));
        // A reload raising the limit grants the new budget immediately.
        assert!(limiter.check_at("u", t0, window, 10));
    }

    #[test]
    fn retry_after_reports_the_wait() {
        let limiter = Limiter::new();
        let window = Duration::from_secs(60);
        let t0 = Instant::now();
        // Unknown key: nothing to wait for.
        assert_eq!(limiter.retry_after_at("u", t0), Duration::ZERO);
        for _ in 0..10 {
            limiter.check_at("u", t0, window, 10);
        }
        // Empty bucket: one token needs 6s.
        let wait = limiter.retry_after_at("u", t0);
        assert!(
            wait >= Duration::from_millis(5900) && wait <= Duration::from_millis(6100),
            "unexpected wait: {wait:?}"
        );
        assert_eq!(limiter.retry_after_at("u", t0 + Duration::from_secs(6)), Duration::ZERO);
    }

    #[test]
    fn notices_are_suppressed_within_the_window() {
        let limiter = Limiter::new();
        let t0 = Instant::now();
        let window = Duration::from_secs(60);
        assert!(limiter.should_notify_at("n", t0, window));
        assert!(!limiter.should_notify_at("n", t0 + Duration::from_secs(30), window));
        assert!(limiter.should_notify_at("n", t0 + Duration::from_secs(61), window));
        // Other keys are independent.
        assert!(limiter.should_notify_at("m", t0, window));
        assert_eq!(limiter.notice_count(), 2);
    }

    #[test]
    fn zero_limits_fail_closed() {
        let limiter = Limiter::new();
        let now = Instant::now();
        assert!(!limiter.check_at("u", now, Duration::from_secs(60), 0));
        assert!(!limiter.check_at("u", now, Duration::ZERO, 10));
    }

    #[test]
    fn tiny_windows_do_not_panic() {
        let limiter = Limiter::new();
        assert!(limiter.check("u", Duration::from_millis(1), 1));
    }

    #[tokio::test]
    async fn run_slots_are_bounded() {
        let cfg = crate::spec::ConcurrencySpec {
            max_runs: Some(1),
            per_datasource: std::collections::BTreeMap::new(),
        };
        let limits = Concurrency::new(Some(&cfg));
        let permit = limits.acquire_run().await.expect("a slot");
        // The only slot is taken: the next acquire waits.
        let waiting = {
            let limits = Arc::new(limits);
            let limits2 = limits.clone();
            tokio::spawn(async move {
                let permit = limits2.acquire_run().await;
                drop(permit);
            })
        };
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished(), "the second run must wait");
        drop(permit);
        waiting.await.unwrap();
    }

    #[tokio::test]
    async fn no_limits_means_unlimited() {
        let limits = Concurrency::new(None);
        assert!(limits.acquire_run().await.is_none());
        assert!(limits.for_type("llm").is_none());
    }
}
