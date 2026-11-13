//! Short, log-friendly, process-unique identifiers (no external crates).
//!
//! Shape: `<prefix>-<nanos-hex><counter-hex>` — e.g. `run-18f3a9b2c1d0e5f70`.
//! Unique within a process lifetime; time-ordered for eyeballing.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static COUNTER: AtomicU64 = AtomicU64::new(0);

pub fn new_id(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let counter = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}-{nanos:x}{counter:02x}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_prefixed_and_unique() {
        let a = new_id("run");
        let b = new_id("run");
        assert!(a.starts_with("run-"), "unexpected id: {a}");
        assert!(b.starts_with("run-"), "unexpected id: {b}");
        assert_ne!(a, b);
        let d = new_id("dlg");
        assert!(d.starts_with("dlg-"));
    }
}
