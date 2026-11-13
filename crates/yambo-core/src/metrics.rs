//! In-memory metrics registry with Prometheus text exposition.

use std::collections::BTreeMap;
use std::sync::Mutex;

/// Counter names emitted by the framework itself.
pub mod names {
    pub const UPDATES_TOTAL: &str = "yambo_updates_total";
    pub const HANDLER_RUNS_TOTAL: &str = "yambo_handler_runs_total";
    pub const PIPELINE_RUNS_TOTAL: &str = "yambo_pipeline_runs_total";
    pub const PIPELINE_FAILURES_TOTAL: &str = "yambo_pipeline_failures_total";
    pub const PIPELINE_DURATION_SECONDS_TOTAL: &str = "yambo_pipeline_duration_seconds_total";
    pub const STEP_FAILURES_TOTAL: &str = "yambo_step_failures_total";
    pub const LLM_CALLS_TOTAL: &str = "yambo_llm_calls_total";
    pub const LLM_TOKENS_TOTAL: &str = "yambo_llm_tokens_total";
    pub const LLM_BUDGET_REJECTED_TOTAL: &str = "yambo_llm_budget_rejected_total";
    /// Fires whose output matched the previous run (`notify: changed_only`)
    /// and were not delivered.
    pub const SCHEDULE_SUPPRESSED_TOTAL: &str = "yambo_schedule_suppressed_total";
    pub const DIALOGS_STARTED_TOTAL: &str = "yambo_dialogs_started_total";
    pub const DIALOGS_COMPLETED_TOTAL: &str = "yambo_dialogs_completed_total";
    pub const RATE_LIMITED_TOTAL: &str = "yambo_rate_limited_total";
}

/// Maximum label combinations tracked per metric name. A `metric` pipeline
/// step renders its label values from the run context (a user id, a message
/// text), so the number of series is not bounded by the spec: past the cap,
/// unseen label sets are folded into one overflow series instead of growing
/// the registry (and the Prometheus exposition) forever.
pub const MAX_SERIES_PER_METRIC: usize = 1024;

/// Label key new series are folded into once `MAX_SERIES_PER_METRIC` is hit.
const OVERFLOW_SERIES: &str = "{__overflow__=\"true\"}";

#[derive(Default)]
pub struct MetricsRegistry {
    /// Metric name → (label key rendered, value); label key "" = no labels.
    counters: Mutex<BTreeMap<String, BTreeMap<String, f64>>>,
}

impl MetricsRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Increment a labeled counter by `value`, returning the new total.
    pub fn incr(&self, name: &str, labels: &[(&str, &str)], value: f64) -> f64 {
        let labels: BTreeMap<&str, &str> = labels.iter().cloned().collect();
        let label_key = render_label_key(&labels);
        let mut counters = self.counters.lock().expect("metrics lock poisoned");
        let series = counters.entry(name.to_string()).or_default();
        let key = if series.len() >= MAX_SERIES_PER_METRIC && !series.contains_key(&label_key) {
            if !series.contains_key(OVERFLOW_SERIES) {
                tracing::warn!(
                    metric = name,
                    cap = MAX_SERIES_PER_METRIC,
                    "metric series cap reached; folding new label sets into the overflow series"
                );
            }
            OVERFLOW_SERIES.to_string()
        } else {
            label_key
        };
        let total = series
            .entry(key)
            .and_modify(|v| *v += value)
            .or_insert(value);
        *total
    }

    /// Increment a labeled counter by 1.
    pub fn incr_one(&self, name: &str, labels: &[(&str, &str)]) {
        self.incr(name, labels, 1.0);
    }

    /// Current counter value (tests and assertions).
    pub fn get(&self, name: &str, labels: &[(&str, &str)]) -> f64 {
        let labels: BTreeMap<&str, &str> = labels.iter().cloned().collect();
        let label_key = render_label_key(&labels);
        self.counters
            .lock()
            .expect("metrics lock poisoned")
            .get(name)
            .and_then(|series| series.get(&label_key))
            .cloned()
            .unwrap_or(0.0)
    }

    /// Render the Prometheus text exposition format.
    pub fn render_prometheus(&self) -> String {
        let counters = self.counters.lock().expect("metrics lock poisoned");
        let mut out = String::new();
        for (name, series) in &*counters {
            out.push_str(&format!("# TYPE {name} counter\n"));
            for (label_key, value) in series {
                out.push_str(&format!("{name}{label_key} {value}\n"));
            }
        }
        out
    }
}

fn render_label_key(labels: &BTreeMap<&str, &str>) -> String {
    if labels.is_empty() {
        return String::new();
    }
    let parts: Vec<String> = labels
        .iter()
        .map(|(k, v)| format!("{k}=\"{}\"", escape_label_value(v)))
        .collect();
    format!("{{{}}}", parts.join(","))
}

fn escape_label_value(v: &str) -> String {
    v.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_accumulate_per_labels() {
        let reg = MetricsRegistry::new();
        reg.incr_one("runs", &[("pipeline", "a")]);
        reg.incr_one("runs", &[("pipeline", "a")]);
        reg.incr_one("runs", &[("pipeline", "b")]);
        assert_eq!(reg.get("runs", &[("pipeline", "a")]), 2.0);
        assert_eq!(reg.get("runs", &[("pipeline", "b")]), 1.0);
        // Unlabeled is a separate series.
        assert_eq!(reg.get("runs", &[]), 0.0);
    }

    #[test]
    fn fractional_increments() {
        let reg = MetricsRegistry::new();
        reg.incr("tokens", &[("kind", "prompt")], 12.5);
        reg.incr("tokens", &[("kind", "prompt")], 7.5);
        assert_eq!(reg.get("tokens", &[("kind", "prompt")]), 20.0);
    }

    #[test]
    fn prometheus_rendering() {
        let reg = MetricsRegistry::new();
        reg.incr_one("yambo_updates_total", &[]);
        reg.incr_one("yambo_pipeline_runs_total", &[("pipeline", "report")]);
        reg.incr_one("yambo_pipeline_runs_total", &[("pipeline", "report")]);
        let text = reg.render_prometheus();
        assert!(text.contains("# TYPE yambo_updates_total counter\nyambo_updates_total 1\n"));
        assert!(text.contains(
            "# TYPE yambo_pipeline_runs_total counter\nyambo_pipeline_runs_total{pipeline=\"report\"} 2\n"
        ));
    }

    #[test]
    fn series_cap_folds_new_label_sets_into_overflow() {
        let reg = MetricsRegistry::new();
        for i in 0..MAX_SERIES_PER_METRIC {
            reg.incr_one("m", &[("user", &i.to_string())]);
        }
        // A known series keeps counting on its own.
        reg.incr_one("m", &[("user", "0")]);
        assert_eq!(reg.get("m", &[("user", "0")]), 2.0);
        // A new label set past the cap is folded into the overflow series.
        reg.incr_one("m", &[("user", "brand-new")]);
        assert_eq!(reg.get("m", &[("user", "brand-new")]), 0.0);
        assert_eq!(reg.get("m", &[("__overflow__", "true")]), 1.0);
        // The registry holds the cap plus the single overflow series.
        let series = reg
            .render_prometheus()
            .lines()
            .filter(|l| l.starts_with("m{"))
            .count();
        assert_eq!(series, MAX_SERIES_PER_METRIC + 1);
    }

    #[test]
    fn label_values_are_escaped() {
        let reg = MetricsRegistry::new();
        reg.incr_one("m", &[("who", "a\"b\\c")]);
        let text = reg.render_prometheus();
        assert!(text.contains("m{who=\"a\\\"b\\\\c\"} 1"), "unexpected: {text}");
    }
}
