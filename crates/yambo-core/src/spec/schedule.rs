//! Schedule specifications: cron-triggered pipeline runs delivering to a
//! chat. See `schedule.rs` for the runtime entries.

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ScheduleSpec {
    #[serde(default)]
    pub description: Option<String>,
    /// Standard 5-field cron expression in the host's local time
    /// (`0 9 * * 1-5`). Missed runs (while the process was down) do not fire.
    pub cron: String,
    pub pipeline: String,
    /// Pipeline args; templates rendered at fire time.
    #[serde(default)]
    pub args: Option<BTreeMap<String, String>>,
    /// Target chat id; the bot must be able to post there.
    pub chat: i64,
    /// Delivery policy (default `always`). `changed_only` suppresses the
    /// delivery when the output matches the previous successful run of the
    /// same schedule (dedupe for cron reports). The marker is saved after
    /// delivery: a crash between the two may repeat the delivery once.
    #[serde(default)]
    pub notify: Option<NotifyMode>,
    /// IANA timezone for the cron expression (`"Europe/Moscow"`). Defaults
    /// to the host's local timezone. DST-safe: fires keep the wall time in
    /// this timezone.
    #[serde(default)]
    pub tz: Option<String>,
}

/// Delivery policy for scheduled runs.
#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum NotifyMode {
    /// Deliver every fire (the default).
    #[default]
    Always,
    /// Deliver only when the output changed since the previous successful
    /// run (stored in the StateStore, so it survives restarts on
    /// sqlite/postgres).
    ChangedOnly,
}
