//! Scheduler runtime: cron entries with next-fire tracking. Pure logic over
//! `chrono` local time; the wake timer lives in `runtime`.
//!
//! Cron expressions are standard 5-field, evaluated in the schedule's
//! timezone (`tz`, IANA name) or the host's local timezone. Missed runs
//! (while the process was down) do not fire — there is no catch-up.
//! `next_fire` is stored as `DateTime<Local>` (the same instant the tz-aware
//! evaluation produced), so the wake timer stays local-based and
//! DST-safe: a wall-clock cron time keeps firing at that wall time in the
//! schedule's timezone across DST shifts.

use std::str::FromStr;

use chrono::{DateTime, Local};

use crate::spec::schedule::ScheduleSpec;

/// The timezone a schedule's cron is evaluated in: host-local (default) or
/// an IANA name parsed at load time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScheduleTz {
    Local,
    Iana(chrono_tz::Tz),
}

impl ScheduleTz {
    /// Parse the spec's `tz` field; `None` = host local.
    fn from_spec(spec: &ScheduleSpec) -> Result<Self, String> {
        match &spec.tz {
            None => Ok(ScheduleTz::Local),
            Some(name) => chrono_tz::Tz::from_str(name)
                .map(ScheduleTz::Iana)
                .map_err(|_| format!("unknown IANA timezone '{name}'")),
        }
    }

    /// Advance the cron from `now` (local) and return the next fire as the
    /// same instant, expressed in local time.
    fn next_after(&self, cron: &croner::Cron, now: DateTime<Local>) -> Result<DateTime<Local>, String> {
        match *self {
            ScheduleTz::Local => cron
                .find_next_occurrence(&now, false)
                .map_err(|e| e.to_string()),
            ScheduleTz::Iana(tz) => cron
                .find_next_occurrence(&now.with_timezone(&tz), false)
                .map(|dt| dt.with_timezone(&Local))
                .map_err(|e| e.to_string()),
        }
    }
}

#[derive(Debug)]
pub struct ScheduleEntry {
    pub name: String,
    pub spec: ScheduleSpec,
    tz: ScheduleTz,
    cron: croner::Cron,
    next_fire: DateTime<Local>,
}

impl ScheduleEntry {
    /// Parse the cron expression and compute the first fire time from now.
    ///
    /// Note: croner's `FromStr` does NOT validate the pattern (it stores it
    /// unparsed), so the explicit `Cron::new(..).parse()` form is required.
    pub fn new(name: String, spec: ScheduleSpec, now: DateTime<Local>) -> Result<Self, String> {
        let tz = ScheduleTz::from_spec(&spec)
            .map_err(|e| format!("schedule '{name}': {e}"))?;
        let mut cron = croner::Cron::new(&spec.cron);
        cron.parse()
            .map_err(|e| format!("schedule '{name}': invalid cron '{}': {e}", spec.cron))?;
        let next_fire = tz
            .next_after(&cron, now)
            .map_err(|e| format!("schedule '{name}': cron has no next occurrence: {e}"))?;
        Ok(ScheduleEntry { name, spec, tz, cron, next_fire })
    }

    pub fn is_due(&self, now: DateTime<Local>) -> bool {
        self.next_fire <= now
    }

    /// Advance to the next occurrence strictly after `now`. Cannot fail for
    /// a cron that parsed successfully.
    pub fn advance(&mut self, now: DateTime<Local>) -> Result<(), String> {
        self.next_fire = self
            .tz
            .next_after(&self.cron, now)
            .map_err(|e| format!("schedule '{}': cron has no next occurrence: {e}", self.name))?;
        Ok(())
    }

    pub fn next_fire(&self) -> DateTime<Local> {
        self.next_fire
    }
}

/// Build entries from the spec; a bad cron expression (already rejected by
/// validation) fails startup.
pub fn build_entries(
    spec: &crate::spec::BotSpec,
    now: DateTime<Local>,
) -> Result<Vec<ScheduleEntry>, String> {
    let mut entries = Vec::with_capacity(spec.schedules.len());
    for (name, s) in &spec.schedules {
        entries.push(ScheduleEntry::new(name.clone(), s.clone(), now)?);
    }
    Ok(entries)
}

/// Pop the names of entries due at `now`, advancing each of them. Returns
/// the names in spec order. An entry with no further occurrence (a pattern
/// that can never match again) is logged and disabled for this session
/// instead of blocking the loop.
pub fn take_due(entries: &mut [ScheduleEntry], now: DateTime<Local>) -> Vec<String> {
    let mut due = Vec::new();
    for entry in entries {
        if entry.is_due(now) {
            if entry.advance(now).is_err() {
                tracing::error!(
                    schedule = %entry.name,
                    "cron has no further occurrence; disabling for this session"
                );
                entry.next_fire = now
                    .checked_add_signed(chrono::TimeDelta::days(3650))
                    .unwrap_or(now);
            } else {
                due.push(entry.name.clone());
            }
        }
    }
    due
}

/// The earliest next fire across all entries (drives the wake timer).
pub fn next_wake(entries: &[ScheduleEntry]) -> Option<DateTime<Local>> {
    entries.iter().map(|e| e.next_fire()).min()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn spec(cron: &str) -> ScheduleSpec {
        ScheduleSpec {
            notify: None,
            tz: None,
            description: None,
            cron: cron.to_string(),
            pipeline: "p".to_string(),
            args: None,
            chat: -100,
        }
    }

    fn at(y: i32, m: u32, d: u32, h: u32, min: u32) -> DateTime<Local> {
        Local.with_ymd_and_hms(y, m, d, h, min, 0).unwrap()
    }

    #[test]
    fn parses_and_computes_next_fire() {
        let now = at(2026, 11, 14, 12, 0); // Saturday
        let mut entry = ScheduleEntry::new("daily".into(), spec("0 9 * * *"), now).unwrap();
        // The next 9:00 is tomorrow morning.
        assert_eq!(entry.next_fire().format("%Y-%m-%d %H:%M").to_string(), "2026-11-15 09:00");

        // After advancing past the fire time, the following day is next.
        entry.advance(at(2026, 11, 15, 9, 0)).expect("next fire after 09:00");
        assert_eq!(entry.next_fire().format("%Y-%m-%d %H:%M").to_string(), "2026-11-16 09:00");
    }

    #[test]
    fn weekday_expression_respects_local_weekdays() {
        let now = at(2026, 11, 14, 12, 0); // Saturday
        let entry = ScheduleEntry::new("workdays".into(), spec("0 9 * * 1-5"), now).unwrap();
        // Next weekday morning is Monday Nov 16.
        assert_eq!(entry.next_fire().format("%Y-%m-%d %H:%M").to_string(), "2026-11-16 09:00");
    }

    #[test]
    fn tz_evaluates_the_cron_in_the_given_timezone() {
        let now = at(2026, 11, 14, 12, 0);
        let mut s = spec("0 9 * * *");
        s.tz = Some("Asia/Kamchatka".to_string());
        let entry = ScheduleEntry::new("k".into(), s, now).unwrap();
        // The fire keeps 09:00 wall time in the schedule's timezone.
        let nf = entry
            .next_fire()
            .with_timezone(&chrono_tz::Asia::Kamchatka);
        assert_eq!(nf.format("%Y-%m-%d %H:%M").to_string(), "2026-11-15 09:00");

        // Advancing keeps evaluating in that timezone.
        let mut entry = entry;
        entry.advance(at(2026, 11, 15, 9, 0)).unwrap();
        let nf = entry
            .next_fire()
            .with_timezone(&chrono_tz::Asia::Kamchatka);
        assert_eq!(nf.format("%Y-%m-%d %H:%M").to_string(), "2026-11-16 09:00");
    }

    #[test]
    fn unknown_tz_fails_entry() {
        let now = at(2026, 11, 14, 12, 0);
        let mut s = spec("0 9 * * *");
        s.tz = Some("Mars/Olympus".to_string());
        let err = ScheduleEntry::new("k".into(), s, now).unwrap_err();
        assert!(err.contains("unknown IANA timezone"), "unexpected error: {err}");
    }

    #[test]
    fn invalid_cron_fails_entry() {
        let now = at(2026, 11, 14, 12, 0);
        let err = ScheduleEntry::new("bad".into(), spec("not a cron"), now).unwrap_err();
        assert!(err.contains("invalid cron"), "unexpected error: {err}");
    }

    #[test]
    fn take_due_advances_and_returns_names() {
        let now = at(2026, 11, 14, 12, 0);
        let mut entries = vec![
            ScheduleEntry::new("a".into(), spec("*/5 * * * *"), now).unwrap(),
            ScheduleEntry::new("b".into(), spec("0 9 * * *"), now).unwrap(),
        ];
        // Entries created at 12:00: "a" fires at 12:05, "b" tomorrow at 09:00.
        let due = take_due(&mut entries, at(2026, 11, 14, 12, 4));
        assert!(due.is_empty());

        // At 12:05 "a" is due and advances to 12:10.
        let due = take_due(&mut entries, at(2026, 11, 14, 12, 5));
        assert_eq!(due, vec!["a"]);
        assert_eq!(entries[0].next_fire().format("%H:%M").to_string(), "12:10");

        // Nothing due in between...
        let due = take_due(&mut entries, at(2026, 11, 14, 12, 7));
        assert!(due.is_empty());

        // ...and at 12:10 it is due again.
        let due = take_due(&mut entries, at(2026, 11, 14, 12, 10));
        assert_eq!(due, vec!["a"]);
        assert_eq!(entries[0].next_fire().format("%H:%M").to_string(), "12:15");
    }

    #[test]
    fn next_wake_is_the_minimum() {
        let now = at(2026, 11, 14, 12, 0);
        let entries = vec![
            ScheduleEntry::new("a".into(), spec("*/5 * * * *"), now).unwrap(),
            ScheduleEntry::new("b".into(), spec("0 9 * * *"), now).unwrap(),
        ];
        let wake = next_wake(&entries).unwrap();
        assert_eq!(wake.format("%H:%M").to_string(), "12:05");
        let empty: Vec<ScheduleEntry> = Vec::new();
        assert!(next_wake(&empty).is_none());
    }

    #[test]
    fn build_entries_from_spec() {
        let yaml = r#"
version: 1
bot:
  token: t
pipelines:
  p:
    steps:
      - id: t
        template: "hi"
schedules:
  morning:
    cron: "0 9 * * 1-5"
    pipeline: p
    chat: -100123
    args:
      day: "monday"
"#;
        let spec: crate::spec::BotSpec = serde_yaml_ng::from_str(yaml).unwrap();
        let now = at(2026, 11, 14, 12, 0);
        let entries = build_entries(&spec, now).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "morning");
        assert_eq!(entries[0].spec.chat, -100123);
    }

    #[test]
    fn dst_transitions_keep_the_wall_clock_time() {
        // The claim in the module docs: a wall-clock cron time keeps firing
        // at that wall time in the schedule's timezone across DST shifts.
        let tz = chrono_tz::America::New_York;
        let mut s = spec("30 9 * * *");
        s.tz = Some("America/New_York".to_string());

        // Spring forward (2026-03-08) and fall back (2026-11-01).
        for start in [at(2026, 3, 6, 12, 0), at(2026, 10, 30, 12, 0)] {
            let mut entry = ScheduleEntry::new("dst".into(), s.clone(), start).unwrap();
            let mut offsets = Vec::new();
            for _ in 0..6 {
                let fire = entry.next_fire().with_timezone(&tz);
                assert_eq!(
                    fire.format("%H:%M").to_string(),
                    "09:30",
                    "the fire must keep its wall-clock time: {fire}"
                );
                offsets.push(fire.format("%z").to_string());
                let next = entry.next_fire();
                entry.advance(next).unwrap();
            }
            assert!(
                offsets.iter().any(|o| o == "-0500") && offsets.iter().any(|o| o == "-0400"),
                "both EST and EDT offsets must appear across the transition: {offsets:?}"
            );
        }
    }
}
