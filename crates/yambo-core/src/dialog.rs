//! Dialog runtime: per-chat FSM state and answer validation. Pure logic —
//! state storage lives in `state`, messaging and orchestration in `dispatch`.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::expr::Expr;
use crate::spec::dialog::{FieldType, ValidateSpec};

/// Reply for the built-in `/cancel` command.
pub const CANCELLED_TEXT: &str = "Dialog cancelled.";
/// Default validation failure reply (overridable per step).
pub const DEFAULT_ERROR_MESSAGE: &str = "Invalid input, try again.";
/// Built-in cancel command name (without the leading `/`).
pub const CANCEL_COMMAND: &str = "cancel";
/// Built-in back command: previous step, or the previous dialog in a chain.
pub const BACK_COMMAND: &str = "back";
/// Reply when /back has nowhere to go.
pub const NO_PREVIOUS_STEP_TEXT: &str = "No previous step.";
/// Prefix of the synthetic callback data used by dialog choice buttons.
pub const CALLBACK_PREFIX: &str = "dlg:";

/// Serializable per-chat dialog state (survives future sqlite/pg backends).
///
/// `handler` is the position of the starting handler in the dispatcher's
/// handler list; it is only meaningful within a single process lifetime
/// (config reload must drop dialog state).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DialogRuntimeState {
    /// Dialog name from the spec.
    pub dialog: String,
    /// Stable identifier across the dialog's updates (log correlation).
    /// Defaults to empty for state saved by older builds.
    #[serde(default)]
    pub dialog_id: String,
    /// Position of the starting handler in the dispatch order.
    pub handler: usize,
    /// Index of the step awaiting an answer.
    pub step: usize,
    /// Collected answers keyed by step id.
    pub answers: BTreeMap<String, String>,
    /// Start time (unix seconds) used for expiry.
    pub started_at_unix: u64,
    /// Telegram user id of whoever started the dialog. Only that user (or a
    /// bot admin) may answer, go back or cancel: dialog state is per chat,
    /// so without this any member of a group could drive someone else's
    /// dialog and run its pipeline. `0` (state saved by older builds) means
    /// "unknown" and only lets admins through.
    #[serde(default)]
    pub user_id: i64,
}

pub fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub fn is_expired(state: &DialogRuntimeState, expire: Duration) -> bool {
    now_unix().saturating_sub(state.started_at_unix) > expire.as_secs()
}

/// May `from` act on this dialog? The starter always may, so do bot
/// admins (they can also start the dialog themselves). Everyone else in the
/// chat is a bystander.
pub fn may_act(state: &DialogRuntimeState, from_id: i64, is_admin: bool) -> bool {
    is_admin || (state.user_id != 0 && state.user_id == from_id)
}

/// Compiled validator patterns, keyed by pattern text. Patterns come from
/// the spec, so the cache is bounded by the number of distinct patterns —
/// compiling one per answer was pure overhead.
static REGEX_CACHE: OnceLock<Mutex<HashMap<String, Arc<regex::Regex>>>> = OnceLock::new();

fn cached_regex(pattern: &str) -> Result<Arc<regex::Regex>, String> {
    let cache = REGEX_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = cache
        .lock()
        .map_err(|_| "regex cache lock poisoned".to_string())?;
    if let Some(re) = guard.get(pattern) {
        return Ok(re.clone());
    }
    let re = Arc::new(
        regex::Regex::new(pattern).map_err(|e| format!("invalid pattern '{pattern}': {e}"))?,
    );
    guard.insert(pattern.to_string(), re.clone());
    Ok(re)
}

/// Synthetic callback data for a dialog choice button.
pub fn callback_data(step_id: &str, value: &str) -> String {
    format!("{CALLBACK_PREFIX}{step_id}:{value}")
}

/// Validate a dialog answer. Returns `Err` with a technical reason; the
/// user-facing message comes from `error_message` or the default.
pub fn validate_answer(
    validate: Option<&ValidateSpec>,
    input: &str,
    expr: &Expr,
    ctx: &Value,
) -> Result<(), String> {
    let Some(v) = validate else {
        return check_text(input);
    };
    match v.kind {
        FieldType::Text => check_text(input),
        FieldType::Int => {
            let n: i64 = input
                .trim()
                .parse()
                .map_err(|_| "expected an integer".to_string())?;
            check_bounds(v.min, v.max, n as f64)
        }
        FieldType::Float => {
            let n: f64 = input
                .trim()
                .parse()
                .map_err(|_| "expected a number".to_string())?;
            check_bounds(v.min, v.max, n)
        }
        FieldType::Bool => {
            let lower = input.trim().to_lowercase();
            if lower != "true" && lower != "false" {
                return Err("expected true or false".to_string());
            }
            Ok(())
        }
        FieldType::Date => {
            if is_valid_date(input.trim()) {
                Ok(())
            } else {
                Err("expected a date in YYYY-MM-DD form".to_string())
            }
        }
        FieldType::Regex => {
            let Some(pattern) = &v.pattern else {
                return Err("regex validation is missing its pattern".to_string());
            };
            let re = cached_regex(pattern)?;
            if re.is_match(input) {
                Ok(())
            } else {
                Err("does not match the expected format".to_string())
            }
        }
        FieldType::Expr => {
            let Some(e) = &v.expr else {
                return Err("expr validation is missing its expression".to_string());
            };
            // A falsy expression result rejects the answer.
            let pass = expr
                .eval_bool(e, ctx)
                .map_err(|err| format!("validation expression failed: {err}"))?;
            if pass {
                Ok(())
            } else {
                Err("answer rejected by the validation expression".to_string())
            }
        }
    }
}

fn check_text(input: &str) -> Result<(), String> {
    if input.trim().is_empty() {
        Err("expected non-empty text".to_string())
    } else {
        Ok(())
    }
}

fn check_bounds(min: Option<f64>, max: Option<f64>, value: f64) -> Result<(), String> {
    if let Some(min) = min {
        if value < min {
            return Err(format!("value is below the minimum of {min}"));
        }
    }
    if let Some(max) = max {
        if value > max {
            return Err(format!("value is above the maximum of {max}"));
        }
    }
    Ok(())
}

/// `YYYY-MM-DD` with real calendar checks (leap years included).
fn is_valid_date(s: &str) -> bool {
    let Ok(re) = regex::Regex::new(r"^\d{4}-\d{2}-\d{2}$") else {
        return false;
    };
    if !re.is_match(s) {
        return false;
    }
    let mut parts = s.split('-');
    let year: i64 = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
    let month: u32 = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
    let day: u32 = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
    if !(1..=12).contains(&month) || day == 0 {
        return false;
    }
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if leap {
                29
            } else {
                28
            }
        }
        _ => return false,
    };
    day <= max_day
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::dialog::ValidateSpec;
    use serde_json::json;

    fn validate(spec: Option<ValidateSpec>, input: &str) -> Result<(), String> {
        let expr = Expr::new();
        let ctx = json!({
            "answer": input,
            "user": {"id": 1},
            "state": {},
            "answers": {}
        });
        validate_answer(spec.as_ref(), input, &expr, &ctx)
    }

    #[test]
    fn text_rejects_empty() {
        assert!(validate(None, "hello").is_ok());
        assert!(validate(None, "   ").is_err());
        assert!(validate(None, "").is_err());
    }

    #[test]
    fn int_with_bounds() {
        let v = ValidateSpec { kind: FieldType::Int, min: Some(1.0), max: Some(10.0), ..Default::default() };
        let plain = ValidateSpec { kind: FieldType::Int, ..Default::default() };
        assert!(validate(Some(v.clone()), "5").is_ok());
        assert!(validate(Some(v.clone()), "0").is_err());
        assert!(validate(Some(v), "11").is_err());
        assert!(validate(Some(plain.clone()), "abc").is_err());
        assert!(validate(Some(plain), "-3").is_ok());
    }

    #[test]
    fn float_parses() {
        let v = ValidateSpec { kind: FieldType::Float, ..Default::default() };
        assert!(validate(Some(v.clone()), "1.5").is_ok());
        assert!(validate(Some(v), "x").is_err());
    }

    #[test]
    fn bool_accepts_true_false() {
        let v = ValidateSpec { kind: FieldType::Bool, ..Default::default() };
        assert!(validate(Some(v.clone()), "true").is_ok());
        assert!(validate(Some(v.clone()), "FALSE").is_ok());
        assert!(validate(Some(v), "yes").is_err());
    }

    #[test]
    fn date_checks_calendar() {
        let v = ValidateSpec { kind: FieldType::Date, ..Default::default() };
        assert!(validate(Some(v.clone()), "2026-11-14").is_ok());
        assert!(validate(Some(v.clone()), "2024-02-29").is_ok(), "leap year");
        assert!(validate(Some(v.clone()), "2023-02-29").is_err(), "non-leap year");
        assert!(validate(Some(v.clone()), "2026-13-01").is_err());
        assert!(validate(Some(v), "2026-11-14T10:00").is_err());
    }

    #[test]
    fn regex_matches_pattern() {
        let v = ValidateSpec {
            kind: FieldType::Regex,
            pattern: Some(r"^\d{3}-\d{3}$".to_string()),
            ..Default::default()
        };
        assert!(validate(Some(v.clone()), "123-456").is_ok());
        assert!(validate(Some(v), "12-3456").is_err());
    }

    #[test]
    fn expr_sees_answer_and_answers() {
        let v = ValidateSpec {
            kind: FieldType::Expr,
            expr: Some("(answer | length) <= 5 and answers.name == 'ada'".to_string()),
            ..Default::default()
        };
        let expr = Expr::new();
        let make_ctx = |answer: &str| {
            json!({
                "answer": answer,
                "user": {"id": 1},
                "state": {},
                "answers": {"name": "ada"}
            })
        };
        assert!(validate_answer(Some(&v), "hello", &expr, &make_ctx("hello")).is_ok());
        assert!(validate_answer(Some(&v), "hello world", &expr, &make_ctx("hello world")).is_err());
    }

    #[test]
    fn expiry_by_started_at() {
        let state = DialogRuntimeState {
            dialog: "d".into(),
            dialog_id: "dlg-test".into(),
            handler: 0,
            step: 0,
            user_id: 1,
            answers: BTreeMap::new(),
            started_at_unix: now_unix(),
        };
        assert!(!is_expired(&state, Duration::from_secs(600)));
        let old = DialogRuntimeState {
            started_at_unix: now_unix().saturating_sub(3600),
            ..state
        };
        assert!(is_expired(&old, Duration::from_secs(600)));
    }

    #[test]
    fn only_the_starter_or_an_admin_may_act() {
        let state = DialogRuntimeState {
            dialog: "d".into(),
            dialog_id: "dlg-test".into(),
            handler: 0,
            step: 0,
            user_id: 42,
            answers: BTreeMap::new(),
            started_at_unix: now_unix(),
        };
        assert!(may_act(&state, 42, false), "the starter may answer");
        assert!(!may_act(&state, 43, false), "a bystander may not");
        assert!(may_act(&state, 43, true), "an admin may");
        // State written by an older build has no owner: admins only.
        let legacy = DialogRuntimeState { user_id: 0, ..state };
        assert!(!may_act(&legacy, 42, false));
        assert!(may_act(&legacy, 42, true));
    }

    #[test]
    fn callback_data_format() {
        assert_eq!(callback_data("scope", "yes"), "dlg:scope:yes");
    }
}
