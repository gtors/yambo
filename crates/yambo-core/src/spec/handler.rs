//! Handler specifications: triggers, actions (pipeline or reply) and
//! post-run context/state operations.

use std::collections::BTreeMap;

use schemars::{JsonSchema, Schema, SchemaGenerator};
use serde::{Deserialize, Deserializer};

/// A handler binds a trigger to an action plus optional effects.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HandlerSpec {
    pub on: TriggerSpec,
    #[serde(default)]
    pub description: Option<String>,
    /// Pipeline to run; mutually exclusive with `reply`. Required when
    /// `dialog` is set (dialog answers become the pipeline's `args`).
    #[serde(default)]
    pub pipeline: Option<String>,
    /// Dialog to run before the pipeline to collect pipeline arguments.
    #[serde(default)]
    pub dialog: Option<String>,
    /// Templates rendered against the base context before the pipeline runs.
    #[serde(default)]
    pub args: Option<BTreeMap<String, String>>,
    /// Static reply; mutually exclusive with `pipeline`.
    #[serde(default)]
    pub reply: Option<ReplySpec>,
    /// Text shown while the pipeline runs; final output replaces it.
    #[serde(default)]
    pub progress: Option<String>,
    /// Context mode changes applied after a successful run.
    #[serde(default)]
    pub context: Option<ContextOp>,
    /// State changes applied after a successful run.
    #[serde(default)]
    pub state: Option<StateOp>,
    /// Extra restriction on top of the bot-level gate.
    #[serde(default)]
    pub access: Option<AccessRule>,
    /// Per-handler rate limit on top of `bot.limits.rate`: this handler
    /// gets its own per-user bucket, so an expensive command can be capped
    /// without throttling cheap ones.
    #[serde(default)]
    pub rate: Option<super::RateSpec>,
}

/// Polymorphic `on:` value:
/// - scalar `"*"` → fallback trigger
/// - scalar string / sequence of strings → text trigger(s)
/// - mapping with `command`/`text`/`regex`/`callback` (+ optional
///   `context`/`state` conditions)
///
/// Deserialization is hand-written because the scalar `"*"` must map to the
/// fallback variant while any other scalar maps to a text trigger.
#[derive(Debug, Clone)]
pub struct TriggerSpec {
    pub command: Option<StrOrList>,
    pub text: Option<StrOrList>,
    pub regex: Option<String>,
    pub callback: Option<String>,
    pub context: Option<String>,
    pub state: Vec<StateCondition>,
    pub fallback: bool,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum StrOrList {
    One(String),
    Many(Vec<String>),
}

impl StrOrList {
    pub fn to_vec(&self) -> Vec<String> {
        match self {
            StrOrList::One(s) => vec![s.clone()],
            StrOrList::Many(v) => v.clone(),
        }
    }
}

/// A per-chat state condition attached to a trigger.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StateCondition {
    pub key: String,
    /// Must the key be present (true) or absent (false)?
    #[serde(default)]
    pub present: Option<bool>,
    #[serde(default)]
    pub eq: Option<String>,
    #[serde(default)]
    pub neq: Option<String>,
}

/// Resolved trigger used by the dispatcher.
#[derive(Debug, Clone)]
pub struct ResolvedTrigger {
    pub base: BaseTrigger,
    pub context: Option<String>,
    pub state: Vec<StateCondition>,
}

#[derive(Debug, Clone)]
pub enum BaseTrigger {
    /// Lowercased command words (without the leading `/`).
    Command(Vec<String>),
    /// Exact text alternatives.
    Text(Vec<String>),
    Regex(regex::Regex),
    /// Exact callback data.
    Callback(String),
    Fallback,
}

impl TriggerSpec {
    /// Resolve into a dispatch-ready trigger; regex compilation happens here
    /// so validation can report invalid patterns.
    pub fn resolve(&self) -> Result<ResolvedTrigger, String> {
        let base = if self.fallback {
            BaseTrigger::Fallback
        } else if let Some(cmds) = &self.command {
            let raw = cmds.to_vec();
            if raw.is_empty() {
                return Err("command trigger list must not be empty".to_string());
            }
            let mut names = Vec::with_capacity(raw.len());
            for c in raw {
                let name = normalize_command(&c);
                if name.is_empty() {
                    return Err(format!(
                        "command trigger '{c}' is empty after normalization \
                         (write the command without the leading slash, e.g. 'start')"
                    ));
                }
                names.push(name);
            }
            BaseTrigger::Command(names)
        } else if let Some(texts) = &self.text {
            let list = texts.to_vec();
            if list.is_empty() {
                return Err("text trigger list must not be empty".to_string());
            }
            if list.iter().any(|t| t.trim().is_empty()) {
                return Err("text trigger must not be empty".to_string());
            }
            BaseTrigger::Text(list)
        } else if let Some(re) = &self.regex {
            if re.trim().is_empty() {
                return Err("regex trigger must not be empty".to_string());
            }
            let compiled = regex::Regex::new(re)
                .map_err(|e| format!("invalid regex '{re}': {e}"))?;
            BaseTrigger::Regex(compiled)
        } else if let Some(cb) = &self.callback {
            if cb.is_empty() {
                return Err("callback trigger must not be empty".to_string());
            }
            BaseTrigger::Callback(cb.clone())
        } else {
            return Err("trigger must define one of command/text/regex/callback or '*'" .to_string());
        };
        Ok(ResolvedTrigger { base, context: self.context.clone(), state: self.state.clone() })
    }
}

/// Normalize a command trigger the way the transport does: strip a leading
/// `/` and an `@botname` suffix, then lowercase. `/start`, `start` and
/// `start@mybot` all resolve to `start`, so the most common beginner
/// mistake cannot produce a handler that validates and never fires.
fn normalize_command(raw: &str) -> String {
    let raw = raw.trim();
    let raw = raw.strip_prefix('/').unwrap_or(raw);
    let raw = raw.split('@').next().unwrap_or(raw);
    raw.to_lowercase()
}

impl<'de> Deserialize<'de> for TriggerSpec {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let value = serde_yaml_ng::Value::deserialize(d)?;
        parse_trigger(value).map_err(serde::de::Error::custom)
    }
}

fn parse_trigger(value: serde_yaml_ng::Value) -> Result<TriggerSpec, String> {
    match value {
        serde_yaml_ng::Value::String(s) => {
            if s == "*" {
                Ok(TriggerSpec {
                    command: None,
                    text: None,
                    regex: None,
                    callback: None,
                    context: None,
                    state: Vec::new(),
                    fallback: true,
                })
            } else {
                Ok(TriggerSpec {
                    command: None,
                    text: Some(StrOrList::One(s)),
                    regex: None,
                    callback: None,
                    context: None,
                    state: Vec::new(),
                    fallback: false,
                })
            }
        }
        serde_yaml_ng::Value::Sequence(_) => {
            let texts: Vec<String> = serde_yaml_ng::from_value(value)
                .map_err(|e| format!("invalid trigger: {e}"))?;
            Ok(TriggerSpec {
                command: None,
                text: Some(StrOrList::Many(texts)),
                regex: None,
                callback: None,
                context: None,
                state: Vec::new(),
                fallback: false,
            })
        }
        serde_yaml_ng::Value::Mapping(_) => {
            // Mirror of the mapping form for strict deserialization with
            // unknown-key rejection.
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Raw {
                #[serde(default)]
                command: Option<StrOrList>,
                #[serde(default)]
                text: Option<StrOrList>,
                #[serde(default)]
                regex: Option<String>,
                #[serde(default)]
                callback: Option<String>,
                #[serde(default)]
                context: Option<String>,
                #[serde(default)]
                state: Vec<StateCondition>,
                #[serde(default)]
                fallback: Option<bool>,
            }
            let raw: Raw = serde_yaml_ng::from_value(value)
                .map_err(|e| format!("invalid trigger: {e}"))?;
            if raw.fallback == Some(true)
                && (raw.command.is_some()
                    || raw.text.is_some()
                    || raw.regex.is_some()
                    || raw.callback.is_some())
            {
                return Err("fallback trigger cannot be combined with other triggers".to_string());
            }
            Ok(TriggerSpec {
                command: raw.command,
                text: raw.text,
                regex: raw.regex,
                callback: raw.callback,
                context: raw.context,
                state: raw.state,
                fallback: raw.fallback == Some(true),
            })
        }
        other => Err(format!("invalid trigger: expected '*', string, list or mapping, got {other:?}")),
    }
}

impl schemars::JsonSchema for TriggerSpec {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "TriggerSpec".into()
    }

    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        generator.subschema_for::<TriggerSchemaMirror>()
    }
}

/// Mirror of the trigger mapping form used only for JSON Schema generation.
#[allow(dead_code)]
#[derive(JsonSchema)]
#[serde(deny_unknown_fields)]
struct TriggerSchemaMirror {
    /// Command name(s) without the leading `/`, e.g. `report`. May also be the
    /// literal `*` for a fallback trigger, or a plain string treated as exact
    /// text match.
    #[serde(default)]
    command: Option<StrOrList>,
    /// Exact message text (or list of alternatives).
    #[serde(default)]
    text: Option<StrOrList>,
    /// Regular expression over the message text.
    #[serde(default)]
    regex: Option<String>,
    /// Exact inline-button callback data.
    #[serde(default)]
    callback: Option<String>,
    /// Required per-chat context mode.
    #[serde(default)]
    context: Option<String>,
    /// Per-chat state conditions.
    #[serde(default)]
    state: Vec<StateCondition>,
    /// Fallback trigger (same as the scalar `"*"` form).
    #[serde(default)]
    fallback: Option<bool>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trigger(src: &str) -> TriggerSpec {
        serde_yaml_ng::from_str(src).expect("trigger parses")
    }

    #[test]
    fn commands_are_normalized_like_the_transport() {
        let resolved = trigger("command: [/start, help@mybot, /Report]")
            .resolve()
            .unwrap();
        match resolved.base {
            BaseTrigger::Command(cmds) => {
                assert_eq!(cmds, vec!["start", "help", "report"])
            }
            other => panic!("unexpected trigger: {other:?}"),
        }
    }

    #[test]
    fn empty_triggers_are_rejected() {
        for src in [
            "command: ''",
            "command: []",
            "text: ''",
            "text: []",
            "callback: ''",
            "regex: ''",
        ] {
            assert!(trigger(src).resolve().is_err(), "must reject {src}");
        }
    }
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReplySpec {
    /// Reply text; a template.
    pub text: String,
    #[serde(default)]
    pub parse_mode: Option<super::ParseMode>,
    #[serde(default)]
    pub markup: Option<MarkupSpec>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MarkupSpec {
    /// Reply keyboard rows.
    #[serde(default)]
    pub keyboard: Option<Vec<Vec<String>>>,
    /// Inline keyboard rows.
    #[serde(default)]
    pub inline: Option<Vec<Vec<InlineButton>>>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InlineButton {
    pub text: String,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub callback: Option<String>,
}

/// `context: {set: ...}` or `context: {delete: ...}`.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ContextOp {
    #[serde(default)]
    pub set: Option<String>,
    #[serde(default)]
    pub delete: Option<String>,
}

/// `state: {set: {...}, delete: [...]}`.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StateOp {
    #[serde(default)]
    pub set: Option<BTreeMap<String, String>>,
    #[serde(default)]
    pub delete: Option<Vec<String>>,
}

/// Handler-level access rule.
#[derive(Debug, Clone)]
pub enum AccessRule {
    /// Only admins may use this handler.
    Admins,
    /// Admins and the listed users may use this handler.
    Users(Vec<i64>),
}

/// Marker deserialized only from the literal string `admins`.
#[derive(Debug, Clone)]
pub struct AdminsMarker;

impl<'de> Deserialize<'de> for AdminsMarker {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        if s == "admins" {
            Ok(AdminsMarker)
        } else {
            Err(serde::de::Error::custom("expected 'admins' or a list of user ids"))
        }
    }
}

impl<'de> Deserialize<'de> for AccessRule {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let value = serde_yaml_ng::Value::deserialize(d)?;
        match value {
            serde_yaml_ng::Value::String(s) if s == "admins" => Ok(AccessRule::Admins),
            serde_yaml_ng::Value::Sequence(_) => {
                let users: Vec<i64> = serde_yaml_ng::from_value(value)
                    .map_err(|e| serde::de::Error::custom(format!("invalid access rule: {e}")))?;
                Ok(AccessRule::Users(users))
            }
            other => Err(serde::de::Error::custom(format!(
                "invalid access rule: expected 'admins' or a list of user ids, got {other:?}"
            ))),
        }
    }
}

impl schemars::JsonSchema for AccessRule {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "AccessRule".into()
    }

    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        generator.subschema_for::<AccessRuleMirror>()
    }
}

/// Mirror used only for JSON Schema generation of [`AccessRule`].
#[allow(dead_code)]
#[derive(JsonSchema)]
#[serde(untagged)]
enum AccessRuleMirror {
    /// The literal `admins`, or a list of user ids (admins always pass).
    Admins(String),
    Users(Vec<i64>),
}
