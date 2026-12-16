//! The declarative bot specification: YAML → typed model.
//!
//! Loading pipeline: read file → parse YAML → expand `${VAR}` environment
//! references → deserialize into typed structures → run semantic validation.
//!
//! Structural errors (YAML syntax, unknown fields) fail immediately.
//! Semantic validation collects ALL errors before failing (see `validate`).

pub mod de;
pub mod dialog;
pub mod ds;
pub mod env;
pub mod events;
pub mod handler;
pub mod i18n;
pub mod imports;
pub mod pipeline;
pub mod schedule;
pub mod secrets;
pub mod validate;

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use schemars::JsonSchema;
use serde::Deserialize;

use crate::spec::de::HumanDuration;

pub const SPEC_VERSION: u64 = 1;

#[derive(Debug, thiserror::Error)]
pub enum SpecError {
    #[error("failed to read spec file: {0}")]
    Io(#[from] std::io::Error),
    #[error("spec parse error: {0}")]
    Yaml(#[from] serde_yaml_ng::Error),
    #[error("{0}")]
    Env(String),
    #[error("include error: {0}")]
    Include(String),
    #[error("invalid spec:\n{0}")]
    Invalid(String),
}

/// Root of the bot specification.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BotSpec {
    pub version: u64,
    pub bot: BotSettings,
    #[serde(default)]
    pub datasources: BTreeMap<String, ds::DatasourceSpec>,
    #[serde(default)]
    pub pipelines: BTreeMap<String, pipeline::PipelineSpec>,
    #[serde(default)]
    pub dialogs: BTreeMap<String, dialog::DialogSpec>,
    #[serde(default)]
    pub schedules: BTreeMap<String, schedule::ScheduleSpec>,
    /// Event sources: pipelines run on every message from a broker.
    #[serde(default)]
    pub events: BTreeMap<String, events::EventSpec>,
    /// Plugin registry: named plugin definitions shared by the datasources
    /// that reference them.
    #[serde(default)]
    pub plugins: BTreeMap<String, ds::PluginSpec>,
    #[serde(default)]
    pub handlers: Vec<handler::HandlerSpec>,
    #[serde(default)]
    pub persistence: PersistenceSpec,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BotSettings {
    /// Bot token; usually a `${VAR}` environment reference.
    pub token: String,
    /// Parse mode used for replies unless overridden.
    #[serde(default)]
    pub parse_mode: ParseMode,
    /// Global access gate: empty `allowed_users` means everyone is allowed;
    /// admins always pass.
    #[serde(default)]
    pub access: AccessSpec,
    /// Reply sent when access is denied or an update matches nothing and a
    /// fallback handler is absent.
    #[serde(default)]
    pub default_reply: Option<String>,
    /// Anti-abuse limits; absent values mean unlimited.
    #[serde(default)]
    pub limits: BotLimits,
    /// Secret sources: a local file and/or HashiCorp Vault. Values are
    /// referenced as `${secret.NAME}` (load-time expansion only; never
    /// exposed to runtime templates).
    #[serde(default)]
    pub secrets: Option<SecretsSpec>,
    /// Webhook update mode; absent = long polling.
    #[serde(default)]
    pub webhook: Option<WebhookSpec>,
    /// Outgoing proxy for the Telegram Bot API connection, e.g.
    /// `socks5://user:pass@host:1080` or `http://host:3128`. Absent = no
    /// explicit proxy (the HTTP client's `HTTPS_PROXY` / `ALL_PROXY` /
    /// `NO_PROXY` environment variables still apply). Usually a `${VAR}`
    /// reference so credentials stay out of the YAML.
    #[serde(default)]
    pub proxy: Option<String>,
    /// Message catalog for per-user localization; absent = no i18n (and no
    /// built-in `/language` command).
    #[serde(default)]
    pub i18n: Option<i18n::I18nSpec>,
    /// Built-in metrics exposition server; absent = counters are collected
    /// but not exported over HTTP.
    #[serde(default)]
    pub metrics: Option<MetricsSpec>,
    /// Bot-level constants, visible to every template as `vars.<name>`
    /// (company name, support address, currency, …).
    #[serde(default)]
    pub vars: BTreeMap<String, serde_json::Value>,
    /// Boundaries for `import` / `!include` paths.
    #[serde(default)]
    pub imports: ImportsSpec,
}

/// Import boundaries. Imports are resolved before deserialization, so the
/// flag is read from the raw tree (see `imports::expand`).
#[derive(Debug, Default, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ImportsSpec {
    /// Allow `import` / `!include` paths that resolve outside the spec's
    /// directory tree. Off by default: an import path must not be able to
    /// read arbitrary host files.
    #[serde(default)]
    pub allow_outside: bool,
}

#[derive(Debug, Default, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SecretsSpec {
    /// Path to a YAML secrets file (relative to the spec).
    #[serde(default)]
    pub file: Option<String>,
    /// HashiCorp Vault KV v2 source.
    #[serde(default)]
    pub vault: Option<VaultConfig>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct VaultConfig {
    /// Vault server address, e.g. `https://vault:8200`.
    pub url: String,
    /// Auth token (sent as `X-Vault-Token` header); usually `${VAULT_TOKEN}`.
    pub token: String,
    /// KV v2 mount point (default `secret`).
    #[serde(default = "default_vault_mount")]
    pub mount: String,
    /// Secret paths to read, e.g. `myapp/db`. Each path's KV map is merged
    /// into the `${secret.*}` namespace (later paths override earlier ones).
    pub paths: Vec<String>,
}

fn default_vault_mount() -> String {
    "secret".to_string()
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MetricsSpec {
    /// Local socket address for the Prometheus endpoint, e.g.
    /// `0.0.0.0:9100`. The server lives for the whole process (like the
    /// bot token); SIGHUP reload does not rebind it.
    pub address: String,
    /// HTTP path of the endpoint (default `/metrics`).
    #[serde(default = "default_metrics_path")]
    pub path: String,
}

fn default_metrics_path() -> String {
    "/metrics".to_string()
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WebhookSpec {
    /// Public HTTPS URL Telegram will POST updates to. Telegram only
    /// supports ports 443, 80, 88 and 8443.
    pub url: String,
    /// Local socket address to bind the listener, e.g. `0.0.0.0:8080`.
    pub address: String,
    /// Server-internal routing path when behind a reverse proxy; defaults
    /// to the URL's path.
    #[serde(default)]
    pub path: Option<String>,
    /// `X-Telegram-Bot-Api-Secret-Token` value (1-256 chars, `[A-Za-z0-9_-]`).
    #[serde(default)]
    pub secret_token: Option<String>,
}

#[derive(Debug, Default, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BotLimits {
    /// Per-user handler-execution rate limit (messages and callbacks).
    #[serde(default)]
    pub rate: Option<RateSpec>,
    /// Concurrency limits (parallel pipeline runs and parallel calls per
    /// datasource type).
    #[serde(default)]
    pub concurrency: Option<ConcurrencySpec>,
    /// Outbound pacing and flood-control handling; absent = the defaults
    /// in `OutboundSpec::default()` (Telegram's published limits).
    #[serde(default)]
    pub outbound: Option<OutboundSpec>,
}

/// Concurrency limits (Airflow pools): how much work may run at the same
/// time. Absent or `0` means unlimited.
#[derive(Debug, Default, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ConcurrencySpec {
    /// Max parallel pipeline runs (handler, schedule and event runs).
    #[serde(default)]
    pub max_runs: Option<u32>,
    /// Max parallel calls per datasource type (`llm`, `postgres`, ...).
    #[serde(default)]
    pub per_datasource: BTreeMap<String, u32>,
}

/// A per-user token bucket: `max` executions per `window`, refilling
/// continuously — a burst of `max`, then `max / window` per second.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RateSpec {
    /// Refill window: the bucket regains `max` tokens over this long.
    #[serde(default = "default_rate_window")]
    pub window: HumanDuration,
    /// Maximum handler executions per user per window (also the burst size).
    pub max: u32,
    /// Let bot admins through unconditionally (default `false`).
    #[serde(default)]
    pub exempt_admins: bool,
    /// Notice template sent when the limit is hit; defaults to
    /// `limits::RATE_LIMITED_TEXT`. Rendered with `retry_after` (seconds),
    /// `window`, `max` and `user`, so it can be localized via `t("…")`.
    #[serde(default)]
    pub message: Option<String>,
}

fn default_rate_window() -> HumanDuration {
    HumanDuration::new(Duration::from_secs(60))
}

/// Telegram's published per-chat send spacing (1 message per second).
pub const DEFAULT_OUTBOUND_PER_CHAT: Duration = Duration::from_secs(1);
/// Telegram's published free-tier bulk ceiling (~30 messages per second).
pub const DEFAULT_OUTBOUND_GLOBAL_MAX: u32 = 30;
/// Retries after a flood-control rejection before the send is dropped.
pub const DEFAULT_OUTBOUND_RETRIES: u32 = 3;

/// Outbound pacing and flood-control handling. `per_chat: 0s` disables the
/// per-chat gate, `global_max: 0` the global one.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OutboundSpec {
    /// Minimum spacing between two sends to the same chat (default `1s`).
    #[serde(default = "default_outbound_per_chat")]
    pub per_chat: HumanDuration,
    /// Maximum sends per second across all chats (default `30`).
    #[serde(default = "default_outbound_global_max")]
    pub global_max: u32,
    /// Retries after a `429`, honoring `retry_after` (default `3`;
    /// `0` disables retries).
    #[serde(default = "default_outbound_retries")]
    pub retries: u32,
}

fn default_outbound_per_chat() -> HumanDuration {
    HumanDuration::new(DEFAULT_OUTBOUND_PER_CHAT)
}

fn default_outbound_global_max() -> u32 {
    DEFAULT_OUTBOUND_GLOBAL_MAX
}

fn default_outbound_retries() -> u32 {
    DEFAULT_OUTBOUND_RETRIES
}

impl Default for OutboundSpec {
    /// The Telegram defaults above, for callers without `bot.limits.outbound`.
    fn default() -> Self {
        OutboundSpec {
            per_chat: default_outbound_per_chat(),
            global_max: default_outbound_global_max(),
            retries: default_outbound_retries(),
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ParseMode {
    /// Legacy Markdown.
    #[default]
    Markdown,
    /// MarkdownV2: stricter escaping, use the `tg_escape_v2` filter.
    MarkdownV2,
    Plain,
    Html,
}

#[derive(Debug, Default, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AccessSpec {
    #[serde(default)]
    pub admins: Vec<i64>,
    #[serde(default)]
    pub allowed_users: Vec<i64>,
}

#[derive(Debug, Default, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PersistenceSpec {
    #[serde(default)]
    pub backend: PersistenceBackend,
    /// Database URL for the sqlite/postgres backends (env-expanded):
    /// `sqlite://state.db?mode=rwc` or `postgres://user:pass@host/db`.
    #[serde(default)]
    pub url: Option<String>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum PersistenceBackend {
    #[default]
    Memory,
    Sqlite,
    Postgres,
}

/// TTL cache declaration shared by queries and endpoints.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CacheSpec {
    pub ttl: de::HumanDuration,
}

/// Load and validate a spec from a file. `!include` paths resolve relative
/// to the file's directory.
pub fn load_spec(path: &Path) -> Result<BotSpec, SpecError> {
    let raw = std::fs::read_to_string(path)?;
    let base_dir = path.parent().unwrap_or(Path::new("."));
    build_spec(&raw, base_dir)
}

/// Load and validate a spec from a string; `!include` paths resolve relative
/// to the current directory (used by tests and tooling).
pub fn load_spec_from_str(raw: &str) -> Result<BotSpec, SpecError> {
    build_spec(raw, Path::new("."))
}

fn build_spec(raw: &str, base_dir: &Path) -> Result<BotSpec, SpecError> {
    let mut value: serde_yaml_ng::Value = serde_yaml_ng::from_str(raw)?;
    imports::expand(&mut value, base_dir)?;
    // Secrets are fetched only when the spec actually references them:
    // `yambo validate` must not open connections, and a Vault outage must
    // not hide every collected validation error behind one raw HTTP error.
    let secrets = if references_secrets(&value) {
        secrets::load_all(&value, base_dir)?
    } else {
        secrets::check_config(&value)?;
        secrets::Secrets::new()
    };
    env::expand_env(&mut value, &secrets)?;
    let spec: BotSpec = serde_yaml_ng::from_value(value)?;
    let errors = validate::validate(&spec);
    if !errors.is_empty() {
        return Err(SpecError::Invalid(errors.join("\n")));
    }
    Ok(spec)
}

/// Does the tree reference `${secret.NAME}` anywhere?
fn references_secrets(value: &serde_yaml_ng::Value) -> bool {
    use serde_yaml_ng::Value;
    match value {
        Value::String(s) => s.contains("${secret."),
        Value::Sequence(items) => items.iter().any(references_secrets),
        Value::Mapping(map) => map
            .iter()
            .any(|(k, v)| references_secrets(k) || references_secrets(v)),
        Value::Tagged(tagged) => references_secrets(&tagged.value),
        _ => false,
    }
}
