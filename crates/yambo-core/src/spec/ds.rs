//! Datasource specifications: connections plus named, parameterized operations.

use std::collections::BTreeMap;
use std::time::Duration;

use schemars::JsonSchema;
use serde::Deserialize;

use super::de::HumanDuration;
use super::CacheSpec;

/// A datasource is a tagged union on the `type` field.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum DatasourceSpec {
    Postgres(PostgresDs),
    Mysql(MysqlDs),
    Sqlite(SqliteDs),
    Clickhouse(ClickhouseDs),
    Plugin(PluginDs),
    Redis(RedisDs),
    S3(S3Ds),
    Http(HttpDs),
    Llm(LlmDs),
    Exec(ExecDs),
    File(FileDs),
    Prometheus(PrometheusDs),
    Influxdb(InfluxDs),
    Vector(VectorDs),
    Smtp(SmtpDs),
    Imap(ImapDs),
    Vault(VaultDs),
}

/// Human-readable type name used in error messages.
impl DatasourceSpec {
    pub fn type_name(&self) -> &'static str {
        match self {
            DatasourceSpec::Postgres(_) => "postgres",
            DatasourceSpec::Mysql(_) => "mysql",
            DatasourceSpec::Sqlite(_) => "sqlite",
            DatasourceSpec::Clickhouse(_) => "clickhouse",
            DatasourceSpec::Plugin(_) => "plugin",
            DatasourceSpec::Redis(_) => "redis",
            DatasourceSpec::S3(_) => "s3",
            DatasourceSpec::Http(_) => "http",
            DatasourceSpec::Llm(_) => "llm",
            DatasourceSpec::Exec(_) => "exec",
            DatasourceSpec::File(_) => "file",
            DatasourceSpec::Prometheus(_) => "prometheus",
            DatasourceSpec::Influxdb(_) => "influxdb",
            DatasourceSpec::Vector(_) => "vector",
            DatasourceSpec::Smtp(_) => "smtp",
            DatasourceSpec::Imap(_) => "imap",
            DatasourceSpec::Vault(_) => "vault",
        }
    }
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PostgresDs {
    pub dsn: String,
    #[serde(default)]
    pub pool: PoolSpec,
    #[serde(default = "default_ds_timeout")]
    pub timeout: HumanDuration,
    /// Named actions (SQL queries) this datasource exposes.
    pub actions: BTreeMap<String, QuerySpec>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PoolSpec {
    #[serde(default = "default_pool_max")]
    pub max: u32,
}

impl Default for PoolSpec {
    fn default() -> Self {
        PoolSpec { max: default_pool_max() }
    }
}

fn default_pool_max() -> u32 {
    5
}

fn default_ds_timeout() -> HumanDuration {
    HumanDuration::new(std::time::Duration::from_secs(10))
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct QuerySpec {
    /// SQL with positional placeholders `$1, $2, ...` matching `params`.
    pub sql: String,
    /// Parameter names in placeholder order.
    #[serde(default)]
    pub params: Vec<String>,
    #[serde(default)]
    pub cache: Option<CacheSpec>,
}

/// Redis server. Each operation is one command: a list of templated parts
/// (command name first, then arguments), e.g.
/// `["GET", "counter:{{ args.name }}"]`.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RedisDs {
    /// Connection URL: `redis://host:port/db` or `rediss://` for TLS.
    pub url: String,
    #[serde(default = "default_ds_timeout")]
    pub timeout: HumanDuration,
    /// Named actions: name → command parts (command name first, then
    /// templated arguments).
    pub actions: BTreeMap<String, Vec<String>>,
}

/// S3-compatible object store (AWS S3, RustFS) or an in-memory store for
/// tests/local dev (`url: memory://`).
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct S3Ds {
    /// Store URL: `s3://bucket` (plus optional endpoint/keys) or
    /// `memory://` for an in-memory store.
    pub url: String,
    /// Explicit endpoint override (e.g. RustFS `http://localhost:9000`).
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Region for AWS S3.
    #[serde(default)]
    pub region: Option<String>,
    #[serde(default)]
    pub access_key_id: Option<String>,
    #[serde(default)]
    pub secret_access_key: Option<String>,
    #[serde(default = "default_s3_timeout")]
    pub timeout: HumanDuration,
    /// Named actions: name → exactly one fixed operation
    /// (get/put/delete/list).
    pub actions: BTreeMap<String, S3Op>,
}

fn default_s3_timeout() -> HumanDuration {
    HumanDuration::new(Duration::from_secs(30))
}

/// One S3 operation: exactly one action must be set.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct S3Op {
    /// Download: object key (template).
    #[serde(default)]
    pub get: Option<String>,
    /// Upload: key + body.
    #[serde(default)]
    pub put: Option<S3Put>,
    /// Delete: object key (template).
    #[serde(default)]
    pub delete: Option<String>,
    /// List: optional key prefix (template).
    #[serde(default)]
    pub list: Option<S3List>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct S3Put {
    /// Object key; a template.
    pub key: String,
    /// Body: a string template produces UTF-8 bytes; a YAML object is
    /// rendered leaf-wise and serialized as JSON.
    pub body: serde_json::Value,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct S3List {
    /// Key prefix; a template.
    #[serde(default)]
    pub prefix: Option<String>,
}

/// Runtime extension plugin: a persistent subprocess speaking JSON-lines.
/// Each named op is sent as `{"op": name, "params": {...}}` and the plugin
/// responds with `{"result": {...}}` or `{"error": "..."}`. The plugin
/// holds its own connections and state. Written in any language.
///
/// The command comes either from the top-level `plugins:` registry
/// (`plugin: <name>`) or from the inline fields below.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PluginDs {
    /// Name of a plugin in the top-level `plugins:` registry. Mutually
    /// exclusive with the inline `command`.
    #[serde(default)]
    pub plugin: Option<String>,
    /// Command to spawn (argv, no shell). Must speak JSON-lines.
    #[serde(default)]
    pub command: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub cwd: Option<String>,
    /// Timeout (default 30s). Not set when the definition comes from the
    /// registry — the registry entry owns it.
    #[serde(default)]
    pub timeout: Option<HumanDuration>,
    /// Named actions the plugin supports (validation markers).
    pub actions: BTreeMap<String, serde_json::Value>,
}

impl PluginDs {
    /// The effective plugin definition: the registry entry or the inline
    /// one. `None` when neither is configured (validation rejects that).
    pub fn resolve(&self, registry: &BTreeMap<String, PluginSpec>) -> Option<PluginSpec> {
        match &self.plugin {
            Some(name) => registry.get(name).cloned(),
            None if !self.command.is_empty() => Some(PluginSpec {
                command: self.command.clone(),
                env: self.env.clone(),
                cwd: self.cwd.clone(),
                timeout: self.timeout.unwrap_or_else(default_plugin_timeout),
            }),
            None => None,
        }
    }
}

/// A plugin definition in the top-level `plugins:` registry: a named
/// command shared by every datasource that references it.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PluginSpec {
    /// Command to spawn (argv, no shell). Must speak JSON-lines.
    pub command: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default = "default_plugin_timeout")]
    pub timeout: HumanDuration,
}

fn default_plugin_timeout() -> HumanDuration {
    HumanDuration::new(Duration::from_secs(30))
}

/// ClickHouse server over the HTTP interface. Queries use server-side
/// parameterized binds `{name:Type}` embedded in the SQL text; the spec's
/// `params` list must match those names. Responses come back as JSONEachRow
/// and are parsed into JSON objects.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ClickhouseDs {
    /// HTTP endpoint, e.g. `http://clickhouse:8123`.
    pub url: String,
    /// Database name; optional (server default).
    #[serde(default)]
    pub database: Option<String>,
    /// Auth username (header `X-ClickHouse-User`).
    #[serde(default)]
    pub user: Option<String>,
    /// Auth password (header `X-ClickHouse-Key`).
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default = "default_ds_timeout")]
    pub timeout: HumanDuration,
    /// Named actions (SQL queries) with server-side binds `{name:Type}`.
    pub actions: BTreeMap<String, QuerySpec>,
}

/// MySQL/MariaDB server. Same named-action shape as postgres; actions use
/// `$1, $2, ...` placeholders which are rewritten to MySQL `?` binds.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MysqlDs {
    /// DSN, e.g. `mysql://user:pass@host:3306/db`.
    pub dsn: String,
    #[serde(default)]
    pub pool: PoolSpec,
    #[serde(default = "default_ds_timeout")]
    pub timeout: HumanDuration,
    /// Named actions (SQL queries) this datasource exposes.
    pub actions: BTreeMap<String, QuerySpec>,
}

/// Local SQLite database file. Created when missing (mode=rwc).
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SqliteDs {
    /// Path to the database file (or `:memory:`).
    pub path: String,
    #[serde(default = "default_ds_timeout")]
    pub timeout: HumanDuration,
    /// Named actions (SQL queries) this datasource exposes.
    pub actions: BTreeMap<String, QuerySpec>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HttpDs {
    pub base_url: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default = "default_ds_timeout")]
    pub timeout: HumanDuration,
    /// Named actions (HTTP endpoints) this datasource exposes.
    pub actions: BTreeMap<String, EndpointSpec>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "UPPERCASE")]
pub enum HttpMethod {
    #[default]
    Get,
    Post,
    Put,
    Patch,
    Delete,
    Head,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EndpointSpec {
    #[serde(default)]
    pub method: HttpMethod,
    #[serde(default)]
    pub path: String,
    /// Query parameters; values are templates.
    #[serde(default)]
    pub query: BTreeMap<String, String>,
    /// Extra request headers merged over datasource headers; values are templates.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// Request body (JSON value or string); string leaves are templates.
    #[serde(default)]
    pub body: Option<serde_json::Value>,
    /// Optional JSON Pointer into the response body.
    #[serde(default)]
    pub extract: Option<String>,
    #[serde(default)]
    pub cache: Option<CacheSpec>,
    /// Let the rendered `path` be an absolute URL (another host). Off by
    /// default: a templated path must not be able to point the request at
    /// an arbitrary host (SSRF).
    #[serde(default)]
    pub allow_absolute: bool,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LlmDs {
    pub provider: LlmProvider,
    pub base_url: String,
    pub api_key: String,
    pub model: String,
    #[serde(default)]
    pub defaults: LlmDefaults,
    /// Per-datasource usage limits (the budget belongs to the provider
    /// account, not to the bot as a whole).
    #[serde(default)]
    pub limits: Option<LlmLimits>,
}

/// Usage limits of one LLM datasource. Per-user accounting: scheduled runs
/// draw from a shared "system" bucket.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LlmLimits {
    /// Max LLM calls per user per UTC day; `0` disables calls entirely.
    pub per_day: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum LlmProvider {
    OpenaiCompatible,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LlmDefaults {
    #[serde(default)]
    pub temperature: Option<f64>,
    #[serde(default)]
    pub max_tokens: Option<u32>,
    #[serde(default)]
    pub top_p: Option<f64>,
}

/// Sampling overrides a pipeline step may apply on top of datasource defaults.
#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LlmOverrides {
    #[serde(default)]
    pub temperature: Option<f64>,
    #[serde(default)]
    pub max_tokens: Option<u32>,
    #[serde(default)]
    pub top_p: Option<f64>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecDs {
    /// Base argv. Never a shell string: the binary is spawned directly.
    pub argv: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default = "default_exec_timeout")]
    pub timeout: HumanDuration,
    /// Treat a non-zero exit code as a step result instead of an error.
    #[serde(default)]
    pub allow_fail: bool,
    /// Pass the bot process environment (bot token, database passwords, …)
    /// to the child. Default true for compatibility; set it to false to
    /// give the child exactly the variables declared in `env`.
    #[serde(default = "default_true")]
    pub inherit_env: bool,
}

fn default_exec_timeout() -> HumanDuration {
    HumanDuration::new(std::time::Duration::from_secs(30))
}

/// Local files: read-only data files (JSON/YAML/CSV/text) from a root
/// directory. Paths are resolved inside `root` — traversal outside it is
/// rejected.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FileDs {
    /// Base directory for relative paths (default: the process working
    /// directory).
    #[serde(default)]
    pub root: Option<String>,
    /// Maximum file size in bytes to read (default 10 MiB).
    #[serde(default = "default_max_file_bytes")]
    pub max_bytes: u64,
    /// Named actions: name → file to read.
    pub actions: BTreeMap<String, FileAction>,
}

fn default_max_file_bytes() -> u64 {
    10 * 1024 * 1024
}

/// One file read.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FileAction {
    /// File path (template), relative to the datasource `root`.
    pub path: String,
    /// Content format (default `json`).
    #[serde(default)]
    pub format: FileFormat,
}

/// File content format.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum FileFormat {
    #[default]
    Json,
    Yaml,
    Csv,
    Text,
}

/// Prometheus HTTP API: instant and range queries over PromQL.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PrometheusDs {
    /// Base URL, e.g. `http://prometheus:9090`.
    pub url: String,
    /// Basic auth user (optional).
    #[serde(default)]
    pub username: Option<String>,
    /// Basic auth password (optional).
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default = "default_ds_timeout")]
    pub timeout: HumanDuration,
    /// Named actions: name → query.
    pub actions: BTreeMap<String, PrometheusAction>,
}

/// One PromQL query. With `start`/`end` the action is a range query,
/// otherwise an instant query evaluated at `time` (now).
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PrometheusAction {
    /// PromQL expression (template).
    pub query: String,
    /// Evaluation timestamp (template; RFC3339 or unix seconds).
    #[serde(default)]
    pub time: Option<String>,
    /// Range query start (template).
    #[serde(default)]
    pub start: Option<String>,
    /// Range query end (template).
    #[serde(default)]
    pub end: Option<String>,
    /// Range query step (template, e.g. `60`).
    #[serde(default)]
    pub step: Option<String>,
}

/// InfluxDB v2: Flux queries over the HTTP API. Results come back as
/// annotated CSV and are returned as a JSON array of row objects.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InfluxDs {
    /// Base URL, e.g. `http://influxdb:8086`.
    pub url: String,
    /// API token (header `Authorization: Token ...`).
    #[serde(default)]
    pub token: Option<String>,
    /// Organization (query parameter `org`).
    #[serde(default)]
    pub org: Option<String>,
    #[serde(default = "default_ds_timeout")]
    pub timeout: HumanDuration,
    /// Named actions: name → Flux query.
    pub actions: BTreeMap<String, InfluxAction>,
}

/// One Flux query.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InfluxAction {
    /// Flux query (template).
    pub query: String,
}

/// Vector store: similarity search over embeddings (Qdrant or Chroma).
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct VectorDs {
    /// Vector store implementation.
    pub provider: VectorProvider,
    /// Base URL of the vector store API.
    pub url: String,
    /// Collection (namespace) to search.
    pub collection: String,
    /// API key (optional).
    #[serde(default)]
    pub api_key: Option<String>,
    /// Embedding provider (OpenAI-compatible) used to turn a text query
    /// into a vector. Without it, the step must pass the vector itself.
    #[serde(default)]
    pub embedding: Option<EmbeddingSpec>,
    #[serde(default = "default_ds_timeout")]
    pub timeout: HumanDuration,
    /// Named actions: name → operation.
    pub actions: BTreeMap<String, VectorAction>,
}

/// Supported vector stores.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum VectorProvider {
    Qdrant,
    Chroma,
}

/// Embedding provider (OpenAI-compatible `/embeddings` API).
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EmbeddingSpec {
    /// Base URL, e.g. `https://api.openai.com/v1`.
    pub url: String,
    pub api_key: String,
    pub model: String,
}

/// Vector operation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum VectorOp {
    /// Similarity search (default).
    #[default]
    Search,
    /// Insert or replace a point.
    Upsert,
}

/// One vector operation.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct VectorAction {
    /// Operation kind (default `search`).
    #[serde(default)]
    pub op: VectorOp,
    /// Number of results to return (default 5).
    #[serde(default)]
    pub top_k: Option<u32>,
}

/// SMTP: send mail from a pipeline step.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SmtpDs {
    pub host: String,
    #[serde(default = "default_smtp_port")]
    pub port: u16,
    /// SMTP user (optional; omit for anonymous relay).
    #[serde(default)]
    pub username: Option<String>,
    /// SMTP password (optional).
    #[serde(default)]
    pub password: Option<String>,
    /// Sender address.
    pub from: String,
    /// Transport security (default `starttls`).
    #[serde(default)]
    pub tls: MailTls,
    #[serde(default = "default_ds_timeout")]
    pub timeout: HumanDuration,
    /// Named actions: name → message to send.
    pub actions: BTreeMap<String, SmtpAction>,
}

fn default_smtp_port() -> u16 {
    587
}

/// One outgoing message.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SmtpAction {
    /// Recipients (templates).
    pub to: Vec<String>,
    /// CC recipients (templates).
    #[serde(default)]
    pub cc: Vec<String>,
    /// BCC recipients (templates).
    #[serde(default)]
    pub bcc: Vec<String>,
    /// Subject (template).
    pub subject: String,
    /// Body (template).
    pub body: String,
    /// Send the body as HTML.
    #[serde(default)]
    pub html: bool,
}

/// IMAP: read mailboxes from a pipeline step.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ImapDs {
    pub host: String,
    #[serde(default = "default_imap_port")]
    pub port: u16,
    pub username: String,
    pub password: String,
    /// Transport security (default `implicit`).
    #[serde(default = "default_imap_tls")]
    pub tls: MailTls,
    #[serde(default = "default_ds_timeout")]
    pub timeout: HumanDuration,
    /// Named actions: name → mailbox read.
    pub actions: BTreeMap<String, ImapAction>,
}

fn default_imap_port() -> u16 {
    993
}

fn default_imap_tls() -> MailTls {
    MailTls::Implicit
}

/// Transport security of a mail connection.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MailTls {
    /// Plaintext (no encryption).
    None,
    /// Opportunistic upgrade with STARTTLS — the default.
    #[default]
    Starttls,
    /// TLS from the first byte (SMTPS / IMAPS).
    Implicit,
}

/// One mailbox read.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ImapAction {
    /// Mailbox name (template; default `INBOX`).
    #[serde(default)]
    pub mailbox: Option<String>,
    /// Maximum number of messages to return (default 10).
    #[serde(default)]
    pub limit: Option<u32>,
    /// Only unread messages.
    #[serde(default)]
    pub unread_only: bool,
    /// Include the message body (default true).
    #[serde(default = "default_true")]
    pub body: bool,
}

fn default_true() -> bool {
    true
}

/// HashiCorp Vault KV v2 read at runtime. Unlike the load-time secret
/// source (`bot.secrets.vault`), a rotated secret is picked up without a
/// restart.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct VaultDs {
    /// Vault address, e.g. `http://vault:8200`.
    pub url: String,
    /// Auth token (header `X-Vault-Token`).
    pub token: String,
    /// KV v2 mount point (default `secret`).
    #[serde(default = "default_vault_mount")]
    pub mount: String,
    #[serde(default = "default_ds_timeout")]
    pub timeout: HumanDuration,
    /// Named actions: name → secret to read.
    pub actions: BTreeMap<String, VaultAction>,
}

fn default_vault_mount() -> String {
    "secret".to_string()
}

/// One Vault secret.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct VaultAction {
    /// Secret path (template), e.g. `myapp/db`.
    pub path: String,
    /// Key inside the secret (template); absent = the whole key/value map.
    #[serde(default)]
    pub key: Option<String>,
}
