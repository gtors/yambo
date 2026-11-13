//! Pipeline specifications: linear steps over datasource operations.

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::de::HumanDuration;
use super::ds::LlmOverrides;
use super::CacheSpec;

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PipelineSpec {
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default = "default_pipeline_timeout")]
    pub timeout: HumanDuration,
    #[serde(default)]
    pub on_error: OnError,
    /// Failure notice template (variable `error`); shown to the user when
    /// the pipeline (and any fallback) fails. `notify` defaults to a detail
    /// message, `abort` to a generic one.
    #[serde(default)]
    pub failure_message: Option<String>,
    /// Step id whose output is the final reply. Defaults to the last
    /// `template` step of the pipeline.
    #[serde(default)]
    pub output: Option<String>,
    /// Deliver the pipeline output as a document instead of a message.
    #[serde(default)]
    pub as_file: bool,
    /// Hook run after the pipeline finished successfully (side effects:
    /// notify, write a row, warm a cache).
    #[serde(default)]
    pub on_success: Option<HookSpec>,
    /// Hook run after the pipeline failed. The run context carries the
    /// error text under `error`.
    #[serde(default)]
    pub on_failure: Option<HookSpec>,
    /// Document name; a template (default `output.txt`).
    #[serde(default = "default_file_name")]
    pub file_name: String,
    pub steps: Vec<StepSpec>,
}

fn default_file_name() -> String {
    "output.txt".to_string()
}

fn default_pipeline_timeout() -> HumanDuration {
    HumanDuration::new(std::time::Duration::from_secs(120))
}

/// Failure policy: a simple string (`notify` / `abort` / `continue`) or a
/// fallback pipeline (`{fallback: name}`) that runs on failure — its output
/// replaces the failure notice, and its own policy governs a double failure.
/// Fallback chains must be acyclic (validation).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum OnError {
    Simple(OnErrorPolicy),
    Fallback { fallback: String },
}

impl Default for OnError {
    fn default() -> Self {
        OnError::Simple(OnErrorPolicy::Notify)
    }
}

impl OnError {
    /// Stop at the first failing step? (`continue` keeps going.)
    pub fn stops_on_failure(&self) -> bool {
        match self {
            OnError::Simple(OnErrorPolicy::Continue) => false,
            _ => true,
        }
    }

    /// User-facing policy when a fallback itself is unavailable.
    pub fn simple_or_notify(&self) -> OnErrorPolicy {
        match self {
            OnError::Simple(p) => *p,
            OnError::Fallback { .. } => OnErrorPolicy::Notify,
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum OnErrorPolicy {
    /// Stop and tell the user what failed.
    #[default]
    Notify,
    /// Stop with a generic failure notice; details only in logs.
    Abort,
    /// Record the error on the step output and keep going.
    Continue,
}

/// Airflow-style trigger rule for DAG steps: when a step with `depends_on`
/// is allowed to run.
#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TriggerRule {
    /// All dependencies succeeded (the default).
    #[default]
    AllSuccess,
    /// All dependencies reached a terminal state — success, failure or
    /// skipped. Cleanup/report steps that must always run.
    AllDone,
    /// All dependencies are terminal and at least one failed. Alert steps.
    /// A failing dependency needs the pipeline's `on_error: continue`
    /// policy to reach this rule (a stop policy fails the pipeline first).
    OneFailed,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StepSpec {
    pub id: String,
    /// Boolean expression evaluated against the run context; skip when falsy.
    #[serde(default)]
    pub when: Option<String>,
    #[serde(default)]
    pub retry: Option<RetrySpec>,
    #[serde(default)]
    pub timeout: Option<HumanDuration>,
    #[serde(default)]
    pub cache: Option<CacheSpec>,
    /// Datasource to call; absent together with `template` is invalid.
    #[serde(default)]
    pub datasource: Option<String>,
    /// Named action to invoke on the datasource. Required for SQL, http,
    /// redis, s3, plugin and the action-based datasources (file,
    /// prometheus, influxdb, vector, smtp, imap); the name is validated
    /// against the datasource's `actions` map. LLM and exec steps have a
    /// single fixed action and reject this field.
    #[serde(default)]
    pub action: Option<String>,
    /// Template values for the action's named parameters (SQL binds,
    /// plugin and vector arguments).
    #[serde(default)]
    pub params: Option<BTreeMap<String, String>>,
    // -- llm step fields --
    #[serde(default)]
    pub messages: Option<Vec<LlmMessage>>,
    #[serde(default)]
    pub overrides: Option<LlmOverrides>,
    /// Ask the model for JSON output (`response_format: json_object`); the
    /// step then also exposes the parsed object as `steps.<id>.json`.
    #[serde(default)]
    pub response_format: Option<LlmResponseFormat>,
    // -- exec step fields --
    /// Extra argv appended to the datasource's base argv (list), or nested
    /// pipeline arguments (map) — see [`StepArgs`].
    #[serde(default)]
    pub args: Option<StepArgs>,
    // -- template step fields --
    #[serde(default)]
    pub template: Option<String>,
    // -- nested pipeline step fields --
    /// Run another pipeline from this spec; its rendered output becomes
    /// this step's output (its `steps` are isolated). Depth is capped and
    /// cycles are rejected by validation.
    #[serde(default)]
    pub pipeline: Option<String>,
    // -- metrics step fields --
    /// Increment a custom counter; useful for application-level monitoring.
    #[serde(default)]
    pub metric: Option<MetricSpec>,
    // -- logging step fields --
    /// Emit a structured log message within the run's tracing span.
    #[serde(default)]
    pub log: Option<LogSpec>,
    // -- lua transformation step fields --
    /// Lua transformation: receives input, returns transformed data.
    #[serde(default)]
    pub lua: Option<LuaSpec>,
    // -- wasm transformation step fields --
    /// WASM module transformation.
    #[serde(default)]
    pub wasm: Option<WasmSpec>,
    // -- logging step fields --
    // (LogSpec defined below)
    // -- redis step fields --
    // -- s3 step fields --
    // -- fallback fields --
    /// Datasources tried in order when the primary call fails; each must be
    /// the same kind (postgres/http/llm/exec) and define the same operation
    /// name. LLM budget checks apply to every attempt.
    #[serde(default)]
    pub fallback_datasources: Option<Vec<String>>,
    // -- DAG fields --
    /// Step ids this step waits for. When any step of a pipeline declares
    /// `depends_on`, the pipeline runs in DAG mode: independent steps run
    /// concurrently, dependent steps start after all their dependencies
    /// complete. Cycles are rejected by validation.
    #[serde(default)]
    pub depends_on: Option<Vec<String>>,
    /// Launch condition relative to the step's dependencies (DAG mode only;
    /// without `depends_on` it has no effect). Defaults to `all_success`.
    #[serde(default)]
    pub trigger_rule: Option<TriggerRule>,
    // -- foreach fields --
    /// Iterate over a rendered JSON array: the step operation (or nested
    /// pipeline) runs once per item with the loop variable in context.
    /// The step output is an array of per-item results in input order. A
    /// failed item fails the whole step; `retry` and `timeout` wrap the
    /// whole loop, `cache` caches the collected array.
    #[serde(default)]
    pub foreach: Option<String>,
    /// Loop variable name (default `item`). Must not collide with reserved
    /// context keys (args, user, message, state, steps, run_id, lang).
    #[serde(rename = "as", default)]
    pub as_var: Option<String>,
    /// Run iterations concurrently; results stay in input order.
    #[serde(default)]
    pub parallel: bool,
    /// Bound on concurrent iterations when `parallel` is true (default 5).
    #[serde(default)]
    pub max_concurrent: Option<usize>,
    // -- until (sensor) fields --
    /// Poll condition (minijinja boolean): after each attempt the step
    /// output is placed at `steps.<id>` and the condition is evaluated.
    /// The step re-runs with `delay` pauses until the condition passes or
    /// `max_attempts` is exhausted (then the step fails). Combines with
    /// `retry` multiplicatively (retry re-runs the whole poll loop).
    #[serde(default)]
    pub until: Option<String>,
    /// Pause between poll attempts (default 5s).
    #[serde(rename = "delay", default)]
    pub until_delay: Option<HumanDuration>,
    /// Poll attempt limit (default 10).
    #[serde(rename = "max_attempts", default)]
    pub until_max_attempts: Option<u32>,
    /// Run this step even when the pipeline is already failing (Ansible
    /// block/`always`): cleanup, lock release, marking a job done. In a
    /// linear pipeline the step keeps its position; in DAG mode it runs
    /// after the other steps.
    #[serde(default)]
    pub always: bool,
}

impl StepSpec {
    /// Resolved step kind. Non-datasource kinds are classified by their own
    /// fields; datasource-backed kinds are resolved against the referenced
    /// datasource's type — LLM and exec have a single fixed action (no
    /// `action` field), the rest select a named `action`.
    pub fn kind(&self, ds: Option<&super::ds::DatasourceSpec>) -> Option<StepKind> {
        if self.template.is_some() {
            return Some(StepKind::Template);
        }
        if self.pipeline.is_some() {
            return Some(StepKind::Pipeline);
        }
        if self.lua.is_some() {
            return Some(StepKind::Lua);
        }
        if self.wasm.is_some() {
            return Some(StepKind::Wasm);
        }
        if self.log.is_some() {
            return Some(StepKind::Log);
        }
        if self.metric.is_some() {
            return Some(StepKind::Metric);
        }
        let ds = ds?;
        match ds {
            super::ds::DatasourceSpec::Llm(_) => Some(StepKind::Llm),
            super::ds::DatasourceSpec::Exec(_) => Some(StepKind::Exec),
            super::ds::DatasourceSpec::Postgres(_)
            | super::ds::DatasourceSpec::Mysql(_)
            | super::ds::DatasourceSpec::Sqlite(_)
            | super::ds::DatasourceSpec::Clickhouse(_) => {
                self.action.is_some().then_some(StepKind::Query)
            }
            super::ds::DatasourceSpec::Http(_) => {
                self.action.is_some().then_some(StepKind::Endpoint)
            }
            super::ds::DatasourceSpec::Redis(_) => {
                self.action.is_some().then_some(StepKind::Redis)
            }
            super::ds::DatasourceSpec::S3(_) => {
                self.action.is_some().then_some(StepKind::S3)
            }
            super::ds::DatasourceSpec::Plugin(_) => {
                self.action.is_some().then_some(StepKind::Plugin)
            }
            // File, prometheus, influxdb, vector, smtp, imap and vault: one
            // named action, optional named parameters.
            super::ds::DatasourceSpec::File(_)
            | super::ds::DatasourceSpec::Prometheus(_)
            | super::ds::DatasourceSpec::Influxdb(_)
            | super::ds::DatasourceSpec::Vector(_)
            | super::ds::DatasourceSpec::Smtp(_)
            | super::ds::DatasourceSpec::Imap(_)
            | super::ds::DatasourceSpec::Vault(_) => {
                self.action.is_some().then_some(StepKind::Action)
            }
        }
    }
}

/// A side-effect pipeline run after the main pipeline finished (Airflow
/// callbacks). The hook sees the run context of the pipeline that triggered
/// it; its output is logged and delivered to `chat` when one is set.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HookSpec {
    /// Pipeline to run.
    pub pipeline: String,
    /// Chat to deliver the hook output to (optional).
    #[serde(default)]
    pub chat: Option<i64>,
}

/// A WASM transformation step. The module must export `memory`, `alloc(size)
/// -> ptr`, `transform(ptr, len) -> out_ptr` (writes u32 LE output length at
/// out_ptr, then data), and optionally `dealloc(ptr, size)`. Input is
/// written to WASM memory as JSON bytes; the output is read back and parsed
/// as JSON.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WasmSpec {
    /// Path to a .wasm module (binary format).
    pub module: String,
    /// Exported function to call (default `transform`).
    #[serde(default)]
    pub function: Option<String>,
    /// Input template; rendered value is passed to the WASM function as
    /// JSON bytes.
    #[serde(default)]
    pub input: Option<String>,
}

/// A Lua transformation step. Three modes:
/// - inline `script` (defines `transform(data)` or a named function)
/// - `script_file` (path to a .lua file, relative to the spec)
/// - `script_file` + `function` (call a specific function instead of `transform`)
///
/// The input template renders to JSON, which is passed to the function as a
/// Lua table. The returned table is serialized back to JSON as the step
/// output. The Lua environment is sandboxed (no os/io/require/package).
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LuaSpec {
    /// Inline Lua script. Must define `function transform(data) ... end`
    /// (or a custom function name via `function`).
    #[serde(default)]
    pub script: Option<String>,
    /// Path to a .lua file (relative to the spec).
    #[serde(default)]
    pub script_file: Option<String>,
    /// Function to call (default `transform`).
    #[serde(default)]
    pub function: Option<String>,
    /// Input template; rendered value must be valid JSON, parsed into a
    /// Lua table and passed as the first argument to the function.
    #[serde(default)]
    pub input: Option<String>,
}

/// A structured log message emitted within the run's tracing span.
/// The message is a template (full run context). The step output is
/// `{ "logged": true, "message": <rendered> }`.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LogSpec {
    /// Log level: `debug`, `info` (default), `warn` or `error`.
    #[serde(default)]
    pub level: LogLevel,
    /// Message; a template.
    pub message: String,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Debug,
    #[default]
    Info,
    Warn,
    Error,
}

/// A custom counter increment declared by a step.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MetricSpec {
    /// Counter name (Prometheus-style, e.g. `shop_orders_total`).
    pub name: String,
    /// Label values are templates.
    #[serde(default)]
    pub labels: Option<BTreeMap<String, String>>,
    /// Increment amount (default 1).
    #[serde(default)]
    pub value: Option<f64>,
}

/// Exec steps take a list of argv entries; nested pipeline steps take a map
/// of argument templates. The untagged union keeps both shapes ergonomic.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum StepArgs {
    /// Nested pipeline arguments (name → template).
    Map(BTreeMap<String, String>),
    /// Exec argv entries (templates).
    List(Vec<String>),
}

impl StepArgs {
    pub fn as_list(&self) -> Option<&Vec<String>> {
        match self {
            StepArgs::List(v) => Some(v),
            StepArgs::Map(_) => None,
        }
    }

    pub fn as_map(&self) -> Option<&BTreeMap<String, String>> {
        match self {
            StepArgs::Map(m) => Some(m),
            StepArgs::List(_) => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepKind {
    Query,
    Endpoint,
    Llm,
    Exec,
    Template,
    Pipeline,
    Metric,
    Log,
    Lua,
    Wasm,
    Redis,
    S3,
    Plugin,
    /// One named action with optional named parameters (file, prometheus,
    /// influxdb, vector, smtp, imap).
    Action,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RetrySpec {
    #[serde(default = "default_retry_attempts")]
    pub attempts: u32,
    #[serde(default = "default_retry_backoff")]
    pub backoff: HumanDuration,
    #[serde(default = "default_retry_max_backoff")]
    pub max_backoff: HumanDuration,
}

impl Default for RetrySpec {
    fn default() -> Self {
        RetrySpec {
            attempts: 1,
            backoff: HumanDuration::new(std::time::Duration::from_secs(2)),
            max_backoff: HumanDuration::new(std::time::Duration::from_secs(30)),
        }
    }
}

fn default_retry_attempts() -> u32 {
    1
}

fn default_retry_backoff() -> HumanDuration {
    HumanDuration::new(std::time::Duration::from_secs(2))
}

fn default_retry_max_backoff() -> HumanDuration {
    HumanDuration::new(std::time::Duration::from_secs(30))
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LlmMessage {
    pub role: LlmRole,
    /// Message content; a template.
    pub content: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum LlmResponseFormat {
    /// Default: free-form text.
    Text,
    /// `response_format: {"type": "json_object"}`; the step output gains a
    /// `json` field with the parsed object (invalid JSON is a step error).
    Json,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum LlmRole {
    System,
    User,
    Assistant,
}

impl std::fmt::Display for LlmRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LlmRole::System => f.write_str("system"),
            LlmRole::User => f.write_str("user"),
            LlmRole::Assistant => f.write_str("assistant"),
        }
    }
}
