//! Datasources: named connections to external resources. Each datasource
//! exposes named operations (queries, endpoints, prompts, commands) called by
//! pipeline steps.
//!
//! Every datasource type lives behind a cargo feature (`postgres`, `http`,
//! `file`, …). A spec always parses, but a datasource whose feature is off
//! fails at startup with a clear message instead of silently doing nothing.

#[cfg(feature = "clickhouse")]
pub mod clickhouse;
#[cfg(feature = "exec")]
pub mod exec;
#[cfg(feature = "file")]
pub mod file;
#[cfg(feature = "http")]
pub mod http;
#[cfg(feature = "imap")]
pub mod imap;
#[cfg(feature = "influxdb")]
pub mod influxdb;
#[cfg(feature = "llm")]
pub mod llm;
#[cfg(feature = "mysql")]
pub mod mysql;
#[cfg(feature = "plugin")]
pub mod plugin;
#[cfg(feature = "postgres")]
pub mod postgres;
#[cfg(feature = "prometheus")]
pub mod prometheus;
#[cfg(feature = "redis")]
pub mod redis;
#[cfg(feature = "s3")]
pub mod s3;
#[cfg(feature = "smtp")]
pub mod smtp;
#[cfg(feature = "sqlite")]
pub mod sqlite;
#[cfg(feature = "vector")]
pub mod vector;
#[cfg(feature = "vault")]
pub mod vault;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;

use crate::expr::{Expr, ExprError};
use crate::spec::ds::{DatasourceSpec, LlmOverrides};

#[derive(Debug, thiserror::Error)]
pub enum DsError {
    #[error("{0}")]
    Other(String),
    #[error("template error: {0}")]
    Template(#[from] ExprError),
}

pub type DsResult<T> = Result<T, DsError>;

/// Render context for datasources that template their own configuration
/// (http endpoints render path/query/headers/body against the run context).
#[derive(Clone, Copy)]
pub struct RenderCx<'a> {
    pub expr: &'a Expr,
    pub ctx: &'a Value,
}

/// Arguments a pipeline step passes to a datasource call. Step-level
/// templates are rendered by the engine before the call. Cloneable so a
/// fallback chain can replay the same call against several datasources.
#[derive(Debug, Clone)]
pub enum DsArgs {
    /// http: the operation config lives in the datasource and is templated
    /// against the run context.
    None,
    /// postgres: ordered bind values for the query's declared parameters.
    Binds(Vec<Value>),
    /// llm: rendered chat messages plus step-level sampling overrides and
    /// the response format flag.
    Messages {
        messages: Vec<(String, String)>,
        overrides: LlmOverrides,
        json_mode: bool,
    },
    /// exec: rendered argv entries appended to the datasource's base argv.
    Exec(Vec<String>),
    /// plugin: named parameters rendered as a JSON object.
    Named(BTreeMap<String, String>),
}

#[async_trait]
pub trait Datasource: Send + Sync {
    /// `op` selects the named operation (query/endpoint name; empty for llm
    /// and exec, which carry a single operation per datasource).
    async fn call(&self, op: &str, args: DsArgs, cx: RenderCx<'_>) -> DsResult<Value>;

    /// Connectivity probe for `yambo doctor`: cheap, side-effect-free where
    /// possible. Returns a technical reason on failure.
    async fn check(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Map of datasource name → instance.
#[derive(Default)]
pub struct DsRegistry {
    map: HashMap<String, Arc<dyn Datasource>>,
}

impl DsRegistry {
    pub fn get(&self, name: &str) -> DsResult<Arc<dyn Datasource>> {
        self.map
            .get(name)
            .cloned()
            .ok_or_else(|| DsError::Other(format!("unknown datasource '{name}'")))
    }

    /// Dry-run registry: every spec datasource becomes a
    /// [`MockDatasource`] returning canned responses. Datasources without
    /// mocks fail every call — dry-run never touches external resources.
    pub fn build_mock(
        spec: &crate::spec::BotSpec,
        mocks: &crate::dryrun::DryRunMocks,
    ) -> DsRegistry {
        let mut map: HashMap<String, Arc<dyn Datasource>> = HashMap::new();
        for name in spec.datasources.keys() {
            let ops = mocks.for_datasource(name).cloned().unwrap_or_default();
            map.insert(
                name.clone(),
                Arc::new(MockDatasource::new(name.clone(), ops)),
            );
        }
        DsRegistry { map }
    }
}

/// Canned datasource for dry-run: returns the configured response per
/// operation. Named operations (query/endpoint) are matched by name;
/// anonymous calls (LLM and exec steps) use the special `default` entry.
pub struct MockDatasource {
    name: String,
    ops: BTreeMap<String, Value>,
}

impl MockDatasource {
    pub fn new(name: impl Into<String>, ops: BTreeMap<String, Value>) -> Self {
        Self { name: name.into(), ops }
    }
}

#[async_trait]
impl Datasource for MockDatasource {
    async fn call(&self, op: &str, _args: DsArgs, _cx: RenderCx<'_>) -> DsResult<Value> {
        let key = if op.is_empty() { "default" } else { op };
        match self.ops.get(key) {
            Some(v) => Ok(v.clone()),
            None if op.is_empty() => Err(DsError::Other(format!(
                "dry-run: datasource '{}' has no mock for the anonymous call — add a 'default' entry",
                self.name
            ))),
            None => Err(DsError::Other(format!(
                "dry-run: datasource '{}' has no mock for operation '{}'",
                self.name, op
            ))),
        }
    }
}

/// Build the registry from a validated spec. Postgres pools connect lazily so
/// a temporarily unreachable database does not prevent startup.
pub fn build_registry(
    spec: &crate::spec::BotSpec,
    metrics: Arc<crate::metrics::MetricsRegistry>,
) -> Result<DsRegistry, String> {
    let _ = &metrics; // consumed by the llm datasource only
    #[allow(unused_mut)]
    let mut map: HashMap<String, Arc<dyn Datasource>> = HashMap::new();
    for (name, ds) in &spec.datasources {
        let instance: Arc<dyn Datasource> = match ds {
            #[cfg(feature = "postgres")]
            DatasourceSpec::Postgres(cfg) => {
                Arc::new(postgres::Postgres::connect(cfg).map_err(|e| {
                    format!("datasource '{name}' (postgres): {e}")
                })?)
            }
            #[cfg(not(feature = "postgres"))]
            DatasourceSpec::Postgres(_) => return Err(not_compiled(name, "postgres")),
            #[cfg(feature = "mysql")]
            DatasourceSpec::Mysql(cfg) => {
                Arc::new(mysql::Mysql::connect(cfg).map_err(|e| {
                    format!("datasource '{name}' (mysql): {e}")
                })?)
            }
            #[cfg(not(feature = "mysql"))]
            DatasourceSpec::Mysql(_) => return Err(not_compiled(name, "mysql")),
            #[cfg(feature = "sqlite")]
            DatasourceSpec::Sqlite(cfg) => {
                Arc::new(sqlite::Sqlite::connect(cfg).map_err(|e| {
                    format!("datasource '{name}' (sqlite): {e}")
                })?)
            }
            #[cfg(not(feature = "sqlite"))]
            DatasourceSpec::Sqlite(_) => return Err(not_compiled(name, "sqlite")),
            #[cfg(feature = "clickhouse")]
            DatasourceSpec::Clickhouse(cfg) => {
                Arc::new(clickhouse::Clickhouse::connect(cfg).map_err(|e| {
                    format!("datasource '{name}' (clickhouse): {e}")
                })?)
            }
            #[cfg(not(feature = "clickhouse"))]
            DatasourceSpec::Clickhouse(_) => return Err(not_compiled(name, "clickhouse")),
            #[cfg(feature = "plugin")]
            DatasourceSpec::Plugin(cfg) => {
                let definition = cfg.resolve(&spec.plugins).ok_or_else(|| {
                    format!(
                        "datasource '{name}' (plugin): no plugin definition — set 'plugin' to a \
                         name from the 'plugins:' registry or give an inline 'command'"
                    )
                })?;
                Arc::new(plugin::Plugin::spawn(&definition, cfg.actions.clone()).map_err(|e| {
                    format!("datasource '{name}' (plugin): {e}")
                })?)
            }
            #[cfg(not(feature = "plugin"))]
            DatasourceSpec::Plugin(_) => return Err(not_compiled(name, "plugin")),
            #[cfg(feature = "redis")]
            DatasourceSpec::Redis(cfg) => Arc::new(
                crate::ds::redis::Redis::new(cfg)
                    .map_err(|e| format!("datasource '{name}' (redis): {e}"))?,
            ),
            #[cfg(not(feature = "redis"))]
            DatasourceSpec::Redis(_) => return Err(not_compiled(name, "redis")),
            #[cfg(feature = "s3")]
            DatasourceSpec::S3(cfg) => Arc::new(crate::ds::s3::S3::connect(cfg).map_err(|e| {
                format!("datasource '{name}' (s3): {e}")
            })?),
            #[cfg(not(feature = "s3"))]
            DatasourceSpec::S3(_) => return Err(not_compiled(name, "s3")),
            #[cfg(feature = "http")]
            DatasourceSpec::Http(cfg) => Arc::new(http::Http::new(cfg)),
            #[cfg(not(feature = "http"))]
            DatasourceSpec::Http(_) => return Err(not_compiled(name, "http")),
            #[cfg(feature = "llm")]
            DatasourceSpec::Llm(cfg) => {
                Arc::new(llm::Llm::new(cfg, metrics.clone(), name.clone()))
            }
            #[cfg(not(feature = "llm"))]
            DatasourceSpec::Llm(_) => return Err(not_compiled(name, "llm")),
            #[cfg(feature = "exec")]
            DatasourceSpec::Exec(cfg) => Arc::new(exec::Exec::new(cfg)),
            #[cfg(not(feature = "exec"))]
            DatasourceSpec::Exec(_) => return Err(not_compiled(name, "exec")),
            #[cfg(feature = "file")]
            DatasourceSpec::File(cfg) => Arc::new(file::File::new(cfg)),
            #[cfg(not(feature = "file"))]
            DatasourceSpec::File(_) => return Err(not_compiled(name, "file")),
            #[cfg(feature = "prometheus")]
            DatasourceSpec::Prometheus(cfg) => Arc::new(prometheus::Prometheus::new(cfg)),
            #[cfg(not(feature = "prometheus"))]
            DatasourceSpec::Prometheus(_) => return Err(not_compiled(name, "prometheus")),
            #[cfg(feature = "influxdb")]
            DatasourceSpec::Influxdb(cfg) => Arc::new(influxdb::Influxdb::new(cfg)),
            #[cfg(not(feature = "influxdb"))]
            DatasourceSpec::Influxdb(_) => return Err(not_compiled(name, "influxdb")),
            #[cfg(feature = "vector")]
            DatasourceSpec::Vector(cfg) => Arc::new(vector::Vector::new(cfg)),
            #[cfg(not(feature = "vector"))]
            DatasourceSpec::Vector(_) => return Err(not_compiled(name, "vector")),
            #[cfg(feature = "smtp")]
            DatasourceSpec::Smtp(cfg) => Arc::new(
                smtp::Smtp::new(cfg).map_err(|e| format!("datasource '{name}' (smtp): {e}"))?,
            ),
            #[cfg(not(feature = "smtp"))]
            DatasourceSpec::Smtp(_) => return Err(not_compiled(name, "smtp")),
            #[cfg(feature = "imap")]
            DatasourceSpec::Imap(cfg) => Arc::new(imap::Imap::new(cfg)),
            #[cfg(not(feature = "imap"))]
            DatasourceSpec::Imap(_) => return Err(not_compiled(name, "imap")),
            #[cfg(feature = "vault")]
            DatasourceSpec::Vault(cfg) => Arc::new(vault::Vault::new(cfg)),
            #[cfg(not(feature = "vault"))]
            DatasourceSpec::Vault(_) => return Err(not_compiled(name, "vault")),
        };
        #[allow(unreachable_code)] // every arm diverges without any feature
        map.insert(name.clone(), instance);
    }
    Ok(DsRegistry { map })
}

/// A datasource type that this build does not include.
#[allow(dead_code)] // used by the `not(feature = ...)` arms only
fn not_compiled(name: &str, kind: &str) -> String {
    format!("datasource '{name}' ({kind}): type is not compiled in — enable the '{kind}' feature")
}

/// Render one template string with a context label for error messages.
#[allow(dead_code)] // used by some feature combinations
pub(crate) fn render_str(cx: &RenderCx<'_>, what: &str, template: &str) -> DsResult<String> {
    cx.expr
        .render(template, cx.ctx)
        .map_err(|e| DsError::Other(format!("{what}: {e}")))
}

/// Render string leaves of a JSON body recursively.
#[allow(dead_code)] // used by some feature combinations
pub(crate) fn render_body(cx: &RenderCx<'_>, what: &str, body: &Value) -> DsResult<Value> {
    Ok(match body {
        Value::String(s) => Value::String(render_str(cx, what, s)?),
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(render_body(cx, what, item)?);
            }
            Value::Array(out)
        }
        Value::Object(map) => {
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, v) in map {
                out.insert(k.clone(), render_body(cx, what, v)?);
            }
            Value::Object(out)
        }
        other => other.clone(),
    })
}

/// Hard ceiling for one response body (HTTP replies, object downloads,
/// exec output). A timeout bounds how long a call may take, not how much
/// it may allocate: without a cap a single hostile or broken endpoint
/// can exhaust the process memory under concurrent pipelines.
pub const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

/// Read a response body, cutting off as soon as `limit` is exceeded.
/// `what` labels the caller in the error message.
///
/// Reads chunk by chunk through `Response::chunk` rather than
/// `bytes_stream`: the stream API needs reqwest's `stream` feature, which
/// only some feature combinations pull in transitively — a minimal build
/// (`--no-default-features`) must compile as well.
#[allow(dead_code)] // used by some feature combinations
pub(crate) async fn read_body_capped(
    mut resp: reqwest::Response,
    limit: usize,
    what: &str,
) -> DsResult<Vec<u8>> {
    // Cheap rejection first: a declared length over the cap is never
    // downloaded at all.
    if let Some(len) = resp.content_length()
        && len > limit as u64
    {
        return Err(DsError::Other(format!(
            "{what}: response body is {len} bytes, over the {limit} byte limit"
        )));
    }
    let mut buf = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| DsError::Other(format!("{what}: body read failed: {e}")))?
    {
        if buf.len() + chunk.len() > limit {
            return Err(DsError::Other(format!(
                "{what}: response body exceeds the {limit} byte limit"
            )));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

pub(crate) fn truncate(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        let cut: String = s.chars().take(max_chars).collect();
        format!("{cut}…")
    }
}

/// Resolve an RFC 6901 JSON Pointer against a JSON value.
#[allow(dead_code)] // used by some feature combinations
pub(crate) fn json_pointer(root: &Value, pointer: &str) -> Result<Value, String> {
    if pointer.is_empty() {
        return Ok(root.clone());
    }
    let mut cur = root;
    for raw in pointer.trim_start_matches('/').split('/') {
        // Unescape per RFC 6901: ~1 → '/', ~0 → '~'.
        let token = raw.replace("~1", "/").replace("~0", "~");
        cur = match cur {
            Value::Object(map) => map
                .get(&token)
                .ok_or_else(|| format!("pointer '{pointer}': missing key '{token}'"))?,
            Value::Array(items) => {
                let idx: usize = token
                    .parse()
                    .map_err(|_| format!("pointer '{pointer}': invalid array index '{token}'"))?;
                items
                    .get(idx)
                    .ok_or_else(|| format!("pointer '{pointer}': index {idx} out of bounds"))?
            }
            _ => {
                return Err(format!(
                    "pointer '{pointer}': cannot resolve token '{token}' inside a scalar"
                ))
            }
        };
    }
    Ok(cur.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_pointer_walks_objects_and_arrays() {
        let v = serde_json::json!({"a": {"b": [10, {"c": "x"}]}});
        assert_eq!(json_pointer(&v, "a/b/0").unwrap(), serde_json::json!(10));
        assert_eq!(json_pointer(&v, "a/b/1/c").unwrap(), serde_json::json!("x"));
        assert_eq!(json_pointer(&v, "").unwrap(), v);
        assert!(json_pointer(&v, "a/missing").is_err());
        assert!(json_pointer(&v, "a/b/9").is_err());
    }

    #[test]
    fn json_pointer_unescapes() {
        let v = serde_json::json!({"a/b": 1, "c~d": 2});
        assert_eq!(json_pointer(&v, "a~1b").unwrap(), serde_json::json!(1));
        assert_eq!(json_pointer(&v, "c~0d").unwrap(), serde_json::json!(2));
    }

    #[tokio::test]
    async fn body_cap_cuts_off_early() {
        let app = axum::Router::new().route(
            "/big",
            axum::routing::get(|| async { "x".repeat(64) }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let resp = reqwest::get(format!("http://{addr}/big")).await.unwrap();
        let err = read_body_capped(resp, 16, "test").await.unwrap_err().to_string();
        assert!(err.contains("byte limit"), "unexpected error: {err}");

        let resp = reqwest::get(format!("http://{addr}/big")).await.unwrap();
        let body = read_body_capped(resp, 64, "test").await.unwrap();
        assert_eq!(body.len(), 64);
    }

    #[test]
    fn truncate_limits_length() {
        assert_eq!(truncate("hello", 10), "hello");
        assert_eq!(truncate("hello world", 5), "hello…");
    }
}
