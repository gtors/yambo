//! Redis datasource: named commands with templated argument parts.
//!
//! Each operation is a single Redis command: the first part is the command
//! name (e.g. `GET`), the rest are its arguments. All parts are templates
//! rendered against the run context. Results are decoded: integers stay
//! numbers, bulk strings become text, arrays become JSON arrays.
//!
//! Security note: arguments are passed to Redis as separate protocol
//! arguments — no shell, no string concatenation into a command line.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use redis::aio::ConnectionManager;
use serde_json::Value;
use tokio::sync::OnceCell;

use super::{Datasource, DsArgs, DsError, DsResult, RenderCx};
use crate::spec::ds::RedisDs as RedisConfig;

pub struct Redis {
    client: redis::Client,
    actions: BTreeMap<String, Vec<String>>,
    /// Connection manager, opened on first use (build_registry is sync).
    /// Unlike a plain multiplexed connection it reconnects on its own, so a
    /// server restart or an idle TCP close does not brick the datasource
    /// until the bot restarts.
    connection: OnceCell<ConnectionManager>,
    timeout: Duration,
}

impl Redis {
    pub fn new(cfg: &RedisConfig) -> Result<Self, String> {
        // The URL may carry a password: never echo it — nor the underlying
        // parse error, which can quote it — into the error message.
        let client = redis::Client::open(cfg.url.as_str()).map_err(|_| {
            "invalid redis url: expected redis://[user:password@]host[:port][/db]"
                .to_string()
        })?;
        Ok(Redis {
            client,
            actions: cfg.actions.clone(),
            connection: OnceCell::new(),
            timeout: cfg.timeout.0,
        })
    }

    async fn connection(&self) -> Result<ConnectionManager, String> {
        self.connection
            .get_or_try_init(|| async {
                ConnectionManager::new(self.client.clone())
                    .await
                    .map_err(|e| format!("redis connect failed: {e}"))
            })
            .await
            .cloned()
    }
}

#[async_trait]
impl Datasource for Redis {
    async fn check(&self) -> Result<(), String> {
        let mut conn = self.connection().await?;
        let pong: String =
            tokio::time::timeout(self.timeout, redis::cmd("PING").query_async(&mut conn))
                .await
                .map_err(|_| {
                    format!(
                        "PING timed out after {}",
                        humantime::format_duration(self.timeout)
                    )
                })?
                .map_err(|e| format!("PING failed: {e}"))?;
        if pong == "PONG" {
            Ok(())
        } else {
            Err(format!("PING returned '{pong}' instead of PONG"))
        }
    }

    async fn call(&self, op: &str, args: DsArgs, cx: RenderCx<'_>) -> DsResult<Value> {
        if !matches!(args, DsArgs::None) {
            return Err(DsError::Other(
                "redis datasource templates its command parts against the run context; \
                 no step arguments are accepted"
                    .to_string(),
            ));
        }
        let Some(parts) = self.actions.get(op) else {
            return Err(DsError::Other(format!("unknown command '{op}'")));
        };
        let mut conn = self.connection().await.map_err(DsError::Other)?;

        let mut cmd = redis::cmd(
            parts
                .first()
                .map(String::as_str)
                .ok_or_else(|| DsError::Other(format!("command '{op}' has no parts")))?,
        );
        for part in parts.iter().skip(1) {
            let rendered = super::render_str(&cx, &format!("command '{op}' part"), part)?;
            cmd.arg(rendered);
        }
        let result: redis::Value = tokio::time::timeout(self.timeout, cmd.query_async(&mut conn))
            .await
            .map_err(|_| {
                DsError::Other(format!(
                    "command '{op}' timed out after {}",
                    humantime::format_duration(self.timeout)
                ))
            })?
            .map_err(|e| DsError::Other(format!("command '{op}' failed: {e}")))?;
        Ok(decode_redis(result))
    }
}

/// Decode a redis protocol value into JSON. Bulk strings stay strings —
/// structured data can be parsed in templates with `fromjson`.
fn decode_redis(value: redis::Value) -> Value {
    match value {
        redis::Value::Nil => Value::Null,
        redis::Value::Int(i) => Value::from(i),
        redis::Value::BulkString(bytes) => {
            Value::String(String::from_utf8_lossy(&bytes).into_owned())
        }
        redis::Value::Array(items) => {
            Value::Array(items.into_iter().map(decode_redis).collect())
        }
        redis::Value::SimpleString(s) => Value::String(s),
        redis::Value::Okay => Value::String("OK".to_string()),
        redis::Value::Map(pairs) => {
            let mut map = serde_json::Map::new();
            for (k, v) in pairs {
                map.insert(decode_redis(k).to_string(), decode_redis(v));
            }
            Value::Object(map)
        }
        redis::Value::Set(items) => {
            Value::Array(items.into_iter().map(decode_redis).collect())
        }
        redis::Value::Double(f) => Value::from(f),
        redis::Value::Boolean(b) => Value::Bool(b),
        redis::Value::BigNumber(n) => Value::String(n.to_string()),
        redis::Value::VerbatimString { text, .. } => Value::String(text),
        redis::Value::Attribute { data, .. } => decode_redis(*data),
        other => Value::String(format!("{other:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::de::HumanDuration;

    fn config(url: &str) -> RedisConfig {
        RedisConfig {
            url: url.to_string(),
            timeout: HumanDuration::new(Duration::from_secs(1)),
            actions: BTreeMap::from([(
                "get".to_string(),
                vec!["GET".to_string(), "k".to_string()],
            )]),
        }
    }

    #[test]
    fn an_unparsable_url_is_an_error_not_a_panic() {
        // Regression: the constructor used to `expect` a parsable URL, so a
        // spec that passed validation crashed the process at startup.
        let err = match Redis::new(&config("redis://host/notanumber")) {
            Err(e) => e,
            Ok(_) => panic!("an unparsable url must not build"),
        };
        assert!(err.contains("invalid redis url"), "unexpected error: {err}");
        // The message must not echo the URL (it may carry a password).
        assert!(!err.contains("notanumber"), "the url must not leak: {err}");
        // A well-formed URL builds without connecting.
        assert!(Redis::new(&config("redis://127.0.0.1:6379/0")).is_ok());
    }
}