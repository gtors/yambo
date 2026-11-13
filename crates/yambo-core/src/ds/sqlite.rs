//! SQLite datasource: named queries with positional bind values. Same
//! operation shape as the postgres datasource; SQLite type system is
//! narrower (NULL/INTEGER/REAL/TEXT/BLOB).
//!
//! Security: SQL text comes from the spec only; step values are bound as
//! parameters (`$1, $2, ...`), never interpolated into the SQL string.

use std::collections::BTreeMap;
use std::path::Path;

use async_trait::async_trait;
use serde_json::Value;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions, SqliteRow};
use sqlx::{Column, Row, TypeInfo};

use super::{Datasource, DsArgs, DsError, DsResult, RenderCx};
use crate::spec::ds::SqliteDs as SqliteConfig;

pub struct Sqlite {
    pool: sqlx::SqlitePool,
    actions: BTreeMap<String, crate::spec::ds::QuerySpec>,
    timeout: std::time::Duration,
}

impl Sqlite {
    pub fn connect(cfg: &SqliteConfig) -> Result<Self, String> {
        if cfg.path.trim().is_empty() {
            return Err("path must not be empty".to_string());
        }
        // `:memory:` hands every pooled connection its own private
        // database: with five connections a write on one is invisible to
        // the next query. Pin the pool to a single connection instead.
        let in_memory = cfg.path.trim() == ":memory:";
        let options = if in_memory {
            SqliteConnectOptions::new().in_memory(true)
        } else {
            // create_if_missing keeps the ergonomics of the persistence
            // store: a typo'd path yields an obviously-empty database on
            // first query instead of a startup failure.
            SqliteConnectOptions::new()
                .filename(Path::new(&cfg.path))
                .create_if_missing(true)
        };
        let pool = SqlitePoolOptions::new()
            .max_connections(if in_memory { 1 } else { 5 })
            .acquire_timeout(cfg.timeout.0)
            .connect_lazy_with(options);
        Ok(Sqlite {
            pool,
            actions: cfg.actions.clone(),
            timeout: cfg.timeout.0,
        })
    }
}

#[async_trait]
impl Datasource for Sqlite {
    async fn check(&self) -> Result<(), String> {
        tokio::time::timeout(self.timeout, sqlx::query("SELECT 1").execute(&self.pool))
            .await
            .map_err(|_| {
                format!(
                    "SELECT 1 timed out after {}",
                    humantime::format_duration(self.timeout)
                )
            })?
            .map(|_| ())
            .map_err(|e| format!("SELECT 1 failed: {e}"))
    }

    async fn call(&self, op: &str, args: DsArgs, _cx: RenderCx<'_>) -> DsResult<Value> {
        let DsArgs::Binds(params) = args else {
            return Err(DsError::Other(
                "sqlite datasource expects bound parameter values".to_string(),
            ));
        };
        let Some(q) = self.actions.get(op) else {
            return Err(DsError::Other(format!("unknown query '{op}'")));
        };
        if params.len() != q.params.len() {
            return Err(DsError::Other(format!(
                "query '{op}' expects {} parameter(s), got {}",
                q.params.len(),
                params.len()
            )));
        }
        let mut query = sqlx::query(&q.sql);
        for p in &params {
            query = bind_param(query, p);
        }
        let rows = tokio::time::timeout(self.timeout, query.fetch_all(&self.pool))
            .await
            .map_err(|_| {
                DsError::Other(format!(
                    "query '{op}' timed out after {}",
                    humantime::format_duration(self.timeout)
                ))
            })?
            .map_err(|e| DsError::Other(format!("query '{op}' failed: {e}")))?;
        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            out.push(row_to_json(row).map_err(|e| {
                DsError::Other(format!("query '{op}': {e}"))
            })?);
        }
        Ok(serde_json::json!({ "rows": out, "rows_affected": out.len() }))
    }
}

fn bind_param<'q>(
    query: sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments<'q>>,
    value: &Value,
) -> sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments<'q>> {
    match value {
        Value::Null => query.bind(Option::<String>::None),
        Value::Bool(b) => query.bind(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                query.bind(i)
            } else {
                query.bind(n.as_f64().unwrap_or_default())
            }
        }
        Value::String(s) => query.bind(s.clone()),
        // Arrays/objects travel as JSON text; cast in SQL when needed
        // (e.g. `$1::jsonb` has no sqlite equivalent — use `json($1)`).
        other => query.bind(serde_json::to_string(other).unwrap_or_default()),
    }
}

fn row_to_json(row: &SqliteRow) -> Result<Value, String> {
    let mut map = serde_json::Map::with_capacity(row.columns().len());
    for (idx, col) in row.columns().iter().enumerate() {
        let v = decode_cell(row, idx, col.type_info().name())
            .map_err(|e| format!("column '{}': {e}", col.name()))?;
        map.insert(col.name().to_string(), v);
    }
    Ok(Value::Object(map))
}

fn decode_cell(row: &SqliteRow, idx: usize, type_name: &str) -> Result<Value, String> {
    let err = |e: sqlx::Error| format!("decode as {type_name}: {e}");
    Ok(match type_name {
        "NULL" => {
            // SQLite is dynamically typed: the declared type of computed
            // columns (e.g. count(*)) is NULL while the runtime value is an
            // integer/string. Decode by the runtime value.
            if let Ok(v) = row.try_get::<i64, _>(idx) {
                Value::from(v)
            } else if let Ok(v) = row.try_get::<f64, _>(idx) {
                Value::from(v)
            } else if let Ok(v) = row.try_get::<String, _>(idx) {
                Value::String(v)
            } else {
                Value::Null
            }
        }
        "INTEGER" => Value::from(row.try_get::<i64, _>(idx).map_err(err)?),
        "REAL" => Value::from(row.try_get::<f64, _>(idx).map_err(err)?),
        "TEXT" => Value::String(row.try_get::<String, _>(idx).map_err(err)?),
        "BLOB" => {
            let bytes: Vec<u8> = row.try_get(idx).map_err(err)?;
            Value::String(String::from_utf8_lossy(&bytes).into_owned())
        }
        // BOOLEAN/DATE/DATETIME affinity names appear as INTEGER/TEXT with
        // sqlite; the fallback covers any exotic declared types.
        _ => row
            .try_get::<Value, _>(idx)
            .or_else(|_| row.try_get::<String, _>(idx).map(Value::String))
            .map_err(err)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::ds::QuerySpec;
    use std::time::Duration;
    use serde_json::json;
    use std::collections::BTreeMap;

    fn config(path: &str) -> SqliteConfig {
        let mut queries = BTreeMap::new();
        queries.insert(
            "by_name".to_string(),
            QuerySpec {
                sql: "SELECT id, name FROM users WHERE name = $1".to_string(),
                params: vec!["name".to_string()],
                cache: None,
            },
        );
        queries.insert(
            "count".to_string(),
            QuerySpec {
                sql: "SELECT count(*) AS cnt FROM users".to_string(),
                params: vec![],
                cache: None,
            },
        );
        SqliteConfig {
            path: path.to_string(),
            timeout: crate::spec::de::HumanDuration::new(Duration::from_secs(5)),
            actions: queries,
        }
    }

    #[tokio::test]
    async fn query_with_binds_and_rows() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("data.db");
        // Seed via a raw pool (datasource opens lazily and must see it).
        let seed = sqlx::SqlitePool::connect(&format!("sqlite://{}?mode=rwc", db.display()))
            .await
            .unwrap();
        sqlx::query("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
            .execute(&seed)
            .await
            .unwrap();
        sqlx::query("INSERT INTO users (name) VALUES ('ada'), ('grace')")
            .execute(&seed)
            .await
            .unwrap();
        seed.close().await;

        let ds = Sqlite::connect(&config(db.to_str().unwrap())).unwrap();
        assert!(ds.check().await.is_ok());

        let expr = crate::expr::Expr::new();
        let ctx = json!({});
        let out = ds
            .call(
                "by_name",
                DsArgs::Binds(vec![json!("ada")]),
                RenderCx { expr: &expr, ctx: &ctx },
            )
            .await
            .unwrap();
        assert_eq!(out["rows"][0]["name"], "ada");
        assert_eq!(out["rows_affected"], 1);

        let out = ds
            .call("count", DsArgs::Binds(vec![]), RenderCx { expr: &expr, ctx: &ctx })
            .await
            .unwrap();
        assert_eq!(out["rows"][0]["cnt"], 2);
    }

    #[tokio::test]
    async fn an_in_memory_database_is_shared_by_every_call() {
        // Regression: with a pool of five connections each query got its
        // own private `:memory:` database and the table "vanished".
        let mut queries = BTreeMap::new();
        queries.insert(
            "create".to_string(),
            QuerySpec {
                sql: "CREATE TABLE t (v INTEGER)".to_string(),
                params: vec![],
                cache: None,
            },
        );
        queries.insert(
            "insert".to_string(),
            QuerySpec {
                sql: "INSERT INTO t (v) VALUES ($1)".to_string(),
                params: vec!["v".to_string()],
                cache: None,
            },
        );
        queries.insert(
            "count".to_string(),
            QuerySpec {
                sql: "SELECT count(*) AS cnt FROM t".to_string(),
                params: vec![],
                cache: None,
            },
        );
        let cfg = SqliteConfig {
            path: ":memory:".to_string(),
            timeout: crate::spec::de::HumanDuration::new(Duration::from_secs(5)),
            actions: queries,
        };
        let ds = Sqlite::connect(&cfg).unwrap();
        let expr = crate::expr::Expr::new();
        let ctx = json!({});
        let cx = RenderCx { expr: &expr, ctx: &ctx };

        ds.call("create", DsArgs::Binds(vec![]), cx).await.unwrap();
        ds.call("insert", DsArgs::Binds(vec![json!(1)]), cx)
            .await
            .unwrap();
        let out = ds.call("count", DsArgs::Binds(vec![]), cx).await.unwrap();
        assert_eq!(out["rows"][0]["cnt"], 1);
    }

    #[tokio::test]
    async fn unknown_query_and_param_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let ds = Sqlite::connect(&config(dir.path().join("x.db").to_str().unwrap())).unwrap();
        let expr = crate::expr::Expr::new();
        let ctx = json!({});
        let err = ds
            .call("nope", DsArgs::Binds(vec![]), RenderCx { expr: &expr, ctx: &ctx })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("unknown query"), "unexpected: {err}");

        let err = ds
            .call(
                "by_name",
                DsArgs::Binds(vec![json!("a"), json!("b")]),
                RenderCx { expr: &expr, ctx: &ctx },
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("expects 1 parameter"), "unexpected: {err}");
    }
}
