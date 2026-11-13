//! Postgres datasource: named runtime queries with positional bind values.
//!
//! Security: SQL text comes from the spec only; step values are bound as
//! parameters (`$1, $2, ...`), never interpolated into the SQL string.

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde_json::Value;
use sqlx::postgres::{PgPoolOptions, PgRow};
use sqlx::{Column, Row, TypeInfo};

use super::{Datasource, DsArgs, DsError, DsResult, RenderCx};
use crate::spec::ds::PostgresDs as PostgresConfig;

pub struct Postgres {
    pool: sqlx::PgPool,
    actions: BTreeMap<String, crate::spec::ds::QuerySpec>,
}

impl Postgres {
    pub fn connect(cfg: &PostgresConfig) -> Result<Self, String> {
        let pool = PgPoolOptions::new()
            .max_connections(cfg.pool.max)
            .acquire_timeout(cfg.timeout.0)
            .connect_lazy(&cfg.dsn)
            .map_err(|e| format!("invalid DSN: {e}"))?;
        Ok(Postgres { pool, actions: cfg.actions.clone() })
    }
}

#[async_trait]
impl Datasource for Postgres {
    async fn check(&self) -> Result<(), String> {
        sqlx::query("SELECT 1")
            .execute(&self.pool)
            .await
            .map(|_| ())
            .map_err(|e| format!("SELECT 1 failed: {e}"))
    }

    async fn call(&self, op: &str, args: DsArgs, _cx: RenderCx<'_>) -> DsResult<Value> {
        let DsArgs::Binds(params) = args else {
            return Err(DsError::Other(
                "postgres datasource expects bound parameter values".to_string(),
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
        let rows = query
            .fetch_all(&self.pool)
            .await
            .map_err(|e| DsError::Other(format!("query '{op}' failed: {e}")))?;
        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            out.push(row_to_json(row).map_err(|e| {
                DsError::Other(format!("query '{op}': {e}"))
            })?);
        }
        // For SELECT statements `rows_affected` equals the number of rows
        // returned; DML statements return zero rows here.
        Ok(serde_json::json!({ "rows": out, "rows_affected": out.len() }))
    }
}

fn bind_param<'q>(
    query: sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>,
    value: &Value,
) -> sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments> {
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
        // (e.g. `$1::jsonb`).
        other => query.bind(serde_json::to_string(other).unwrap_or_default()),
    }
}

fn row_to_json(row: &PgRow) -> Result<Value, String> {
    let mut map = serde_json::Map::with_capacity(row.columns().len());
    for (idx, col) in row.columns().iter().enumerate() {
        let v = decode_cell(row, idx, col.type_info().name())
            .map_err(|e| format!("column '{}': {e}", col.name()))?;
        map.insert(col.name().to_string(), v);
    }
    Ok(Value::Object(map))
}

fn decode_cell(row: &PgRow, idx: usize, type_name: &str) -> Result<Value, String> {
    let err = |e: sqlx::Error| format!("decode as {type_name}: {e}");
    Ok(match type_name {
        "BOOL" => Value::Bool(row.try_get(idx).map_err(err)?),
        "INT2" => Value::from(row.try_get::<i16, _>(idx).map_err(err)?),
        "INT4" => Value::from(row.try_get::<i32, _>(idx).map_err(err)?),
        "INT8" => Value::from(row.try_get::<i64, _>(idx).map_err(err)?),
        "FLOAT4" => Value::from(row.try_get::<f32, _>(idx).map_err(err)?),
        "FLOAT8" => Value::from(row.try_get::<f64, _>(idx).map_err(err)?),
        "TEXT" | "VARCHAR" | "NAME" | "BPCHAR" | "CHAR" => {
            Value::String(row.try_get::<String, _>(idx).map_err(err)?)
        }
        "JSON" | "JSONB" => row.try_get::<Value, _>(idx).map_err(err)?,
        "TIMESTAMPTZ" | "TIMESTAMP" => {
            let t = row
                .try_get::<sqlx::types::time::PrimitiveDateTime, _>(idx)
                .map_err(err)?;
            Value::String(format_rfc3339(t.assume_utc()))
        }
        "DATE" => {
            let d = row.try_get::<sqlx::types::time::Date, _>(idx).map_err(err)?;
            Value::String(d.to_string())
        }
        "UUID" => Value::String(row.try_get::<sqlx::types::Uuid, _>(idx).map_err(err)?.to_string()),
        "NUMERIC" => {
            let d = row
                .try_get::<sqlx::types::BigDecimal, _>(idx)
                .map_err(err)?;
            Value::String(d.to_string())
        }
        // Best effort fallback for less common column types.
        _ => row
            .try_get::<Value, _>(idx)
            .or_else(|_| row.try_get::<String, _>(idx).map(Value::String))
            .map_err(err)?,
    })
}

fn format_rfc3339(t: sqlx::types::time::OffsetDateTime) -> String {
    // The sqlx "time" feature does not enable the time crate's formatting
    // feature, so the RFC 3339 rendering is produced manually.
    if t.nanosecond() == 0 {
        format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
            t.year(),
            u8::from(t.month()),
            t.day(),
            t.hour(),
            t.minute(),
            t.second()
        )
    } else {
        format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:09}Z",
            t.year(),
            u8::from(t.month()),
            t.day(),
            t.hour(),
            t.minute(),
            t.second(),
            t.nanosecond()
        )
    }
}
