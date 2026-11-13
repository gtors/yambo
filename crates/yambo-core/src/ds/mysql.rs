//! MySQL/MariaDB datasource: named queries with positional bind values.
//! Spec queries use `$1, $2, ...` placeholders (uniform across SQL
//! datasources); they are mechanically rewritten to MySQL `?` binds before
//! execution, preserving order.
//!
//! Security: SQL text comes from the spec only; step values are bound as
//! parameters, never interpolated into the SQL string.

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde_json::Value;
use sqlx::mysql::{MySqlPoolOptions, MySqlRow};
use sqlx::{Column, Row, TypeInfo};

use super::{Datasource, DsArgs, DsError, DsResult, RenderCx};
use crate::spec::ds::MysqlDs as MysqlConfig;

pub struct Mysql {
    pool: sqlx::MySqlPool,
    actions: BTreeMap<String, crate::spec::ds::QuerySpec>,
}

impl Mysql {
    pub fn connect(cfg: &MysqlConfig) -> Result<Self, String> {
        let pool = MySqlPoolOptions::new()
            .max_connections(cfg.pool.max)
            .acquire_timeout(cfg.timeout.0)
            .connect_lazy(&cfg.dsn)
            .map_err(|e| format!("invalid DSN: {e}"))?;
        Ok(Mysql { pool, actions: cfg.actions.clone() })
    }
}

/// Rewrite spec placeholders `$1..$N` (in order) to MySQL `?` binds. Only
/// dollar-digit sequences are touched; text between them is preserved.
fn rewrite_placeholders(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            // Skip string literals so `$1` inside quoted text stays intact.
            if let Some(close) = sql[i + 1..].find('\'') {
                let end = i + 1 + close + 1;
                out.push_str(&sql[i..end]);
                i = end;
                continue;
            }
        }
        if b == b'$' {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            if j > i + 1 {
                out.push('?');
                i = j;
                continue;
            }
        }
        // Copy one UTF-8 character.
        let ch_len = utf8_len(bytes[i]);
        out.push_str(&sql[i..i + ch_len]);
        i += ch_len;
    }
    out
}

fn utf8_len(b: u8) -> usize {
    if b < 0x80 {
        1
    } else if b >> 5 == 0b110 {
        2
    } else if b >> 4 == 0b1110 {
        3
    } else if b >> 3 == 0b11110 {
        4
    } else {
        1
    }
}

#[async_trait]
impl Datasource for Mysql {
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
                "mysql datasource expects bound parameter values".to_string(),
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
        let sql = rewrite_placeholders(&q.sql);
        let mut query = sqlx::query(&sql);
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
        // MySQL reports affected rows via execute(); SELECT row count is
        // what the spec exposes here (same convention as postgres).
        Ok(serde_json::json!({ "rows": out, "rows_affected": out.len() }))
    }
}

fn bind_param<'q>(
    query: sqlx::query::Query<'q, sqlx::MySql, sqlx::mysql::MySqlArguments>,
    value: &Value,
) -> sqlx::query::Query<'q, sqlx::MySql, sqlx::mysql::MySqlArguments> {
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
        other => query.bind(serde_json::to_string(other).unwrap_or_default()),
    }
}

fn row_to_json(row: &MySqlRow) -> Result<Value, String> {
    let mut map = serde_json::Map::with_capacity(row.columns().len());
    for (idx, col) in row.columns().iter().enumerate() {
        let v = decode_cell(row, idx, col.type_info().name())
            .map_err(|e| format!("column '{}': {e}", col.name()))?;
        map.insert(col.name().to_string(), v);
    }
    Ok(Value::Object(map))
}

fn decode_cell(row: &MySqlRow, idx: usize, type_name: &str) -> Result<Value, String> {
    let err = |e: sqlx::Error| format!("decode as {type_name}: {e}");
    Ok(match type_name {
        "NULL" => Value::Null,
        "TINY" | "SHORT" | "LONG" | "LONGLONG" | "INT24" => {
            Value::from(row.try_get::<i64, _>(idx).map_err(err)?)
        }
        "FLOAT" | "DOUBLE" => Value::from(row.try_get::<f64, _>(idx).map_err(err)?),
        "VARCHAR" | "VAR_STRING" | "STRING" | "TEXT" | "BLOB" => {
            Value::String(row.try_get::<String, _>(idx).map_err(err)?)
        }
        "NEWDECIMAL" | "DECIMAL" => {
            let d = row
                .try_get::<sqlx::types::BigDecimal, _>(idx)
                .map_err(err)?;
            Value::String(d.to_string())
        }
        // DATE/DATETIME/TIMESTAMP decode as their rust representations
        // through the generic Value path in sqlx when the json feature is on.
        _ => row
            .try_get::<Value, _>(idx)
            .or_else(|_| row.try_get::<String, _>(idx).map(Value::String))
            .map_err(err)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placeholders_are_rewritten_in_order() {
        assert_eq!(rewrite_placeholders("SELECT * FROM t WHERE a = $1"), "SELECT * FROM t WHERE a = ?");
        assert_eq!(
            rewrite_placeholders("INSERT INTO t (a, b) VALUES ($1, $2)"),
            "INSERT INTO t (a, b) VALUES (?, ?)"
        );
        // Text between placeholders preserved; string literals untouched.
        assert_eq!(
            rewrite_placeholders("SELECT '$1 stays' WHERE x = $2"),
            "SELECT '$1 stays' WHERE x = ?"
        );
        // A lone `$` without digits is kept as-is.
        assert_eq!(rewrite_placeholders("SELECT 'cost is $' AS note"), "SELECT 'cost is $' AS note");
    }

    #[test]
    fn utf8_is_preserved_during_rewrite() {
        assert_eq!(rewrite_placeholders("SELECT 'привет $1' WHERE x = $2"), "SELECT 'привет $1' WHERE x = ?");
    }
}
