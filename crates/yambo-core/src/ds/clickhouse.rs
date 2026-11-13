//! ClickHouse datasource over the HTTP interface (port 8123 by default).
//!
//! Queries use ClickHouse server-side parameterized binds: `{name:Type}`
//! embedded in the SQL text. The engine renders each named value as a
//! string and the datasource passes them as `param_{name}` query
//! parameters. Responses use `JSONEachRow` — each result row arrives as a
//! JSON object per line, no manual type decoding needed.
//!
//! Security: SQL text comes from the spec only; step values travel as
//! server-side bind parameters, never interpolated into the SQL string.

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde_json::Value;

use super::{Datasource, DsArgs, DsError, DsResult, RenderCx};
use crate::spec::ds::ClickhouseDs as ClickhouseConfig;

pub struct Clickhouse {
    client: reqwest::Client,
    base_url: String,
    database: Option<String>,
    user: Option<String>,
    password: Option<String>,
    actions: BTreeMap<String, crate::spec::ds::QuerySpec>,
}

impl Clickhouse {
    pub fn connect(cfg: &ClickhouseConfig) -> Result<Self, String> {
        let base = reqwest::Url::parse(&cfg.url)
            .map_err(|e| format!("invalid url '{}': {e}", cfg.url))?
            .to_string();
        let base = base.trim_end_matches('/').to_string();
        // `timeout` is the request-level safety net: a slow query must
        // not hold the connection for the whole pipeline budget.
        let client = reqwest::Client::builder()
            .timeout(cfg.timeout.0)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Ok(Clickhouse {
            client,
            base_url: base,
            database: cfg.database.clone(),
            user: cfg.user.clone(),
            password: cfg.password.clone(),
            actions: cfg.actions.clone(),
        })
    }

    async fn execute(
        &self,
        sql: &str,
        named_params: &BTreeMap<String, String>,
        what: &str,
    ) -> DsResult<Vec<Value>> {
        let mut url = reqwest::Url::parse(&format!("{}/", self.base_url))
            .map_err(|e| DsError::Other(format!("invalid base url: {e}")))?;
        url.query_pairs_mut()
            .append_pair("default_format", "JSONEachRow");
        if let Some(db) = &self.database {
            url.query_pairs_mut().append_pair("database", db);
        }
        for (name, value) in named_params {
            url.query_pairs_mut().append_pair(&format!("param_{name}"), value);
        }

        let mut req = self.client.post(url).body(sql.to_string());
        if let Some(user) = &self.user {
            req = req.header("X-ClickHouse-User", user);
        }
        if let Some(pass) = &self.password {
            req = req.header("X-ClickHouse-Key", pass);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| DsError::Other(format!("{what}: request failed: {e}")))?;

        let status = resp.status();
        let bytes = super::read_body_capped(resp, super::MAX_RESPONSE_BYTES, what).await?;
        let body = String::from_utf8_lossy(&bytes).into_owned();

        if !status.is_success() {
            return Err(DsError::Other(format!(
                "{what}: HTTP {}: {}",
                status.as_u16(),
                super::truncate(&body, 300)
            )));
        }

        // JSONEachRow: one JSON object per line.
        let mut rows = Vec::new();
        for line in body.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let v: Value = serde_json::from_str(line).map_err(|e| {
                DsError::Other(format!("{what}: invalid JSONEachRow line: {e}"))
            })?;
            rows.push(v);
        }
        Ok(rows)
    }
}

#[async_trait]
impl Datasource for Clickhouse {
    async fn check(&self) -> Result<(), String> {
        let params = BTreeMap::new();
        self.execute("SELECT 1", &params, "check")
            .await
            .map(|_| ())
            .map_err(|e| format!("SELECT 1 failed: {e}"))
    }

    async fn call(&self, op: &str, args: DsArgs, _cx: RenderCx<'_>) -> DsResult<Value> {
        let DsArgs::Binds(binds) = args else {
            return Err(DsError::Other(
                "clickhouse datasource expects bound parameter values".to_string(),
            ));
        };
        let Some(q) = self.actions.get(op) else {
            return Err(DsError::Other(format!("unknown query '{op}'")));
        };
        if binds.len() != q.params.len() {
            return Err(DsError::Other(format!(
                "query '{op}' expects {} parameter(s), got {}",
                q.params.len(),
                binds.len()
            )));
        }
        // Zip the declared parameter names with the rendered values.
        let named: BTreeMap<String, String> = q
            .params
            .iter()
            .zip(binds.iter())
            .filter_map(|(name, v)| {
                v.as_str().map(|s| (name.clone(), s.to_string()))
            })
            .collect();
        let rows = self.execute(&q.sql, &named, &format!("query '{op}'")).await?;
        // For SELECT statements rows_affected equals the returned row count;
        // mutations (INSERT/ALTER) return zero rows here.
        Ok(serde_json::json!({ "rows": rows, "rows_affected": rows.len() }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::ds::QuerySpec;
    use serde_json::json;
    use std::collections::BTreeMap;

    fn config(base_url: &str) -> ClickhouseConfig {
        let mut queries = BTreeMap::new();
        queries.insert(
            "events_by_day".to_string(),
            QuerySpec {
                sql: "SELECT day, count() AS cnt FROM events WHERE day >= {from:Date} GROUP BY day ORDER BY day".to_string(),
                params: vec!["from".to_string()],
                cache: None,
            },
        );
        queries.insert(
            "total".to_string(),
            QuerySpec {
                sql: "SELECT count() AS cnt FROM events".to_string(),
                params: vec![],
                cache: None,
            },
        );
        ClickhouseConfig {
            url: base_url.to_string(),
            database: Some("analytics".to_string()),
            user: Some("default".to_string()),
            password: Some("secret".to_string()),
            timeout: crate::spec::de::HumanDuration::new(std::time::Duration::from_secs(5)),
            actions: queries,
        }
    }

    /// A minimal ClickHouse HTTP mock: inspects the posted SQL and responds
    /// with canned JSONEachRow, asserting that bind params arrive as query
    /// parameters.
    async fn start_mock() -> String {
        use axum::extract::RawQuery;
        use axum::http::HeaderMap;

        async fn handler(RawQuery(query): RawQuery, headers: HeaderMap, body: String) -> axum::response::Response {
            // Auth headers must be present.
            assert_eq!(
                headers.get("X-ClickHouse-User").map(|v| v.to_str().unwrap()),
                Some("default")
            );
            let query = query.unwrap_or_default();
            let is_check = body.contains("SELECT 1");
            let has_param = query.contains("param_from=");
            let has_db = query.contains("database=analytics");

            let (status, payload) = if is_check {
                (200, r#"{"1":1}"#.to_string())
            } else if has_param && has_db {
                (200, r#"{"day":"2026-11-14","cnt":42}"#.to_string())
            } else if body.contains("count()") && !body.contains("WHERE") {
                (200, r#"{"cnt":5}"#.to_string())
            } else {
                (400, "missing params".to_string())
            };
            axum::response::Response::builder()
                .status(status)
                .header("content-type", "application/json")
                .body(axum::body::Body::from(payload))
                .unwrap()
        }

        let app = axum::Router::new().route("/", axum::routing::post(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn query_with_named_binds_over_mock() {
        let base = start_mock().await;
        let ds = Clickhouse::connect(&config(&base)).unwrap();
        assert!(ds.check().await.is_ok());

        let expr = crate::expr::Expr::new();
        let ctx = json!({});
        let out = ds
            .call(
                "events_by_day",
                DsArgs::Binds(vec![json!("2026-11-14")]),
                RenderCx { expr: &expr, ctx: &ctx },
            )
            .await
            .unwrap();
        assert_eq!(out["rows"][0]["day"], "2026-11-14");
        assert_eq!(out["rows"][0]["cnt"], 42);
        assert_eq!(out["rows_affected"], 1);
    }

    #[tokio::test]
    async fn no_param_query() {
        let base = start_mock().await;
        let ds = Clickhouse::connect(&config(&base)).unwrap();
        let expr = crate::expr::Expr::new();
        let ctx = json!({});
        let out = ds
            .call("total", DsArgs::Binds(vec![]), RenderCx { expr: &expr, ctx: &ctx })
            .await
            .unwrap();
        assert_eq!(out["rows"][0]["cnt"], 5);
    }

    #[tokio::test]
    async fn check_probe() {
        let base = start_mock().await;
        let ds = Clickhouse::connect(&config(&base)).unwrap();
        assert!(ds.check().await.is_ok());
    }
}
