//! Prometheus datasource: instant and range queries over the HTTP API.

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde_json::Value;

use super::{render_str, truncate, Datasource, DsArgs, DsError, DsResult, RenderCx};
use crate::spec::ds::{PrometheusAction, PrometheusDs as PrometheusConfig};

pub struct Prometheus {
    client: reqwest::Client,
    url: String,
    username: Option<String>,
    password: Option<String>,
    actions: BTreeMap<String, PrometheusAction>,
}

impl Prometheus {
    pub fn new(cfg: &PrometheusConfig) -> Self {
        let client = reqwest::Client::builder()
            .timeout(cfg.timeout.0)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Prometheus {
            client,
            url: cfg.url.trim_end_matches('/').to_string(),
            username: cfg.username.clone(),
            password: cfg.password.clone(),
            actions: cfg.actions.clone(),
        }
    }

    fn request(&self, path: &str) -> reqwest::RequestBuilder {
        let req = self.client.get(format!("{}{path}", self.url));
        match (&self.username, &self.password) {
            (Some(u), Some(p)) => req.basic_auth(u, Some(p)),
            _ => req,
        }
    }
}

#[async_trait]
impl Datasource for Prometheus {
    async fn check(&self) -> Result<(), String> {
        // Any HTTP answer counts as reachable.
        let resp = self
            .request("/api/v1/status/buildinfo")
            .send()
            .await
            .map_err(|e| format!("prometheus unreachable: {e}"))?;
        tracing::debug!(status = resp.status().as_u16(), "prometheus reachable");
        Ok(())
    }

    async fn call(&self, op: &str, _args: DsArgs, cx: RenderCx<'_>) -> DsResult<Value> {
        let Some(action) = self.actions.get(op) else {
            return Err(DsError::Other(format!("unknown action '{op}'")));
        };
        let query = render_str(&cx, &format!("prometheus action '{op}' query"), &action.query)?;
        let start = opt_render(&cx, op, "start", action.start.as_deref())?;
        let end = opt_render(&cx, op, "end", action.end.as_deref())?;

        let req = if let (Some(start), Some(end)) = (&start, &end) {
            let step = opt_render(&cx, op, "step", action.step.as_deref())?
                .unwrap_or_else(|| "60".to_string());
            self.request("/api/v1/query_range").query(&[
                ("query", query.as_str()),
                ("start", start.as_str()),
                ("end", end.as_str()),
                ("step", step.as_str()),
            ])
        } else {
            let time = opt_render(&cx, op, "time", action.time.as_deref())?;
            match time {
                Some(t) => self
                    .request("/api/v1/query")
                    .query(&[("query", query.as_str()), ("time", t.as_str())]),
                None => self.request("/api/v1/query").query(&[("query", query.as_str())]),
            }
        };
        let resp = req
            .send()
            .await
            .map_err(|e| DsError::Other(format!("action '{op}': request failed: {e}")))?;
        let status = resp.status().as_u16();
        let bytes = super::read_body_capped(
            resp,
            super::MAX_RESPONSE_BYTES,
            &format!("action '{op}'"),
        )
        .await?;
        let body = String::from_utf8_lossy(&bytes).into_owned();
        if status >= 400 {
            return Err(DsError::Other(format!(
                "action '{op}': prometheus returned HTTP {status}: {}",
                truncate(&body, 300)
            )));
        }
        let parsed: Value = serde_json::from_str(&body)
            .map_err(|e| DsError::Other(format!("action '{op}': invalid JSON: {e}")))?;
        if parsed.get("status").and_then(Value::as_str) == Some("error") {
            return Err(DsError::Other(format!(
                "action '{op}': prometheus error: {}",
                parsed
                    .get("error")
                    .and_then(|e| e.get("error"))
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
            )));
        }
        // The interesting part is `data`; the envelope only adds noise.
        Ok(parsed.get("data").cloned().unwrap_or(parsed))
    }
}

/// Render an optional template field.
fn opt_render(
    cx: &RenderCx<'_>,
    op: &str,
    field: &str,
    template: Option<&str>,
) -> DsResult<Option<String>> {
    template
        .map(|t| render_str(cx, &format!("prometheus action '{op}' {field}"), t))
        .transpose()
}
