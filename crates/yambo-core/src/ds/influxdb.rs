//! InfluxDB v2 datasource: Flux queries over the HTTP API.
//!
//! The query endpoint answers with annotated CSV; the rows are returned as
//! a JSON array of objects (the first column of the CSV is the annotation
//! column and is dropped).

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde_json::{json, Value};

use super::{render_str, truncate, Datasource, DsArgs, DsError, DsResult, RenderCx};
use crate::spec::ds::{InfluxAction, InfluxDs as InfluxConfig};

pub struct Influxdb {
    client: reqwest::Client,
    url: String,
    token: Option<String>,
    org: Option<String>,
    actions: BTreeMap<String, InfluxAction>,
}

impl Influxdb {
    pub fn new(cfg: &InfluxConfig) -> Self {
        let client = reqwest::Client::builder()
            .timeout(cfg.timeout.0)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Influxdb {
            client,
            url: cfg.url.trim_end_matches('/').to_string(),
            token: cfg.token.clone(),
            org: cfg.org.clone(),
            actions: cfg.actions.clone(),
        }
    }
}

#[async_trait]
impl Datasource for Influxdb {
    async fn check(&self) -> Result<(), String> {
        let resp = self
            .client
            .get(format!("{}/ping", self.url))
            .send()
            .await
            .map_err(|e| format!("influxdb unreachable: {e}"))?;
        tracing::debug!(status = resp.status().as_u16(), "influxdb reachable");
        Ok(())
    }

    async fn call(&self, op: &str, _args: DsArgs, cx: RenderCx<'_>) -> DsResult<Value> {
        let Some(action) = self.actions.get(op) else {
            return Err(DsError::Other(format!("unknown action '{op}'")));
        };
        let query = render_str(&cx, &format!("influxdb action '{op}' query"), &action.query)?;

        let mut req = self.client.post(format!("{}/api/v2/query", self.url));
        if let Some(org) = &self.org {
            req = req.query(&[("org", org.as_str())]);
        }
        if let Some(token) = &self.token {
            req = req.header("Authorization", format!("Token {token}"));
        }
        let resp = req
            .header("Accept", "application/csv")
            .body(query)
            .send()
            .await
            .map_err(|e| DsError::Other(format!("action '{op}': request failed: {e}")))?;
        let status = resp.status().as_u16();
        let body = resp
            .text()
            .await
            .map_err(|e| DsError::Other(format!("action '{op}': body read failed: {e}")))?;
        if status >= 400 {
            return Err(DsError::Other(format!(
                "action '{op}': influxdb returned HTTP {status}: {}",
                truncate(&body, 300)
            )));
        }
        parse_csv(&body).map_err(|e| DsError::Other(format!("action '{op}': {e}")))
    }
}

/// Annotated CSV → JSON array of row objects.
///
/// InfluxDB answers with an annotation block first (`#datatype`, `#group`,
/// `#default` lines), then the real header line, then the data rows. The
/// first column is the annotation column and is dropped.
fn parse_csv(body: &str) -> Result<Value, String> {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .from_reader(body.as_bytes());
    let mut headers: Option<Vec<String>> = None;
    let mut rows = Vec::new();
    for record in reader.records() {
        let record = record.map_err(|e| e.to_string())?;
        if record.get(0).unwrap_or_default().starts_with('#') {
            continue; // annotation line
        }
        if headers.is_none() {
            headers = Some(record.iter().map(str::to_string).collect());
            continue;
        }
        let headers = headers.as_ref().expect("set above");
        let mut row = serde_json::Map::with_capacity(headers.len());
        for (i, name) in headers.iter().enumerate().skip(1) {
            row.insert(name.clone(), Value::String(record.get(i).unwrap_or_default().to_string()));
        }
        rows.push(Value::Object(row));
    }
    if headers.is_none() {
        return Err("influxdb returned no header row".to_string());
    }
    Ok(json!(rows))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn annotation_lines_are_not_rows() {
        let body = "#datatype,string,long,dateTime:RFC3339,double\n\
#group,false,false,false,false\n\
#default,_result,,,\n\
,result,table,_time,_value\n\
,,0,2026-01-01T00:00:00Z,1.5\n\
,,0,2026-01-01T00:01:00Z,2.5\n";
        let rows = parse_csv(body).unwrap();
        let rows = rows.as_array().unwrap();
        assert_eq!(rows.len(), 2, "annotation lines must not become rows: {rows:?}");
        assert_eq!(rows[0]["_time"], "2026-01-01T00:00:00Z");
        assert_eq!(rows[0]["_value"], "1.5");
        assert_eq!(rows[1]["_value"], "2.5");
        assert!(rows[0].get("long").is_none(), "columns must be keyed by name: {rows:?}");
    }

    #[test]
    fn a_body_without_a_header_is_an_error() {
        let err = parse_csv("#datatype,string\n#group,false\n").unwrap_err();
        assert!(err.contains("header"), "unexpected: {err}");
    }
}
