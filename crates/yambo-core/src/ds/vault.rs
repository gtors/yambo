//! Vault datasource: read secrets from HashiCorp Vault KV v2 at runtime.
//!
//! The load-time secret source (`bot.secrets.vault`, `${secret.NAME}`)
//! expands secrets while the spec is loaded. This datasource reads secrets
//! *during* a run, so a rotated token is picked up without a restart.
//!
//! Security: the token never appears in logs or error messages, and the
//! secret value lands in `steps.<id>` — keep it out of the reply.

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde_json::Value;

use super::{render_str, truncate, Datasource, DsArgs, DsError, DsResult, RenderCx};
use crate::spec::ds::{VaultAction, VaultDs as VaultConfig};

pub struct Vault {
    client: reqwest::Client,
    url: String,
    token: String,
    mount: String,
    actions: BTreeMap<String, VaultAction>,
}

impl Vault {
    pub fn new(cfg: &VaultConfig) -> Self {
        let client = reqwest::Client::builder()
            .timeout(cfg.timeout.0)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Vault {
            client,
            url: cfg.url.trim_end_matches('/').to_string(),
            token: cfg.token.clone(),
            mount: cfg.mount.clone(),
            actions: cfg.actions.clone(),
        }
    }

    /// `GET {url}/v1/{mount}/data/{path}` → the KV v2 data map.
    async fn read(&self, path: &str) -> DsResult<Value> {
        let url = format!(
            "{}/v1/{}/data/{}",
            self.url,
            encode_segment(&self.mount),
            encode_path(path)?
        );
        let resp = self
            .client
            .get(&url)
            .header("X-Vault-Token", &self.token)
            .send()
            .await
            .map_err(|e| DsError::Other(format!("vault request failed: {e}")))?;
        let status = resp.status().as_u16();
        let bytes =
            super::read_body_capped(resp, super::MAX_RESPONSE_BYTES, "vault response").await?;
        if status >= 400 {
            let body = String::from_utf8_lossy(&bytes);
            return Err(DsError::Other(format!(
                "vault returned HTTP {status} for '{path}': {}",
                truncate(&body, 200)
            )));
        }
        let body: Value = serde_json::from_slice(&bytes)
            .map_err(|e| DsError::Other(format!("vault response is not valid JSON: {e}")))?;
        body.get("data")
            .and_then(|d| d.get("data"))
            .cloned()
            .ok_or_else(|| {
                DsError::Other(format!(
                    "vault response for '{path}' is missing data.data (KV v2 expected)"
                ))
            })
    }
}

#[async_trait]
impl Datasource for Vault {
    async fn check(&self) -> Result<(), String> {
        let resp = self
            .client
            .get(format!("{}/v1/sys/health", self.url))
            .header("X-Vault-Token", &self.token)
            .send()
            .await
            .map_err(|e| format!("vault unreachable: {e}"))?;
        tracing::debug!(status = resp.status().as_u16(), "vault reachable");
        Ok(())
    }

    async fn call(&self, op: &str, _args: DsArgs, cx: RenderCx<'_>) -> DsResult<Value> {
        let Some(action) = self.actions.get(op) else {
            return Err(DsError::Other(format!("unknown action '{op}'")));
        };
        let path = render_str(&cx, &format!("vault action '{op}' path"), &action.path)?;
        let data = self.read(&path).await?;
        match &action.key {
            Some(key_tpl) => {
                let key = render_str(&cx, &format!("vault action '{op}' key"), key_tpl)?;
                match data.get(&key) {
                    Some(v) => Ok(v.clone()),
                    None => Err(DsError::Other(format!(
                        "vault path '{path}' has no key '{key}'"
                    ))),
                }
            }
            None => Ok(data),
        }
    }
}

/// Percent-encode a Vault path. `..`, `.` and empty segments are rejected:
/// the rendered path must not be able to walk out of the mount and read
/// another Vault path with the bot's token.
fn encode_path(path: &str) -> DsResult<String> {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        return Err(DsError::Other("vault path must not be empty".to_string()));
    }
    if trimmed.starts_with('/') {
        return Err(DsError::Other(format!(
            "vault path '{path}' must be relative to the mount"
        )));
    }
    let mut out = Vec::new();
    for segment in trimmed.split('/') {
        if matches!(segment, "" | "." | "..") {
            return Err(DsError::Other(format!(
                "vault path '{path}' contains an empty or relative segment"
            )));
        }
        out.push(encode_segment(segment));
    }
    Ok(out.join("/"))
}

/// Percent-encode everything outside the unreserved set, so a segment can
/// never introduce a `/`, a `?` or a `#` into the request URL.
fn encode_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(byte as char)
            }
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::Expr;

    #[test]
    fn traversal_is_rejected_and_segments_are_encoded() {
        for bad in [
            "../../sys/policies/acl",
            "a/../../b",
            "/abs/path",
            "a//b",
            "./x",
            "",
        ] {
            assert!(encode_path(bad).is_err(), "must reject '{bad}'");
        }
        assert_eq!(encode_path("myapp/db").unwrap(), "myapp/db");
        assert_eq!(encode_path("a b/c?d#e").unwrap(), "a%20b/c%3Fd%23e");
    }

    /// A minimal Vault KV v2 mock: checks the token header and answers with
    /// a canned secret.
    async fn start_mock() -> String {
        use axum::http::HeaderMap;

        async fn handler(
            axum::extract::Path(path): axum::extract::Path<String>,
            headers: HeaderMap,
        ) -> axum::response::Response {
            assert_eq!(
                headers.get("X-Vault-Token").map(|v| v.to_str().unwrap()),
                Some("root-token"),
                "the vault token must be sent"
            );
            let payload = format!(
                r#"{{"data":{{"data":{{"password":"s3cr3t-{path}"}},"metadata":{{}}}}}}"#
            );
            axum::response::Response::builder()
                .header("content-type", "application/json")
                .body(axum::body::Body::from(payload))
                .unwrap()
        }

        let app = axum::Router::new().route("/v1/{*path}", axum::routing::get(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        format!("http://{addr}")
    }

    fn config(url: &str) -> VaultConfig {
        VaultConfig {
            url: url.to_string(),
            token: "root-token".to_string(),
            mount: "secret".to_string(),
            timeout: crate::spec::de::HumanDuration::new(std::time::Duration::from_secs(5)),
            actions: BTreeMap::from([(
                "db".to_string(),
                VaultAction {
                    path: "myapp/db".to_string(),
                    key: Some("password".to_string()),
                },
            )]),
        }
    }

    #[tokio::test]
    async fn reads_a_secret_value() {
        let url = start_mock().await;
        let ds = Vault::new(&config(&url));
        let expr = Expr::new();
        let ctx = serde_json::json!({});
        let cx = RenderCx {
            expr: &expr,
            ctx: &ctx,
        };
        let out = ds.call("db", DsArgs::None, cx).await.unwrap();
        assert_eq!(
            out,
            serde_json::Value::String("s3cr3t-secret/data/myapp/db".to_string())
        );
    }
}
