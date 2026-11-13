//! S3 datasource: named object operations (get / put / delete / list) over
//! an S3-compatible store (AWS S3, RustFS) or an in-memory store
//! (`url: memory://` — handy for tests and local development).
//!
//! Keys and bodies are templates rendered against the run context. Put
//! bodies: a string template produces UTF-8 bytes; a YAML object is
//! rendered leaf-wise and serialized as JSON.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use object_store::ObjectStore;
use serde_json::Value;

use super::{render_body, render_str, Datasource, DsArgs, DsError, DsResult, RenderCx};
use crate::spec::ds::S3Ds as S3Config;

pub struct S3 {
    store: Arc<dyn ObjectStore>,
    actions: BTreeMap<String, crate::spec::ds::S3Op>,
    timeout: std::time::Duration,
}

impl S3 {
    pub fn connect(cfg: &S3Config) -> Result<Self, String> {
        let store: Arc<dyn ObjectStore> = if cfg.url.trim() == "memory://" {
            Arc::new(object_store::memory::InMemory::new())
        } else {
            let mut builder = object_store::aws::AmazonS3Builder::new().with_url(&cfg.url);
            if let Some(region) = &cfg.region {
                builder = builder.with_region(region);
            }
            if let Some(key) = &cfg.access_key_id {
                builder = builder.with_access_key_id(key);
            }
            if let Some(secret) = &cfg.secret_access_key {
                builder = builder.with_secret_access_key(secret);
            }
            if let Some(endpoint) = &cfg.endpoint {
                builder = builder.with_endpoint(endpoint);
            }
            Arc::new(
                builder
                    .build()
                    .map_err(|e| format!("invalid S3 configuration: {e}"))?,
            )
        };
        Ok(S3 {
            store,
            actions: cfg.actions.clone(),
            timeout: cfg.timeout.0,
        })
    }
}

#[async_trait]
impl Datasource for S3 {
    async fn check(&self) -> Result<(), String> {
        // Presence probe: one listing entry proves credentials and
        // connectivity. Walking the whole bucket would turn `doctor`
        // into a full scan of a possibly huge store.
        let mut stream = self.store.list(None);
        match tokio::time::timeout(self.timeout, futures::StreamExt::next(&mut stream)).await {
            Ok(Some(Err(e))) => Err(format!("list probe failed: {e}")),
            Ok(Some(Ok(_))) | Ok(None) => Ok(()),
            Err(_) => Err(format!(
                "list probe timed out after {}",
                humantime::format_duration(self.timeout)
            )),
        }
    }

    async fn call(&self, op: &str, args: DsArgs, cx: RenderCx<'_>) -> DsResult<Value> {
        if !matches!(args, DsArgs::None) {
            return Err(DsError::Other(
                "s3 datasource templates its operation fields against the run context; \
                 no step arguments are accepted"
                    .to_string(),
            ));
        }
        let Some(s3op) = self.actions.get(op) else {
            return Err(DsError::Other(format!("unknown op '{op}'")));
        };

        use object_store::path::Path as StorePath;
        let make_path = |key: &str| StorePath::from_iter(key.split('/').filter(|p| !p.is_empty()));

        if let Some(key_tpl) = &s3op.get {
            let key = render_str(&cx, &format!("op '{op}' key"), key_tpl)?;
            let location = make_path(&key);
            let response = tokio::time::timeout(self.timeout, self.store.get(&location))
                .await
                .map_err(|_| {
                    DsError::Other(format!(
                        "op '{op}': get timed out after {}",
                        humantime::format_duration(self.timeout)
                    ))
                })?
                .map_err(|e| {
                    if e.to_string().contains("NotFound") {
                        DsError::Other(format!("op '{op}': object '{key}' not found"))
                    } else {
                        DsError::Other(format!("op '{op}': get failed: {e}"))
                    }
                })?;
            let bytes =
                read_capped(response, super::MAX_RESPONSE_BYTES, &format!("op '{op}'")).await?;
            return Ok(serde_json::json!({
                "key": key,
                "body": String::from_utf8_lossy(&bytes).into_owned(),
                "size": bytes.len(),
            }));
        }

        if let Some(put) = &s3op.put {
            let key = render_str(&cx, &format!("op '{op}' put key"), &put.key)?;
            let body = render_body(&cx, &format!("op '{op}' put body"), &put.body)?;
            let bytes: Vec<u8> = match &body {
                Value::String(s) => s.clone().into_bytes(),
                other => serde_json::to_vec(other)
                    .map_err(|e| DsError::Other(format!("op '{op}': body serialize: {e}")))?,
            };
            let size = bytes.len();
            let location = make_path(&key);
            tokio::time::timeout(self.timeout, self.store.put(&location, bytes.into()))
                .await
                .map_err(|_| {
                    DsError::Other(format!(
                        "op '{op}': put timed out after {}",
                        humantime::format_duration(self.timeout)
                    ))
                })?
                .map_err(|e| DsError::Other(format!("op '{op}': put failed: {e}")))?;
            return Ok(serde_json::json!({ "key": key, "size": size }));
        }

        if let Some(key_tpl) = &s3op.delete {
            let key = render_str(&cx, &format!("op '{op}' delete key"), key_tpl)?;
            let location = make_path(&key);
            tokio::time::timeout(self.timeout, self.store.delete(&location))
                .await
                .map_err(|_| {
                    DsError::Other(format!(
                        "op '{op}': delete timed out after {}",
                        humantime::format_duration(self.timeout)
                    ))
                })?
                .map_err(|e| DsError::Other(format!("op '{op}': delete failed: {e}")))?;
            return Ok(serde_json::json!({ "deleted": key }));
        }

        if let Some(list) = &s3op.list {
            let prefix = match &list.prefix {
                Some(tpl) => render_str(&cx, &format!("op '{op}' list prefix"), tpl)?,
                None => String::new(),
            };
            let location = make_path(&prefix);
            let listing = async {
                let mut keys = Vec::new();
                let mut stream = self.store.list(Some(&location));
                while let Some(meta) = futures::StreamExt::next(&mut stream).await {
                    match meta {
                        Ok(m) => keys.push(Value::String(m.location.to_string())),
                        Err(e) => {
                            return Err(DsError::Other(format!("op '{op}': list failed: {e}")))
                        }
                    }
                }
                Ok::<Vec<Value>, DsError>(keys)
            };
            let keys = tokio::time::timeout(self.timeout, listing)
                .await
                .map_err(|_| {
                    DsError::Other(format!(
                        "op '{op}': list timed out after {}",
                        humantime::format_duration(self.timeout)
                    ))
                })??;
            return Ok(serde_json::json!({ "keys": keys, "count": keys.len() }));
        }

        Err(DsError::Other(format!(
            "op '{op}' defines no action (one of get/put/delete/list is required)"
        )))
    }
}

/// Read an object body, cutting off as soon as `limit` is exceeded: a
/// timeouts bounds how long a download may take, not how much it may
/// allocate.
async fn read_capped(
    response: object_store::GetResult,
    limit: usize,
    what: &str,
) -> DsResult<Vec<u8>> {
    use futures::StreamExt;
    let mut buf = Vec::new();
    let mut stream = response.into_stream();
    while let Some(chunk) = stream.next().await {
        let chunk =
            chunk.map_err(|e| DsError::Other(format!("{what}: read failed: {e}")))?;
        if buf.len() + chunk.len() > limit {
            return Err(DsError::Other(format!(
                "{what}: object exceeds the {limit} byte limit"
            )));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn store_with_ops() -> S3 {
        let mut ops = BTreeMap::new();
        ops.insert(
            "save".to_string(),
            crate::spec::ds::S3Op {
                get: None,
                put: Some(crate::spec::ds::S3Put {
                    key: "reports/{{ args.name }}.txt".to_string(),
                    body: serde_json::Value::String("report for {{ args.day }}".to_string()),
                }),
                delete: None,
                list: None,
            },
        );
        ops.insert(
            "load".to_string(),
            crate::spec::ds::S3Op {
                get: Some("reports/{{ args.name }}.txt".to_string()),
                put: None,
                delete: None,
                list: None,
            },
        );
        ops.insert(
            "list_reports".to_string(),
            crate::spec::ds::S3Op {
                get: None,
                put: None,
                delete: None,
                list: Some(crate::spec::ds::S3List {
                    prefix: Some("reports/".to_string()),
                }),
            },
        );
        ops.insert(
            "drop".to_string(),
            crate::spec::ds::S3Op {
                get: None,
                put: None,
                delete: Some("reports/{{ args.name }}.txt".to_string()),
                list: None,
            },
        );
        S3 {
            store: Arc::new(object_store::memory::InMemory::new()),
            actions: ops,
            timeout: std::time::Duration::from_secs(5),
        }
    }

    fn cx() -> (crate::expr::Expr, Value) {
        (
            crate::expr::Expr::new(),
            serde_json::json!({"args": {"name": "daily", "day": "2026-11-14"}}),
        )
    }

    #[tokio::test]
    async fn put_then_get_roundtrip() {
        let s3 = store_with_ops();
        let (expr, ctx) = cx();
        let cx = RenderCx { expr: &expr, ctx: &ctx };

        let out = s3.call("save", DsArgs::None, cx).await.unwrap();
        assert_eq!(out["key"], "reports/daily.txt");
        assert_eq!(out["size"], 21);

        let out = s3.call("load", DsArgs::None, cx).await.unwrap();
        assert_eq!(out["body"], "report for 2026-11-14");
        assert_eq!(out["size"], 21);
    }

    #[tokio::test]
    async fn list_and_delete() {
        let s3 = store_with_ops();
        let (expr, ctx) = cx();
        let cx = RenderCx { expr: &expr, ctx: &ctx };

        s3.call("save", DsArgs::None, cx).await.unwrap();

        let out = s3.call("list_reports", DsArgs::None, cx).await.unwrap();
        assert_eq!(out["count"], 1);
        assert!(out["keys"][0].as_str().unwrap().starts_with("reports/"));

        let out = s3.call("drop", DsArgs::None, cx).await.unwrap();
        assert_eq!(out["deleted"], "reports/daily.txt");

        let out = s3.call("list_reports", DsArgs::None, cx).await.unwrap();
        assert_eq!(out["count"], 0);
    }

    #[tokio::test]
    async fn get_missing_object_is_an_error() {
        let s3 = store_with_ops();
        let (expr, ctx) = cx();
        let cx = RenderCx { expr: &expr, ctx: &ctx };
        let err = s3.call("load", DsArgs::None, cx).await.unwrap_err();
        assert!(err.to_string().contains("not found"), "unexpected: {err}");
    }

    #[tokio::test]
    async fn unknown_op_is_an_error() {
        let s3 = store_with_ops();
        let (expr, ctx) = cx();
        let cx = RenderCx { expr: &expr, ctx: &ctx };
        let err = s3
            .call("nope", DsArgs::None, cx)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("unknown op"), "unexpected: {err}");
    }
}
