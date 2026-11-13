//! Vector datasource: similarity search over embeddings (Qdrant or Chroma).
//!
//! A step passes named parameters: `vector` (a JSON array) or `query` (text,
//! embedded through the configured OpenAI-compatible embedding provider),
//! plus optional `top_k`, `filter` and — for upserts — `id`, `document` and
//! `metadata`.

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde_json::{json, Map, Value};

use super::{render_str, truncate, Datasource, DsArgs, DsError, DsResult, RenderCx};
use crate::spec::ds::{
    EmbeddingSpec, VectorAction, VectorDs as VectorConfig, VectorOp, VectorProvider,
};

pub struct Vector {
    client: reqwest::Client,
    provider: VectorProvider,
    url: String,
    collection: String,
    api_key: Option<String>,
    embedding: Option<EmbeddingSpec>,
    actions: BTreeMap<String, VectorAction>,
}

impl Vector {
    pub fn new(cfg: &VectorConfig) -> Self {
        let client = reqwest::Client::builder()
            .timeout(cfg.timeout.0)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Vector {
            client,
            provider: cfg.provider,
            url: cfg.url.trim_end_matches('/').to_string(),
            collection: cfg.collection.clone(),
            api_key: cfg.api_key.clone(),
            embedding: cfg.embedding.clone(),
            actions: cfg.actions.clone(),
        }
    }

    fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let req = self.client.request(method, format!("{}{path}", self.url));
        // The header name is provider-specific: Qdrant expects `api-key`,
        // Chroma `x-chroma-api-key`. Sending the wrong one makes every
        // authenticated request fail with 401.
        match (&self.api_key, self.provider) {
            (Some(key), VectorProvider::Qdrant) => req.header("api-key", key.clone()),
            (Some(key), VectorProvider::Chroma) => {
                req.header("x-chroma-api-key", key.clone())
            }
            (None, _) => req,
        }
    }

    /// Embed a text query through the configured embedding provider.
    async fn embed(&self, text: &str) -> DsResult<Vec<f64>> {
        let Some(emb) = &self.embedding else {
            return Err(DsError::Other(
                "no embedding provider configured — pass the vector itself as the 'vector' \
                 parameter or configure 'embedding' on the datasource"
                    .to_string(),
            ));
        };
        let resp = self
            .client
            .post(format!("{}/embeddings", emb.url.trim_end_matches('/')))
            .header("Authorization", format!("Bearer {}", emb.api_key))
            .json(&json!({ "model": emb.model, "input": text }))
            .send()
            .await
            .map_err(|e| DsError::Other(format!("embedding request failed: {e}")))?;
        let status = resp.status().as_u16();
        let body = resp
            .text()
            .await
            .map_err(|e| DsError::Other(format!("embedding body read failed: {e}")))?;
        if status >= 400 {
            return Err(DsError::Other(format!(
                "embedding provider returned HTTP {status}: {}",
                truncate(&body, 300)
            )));
        }
        let parsed: Value = serde_json::from_str(&body)
            .map_err(|e| DsError::Other(format!("embedding response is not JSON: {e}")))?;
        let vector = parsed
            .get("data")
            .and_then(Value::as_array)
            .and_then(|d| d.first())
            .and_then(|d| d.get("embedding"))
            .and_then(Value::as_array)
            .ok_or_else(|| DsError::Other("embedding response has no data[0].embedding".into()))?;
        vector
            .iter()
            .map(|v| {
                v.as_f64()
                    .ok_or_else(|| DsError::Other("embedding values must be numbers".into()))
            })
            .collect()
    }
}

/// Parse a JSON array parameter (a vector).
fn parse_vector(raw: &str) -> DsResult<Vec<f64>> {
    let parsed: Value = serde_json::from_str(raw)
        .map_err(|e| DsError::Other(format!("'vector' is not valid JSON: {e}")))?;
    let items = parsed
        .as_array()
        .ok_or_else(|| DsError::Other("'vector' must be a JSON array of numbers".into()))?;
    items
        .iter()
        .map(|v| {
            v.as_f64()
                .ok_or_else(|| DsError::Other("'vector' must contain only numbers".into()))
        })
        .collect()
}

/// Parse a JSON object parameter (a filter or metadata).
fn parse_object(raw: &str) -> DsResult<Map<String, Value>> {
    let parsed: Value = serde_json::from_str(raw)
        .map_err(|e| DsError::Other(format!("not valid JSON: {e}")))?;
    match parsed {
        Value::Object(map) => Ok(map),
        _ => Err(DsError::Other("must be a JSON object".into())),
    }
}

#[async_trait]
impl Datasource for Vector {
    async fn check(&self) -> Result<(), String> {
        let resp = self
            .request(reqwest::Method::GET, &format!("/collections/{}", self.collection))
            .send()
            .await
            .map_err(|e| format!("vector store unreachable: {e}"))?;
        tracing::debug!(status = resp.status().as_u16(), "vector store reachable");
        Ok(())
    }

    async fn call(&self, op: &str, args: DsArgs, cx: RenderCx<'_>) -> DsResult<Value> {
        let Some(action) = self.actions.get(op) else {
            return Err(DsError::Other(format!("unknown action '{op}'")));
        };
        let DsArgs::Named(params) = args else {
            return Err(DsError::Other(
                "vector datasource expects named step parameters".to_string(),
            ));
        };
        match action.op {
            VectorOp::Search => self.search(op, action, &params, cx).await,
            VectorOp::Upsert => self.upsert(op, action, &params).await,
        }
    }
}

impl Vector {
    async fn search(
        &self,
        op: &str,
        action: &VectorAction,
        params: &BTreeMap<String, String>,
        cx: RenderCx<'_>,
    ) -> DsResult<Value> {
        let vector = match params.get("vector") {
            Some(raw) => parse_vector(raw)?,
            None => match params.get("query") {
                Some(text) => {
                    let rendered = render_str(
                        &cx,
                        &format!("vector action '{op}' query"),
                        text,
                    )?;
                    self.embed(&rendered).await?
                }
                None => {
                    return Err(DsError::Other(
                        "vector search needs a 'vector' or a 'query' parameter".to_string(),
                    ));
                }
            },
        };
        let top_k = match params.get("top_k") {
            Some(raw) => raw.parse::<u32>().map_err(|_| {
                DsError::Other(format!("'top_k' must be a number, got '{raw}'"))
            })?,
            None => action.top_k.unwrap_or(5),
        };

        let (path, body) = match self.provider {
            VectorProvider::Qdrant => {
                let mut body = json!({
                    "vector": vector,
                    "limit": top_k,
                    "with_payload": true,
                });
                if let Some(filter) = params.get("filter") {
                    body["filter"] = Value::Object(parse_object(filter)?);
                }
                (
                    format!("/collections/{}/points/search", self.collection),
                    body,
                )
            }
            VectorProvider::Chroma => {
                let mut body = json!({
                    "query_embeddings": [vector],
                    "n_results": top_k,
                    "include": ["documents", "metadatas", "distances"],
                });
                // A filter that is silently dropped returns unfiltered
                // results: Chroma takes it as `where`.
                if let Some(filter) = params.get("filter") {
                    body["where"] = Value::Object(parse_object(filter)?);
                }
                (format!("/api/v2/collections/{}/query", self.collection), body)
            }
        };

        let resp = self
            .request(reqwest::Method::POST, &path)
            .json(&body)
            .send()
            .await
            .map_err(|e| DsError::Other(format!("action '{op}': request failed: {e}")))?;
        let status = resp.status().as_u16();
        let text = resp
            .text()
            .await
            .map_err(|e| DsError::Other(format!("action '{op}': body read failed: {e}")))?;
        if status >= 400 {
            return Err(DsError::Other(format!(
                "action '{op}': vector store returned HTTP {status}: {}",
                truncate(&text, 300)
            )));
        }
        let parsed: Value = serde_json::from_str(&text)
            .map_err(|e| DsError::Other(format!("action '{op}': invalid JSON: {e}")))?;

        Ok(match self.provider {
            VectorProvider::Qdrant => parsed
                .get("result")
                .cloned()
                .unwrap_or_else(|| json!([])),
            VectorProvider::Chroma => chroma_rows(&parsed),
        })
    }

    async fn upsert(
        &self,
        op: &str,
        action: &VectorAction,
        params: &BTreeMap<String, String>,
    ) -> DsResult<Value> {
        let _ = action;
        let Some(id) = params.get("id") else {
            return Err(DsError::Other("upsert needs an 'id' parameter".to_string()));
        };
        let Some(vector) = params.get("vector") else {
            return Err(DsError::Other("upsert needs a 'vector' parameter".to_string()));
        };
        let vector = parse_vector(vector)?;
        let metadata = match params.get("metadata").or_else(|| params.get("payload")) {
            Some(raw) => Value::Object(parse_object(raw)?),
            None => Value::Object(Map::new()),
        };
        let document = params.get("document").or_else(|| params.get("text")).cloned();

        let (method, path, body) = match self.provider {
            VectorProvider::Qdrant => (
                reqwest::Method::PUT,
                format!("/collections/{}/points", self.collection),
                json!({
                    "points": [{
                        "id": id,
                        "vector": vector,
                        "payload": metadata,
                    }],
                }),
            ),
            VectorProvider::Chroma => {
                let mut body = json!({
                    "ids": [id],
                    "embeddings": [vector],
                    "metadatas": [metadata],
                });
                if let Some(doc) = &document {
                    body["documents"] = json!([doc]);
                }
                (
                    reqwest::Method::POST,
                    format!("/api/v2/collections/{}/upsert", self.collection),
                    body,
                )
            }
        };

        let resp = self
            .request(method, &path)
            .json(&body)
            .send()
            .await
            .map_err(|e| DsError::Other(format!("action '{op}': request failed: {e}")))?;
        let status = resp.status().as_u16();
        let text = resp
            .text()
            .await
            .map_err(|e| DsError::Other(format!("action '{op}': body read failed: {e}")))?;
        if status >= 400 {
            return Err(DsError::Other(format!(
                "action '{op}': vector store returned HTTP {status}: {}",
                truncate(&text, 300)
            )));
        }
        Ok(json!({ "upserted": id }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::ds::VectorDs as VectorConfig;

    async fn serve(app: axum::Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        format!("http://{addr}")
    }

    fn config(provider: &str, url: &str) -> VectorConfig {
        serde_yaml_ng::from_str(&format!(
            "provider: {provider}\nurl: {url}\ncollection: docs\napi_key: secret\n\
             actions:\n  search:\n    op: search\n    top_k: 2\n"
        ))
        .unwrap()
    }

    #[tokio::test]
    async fn qdrant_authenticates_with_the_api_key_header() {
        let app = axum::Router::new().route(
            "/collections/docs/points/search",
            axum::routing::post(|headers: axum::http::HeaderMap| async move {
                if headers.get("api-key").and_then(|v| v.to_str().ok()) == Some("secret") {
                    axum::response::Response::builder()
                        .header("content-type", "application/json")
                        .body(axum::body::Body::from(r#"{"result":[{"id":1,"score":0.9}]}"#))
                        .unwrap()
                } else {
                    axum::response::Response::builder()
                        .status(401)
                        .body(axum::body::Body::from("unauthorized"))
                        .unwrap()
                }
            }),
        );
        let url = serve(app).await;
        let ds = Vector::new(&config("qdrant", &url));
        let expr = crate::expr::Expr::new();
        let ctx = json!({});
        let params = BTreeMap::from([("vector".to_string(), "[0.1, 0.2]".to_string())]);
        let out = ds
            .call("search", DsArgs::Named(params), RenderCx { expr: &expr, ctx: &ctx })
            .await
            .expect("qdrant must receive the api-key header");
        assert_eq!(out.as_array().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn chroma_search_sends_the_where_filter() {
        let (tx, rx) = tokio::sync::oneshot::channel::<String>();
        let tx = std::sync::Arc::new(std::sync::Mutex::new(Some(tx)));
        let app = axum::Router::new().route(
            "/api/v2/collections/docs/query",
            axum::routing::post(move |body: String| {
                let tx = tx.clone();
                async move {
                    if let Some(tx) = tx.lock().unwrap().take() {
                        let _ = tx.send(body);
                    }
                    axum::response::Response::builder()
                        .header("content-type", "application/json")
                        .body(axum::body::Body::from(
                            r#"{"ids":[["a"]],"distances":[[0.1]],"documents":[["doc"]],"metadatas":[[{"k":"v"}]]}"#,
                        ))
                        .unwrap()
                }
            }),
        );
        let url = serve(app).await;
        let ds = Vector::new(&config("chroma", &url));
        let expr = crate::expr::Expr::new();
        let ctx = json!({});
        let params = BTreeMap::from([
            ("vector".to_string(), "[0.1, 0.2]".to_string()),
            ("filter".to_string(), r#"{"kind":"report"}"#.to_string()),
        ]);
        let out = ds
            .call("search", DsArgs::Named(params), RenderCx { expr: &expr, ctx: &ctx })
            .await
            .unwrap();
        let body = rx.await.unwrap();
        let parsed: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["where"]["kind"], "report", "chroma must receive the filter: {body}");
        assert_eq!(out.as_array().unwrap()[0]["id"], "a");
    }
}

/// Chroma answers columnar (`ids`, `distances`, `documents`, `metadatas`);
/// transpose it into one object per match.
fn chroma_rows(parsed: &Value) -> Value {
    let ids = parsed.get("ids").and_then(Value::as_array);
    let Some(ids) = ids else {
        return json!([]);
    };
    let first = ids.first().and_then(Value::as_array);
    let Some(first) = first else {
        return json!([]);
    };
    let column = |name: &str| -> Vec<Value> {
        parsed
            .get(name)
            .and_then(Value::as_array)
            .and_then(|c| c.first())
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default()
    };
    let distances = column("distances");
    let documents = column("documents");
    let metadatas = column("metadatas");
    let rows: Vec<Value> = first
        .iter()
        .enumerate()
        .map(|(i, id)| {
            json!({
                "id": id,
                "distance": distances.get(i).cloned().unwrap_or(Value::Null),
                "document": documents.get(i).cloned().unwrap_or(Value::Null),
                "metadata": metadatas.get(i).cloned().unwrap_or(Value::Null),
            })
        })
        .collect();
    json!(rows)
}
