//! LLM datasource: OpenAI-compatible chat completions (`/chat/completions`).
//!
//! LLM steps are terminal formatters: the datasource only renders text from
//! the rendered messages; it never influences pipeline control flow.

use async_trait::async_trait;
use serde_json::{json, Value};

use std::sync::Arc;

use super::{truncate, Datasource, DsArgs, DsError, DsResult, RenderCx};
use crate::metrics::names;
use crate::metrics::MetricsRegistry;
use crate::spec::ds::{LlmDefaults, LlmDs as LlmConfig};

pub struct Llm {
    client: reqwest::Client,
    base_url: String,
    api_key: String,
    model: String,
    defaults: LlmDefaults,
    name: String,
    metrics: Arc<MetricsRegistry>,
}

impl Llm {
    pub fn new(cfg: &LlmConfig, metrics: Arc<MetricsRegistry>, name: String) -> Self {
        // No client-level timeout: slow completions are bounded by the
        // pipeline/step deadlines instead.
        let client = reqwest::Client::builder()
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Llm {
            client,
            base_url: cfg.base_url.clone(),
            api_key: cfg.api_key.clone(),
            model: cfg.model.clone(),
            defaults: cfg.defaults.clone(),
            name,
            metrics,
        }
    }
}

#[async_trait]
impl Datasource for Llm {
    async fn check(&self) -> Result<(), String> {
        // OpenAI-compatible APIs expose GET /models; any HTTP answer means
        // the endpoint is reachable (401/403 still proves connectivity).
        let url = format!("{}/models", self.base_url.trim_end_matches('/'));
        let resp = self
            .client
            .get(&url)
            .bearer_auth(&self.api_key)
            .send()
            .await
            .map_err(|e| format!("base_url unreachable: {e}"))?;
        tracing::debug!(status = resp.status().as_u16(), "llm datasource reachable");
        Ok(())
    }

    async fn call(&self, op: &str, args: DsArgs, _cx: RenderCx<'_>) -> DsResult<Value> {
        if !op.is_empty() {
            return Err(DsError::Other(format!(
                "llm datasource has no named operations, got '{op}'"
            )));
        }
        let DsArgs::Messages { messages, overrides, json_mode } = args else {
            return Err(DsError::Other(
                "llm datasource expects rendered chat messages".to_string(),
            ));
        };

        let temperature = overrides.temperature.or(self.defaults.temperature);
        let max_tokens = overrides.max_tokens.or(self.defaults.max_tokens);
        let top_p = overrides.top_p.or(self.defaults.top_p);

        let mut body = json!({
            "model": self.model,
            "messages": messages
                .iter()
                .map(|(role, content)| json!({"role": role, "content": content}))
                .collect::<Vec<_>>(),
        });
        if let Some(t) = temperature {
            body["temperature"] = json!(t);
        }
        if let Some(t) = max_tokens {
            body["max_tokens"] = json!(t);
        }
        if let Some(t) = top_p {
            body["top_p"] = json!(t);
        }
        if json_mode {
            body["response_format"] = json!({"type": "json_object"});
        }

        let url = format!("{}/chat/completions", self.base_url.trim_end_matches('/'));
        let resp = self
            .client
            .post(&url)
            .bearer_auth(&self.api_key)
            .json(&body)
            .send()
            .await
            .map_err(|e| DsError::Other(format!("llm request failed: {e}")))?;

        let status = resp.status();
        let bytes =
            super::read_body_capped(resp, super::MAX_RESPONSE_BYTES, "llm response").await?;
        if !status.is_success() {
            let snippet = String::from_utf8_lossy(&bytes);
            return Err(DsError::Other(format!(
                "llm request returned HTTP {}: {}",
                status.as_u16(),
                truncate(&snippet, 300)
            )));
        }

        let v: Value = serde_json::from_slice(&bytes)
            .map_err(|e| DsError::Other(format!("llm response is not valid JSON: {e}")))?;

        // Token usage per datasource (best effort; the labels mirror the
        // budget buckets: datasource name + user/system).
        self.metrics
            .incr_one(names::LLM_CALLS_TOTAL, &[("datasource", &self.name)]);
        if let Some(usage) = v.get("usage") {
            for (kind, field) in [("prompt", "prompt_tokens"), ("completion", "completion_tokens")] {
                if let Some(tokens) = usage.get(field).and_then(Value::as_f64) {
                    self.metrics.incr(
                        names::LLM_TOKENS_TOTAL,
                        &[("datasource", &self.name), ("kind", kind)],
                        tokens,
                    );
                }
            }
        }
        parse_completion(&v, json_mode)
    }
}

/// Extract text/usage from a chat-completions response; in JSON mode the
/// content must parse as a JSON object, exposed as the `json` field.
fn parse_completion(v: &Value, json_mode: bool) -> DsResult<Value> {
    let text = v["choices"][0]["message"]["content"]
        .as_str()
        .ok_or_else(|| {
            DsError::Other("llm response is missing choices[0].message.content".to_string())
        })?
        .to_string();
    let usage = v.get("usage").cloned().unwrap_or(Value::Null);
    if json_mode {
        let parsed: Value = serde_json::from_str(&text).map_err(|e| {
            DsError::Other(format!(
                "model returned invalid JSON: {e}: {}",
                truncate(&text, 200)
            ))
        })?;
        Ok(json!({ "text": text, "json": parsed, "usage": usage }))
    } else {
        Ok(json!({ "text": text, "usage": usage }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_completion_text_mode() {
        let v = json!({
            "choices": [{"message": {"content": "hello"}}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 2}
        });
        let out = parse_completion(&v, false).unwrap();
        assert_eq!(out["text"], "hello");
        assert!(out.get("json").is_none());
        assert_eq!(out["usage"]["prompt_tokens"], 1);
    }

    #[test]
    fn parse_completion_json_mode_parses_object() {
        let v = json!({
            "choices": [{"message": {"content": "{\"score\": 5, \"verdict\": \"ok\"}"}}]
        });
        let out = parse_completion(&v, true).unwrap();
        assert_eq!(out["json"]["score"], 5);
        assert_eq!(out["json"]["verdict"], "ok");
    }

    #[test]
    fn parse_completion_json_mode_rejects_invalid() {
        let v = json!({"choices": [{"message": {"content": "not json at all"}}]});
        let err = parse_completion(&v, true).unwrap_err();
        assert!(err.to_string().contains("invalid JSON"), "unexpected error: {err}");
    }

    #[test]
    fn parse_completion_missing_content() {
        let v = json!({"choices": []});
        let err = parse_completion(&v, false).unwrap_err();
        assert!(err.to_string().contains("choices[0]"), "unexpected error: {err}");
    }
}
