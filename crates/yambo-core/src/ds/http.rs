//! HTTP datasource: named endpoints with fully templated request definitions.

use std::collections::BTreeMap;

use async_trait::async_trait;
use reqwest::Method;
use serde_json::{json, Value};

use super::{
    json_pointer, render_body, render_str, truncate, Datasource, DsArgs, DsError, DsResult,
    RenderCx,
};
use crate::spec::ds::{EndpointSpec, HttpDs as HttpConfig, HttpMethod};

pub struct Http {
    /// Default client: same-host redirects only.
    client: reqwest::Client,
    /// Client for endpoints that opted into absolute URLs: any host,
    /// still a bounded number of redirects.
    any_host_client: reqwest::Client,
    base_url: String,
    headers: BTreeMap<String, String>,
    actions: BTreeMap<String, EndpointSpec>,
}

/// Redirect hops followed per request.
const MAX_REDIRECTS: usize = 5;

/// Follow a redirect only when it stays on the origin (scheme, host and
/// port) of the original request: a redirect is server-controlled, and
/// following it into another origin — `127.0.0.1:6379` is a different
/// service than `127.0.0.1:8080` — turns any endpoint into an SSRF
/// primitive.
fn same_host_redirects() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(|attempt| {
        let Some(first) = attempt.previous().first() else {
            return attempt.error("redirect origin is unknown");
        };
        let next = attempt.url();
        if next.scheme() == first.scheme()
            && next.host_str() == first.host_str()
            && next.port_or_known_default() == first.port_or_known_default()
        {
            attempt.follow()
        } else {
            attempt.error("redirect to another origin is not followed")
        }
    })
}

impl Http {
    pub fn new(cfg: &HttpConfig) -> Self {
        // `timeout` is the request-level safety net the docs promise: a
        // hung endpoint must not hold the connection for the whole
        // pipeline budget. Fall back to a default client if the builder
        // is misconfigured.
        let build = |policy: reqwest::redirect::Policy| {
            reqwest::Client::builder()
                .timeout(cfg.timeout.0)
                .redirect(policy)
                .build()
                .unwrap_or_else(|_| reqwest::Client::new())
        };
        Http {
            client: build(same_host_redirects()),
            any_host_client: build(reqwest::redirect::Policy::limited(MAX_REDIRECTS)),
            base_url: cfg.base_url.clone(),
            headers: cfg.headers.clone(),
            actions: cfg.actions.clone(),
        }
    }
}

#[async_trait]
impl Datasource for Http {
    async fn check(&self) -> Result<(), String> {
        // Reachability only: any HTTP answer (any status) counts as up.
        let resp = self
            .client
            .head(&self.base_url)
            .send()
            .await
            .map_err(|e| format!("base_url unreachable: {e}"))?;
        tracing::debug!(status = resp.status().as_u16(), "http datasource reachable");
        Ok(())
    }

    async fn call(&self, op: &str, args: DsArgs, cx: RenderCx<'_>) -> DsResult<Value> {
        if !matches!(args, DsArgs::None) {
            return Err(DsError::Other(
                "http datasource does not accept step arguments; template the endpoint \
                 config instead"
                    .to_string(),
            ));
        }
        let Some(e) = self.actions.get(op) else {
            return Err(DsError::Other(format!("unknown endpoint '{op}'")));
        };

        let path = render_str(&cx, &format!("endpoint '{op}' path"), &e.path)?;
        let url = build_url(&self.base_url, &path, e.allow_absolute)?;
        let client = if e.allow_absolute {
            &self.any_host_client
        } else {
            &self.client
        };

        let mut query = Vec::with_capacity(e.query.len());
        for (k, v) in &e.query {
            let rendered = render_str(&cx, &format!("endpoint '{op}' query '{k}'"), v)?;
            query.push((k.clone(), rendered));
        }

        let mut headers = Vec::new();
        for (k, v) in self.headers.iter().chain(e.headers.iter()) {
            let rendered = render_str(&cx, &format!("endpoint '{op}' header '{k}'"), v)?;
            headers.push((k.clone(), rendered));
        }

        let mut req = client.request(to_method(e.method), &url).query(&query);
        for (k, v) in &headers {
            req = req.header(k, v);
        }
        if let Some(body) = &e.body {
            let rendered = render_body(&cx, &format!("endpoint '{op}' body"), body)?;
            req = match rendered {
                // A plain string body is sent as JSON when it parses as JSON,
                // otherwise as raw text.
                Value::String(s) => match serde_json::from_str::<Value>(&s) {
                    Ok(v) => req.json(&v),
                    Err(_) => req
                        .body(s)
                        .header("content-type", "text/plain; charset=utf-8"),
                },
                other => req.json(&other),
            };
        }

        let resp = req
            .send()
            .await
            .map_err(|e| DsError::Other(format!("endpoint '{op}': request failed: {e}")))?;
        let status = resp.status().as_u16();
        let content_type = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();

        let mut resp_headers: BTreeMap<String, String> = BTreeMap::new();
        for (name, value) in resp.headers() {
            let val = value.to_str().unwrap_or("<binary>").to_string();
            resp_headers
                .entry(name.as_str().to_lowercase())
                .and_modify(|existing| {
                    existing.push_str(", ");
                    existing.push_str(&val);
                })
                .or_insert(val);
        }

        let bytes = super::read_body_capped(
            resp,
            super::MAX_RESPONSE_BYTES,
            &format!("endpoint '{op}'"),
        )
        .await?;
        let body: Value = if content_type.contains("json") {
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
        } else {
            Value::String(String::from_utf8_lossy(&bytes).into_owned())
        };

        let body = match &e.extract {
            Some(ptr) => json_pointer(&body, ptr)
                .map_err(|err| DsError::Other(format!("endpoint '{op}' extract: {err}")))?,
            None => body,
        };

        if status >= 400 {
            return Err(DsError::Other(format!(
                "endpoint '{op}' returned HTTP {status}: {}",
                truncate(&body.to_string(), 300)
            )));
        }

        Ok(json!({ "status": status, "body": body, "headers": resp_headers }))
    }
}

fn to_method(m: HttpMethod) -> Method {
    match m {
        HttpMethod::Get => Method::GET,
        HttpMethod::Post => Method::POST,
        HttpMethod::Put => Method::PUT,
        HttpMethod::Patch => Method::PATCH,
        HttpMethod::Delete => Method::DELETE,
        HttpMethod::Head => Method::HEAD,
    }
}

fn build_url(base: &str, path: &str, allow_absolute: bool) -> DsResult<String> {
    let path = path.trim();
    if path.starts_with("http://") || path.starts_with("https://") {
        if !allow_absolute {
            return Err(DsError::Other(
                "endpoint path renders to an absolute URL: set 'allow_absolute: true' on the \
                 endpoint to let it target another host (a templated path must not be able \
                 to redirect the request)"
                    .to_string(),
            ));
        }
        return Ok(path.to_string());
    }
    let joined = format!("{}/{}", base.trim_end_matches('/'), path.trim_start_matches('/'));
    reqwest::Url::parse(&joined)
        .map(|u| u.to_string())
        .map_err(|e| DsError::Other(format!("invalid URL '{joined}': {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::de::HumanDuration;
    use crate::spec::ds::HttpMethod;
    use std::time::Duration;

    fn endpoint(path: &str, allow_absolute: bool) -> EndpointSpec {
        EndpointSpec {
            method: HttpMethod::Get,
            path: path.to_string(),
            query: BTreeMap::new(),
            headers: BTreeMap::new(),
            body: None,
            extract: None,
            cache: None,
            allow_absolute,
        }
    }

    fn config(base_url: &str, endpoint: EndpointSpec) -> HttpConfig {
        HttpConfig {
            base_url: base_url.to_string(),
            headers: BTreeMap::new(),
            timeout: HumanDuration::new(Duration::from_secs(5)),
            actions: BTreeMap::from([("e".to_string(), endpoint)]),
        }
    }

    async fn serve(app: axum::Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        format!("http://{addr}")
    }

    async fn call(ds: &Http) -> DsResult<Value> {
        let expr = crate::expr::Expr::new();
        let ctx = serde_json::json!({});
        ds.call("e", DsArgs::None, RenderCx { expr: &expr, ctx: &ctx })
            .await
    }

    #[tokio::test]
    async fn an_absolute_path_needs_the_opt_in() {
        let target = serve(
            axum::Router::new().route(
                "/x",
                axum::routing::get(|| async { axum::Json(serde_json::json!({"ok": 1})) }),
            ),
        )
        .await;
        let absolute = format!("{target}/x");

        // Without the opt-in a rendered absolute path is refused...
        let ds = Http::new(&config(&target, endpoint(&absolute, false)));
        let err = call(&ds).await.unwrap_err().to_string();
        assert!(err.contains("allow_absolute"), "unexpected error: {err}");

        // ...and with it the request goes to that host.
        let ds = Http::new(&config("http://127.0.0.1:1", endpoint(&absolute, true)));
        let out = call(&ds).await.unwrap();
        assert_eq!(out["body"]["ok"], 1);
    }

    #[tokio::test]
    async fn redirects_to_another_host_are_not_followed() {
        let other = serve(
            axum::Router::new().route(
                "/x",
                axum::routing::get(|| async { axum::Json(serde_json::json!({"ok": 1})) }),
            ),
        )
        .await;
        let target = format!("{other}/x");
        let from = serve(
            axum::Router::new().route(
                "/x",
                axum::routing::get(move || {
                    let target = target.clone();
                    async move { axum::response::Redirect::temporary(&target) }
                }),
            ),
        )
        .await;
        let ds = Http::new(&config(&from, endpoint("/x", false)));
        let err = call(&ds).await.unwrap_err().to_string();
        assert!(err.contains("request failed"), "unexpected error: {err}");

        // A same-host redirect is still followed.
        let same = serve(
            axum::Router::new()
                .route(
                    "/x",
                    axum::routing::get(|| async { axum::response::Redirect::temporary("/y") }),
                )
                .route(
                    "/y",
                    axum::routing::get(|| async { axum::Json(serde_json::json!({"ok": 2})) }),
                ),
        )
        .await;
        let ds = Http::new(&config(&same, endpoint("/x", false)));
        let out = call(&ds).await.unwrap();
        assert_eq!(out["body"]["ok"], 2);
    }
}
