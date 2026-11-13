//! Secret loading: local file + HashiCorp Vault KV v2, merged into a single
//! `${secret.NAME}` namespace. Vault paths override file secrets for
//! conflicting names (last path wins). All fetching is synchronous
//! (`reqwest::blocking`), happening once during spec load.
//!
//! Security: secrets never enter the runtime template context — only the
//! `${secret.NAME}` load-time expansion, which substitutes into datasource
//! configs and persistence URLs.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde_yaml_ng::Value;

use super::SpecError;

pub type Secrets = BTreeMap<String, String>;

/// Load all secrets: file (if configured) merged with vault (if configured).
/// Vault values override file values for conflicting keys.
/// Validate the secrets configuration without touching the network: the
/// file path and the Vault url/token must expand. `yambo validate` calls
/// this so a Vault outage cannot mask the collected validation errors.
pub fn check_config(spec_value: &Value) -> Result<(), SpecError> {
    if let Some(file_path) = peek_str(spec_value, &["bot", "secrets", "file"]) {
        expand_env_only_str(&file_path)
            .map_err(|e| SpecError::Env(format!("bot.secrets.file is not usable: {e}")))?;
    }
    if let Some(vault_map) = vault_map(spec_value) {
        resolve_vault_field(vault_map, "url")?;
        resolve_vault_field(vault_map, "token")?;
    }
    Ok(())
}

fn vault_map(spec_value: &Value) -> Option<&serde_yaml_ng::Mapping> {
    spec_value
        .get("bot")
        .and_then(|b| b.get("secrets"))
        .and_then(|s| s.get("vault"))
        .and_then(|v| v.as_mapping())
}

pub fn load_all(spec_value: &Value, base_dir: &Path) -> Result<Secrets, SpecError> {
    let mut secrets = Secrets::new();

    // 1. Secrets file (env-expanded path, relative to the spec).
    if let Some(file_path) = peek_str(spec_value, &["bot", "secrets", "file"]) {
        // A path that cannot be expanded is a configuration error: falling
        // back to an empty path would look for a directory and report a
        // confusing read failure instead of the missing variable.
        let expanded = expand_env_only_str(&file_path)
            .map_err(|e| SpecError::Env(format!("bot.secrets.file is not usable: {e}")))?;
        let path = resolve_path(base_dir, &expanded);
        let file_secrets = load_file(&path)?;
        merge(&mut secrets, file_secrets, &format!("file '{}'", path.display()));
    }

    // 2. Vault paths (env-expanded url/token; relative paths in the mount).
    if let Some(vault_map) = vault_map(spec_value) {
        // An unresolvable url or token must fail the load: silently
        // skipping Vault would start the bot without its secrets (or with
        // the in-spec defaults).
        let url = resolve_vault_field(vault_map, "url")?;
        let token = resolve_vault_field(vault_map, "token")?;
        let mount = peek_str_from(vault_map, "mount")
            .unwrap_or_else(|| "secret".to_string());
        let paths = peek_str_vec(vault_map, "paths");

        {
            let client = reqwest::blocking::Client::builder()
                .build()
                .map_err(|e| SpecError::Env(format!("vault client build failed: {e}")))?;
            for path in &paths {
                let vault_secrets = fetch_vault_path(&client, &url, &token, &mount, path)?;
                merge(&mut secrets, vault_secrets, &format!("vault path '{path}'"));
            }
        }
    }

    Ok(secrets)
}

/// Merge `source` into `target`; conflicting keys override with a warning.
fn merge(target: &mut Secrets, source: Secrets, source_label: &str) {
    for (k, v) in source {
        if target.contains_key(&k) {
            tracing::warn!("secret '{k}' overridden by {source_label}");
        }
        target.insert(k, v);
    }
}

/// Resolve one Vault field: it must be a string and every `${VAR}`
/// reference in it must expand. The raw value is never echoed back — it may
/// be a literal token.
fn resolve_vault_field(
    map: &serde_yaml_ng::Mapping,
    key: &str,
) -> Result<String, SpecError> {
    let raw = peek_str_from(map, key).ok_or_else(|| {
        SpecError::Env(format!("bot.secrets.vault.{key} must be a string"))
    })?;
    // The expansion error names the missing variable; the raw value (which
    // may be a literal token) is never echoed back.
    expand_env_only_str(&raw)
        .map_err(|e| SpecError::Env(format!("bot.secrets.vault.{key} is not usable: {e}")))
}

fn peek_str(value: &Value, path: &[&str]) -> Option<String> {
    let mut cur = value;
    for key in path {
        cur = cur.get(key)?;
    }
    cur.as_str().map(str::to_string)
}

fn peek_str_from(map: &serde_yaml_ng::Mapping, key: &str) -> Option<String> {
    map.get(&Value::String(key.to_string()))
        .and_then(|v| v.as_str())
        .map(str::to_string)
}

fn peek_str_vec(map: &serde_yaml_ng::Mapping, key: &str) -> Vec<String> {
    map.get(&Value::String(key.to_string()))
        .and_then(|v| v.as_sequence())
        .map(|seq| {
            seq.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn path_str_value(s: &str) -> Value {
    Value::String(s.to_string())
}

fn expand_env_only(value: &Value) -> Result<Value, SpecError> {
    let empty = Secrets::new();
    let mut v = value.clone();
    super::env::expand_env(&mut v, &empty)?;
    Ok(v)
}

fn expand_env_only_str(s: &str) -> Result<String, SpecError> {
    let v = path_str_value(s);
    expand_env_only(&v).map(|v| v.as_str().map(str::to_string).unwrap_or_default())
}

fn resolve_path(base_dir: &Path, path: &str) -> PathBuf {
    let p = Path::new(path);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        base_dir.join(p)
    }
}

fn load_file(path: &PathBuf) -> Result<Secrets, SpecError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = std::fs::metadata(path) {
            let mode = meta.permissions().mode();
            if mode & 0o077 != 0 {
                tracing::warn!(
                    "secrets file '{}' is readable by group/other (mode {:o}); consider chmod 600",
                    path.display(),
                    mode & 0o777
                );
            }
        }
    }
    let raw = std::fs::read_to_string(path).map_err(|e| {
        SpecError::Env(format!("cannot read secrets file '{}': {e}", path.display()))
    })?;
    let doc: Value = serde_yaml_ng::from_str(&raw)
        .map_err(|e| SpecError::Env(format!("{}: {e}", path.display())))?;
    let Some(mapping) = doc.as_mapping() else {
        return Err(SpecError::Env(format!(
            "secrets file '{}' must contain a flat mapping of scalars",
            path.display()
        )));
    };
    let mut secrets = Secrets::new();
    for (k, v) in mapping {
        let Some(key) = k.as_str() else {
            return Err(SpecError::Env(format!(
                "secrets file '{}': keys must be strings",
                path.display()
            )));
        };
        let value = scalar_to_string(v).ok_or_else(|| {
            SpecError::Env(format!(
                "secrets file '{}': value of '{key}' must be a scalar",
                path.display()
            ))
        })?;
        secrets.insert(key.to_string(), value);
    }
    Ok(secrets)
}

fn scalar_to_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

/// Fetch one Vault KV v2 path: `GET {url}/v1/{mount}/data/{path}`.
fn fetch_vault_path(
    client: &reqwest::blocking::Client,
    url: &str,
    token: &str,
    mount: &str,
    path: &str,
) -> Result<Secrets, SpecError> {
    let fetch_url = format!("{url}/v1/{mount}/data/{path}");
    let resp = client
        .get(&fetch_url)
        .header("X-Vault-Token", token)
        .send()
        .map_err(|e| {
            SpecError::Env(format!("vault request to '{fetch_url}' failed: {e}"))
        })?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().unwrap_or_default();
        return Err(SpecError::Env(format!(
            "vault returned HTTP {} for '{path}': {}",
            status.as_u16(),
            crate::ds::truncate(&body, 200)
        )));
    }
    let body: serde_json::Value = resp.json().map_err(|e| {
        SpecError::Env(format!("vault response for '{path}' is not valid JSON: {e}"))
    })?;
    let data = body
        .get("data")
        .and_then(|d| d.get("data"))
        .and_then(|d| d.as_object())
        .ok_or_else(|| {
            SpecError::Env(format!(
                "vault response for '{path}' is missing data.data (KV v2 expected)"
            ))
        })?;
    let mut secrets = Secrets::new();
    for (k, v) in data {
        let value = match v {
            serde_json::Value::String(s) => s.clone(),
            serde_json::Value::Number(n) => n.to_string(),
            serde_json::Value::Bool(b) => b.to_string(),
            _ => {
                return Err(SpecError::Env(format!(
                    "vault path '{path}': value of '{k}' must be a scalar"
                )));
            }
        };
        secrets.insert(k.clone(), value);
    }
    Ok(secrets)
}



#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn vault_fetch_via_mock_server() {
        let app = axum::Router::new().route(
            "/v1/secret/data/myapp",
            axum::routing::get(|| async {
                axum::response::Response::builder()
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(
                        r#"{"data":{"data":{"db_password":"hunter2","api_key":"sk-1"}}}"#,
                    ))
                    .unwrap()
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });

        // Give the server a moment to bind.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let handle = tokio::task::spawn_blocking(move || {
            fetch_vault_path(
                &reqwest::blocking::Client::new(),
                &format!("http://{addr}"),
                "test-token",
                "secret",
                "myapp",
            )
        });
        let secrets = handle.await.unwrap().unwrap();
        assert_eq!(secrets.get("db_password").map(String::as_str), Some("hunter2"));
        assert_eq!(secrets.get("api_key").map(String::as_str), Some("sk-1"));
    }

    #[tokio::test]
    async fn vault_error_propagates() {
        let app = axum::Router::new().route(
            "/v1/secret/data/missing",
            axum::routing::get(|| async {
                axum::response::Response::builder()
                    .status(404)
                    .body(axum::body::Body::from("not found"))
                    .unwrap()
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let handle = tokio::task::spawn_blocking(move || {
            fetch_vault_path(
                &reqwest::blocking::Client::new(),
                &format!("http://{addr}"),
                "test-token",
                "secret",
                "missing",
            )
        });
        let err = handle.await.unwrap().unwrap_err();
        assert!(err.to_string().contains("HTTP 404"), "unexpected error: {err}");
    }

    #[test]
    fn vault_field_errors_name_the_missing_variable() {
        let map: serde_yaml_ng::Mapping = serde_yaml_ng::from_str(
            r#"url: "${YAMBO_TEST_UNSET_URL}"
token: hvs.literal
"#,
        )
        .unwrap();
        let err = resolve_vault_field(&map, "url").unwrap_err().to_string();
        assert!(
            err.contains("YAMBO_TEST_UNSET_URL"),
            "the error must name the missing variable: {err}"
        );
        // A literal value expands to itself.
        assert_eq!(resolve_vault_field(&map, "token").unwrap(), "hvs.literal");
        // A missing field is a configuration error, not a silent skip.
        let err = resolve_vault_field(&map, "mount").unwrap_err().to_string();
        assert!(err.contains("must be a string"), "unexpected: {err}");
    }

    #[test]
    fn secrets_file_path_must_expand() {
        let spec: serde_yaml_ng::Value = serde_yaml_ng::from_str(
            r#"bot:
  secrets:
    file: "${YAMBO_TEST_UNSET_SECRETS}"
"#,
        )
        .unwrap();
        let err = load_all(&spec, std::path::Path::new(".")).unwrap_err().to_string();
        assert!(
            err.contains("YAMBO_TEST_UNSET_SECRETS"),
            "the error must name the missing variable: {err}"
        );
    }

    #[test]
    fn vault_config_validation() {
        // Missing token is caught by the spec-level validation.
        let src = format!(
            r#"
version: 1
bot:
  token: t1
  secrets:
    vault:
      url: https://vault:8200
      token: ""
      paths: []
"#
        );
        let err = crate::spec::load_spec_from_str(&src).unwrap_err().to_string();
        assert!(err.contains("token must not be empty"), "unexpected error: {err}");
    }
}
