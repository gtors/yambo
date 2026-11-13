//! Environment variable and secret expansion over the raw spec tree.
//!
//! Syntax: `${VAR}` / `${VAR:-default}` for environment variables and
//! `${secret.NAME}` for values loaded by [`super::secrets`] from
//! `bot.secrets.file` and/or Vault. Expansion is fail-fast: a missing (or
//! empty) reference without a default is a load error naming the reference.
//! Expansion happens once, before deserialization; expanded values are never
//! re-expanded. Secrets never enter the runtime template context, so they
//! cannot leak into replies.

use super::SpecError;

/// Values loaded by [`super::secrets`], referenced as `${secret.NAME}`.
pub use super::secrets::Secrets;

pub fn expand_env(value: &mut serde_yaml_ng::Value, secrets: &Secrets) -> Result<(), SpecError> {
    match value {
        serde_yaml_ng::Value::String(s) => {
            let expanded = expand_string(s, secrets)?;
            *s = expanded;
        }
        serde_yaml_ng::Value::Sequence(seq) => {
            for v in seq {
                expand_env(v, secrets)?;
            }
        }
        serde_yaml_ng::Value::Mapping(map) => {
            for (_, v) in map.iter_mut() {
                expand_env(v, secrets)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Environment-only expansion (used for the secrets file path itself, where
/// secrets are not yet available).
pub fn expand_env_only(value: &mut serde_yaml_ng::Value) -> Result<(), SpecError> {
    let empty = Secrets::new();
    expand_env(value, &empty)
}

fn expand_string(s: &str, secrets: &Secrets) -> Result<String, SpecError> {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let end = after.find('}').ok_or_else(|| {
            SpecError::Env("unterminated ${...} reference in spec".to_string())
        })?;
        let inner = &after[..end];
        let (name, default) = match inner.split_once(":-") {
            Some((n, d)) => (n, Some(d)),
            None => (inner, None),
        };
        // `${secret.NAME}` reads from the secrets file; everything else is
        // an environment variable.
        let resolved = if let Some(secret_name) = name.strip_prefix("secret.") {
            check_name("secret", secret_name)?;
            match secrets.get(secret_name) {
                Some(v) if !v.is_empty() => Some(v.clone()),
                // Bash-like semantics for `:-`: an empty value counts as unset.
                _ => match default {
                    Some(d) => Some(d.to_string()),
                    None => {
                        return Err(SpecError::Env(format!(
                            "secret '{secret_name}' is not defined (secrets file missing it?)"
                        )));
                    }
                },
            }
        } else {
            check_name("env", name)?;
            match std::env::var(name) {
                Ok(v) if !v.is_empty() => Some(v),
                // Bash-like semantics for `:-`: an empty value counts as unset.
                _ => default.map(|d| d.to_string()),
            }
        };
        match resolved {
            Some(v) => out.push_str(&v),
            None => {
                return Err(SpecError::Env(format!(
                    "environment variable '{name}' is not set or empty"
                )));
            }
        }
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

fn check_name(namespace: &str, name: &str) -> Result<(), SpecError> {
    let valid = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
        && name.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
    if valid {
        Ok(())
    } else {
        Err(SpecError::Env(format!("invalid {namespace} reference name '{name}'")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn expand(s: &str) -> Result<String, SpecError> {
        expand_string(s, &Secrets::new())
    }

    fn expand_with(s: &str, secrets: &Secrets) -> Result<String, SpecError> {
        expand_string(s, secrets)
    }

    #[test]
    fn plain_string_untouched() {
        assert_eq!(expand("hello world").unwrap(), "hello world");
    }

    #[test]
    fn expands_set_variable() {
        // Safe here: this test only reads back the value it just set.
        unsafe { std::env::set_var("YAMBO_TEST_VAR", "value") };
        assert_eq!(expand("${YAMBO_TEST_VAR}").unwrap(), "value");
        assert_eq!(expand("a-${YAMBO_TEST_VAR}-b").unwrap(), "a-value-b");
    }

    #[test]
    fn missing_variable_fails_with_name() {
        let err = expand("${YAMBO_TEST_MISSING_XYZ}").unwrap_err();
        assert!(err.to_string().contains("YAMBO_TEST_MISSING_XYZ"));
    }

    #[test]
    fn default_is_used_when_missing() {
        assert_eq!(expand("${YAMBO_TEST_MISSING_XYZ:-fallback}").unwrap(), "fallback");
    }

    #[test]
    fn default_is_used_when_empty() {
        unsafe { std::env::set_var("YAMBO_TEST_EMPTY", "") };
        assert_eq!(expand("${YAMBO_TEST_EMPTY:-fb}").unwrap(), "fb");
    }

    #[test]
    fn invalid_names_rejected() {
        assert!(expand("${1BAD}").is_err());
        assert!(expand("${BAD-NAME}").is_err());
        assert!(expand("${}").is_err());
    }

    #[test]
    fn unterminated_reference_rejected() {
        assert!(expand("${UNCLOSED").is_err());
    }

    #[test]
    fn secrets_expand_from_file_map() {
        let mut secrets = Secrets::new();
        secrets.insert("api_key".to_string(), "sk-123".to_string());
        assert_eq!(expand_with("${secret.api_key}", &secrets).unwrap(), "sk-123");
        assert_eq!(
            expand_with("Bearer ${secret.api_key}", &secrets).unwrap(),
            "Bearer sk-123"
        );
    }

    #[test]
    fn missing_secret_fails_with_name() {
        let secrets = Secrets::new();
        let err = expand_with("${secret.nope}", &secrets).unwrap_err();
        assert!(err.to_string().contains("secret 'nope'"), "unexpected error: {err}");
    }

    #[test]
    fn secret_default_used_when_missing() {
        let secrets = Secrets::new();
        assert_eq!(
            expand_with("${secret.nope:-fb}", &secrets).unwrap(),
            "fb"
        );
    }

    #[test]
    fn secrets_do_not_shadow_env_namespace() {
        // A missing env var is an env error even when a secret exists.
        let mut secrets = Secrets::new();
        secrets.insert("X".to_string(), "v".to_string());
        let err = expand_with("${X}", &secrets).unwrap_err();
        assert!(err.to_string().contains("environment variable"), "unexpected error: {err}");
    }
}
