//! Every example spec must load and validate — with no connection and no
//! developer environment: the load-time env references get dummy values and
//! nothing is fetched (secrets are only read when the spec references them).

use std::path::{Path, PathBuf};

fn yaml_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            yaml_files(&path, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some("yaml") {
            out.push(path);
        }
    }
}

/// Variables referenced as `${VAR}` — without a `:-default`, so the spec
/// cannot load unless the environment provides them.
fn required_vars(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = text;
    while let Some(start) = rest.find("${") {
        rest = &rest[start + 2..];
        let Some(end) = rest.find('}') else {
            break;
        };
        let reference = &rest[..end];
        rest = &rest[end + 1..];
        if reference.contains(":-") || reference.starts_with("secret.") {
            continue;
        }
        out.push(reference.to_string());
    }
    out
}

/// A value that keeps the shape the spec expects.
fn dummy_for(name: &str) -> &'static str {
    match name {
        "ANALYTICS_DSN" | "ORDERS_DB" | "PG_DSN" | "YAMBO_PG_DSN" => {
            "postgres://u:p@localhost/db"
        }
        "REDIS_URL" => "redis://127.0.0.1:6379/0",
        _ => "dummy",
    }
}

/// Only with every datasource compiled in: a feature-less build rejects
/// every datasource type by design.
#[cfg(feature = "full")]
#[test]
fn every_example_spec_loads() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples")
        .canonicalize()
        .expect("examples directory");
    let mut files = Vec::new();
    yaml_files(&root, &mut files);
    files.sort();
    assert!(!files.is_empty(), "no example specs found under {}", root.display());

    for file in &files {
        let text = std::fs::read_to_string(file).expect("example reads");
        for name in required_vars(&text) {
            if std::env::var_os(&name).is_some() {
                continue;
            }
            // SAFETY: this test binary holds a single test, so no other
            // thread reads the environment while it runs.
            unsafe { std::env::set_var(&name, dummy_for(&name)) };
        }
    }

    let mut checked = 0;
    for file in &files {
        let text = std::fs::read_to_string(file).expect("example reads");
        // Fragments (mocks, imported pieces) are not specs.
        if !text.lines().any(|l| l.trim_start().starts_with("version:")) {
            continue;
        }
        // A spec that references `${secret.*}` needs a live Vault; the
        // secrets module has its own tests for that path.
        if text.contains("${secret.") {
            continue;
        }
        let spec = yambo_core::spec::load_spec(file)
            .unwrap_or_else(|e| panic!("{} must load and validate: {e}", file.display()));
        assert_eq!(spec.version, 1, "{}", file.display());
        checked += 1;
    }
    assert!(checked >= 10, "expected the example specs to be checked, got {checked}");
}