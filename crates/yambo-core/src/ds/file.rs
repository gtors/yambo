//! File datasource: read-only access to local data files.
//!
//! Paths are resolved inside the datasource `root` (the process working
//! directory by default). A path that escapes the root (`../`, absolute
//! paths, symlinks pointing outside) is rejected — the datasource is a data
//! source, not a file browser.

use std::collections::BTreeMap;
use std::path::PathBuf;

use async_trait::async_trait;
use serde_json::Value;

use super::{render_str, Datasource, DsArgs, DsError, DsResult, RenderCx};
use crate::spec::ds::{FileAction, FileDs as FileConfig, FileFormat};

pub struct File {
    root: PathBuf,
    max_bytes: u64,
    actions: BTreeMap<String, FileAction>,
}

impl File {
    pub fn new(cfg: &FileConfig) -> Self {
        let root = cfg
            .root
            .clone()
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."));
        File {
            root,
            max_bytes: cfg.max_bytes,
            actions: cfg.actions.clone(),
        }
    }

    /// Resolve a (templated) path inside the root. Both the root and the
    /// target are canonicalized, so `..` segments and symlinks cannot escape.
    fn resolve(&self, path: &str) -> DsResult<PathBuf> {
        let root = self
            .root
            .canonicalize()
            .map_err(|e| DsError::Other(format!("file root '{}': {e}", self.root.display())))?;
        let target = root.join(path);
        let canonical = target.canonicalize().map_err(|e| {
            DsError::Other(format!("file '{}': {e}", target.display()))
        })?;
        if !canonical.starts_with(&root) {
            return Err(DsError::Other(format!(
                "file '{path}' is outside the datasource root '{}'",
                self.root.display()
            )));
        }
        Ok(canonical)
    }

    fn read(&self, path: &str, format: FileFormat) -> DsResult<Value> {
        let full = self.resolve(path)?;
        let meta = std::fs::metadata(&full)
            .map_err(|e| DsError::Other(format!("file '{}': {e}", full.display())))?;
        if meta.len() > self.max_bytes {
            return Err(DsError::Other(format!(
                "file '{}' is {} bytes, over the {} byte limit",
                full.display(),
                meta.len(),
                self.max_bytes
            )));
        }
        let bytes = std::fs::read(&full)
            .map_err(|e| DsError::Other(format!("file '{}': {e}", full.display())))?;
        match format {
            FileFormat::Json => serde_json::from_slice(&bytes).map_err(|e| {
                DsError::Other(format!("file '{}': invalid JSON: {e}", full.display()))
            }),
            FileFormat::Yaml => serde_yaml_ng::from_slice(&bytes).map_err(|e| {
                DsError::Other(format!("file '{}': invalid YAML: {e}", full.display()))
            }),
            FileFormat::Csv => parse_csv(&bytes, &full),
            FileFormat::Text => Ok(Value::String(String::from_utf8_lossy(&bytes).into_owned())),
        }
    }
}

/// CSV → array of row objects (the first row holds the column names).
fn parse_csv(bytes: &[u8], path: &std::path::Path) -> DsResult<Value> {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(true)
        .from_reader(bytes);
    let headers = reader
        .headers()
        .map_err(|e| DsError::Other(format!("file '{}': {e}", path.display())))?
        .clone();
    let mut rows = Vec::new();
    for record in reader.records() {
        let record = record
            .map_err(|e| DsError::Other(format!("file '{}': {e}", path.display())))?;
        let mut row = serde_json::Map::with_capacity(headers.len());
        for (i, name) in headers.iter().enumerate() {
            row.insert(
                name.to_string(),
                Value::String(record.get(i).unwrap_or_default().to_string()),
            );
        }
        rows.push(Value::Object(row));
    }
    Ok(Value::Array(rows))
}

#[async_trait]
impl Datasource for File {
    async fn check(&self) -> Result<(), String> {
        let root = self
            .root
            .canonicalize()
            .map_err(|e| format!("file root '{}': {e}", self.root.display()))?;
        if !root.is_dir() {
            return Err(format!("file root '{}' is not a directory", root.display()));
        }
        Ok(())
    }

    async fn call(&self, op: &str, _args: DsArgs, cx: RenderCx<'_>) -> DsResult<Value> {
        let Some(action) = self.actions.get(op) else {
            return Err(DsError::Other(format!("unknown action '{op}'")));
        };
        let path = render_str(&cx, &format!("file action '{op}' path"), &action.path)?;
        self.read(&path, action.format)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::Expr;

    fn config(root: &std::path::Path, path: &str) -> FileConfig {
        FileConfig {
            root: Some(root.to_string_lossy().to_string()),
            max_bytes: 1024 * 1024,
            actions: BTreeMap::from([(
                "data".to_string(),
                FileAction {
                    path: path.to_string(),
                    format: FileFormat::Json,
                },
            )]),
        }
    }

    async fn call(ds: &File) -> DsResult<Value> {
        let expr = Expr::new();
        let ctx = serde_json::json!({});
        let cx = RenderCx {
            expr: &expr,
            ctx: &ctx,
        };
        ds.call("data", DsArgs::None, cx).await
    }

    #[tokio::test]
    async fn reads_a_json_file() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("data.json"), r#"{"a": 1}"#).unwrap();
        let ds = File::new(&config(dir.path(), "data.json"));
        assert_eq!(call(&ds).await.unwrap(), serde_json::json!({"a": 1}));
    }

    #[tokio::test]
    async fn rejects_paths_outside_the_root() {
        let dir = tempfile::tempdir().unwrap();
        let outside = dir.path().parent().unwrap().join("outside.json");
        std::fs::write(&outside, "{}").unwrap();
        let ds = File::new(&config(dir.path(), "../outside.json"));
        let err = call(&ds).await.unwrap_err().to_string();
        assert!(err.contains("outside the datasource root"), "unexpected error: {err}");
    }
}
