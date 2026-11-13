//! Plugin datasource: runtime extension via a persistent subprocess.
//!
//! Protocol: JSON-lines over stdin/stdout (sequential, one request → one
//! response). Request: `{"op": "name", "params": {...}}`. Response:
//! `{"result": {...}}` or `{"error": "reason"}`. Health check: `ping` →
//! `pong`. The plugin process is spawned at datasource creation and lives
//! for the whole process — it holds its own connections and state.

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::Mutex;

use super::{Datasource, DsArgs, DsError, DsResult, RenderCx};
use crate::spec::ds::PluginSpec;

pub struct Plugin {
    /// stdin and stdout under one lock: separate locks let two concurrent
    /// calls interleave their writes and reads and swap responses.
    io: Mutex<PluginIo>,
    actions: BTreeMap<String, Value>,
    request_counter: std::sync::atomic::AtomicU64,
    /// Deadline for one request/response exchange.
    timeout: std::time::Duration,
}

struct PluginIo {
    stdin: ChildStdin,
    stdout: tokio::io::BufReader<ChildStdout>,
    /// The process handle. It is spawned with `kill_on_drop(true)`, so it
    /// must live as long as the datasource: a local that goes out of scope
    /// at the end of `spawn` would kill the plugin before the first call.
    _child: tokio::process::Child,
}

impl Plugin {
    pub fn spawn(cfg: &PluginSpec, actions: BTreeMap<String, Value>) -> Result<Self, String> {
        let cmd = &cfg.command;
        if cmd.is_empty() || cmd[0].trim().is_empty() {
            return Err("plugin command must not be empty".to_string());
        }
        let mut process = tokio::process::Command::new(&cmd[0]);
        process.args(&cmd[1..]);
        process.envs(cfg.env.iter());
        if let Some(dir) = &cfg.cwd {
            process.current_dir(dir);
        }
        process
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::inherit())
            .kill_on_drop(true);
        let mut child = process
            .spawn()
            .map_err(|e| format!("failed to spawn plugin '{}': {e}", cmd[0]))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| "plugin stdin is closed".to_string())?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| "plugin stdout is closed".to_string())?;
        Ok(Plugin {
            io: Mutex::new(PluginIo {
                stdin,
                stdout: tokio::io::BufReader::new(stdout),
                _child: child,
            }),
            actions,
            request_counter: std::sync::atomic::AtomicU64::new(1),
            timeout: cfg.timeout.0,
        })
    }

    async fn send_request(&self, op: &str, params: &Value) -> Result<Value, String> {
        let id = self
            .request_counter
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let request =
            serde_json::json!({ "id": id.to_string(), "op": op, "params": params });
        let mut line =
            serde_json::to_string(&request).map_err(|e| format!("serialize: {e}"))?;
        line.push('\n');

        // One lock for the whole request/response exchange, bounded by the
        // datasource timeout: a plugin that never answers must not hold the
        // lock (and the step) forever. A late answer is caught by the id
        // check below on the next call.
        let mut io = self.io.lock().await;
        let exchange = async {
            io.stdin.write_all(line.as_bytes()).await?;
            io.stdin.flush().await?;
            let mut response_line = String::new();
            io.stdout.read_line(&mut response_line).await?;
            Ok::<String, std::io::Error>(response_line)
        };
        let response_line = tokio::time::timeout(self.timeout, exchange)
            .await
            .map_err(|_| {
                format!(
                    "plugin did not answer '{op}' within {}",
                    humantime::format_duration(self.timeout)
                )
            })?
            .map_err(|e| format!("plugin io failed: {e}"))?;
        drop(io);

        if response_line.trim().is_empty() {
            return Err("plugin process died (empty response)".to_string());
        }
        let response: Value = serde_json::from_str(response_line.trim())
            .map_err(|e| format!("plugin response is not valid JSON: {e}"))?;

        if let Some(err) = response.get("error").and_then(Value::as_str) {
            return Err(err.to_string());
        }
        // The id is optional in the documented protocol, but a plugin that
        // echoes one must echo the right one: a mismatch means the stream is
        // out of sync and the result belongs to another call.
        if let Some(got) = response.get("id").and_then(Value::as_str) {
            if got != id.to_string() {
                return Err(format!(
                    "plugin response id '{got}' does not match request id '{id}'"
                ));
            }
        }
        Ok(response.get("result").cloned().unwrap_or(Value::Null))
    }
}

#[async_trait]
impl Datasource for Plugin {
    async fn check(&self) -> Result<(), String> {
        let result = self
            .send_request("ping", &serde_json::json!({}))
            .await?;
        if result.as_str() == Some("pong") {
            Ok(())
        } else {
            Err(format!("ping returned {result:?} instead of pong"))
        }
    }

    async fn call(&self, op: &str, args: DsArgs, _cx: RenderCx<'_>) -> DsResult<Value> {
        if !self.actions.contains_key(op) {
            return Err(DsError::Other(format!("unknown op '{op}'")));
        }
        let DsArgs::Named(params) = args else {
            return Err(DsError::Other(
                "plugin datasource expects named parameters".to_string(),
            ));
        };
        let params_json = serde_json::json!(params);
        self.send_request(op, &params_json)
            .await
            .map_err(DsError::Other)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::de::HumanDuration;

    /// A responder that answers every request line with a fixed JSON
    /// object: `sed` rewrites the line, so no shell is involved. `-u`
    /// makes it flush per line — without it sed block-buffers stdout
    /// and the answer never arrives.
    fn responder() -> Vec<String> {
        let sed = std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())
            .map(|dir| dir.join("sed"))
            .find(|p| p.is_file())
            .expect("sed must be available for this test");
        vec![
            sed.to_string_lossy().into_owned(),
            "-u".to_string(),
            "s/^.*$/{\"result\":\"pong\"}/".to_string(),
        ]
    }

    fn spec(command: Vec<String>) -> PluginSpec {
        PluginSpec {
            command,
            env: BTreeMap::new(),
            cwd: None,
            timeout: HumanDuration::new(std::time::Duration::from_secs(5)),
        }
    }

    #[tokio::test]
    async fn the_process_survives_the_spawn_call() {
        // Regression: the child handle used to be a local of `spawn`, so
        // `kill_on_drop` killed the plugin before the first request.
        let plugin = Plugin::spawn(
            &spec(responder()),
            BTreeMap::from([("ping".to_string(), serde_json::json!({}))]),
        )
        .expect("plugin spawns");
        plugin.check().await.expect("ping must be answered");
        // A second exchange proves the pipes are still usable.
        plugin.check().await.expect("the plugin must stay alive");
    }

    #[tokio::test]
    async fn a_silent_plugin_times_out() {
        let mut cfg = spec(responder());
        // `sleep` never writes a response line.
        cfg.command = vec!["/bin/sleep".to_string(), "5".to_string()];
        cfg.timeout = HumanDuration::new(std::time::Duration::from_millis(150));
        let plugin = Plugin::spawn(
            &cfg,
            BTreeMap::from([("ping".to_string(), serde_json::json!({}))]),
        )
        .expect("plugin spawns");
        let err = plugin.check().await.unwrap_err();
        assert!(err.contains("did not answer"), "unexpected: {err}");
    }
}
