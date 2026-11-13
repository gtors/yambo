//! exec datasource: run system binaries. Commands are spawned directly from
//! an argv array — never through a shell — and step arguments are appended.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::io::AsyncReadExt;

use super::{truncate, Datasource, DsArgs, DsError, DsResult, RenderCx};
use crate::spec::ds::ExecDs as ExecConfig;

pub struct Exec {
    argv: Vec<String>,
    env: BTreeMap<String, String>,
    cwd: Option<String>,
    timeout: Duration,
    allow_fail: bool,
    inherit_env: bool,
}

impl Exec {
    pub fn new(cfg: &ExecConfig) -> Self {
        Exec {
            argv: cfg.argv.clone(),
            env: cfg.env.clone(),
            cwd: cfg.cwd.clone(),
            timeout: cfg.timeout.0,
            allow_fail: cfg.allow_fail,
            inherit_env: cfg.inherit_env,
        }
    }
}

#[async_trait]
impl Datasource for Exec {
    async fn check(&self) -> Result<(), String> {
        // Presence only: the binary is never executed by the probe.
        let bin = &self.argv[0];
        if Path::new(bin).exists() || find_on_path(bin).is_some() {
            Ok(())
        } else {
            Err(format!("binary '{bin}' not found"))
        }
    }

    async fn call(&self, op: &str, args: DsArgs, _cx: RenderCx<'_>) -> DsResult<Value> {
        if !op.is_empty() {
            return Err(DsError::Other(format!(
                "exec datasource has no named operations, got '{op}'"
            )));
        }
        let DsArgs::Exec(extra) = args else {
            return Err(DsError::Other(
                "exec datasource expects rendered argv arguments".to_string(),
            ));
        };

        let mut cmd = tokio::process::Command::new(&self.argv[0]);
        cmd.args(&self.argv[1..]);
        cmd.args(&extra);
        if !self.inherit_env {
            // Hand the child only what the spec declares: the bot's own
            // environment carries the token and the database passwords.
            cmd.env_clear();
        }
        cmd.envs(self.env.iter());
        if let Some(cwd) = &self.cwd {
            cmd.current_dir(cwd);
        }
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let mut child = cmd.spawn().map_err(|e| {
            DsError::Other(format!("failed to spawn '{}': {e}", self.argv[0]))
        })?;

        // Read both pipes ourselves instead of `wait_with_output`: that
        // buffers without a limit, and a fast-spewing child can exhaust the
        // process memory inside the timeout window. Reading with a cap and
        // killing the child on overflow keeps the failure cheap.
        let stdout_pipe = child.stdout.take();
        let stderr_pipe = child.stderr.take();
        let limit = super::MAX_RESPONSE_BYTES as u64;
        let read = async {
            let stdout = async {
                let mut out = Vec::new();
                if let Some(pipe) = stdout_pipe {
                    pipe.take(limit + 1).read_to_end(&mut out).await?;
                }
                Ok::<_, std::io::Error>(out)
            };
            let stderr = async {
                let mut err = Vec::new();
                if let Some(pipe) = stderr_pipe {
                    pipe.take(limit + 1).read_to_end(&mut err).await?;
                }
                Ok::<_, std::io::Error>(err)
            };
            let (out, err) = tokio::try_join!(stdout, stderr)?;
            Ok::<_, std::io::Error>((out, err))
        };
        let (stdout, stderr) = tokio::time::timeout(self.timeout, read)
            .await
            .map_err(|_| {
                // `kill_on_drop` reaps the child when it goes out of scope.
                DsError::Other(format!(
                    "exec '{}' timed out after {}",
                    self.argv[0],
                    humantime::format_duration(self.timeout)
                ))
            })?
            .map_err(|e| DsError::Other(format!("exec '{}': {e}", self.argv[0])))?;

        if stdout.len() as u64 > limit || stderr.len() as u64 > limit {
            let _ = child.kill().await;
            return Err(DsError::Other(format!(
                "exec '{}' produced more than {} bytes of output",
                self.argv[0],
                super::MAX_RESPONSE_BYTES
            )));
        }

        let status = child
            .wait()
            .await
            .map_err(|e| DsError::Other(format!("exec '{}': {e}", self.argv[0])))?;

        let stdout = String::from_utf8_lossy(&stdout).into_owned();
        let stderr = String::from_utf8_lossy(&stderr).into_owned();
        let exit_code = status.code().unwrap_or(-1);

        if !status.success() && !self.allow_fail {
            return Err(DsError::Other(format!(
                "exec '{}' failed with exit code {}; stderr: {}",
                self.argv[0],
                exit_code,
                truncate(stderr.trim(), 300)
            )));
        }

        Ok(json!({ "stdout": stdout, "stderr": stderr, "exit_code": exit_code }))
    }
}

/// Resolve a bare command name against `PATH` (absolute/relative paths are
/// used as-is).
fn find_on_path(bin: &str) -> Option<PathBuf> {
    if bin.contains('/') {
        return None;
    }
    // PATH is a list of directories separated by the platform list
    // separator (':' on unix) — not by the path separator.
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join(bin))
        .find(|p| p.is_file())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::de::HumanDuration;

    fn env_config(inherit_env: bool) -> ExecConfig {
        let env_bin = find_on_path("env").expect("env must be on PATH for this test");
        ExecConfig {
            argv: vec![env_bin.to_string_lossy().into_owned()],
            env: BTreeMap::from([("YAMBO_TEST".to_string(), "declared".to_string())]),
            cwd: None,
            timeout: HumanDuration::new(Duration::from_secs(5)),
            allow_fail: false,
            inherit_env,
        }
    }

    async fn run_env(cfg: &ExecConfig) -> String {
        let exec = Exec::new(cfg);
        let expr = crate::expr::Expr::new();
        let ctx = json!({});
        let out = exec
            .call("", DsArgs::Exec(Vec::new()), RenderCx { expr: &expr, ctx: &ctx })
            .await
            .unwrap();
        out["stdout"].as_str().unwrap().to_string()
    }

    #[tokio::test]
    async fn inherit_env_false_hides_the_bot_environment() {
        let stdout = run_env(&env_config(false)).await;
        assert!(stdout.contains("YAMBO_TEST=declared"), "declared env must reach the child: {stdout}");
        assert!(
            !stdout.contains("PATH="),
            "the child must not inherit the bot environment: {stdout}"
        );
    }

    #[tokio::test]
    async fn inherit_env_true_passes_the_process_environment() {
        let stdout = run_env(&env_config(true)).await;
        assert!(stdout.contains("PATH="), "the default keeps the inherited environment: {stdout}");
    }

    #[test]
    fn inherit_env_defaults_to_true_in_the_spec() {
        let cfg: ExecConfig = serde_yaml_ng::from_str(r#"argv: [/bin/echo]"#).unwrap();
        assert!(cfg.inherit_env, "existing specs must keep the inherited environment");
        let cfg: ExecConfig =
            serde_yaml_ng::from_str(r#"argv: [/bin/echo]
inherit_env: false"#)
                .unwrap();
        assert!(!cfg.inherit_env);
    }

    #[test]
    fn bare_names_are_resolved_through_the_path_list() {
        let found = find_on_path("env").expect("env is on PATH");
        assert!(found.is_absolute(), "unexpected: {found:?}");
        assert!(found.ends_with("env"), "unexpected: {found:?}");
        // An explicit path is used as-is, a missing name resolves to nothing.
        assert_eq!(find_on_path("/bin/echo"), None);
        assert_eq!(find_on_path("definitely-not-a-real-binary-yambo"), None);
    }

    #[tokio::test]
    async fn check_finds_binary_and_reports_missing() {
        let cfg = ExecConfig {
            argv: vec!["/bin/echo".to_string()],
            env: BTreeMap::new(),
            cwd: None,
            timeout: HumanDuration::new(Duration::from_secs(5)),
            allow_fail: false,
            inherit_env: true,
        };
        let exec = Exec::new(&cfg);
        assert!(exec.check().await.is_ok());

        let missing = ExecConfig {
            argv: vec!["/definitely/not/a/real/binary/yambo".to_string()],
            ..cfg
        };
        let exec = Exec::new(&missing);
        let err = exec.check().await.unwrap_err();
        assert!(err.contains("not found"), "unexpected error: {err}");
    }
}
