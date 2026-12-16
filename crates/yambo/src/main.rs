//! yambo CLI: run bots, validate specs and emit the spec JSON Schema.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use clap::{Parser, Subcommand};
use yambo_core::spec::{load_spec, BotSpec};

#[derive(Parser)]
#[command(
    name = "yambo",
    version,
    about = "Declarative YAML Telegram bot framework",
    long_about = "yambo runs Telegram bots described by a declarative YAML spec: \
                  datasources (postgres/http/llm/exec), pipelines and handlers."
)]
struct Cli {
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the bot with the given spec file.
    Run {
        /// Path to the bot spec YAML file.
        config: PathBuf,
        /// Log output format: text (default) or json.
        #[arg(long, default_value = "text")]
        log_format: String,
    },
    /// Validate a spec file (structure, references, templates; no connections).
    Validate {
        /// Path to the bot spec YAML file.
        config: PathBuf,
    },
    /// Check persistence and every datasource's connectivity.
    Doctor {
        /// Path to the bot spec YAML file.
        config: PathBuf,
        /// Per-check timeout.
        #[arg(long, default_value = "10s")]
        timeout: String,
    },
    /// Emit the JSON Schema of the spec for editor autocompletion.
    Schema {
        /// Write the schema to this file instead of stdout.
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// Run a pipeline against mock datasource responses: no external
    /// calls, nothing delivered (Ansible check-mode analog for bots).
    DryRun {
        /// Path to the bot spec YAML file.
        config: PathBuf,
        /// Pipeline to run.
        pipeline: String,
        /// Pipeline args as a JSON object string.
        #[arg(long)]
        args: Option<String>,
        /// YAML file with mock responses: `datasource: { op: <JSON response> }`;
        /// LLM/exec steps mock via the `default` entry.
        #[arg(long)]
        mock: Option<PathBuf>,
        /// Also print the resolved step outputs as JSON.
        #[arg(long)]
        steps: bool,
    },
}

fn init_tracing(json: bool) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("yambo=info,teloxide=warn"));
    let registry = tracing_subscriber::fmt().with_env_filter(filter);
    if json {
        registry.json().init();
    } else {
        registry.init();
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Cmd::Validate { config } => {
            init_tracing(false);
            match load_spec(&config) {
                Ok(_) => println!("Config is valid: {}", config.display()),
                Err(e) => {
                    eprintln!("{e}");
                    std::process::exit(1);
                }
            }
            Ok(())
        }
        Cmd::Doctor { config, timeout } => {
            init_tracing(false);
            let timeout = humantime::parse_duration(&timeout)
                .with_context(|| format!("invalid --timeout '{}'", timeout))?;
            let spec = load_spec(&config).with_context(|| format!("loading {}", config.display()))?;
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .context("building tokio runtime")?;
            let ok = runtime.block_on(run_doctor(&spec, timeout));
            if !ok {
                std::process::exit(1);
            }
            Ok(())
        }
        Cmd::DryRun {
            config,
            pipeline,
            args,
            mock,
            steps,
        } => {
            init_tracing(false);
            let spec =
                Arc::new(load_spec(&config).with_context(|| format!("loading {}", config.display()))?);
            let mocks = match mock {
                Some(path) => {
                    let raw = std::fs::read_to_string(&path)
                        .with_context(|| format!("reading {}", path.display()))?;
                    yambo_core::dryrun::DryRunMocks::from_yaml_str(&raw)
                        .map_err(|e| anyhow!("parsing {}: {e}", path.display()))?
                }
                None => yambo_core::dryrun::DryRunMocks::default(),
            };
            let args: serde_json::Value = match args {
                Some(raw) => serde_json::from_str(&raw)
                    .with_context(|| format!("parsing --args '{raw}'"))?,
                None => serde_json::json!({}),
            };
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .context("building tokio runtime")?;
            let out = runtime.block_on(yambo_core::dryrun::dry_run_pipeline(
                spec, &pipeline, args, mocks,
            ));
            let yambo_core::dryrun::DryRunOutput { pipeline, output, error, steps: step_outputs } = out;
            match output {
                Some(text) => {
                    if steps {
                        let json = serde_json::to_string_pretty(&step_outputs)
                            .context("serializing step outputs")?;
                        println!("{json}");
                    }
                    println!("{text}");
                }
                None => {
                    eprintln!("Pipeline '{pipeline}' failed:\n{}", error.unwrap_or_default());
                    std::process::exit(1);
                }
            }
            Ok(())
        }
        Cmd::Schema { out } => {
            init_tracing(false);
            match out {
                Some(path) => {
                    let schema = schemars::schema_for!(BotSpec);
                    let json = serde_json::to_string_pretty(&schema)?;
                    std::fs::write(&path, format!("{json}\n"))
                        .with_context(|| format!("writing {}", path.display()))?;
                    println!("Schema written to {}", path.display());
                }
                None => {
                    let schema = schemars::schema_for!(BotSpec);
                    let json = serde_json::to_string_pretty(&schema)?;
                    println!("{json}");
                }
            }
            Ok(())
        }
        Cmd::Run { config, log_format } => {
            let json = match log_format.as_str() {
                "text" => false,
                "json" => true,
                other => {
                    anyhow::bail!("invalid --log-format '{other}': use 'text' or 'json'");
                }
            };
            init_tracing(json);
            // An initial load gives early validation errors and the bot
            // token; the runtime itself re-reads the file on SIGHUP.
            let spec = load_spec(&config).with_context(|| format!("loading {}", config.display()))?;
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .context("building tokio runtime")?;
            // Transport mode is fixed per process (the token lives in the
            // Bot); SIGHUP reloads everything else.
            let transport: Arc<dyn yambo_core::transport::Transport> = runtime
                .block_on(async {
                    anyhow::Ok(match &spec.bot.webhook {
                        Some(cfg) => Arc::new(
                            yambo_teloxide::TeloxideTransport::new_webhook(
                                &spec.bot.token,
                                cfg,
                                spec.bot.proxy.as_deref(),
                            )
                            .await
                            .context("webhook setup")?,
                        ),
                        None => Arc::new(
                            yambo_teloxide::TeloxideTransport::new_polling(
                                &spec.bot.token,
                                spec.bot.proxy.as_deref(),
                            )
                            .context("telegram client setup")?,
                        ),
                    })
                })?;
            runtime
                .block_on(yambo_core::runtime::run(&config, transport))
                .map_err(anyhow::Error::from)?;
            Ok(())
        }
    }
}

/// Connectivity checks for persistence and every datasource; returns true
/// when everything is healthy.
async fn run_doctor(spec: &BotSpec, timeout: Duration) -> bool {
    let mut all_ok = true;

    // Persistence.
    match spec.persistence.backend {
        yambo_core::spec::PersistenceBackend::Memory => {
            println!("✓ persistence: memory (in-process, nothing to check)");
        }
        backend @ (yambo_core::spec::PersistenceBackend::Sqlite
        | yambo_core::spec::PersistenceBackend::Postgres) => {
            let url = spec.persistence.url.clone().unwrap_or_default();
            // The url may carry a password: never print it verbatim.
            let shown = yambo_core::state::redact_url(&url);
            let attempt = yambo_core::state::SqlStateStore::connect(&url);
            match tokio::time::timeout(timeout, attempt).await {
                Ok(Ok(_)) => println!("✓ persistence: {backend:?} ({shown})"),
                Ok(Err(e)) => {
                    println!("✗ persistence: {backend:?} ({shown}): {e}");
                    all_ok = false;
                }
                Err(_) => {
                    println!("✗ persistence: {backend:?} ({shown}): timed out after {timeout:?}");
                    all_ok = false;
                }
            }
        }
    }

    // Datasources.
    let registry = match yambo_core::ds::build_registry(
        spec,
        Arc::new(yambo_core::metrics::MetricsRegistry::new()),
    ) {
        Ok(r) => r,
        Err(e) => {
            println!("✗ datasources: {e}");
            return false;
        }
    };
    for (name, ds_spec) in &spec.datasources {
        let label = format!("{name} ({})", ds_spec.type_name());
        let ds = match registry.get(name) {
            Ok(ds) => ds,
            Err(e) => {
                println!("✗ {label}: {e}");
                all_ok = false;
                continue;
            }
        };
        match tokio::time::timeout(timeout, ds.check()).await {
            Ok(Ok(())) => println!("✓ {label}"),
            Ok(Err(e)) => {
                println!("✗ {label}: {e}");
                all_ok = false;
            }
            Err(_) => {
                println!("✗ {label}: timed out after {timeout:?}");
                all_ok = false;
            }
        }
    }
    all_ok
}
