//! Runtime wiring: load spec → init datasources → polling loop with
//! scheduler and SIGHUP hot reload → dispatch.
//!
//! Hot reload (`SIGHUP`): the spec is re-read and a new "generation"
//! (registry, engine, dispatcher, schedules) is built; in-flight tasks keep
//! running on the previous generation. Active dialogs are dropped (dialog
//! state references handler positions of the spec generation). Rate-limit
//! and LLM-budget counters, the state store and the Telegram transport are
//! reused — the bot token cannot change without a restart (the pacing
//! wrapper around the transport is rebuilt, its slot state restarts, and so
//! is the expression environment with its i18n catalog). A spec that
//! fails validation on reload is rejected and the previous generation keeps
//! running. Missed schedule runs do not fire.

use std::future::Future;
use std::path::Path;
use std::sync::Arc;

use chrono::Local;

use crate::cache::TtlCache;
use crate::dispatch::Dispatcher;
use crate::ds::{build_registry, DsRegistry};
use crate::engine::Engine;
use crate::expr::Expr;
use crate::limits::Limiter;
use crate::metrics::MetricsRegistry;
use crate::schedule;
use crate::spec::{load_spec, BotSpec, PersistenceBackend};
use crate::state::{MemoryStateStore, StateStore};
use crate::transport::Transport;

/// Start the Prometheus exposition server for the metrics registry.
async fn start_metrics_server(
    cfg: &crate::spec::MetricsSpec,
    metrics: Arc<MetricsRegistry>,
) -> Result<(), RuntimeError> {
    use axum::routing::get;

    let path = if cfg.path.starts_with('/') {
        cfg.path.clone()
    } else {
        format!("/{}", cfg.path)
    };
    let addr: std::net::SocketAddr = cfg.address.parse().map_err(|e| {
        RuntimeError::State(format!("invalid metrics address '{}': {e}", cfg.address))
    })?;
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| RuntimeError::State(format!("cannot bind metrics address {addr}: {e}")))?;
    let app = axum::Router::new().route(
        &path,
        get(move || {
            let metrics = metrics.clone();
            async move {
                axum::response::Response::builder()
                    .header("content-type", "text/plain; version=0.0.4; charset=utf-8")
                    .body(axum::body::Body::from(metrics.render_prometheus()))
                    .expect("static response parts")
            }
        }),
    );
    tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, app).await {
            tracing::error!("metrics server error: {e}");
        }
    });
    Ok(())
}

#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    #[error("{0}")]
    Config(String),
    #[error("{0}")]
    Registry(String),
    #[error("{0}")]
    Schedule(String),
    #[error("{0}")]
    State(String),
}

/// One spec generation: everything rebuilt on reload except state store,
/// limiter, expression environment and transport.
struct Generation {
    dispatcher: Arc<Dispatcher>,
    schedules: Vec<schedule::ScheduleEntry>,
    /// Event consumers; aborted when the generation is replaced.
    events: Vec<tokio::task::JoinHandle<()>>,
}

fn build_generation(
    spec: Arc<BotSpec>,
    limiter: Arc<Limiter>,
    metrics: Arc<MetricsRegistry>,
    state: Arc<dyn StateStore>,
    transport: Arc<dyn Transport>,
) -> Result<Generation, RuntimeError> {
    let registry: DsRegistry = build_registry(&spec, metrics.clone()).map_err(RuntimeError::Registry)?;
    // Rebuilt per generation: the i18n catalog lives inside the expression
    // environment, so reusing it would silently ignore `bot.i18n` changes
    // (and desynchronize `t()` from the new spec).
    let expr = Arc::new(Expr::with_i18n(spec.bot.i18n.clone().map(Arc::new)));
    // Outbound pacing wraps the transport here so every send — replies,
    // progress edits, schedule and event deliveries — is paced and retried.
    // A reload rebuilds the wrapper, so its slot state restarts.
    let transport: Arc<dyn Transport> = Arc::new(crate::pacing::PacedTransport::new(
        transport,
        spec.bot.limits.outbound.as_ref(),
    ));
    let cache = Arc::new(TtlCache::new());
    let concurrency = Arc::new(crate::limits::Concurrency::new(
        spec.bot.limits.concurrency.as_ref(),
    ));
    let engine = Arc::new(Engine::new(
        spec.clone(),
        registry,
        cache,
        expr.clone(),
        metrics.clone(),
        state.clone(),
        concurrency.clone(),
    ));
    let dispatcher = Arc::new(Dispatcher::new(
        spec.clone(),
        engine,
        expr,
        state,
        transport,
        limiter,
        metrics.clone(),
        concurrency,
    ));
    let schedules =
        schedule::build_entries(&spec, Local::now()).map_err(RuntimeError::Schedule)?;
    let events = crate::events::spawn_all(&spec, dispatcher.clone());
    Ok(Generation {
        dispatcher,
        schedules,
        events,
    })
}

/// Run the bot until the transport closes or Ctrl-C arrives; SIGHUP reloads
/// the spec. Each incoming update and each schedule fire is dispatched on
/// its own task.
/// Spec loading reads files and may query Vault over a blocking HTTP
/// client: keep it off the runtime's worker threads (in a debug build
/// reqwest's blocking client panics when used inside a runtime).
async fn load_spec_off_thread(config: &Path) -> Result<BotSpec, RuntimeError> {
    let path = config.to_path_buf();
    tokio::task::spawn_blocking(move || load_spec(&path))
        .await
        .map_err(|e| RuntimeError::Config(format!("spec load task failed: {e}")))?
        .map_err(|e| RuntimeError::Config(e.to_string()))
}

pub async fn run(config: &Path, transport: Arc<dyn Transport>) -> Result<(), RuntimeError> {
    let spec = Arc::new(load_spec_off_thread(config).await?);
    let limiter = Arc::new(Limiter::new());
    let metrics = Arc::new(MetricsRegistry::new());

    let state: Arc<dyn StateStore> = match spec.persistence.backend {
        PersistenceBackend::Memory => Arc::new(MemoryStateStore::new()),
        PersistenceBackend::Sqlite | PersistenceBackend::Postgres => {
            let url = spec.persistence.url.clone().unwrap_or_default();
            let store = crate::state::SqlStateStore::connect(&url)
                .await
                .map_err(RuntimeError::State)?;
            Arc::new(store)
        }
    };

    let transport = transport.clone();
    let mut generation = build_generation(
        spec.clone(),
        limiter.clone(),
        metrics.clone(),
        state.clone(),
        transport.clone(),
    )?;
    let mut generation_no: u64 = 1;

    // Metrics exposition server (fixed per process, like the transport).
    if let Some(mcfg) = &spec.bot.metrics {
        start_metrics_server(mcfg, metrics.clone()).await?;
        tracing::info!("metrics served at http://{}{}", mcfg.address, mcfg.path);
    }

    tracing::info!(
        "bot started (generation {generation_no}, persistence: {:?}, schedules: {})",
        spec.persistence.backend,
        generation.schedules.len()
    );
    loop {
        // Nearest cron wake across all schedules; no schedules → never fires.
        let sleep_for = schedule::next_wake(&generation.schedules)
            .and_then(|next| (next - Local::now()).to_std().ok());
        let wake = async {
            match sleep_for {
                Some(d) => tokio::time::sleep(d).await,
                None => std::future::pending::<()>().await,
            }
        };
        // A fresh SIGHUP future per iteration; a signal landing in the
        // microsecond gap between iterations may be lost (operator-initiated,
        // so just send it again).
        let sighup = sighup_future();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                tracing::info!("shutdown requested (ctrl-c)");
                break;
            }
            _ = sighup => {
                tracing::info!("SIGHUP: reloading config");
                match load_spec_off_thread(config).await {
                    Ok(new_spec) => {
                        // Dialog state references handler positions of the
                        // previous generation and must not survive it.
                        state.clear_all_dialogs().await;
                        match build_generation(
                            Arc::new(new_spec),
                            limiter.clone(),
                            metrics.clone(),
                            state.clone(),
                            transport.clone(),
                        ) {
                            Ok(new_gen) => {
                                // The old generation's event consumers must
                                // not keep consuming the previous spec.
                                for handle in generation.events.drain(..) {
                                    handle.abort();
                                }
                                generation = new_gen;
                                generation_no += 1;
                                tracing::info!(
                                    "config reloaded (generation {generation_no}, schedules: {})",
                                    generation.schedules.len()
                                );
                            }
                            Err(e) => {
                                tracing::error!("config reload failed, keeping generation {generation_no}: {e}");
                            }
                        }
                    }
                    Err(e) => {
                        tracing::error!("config reload failed, keeping generation {generation_no}: {e}");
                    }
                }
            }
            update = transport.next_update() => {
                match update {
                    Some(update) => {
                        let dispatcher = generation.dispatcher.clone();
                        tokio::spawn(async move {
                            dispatcher.handle_update(update).await;
                        });
                    }
                    None => {
                        tracing::info!("transport closed; shutting down");
                        break;
                    }
                }
            }
            _ = wake => {
                let now = Local::now();
                for name in schedule::take_due(&mut generation.schedules, now) {
                    if let Some(entry) = generation.schedules.iter().find(|e| e.name == name) {
                        let fire_name = entry.name.clone();
                        let fire_spec = entry.spec.clone();
                        let dispatcher = generation.dispatcher.clone();
                        tokio::spawn(async move {
                            dispatcher.run_scheduled(&fire_name, &fire_spec).await;
                        });
                    }
                }
            }
        }
    }
    Ok(())
}

/// A SIGHUP future (unix) or a never-completing one elsewhere. Recreated per
/// loop iteration.
fn sighup_future() -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sig = signal(SignalKind::hangup()).expect("SIGHUP handler registration");
        Box::pin(async move { sig.recv().await; })
    }
    #[cfg(not(unix))]
    {
        Box::pin(std::future::pending())
    }
}
