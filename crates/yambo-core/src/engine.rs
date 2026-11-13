//! Pipeline engine: executes linear steps over datasource operations.
//!
//! Steps run sequentially against a shared run context. Each step may declare
//! `when` (skip condition), `retry` (exponential backoff), `timeout`, and
//! `cache` (TTL). Failure behavior is governed by the pipeline's `on_error`.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};

use crate::cache::{cache_key, TtlCache};
use crate::ds::{DsArgs, DsError, DsRegistry, RenderCx};
use crate::expr::Expr;
use futures::stream::FuturesUnordered;
use crate::metrics::{names, MetricsRegistry};
use crate::state::StateStore;
use crate::spec::ds::DatasourceSpec;
use crate::spec::pipeline::{
    OnError, OnErrorPolicy, PipelineSpec, StepKind, StepSpec, TriggerRule,
};
use crate::spec::BotSpec;

/// Nested pipeline depth cap: pipelines calling pipelines.
pub const MAX_NESTING_DEPTH: usize = 8;

#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    #[error("step '{step}': {source}")]
    Step { step: String, source: StepError },
    #[error("pipeline '{pipeline}' timed out after {timeout}")]
    Timeout { pipeline: String, timeout: String },
    #[error("pipeline '{pipeline}': {message}")]
    Other { pipeline: String, message: String },
}

#[derive(Debug, thiserror::Error)]
pub enum StepError {
    #[error("template error: {0}")]
    Template(#[from] crate::expr::ExprError),
    #[error("{0}")]
    Datasource(#[from] DsError),
}

pub struct Engine {
    spec: Arc<BotSpec>,
    registry: DsRegistry,
    cache: Arc<TtlCache>,
    expr: Arc<Expr>,
    metrics: Arc<MetricsRegistry>,
    state: Arc<dyn StateStore>,
    concurrency: Arc<crate::limits::Concurrency>,
}

impl Engine {
    pub fn new(
        spec: Arc<BotSpec>,
        registry: DsRegistry,
        cache: Arc<TtlCache>,
        expr: Arc<Expr>,
        metrics: Arc<MetricsRegistry>,
        state: Arc<dyn StateStore>,
        concurrency: Arc<crate::limits::Concurrency>,
    ) -> Self {
        Engine { spec, registry, cache, expr, metrics, state, concurrency }
    }

    pub fn expr(&self) -> &Arc<Expr> {
        &self.expr
    }

    /// Run a pipeline, mutating `ctx` with per-step outputs under `steps`.
    /// Returns the rendered final output (a template step result, or the
    /// explicit `output` step's value stringified).
    pub async fn run_pipeline(&self, name: &str, ctx: &mut Value) -> Result<String, EngineError> {
        self.run_pipeline_at(name, ctx, 0).await
    }

    // Boxed: async recursion via nested pipeline steps.
    #[allow(clippy::too_many_lines)]
    fn run_pipeline_at<'a>(
        &'a self,
        name: &'a str,
        ctx: &'a mut Value,
        depth: usize,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<String, EngineError>> + Send + 'a>> {
        Box::pin(self.run_pipeline_at_inner(name, ctx, depth))
    }

    async fn run_pipeline_at_inner(
        &self,
        name: &str,
        ctx: &mut Value,
        depth: usize,
    ) -> Result<String, EngineError> {
        if depth > MAX_NESTING_DEPTH {
            return Err(EngineError::Other {
                pipeline: name.to_string(),
                message: format!("pipeline nesting deeper than {MAX_NESTING_DEPTH}"),
            });
        }
        if !ctx.is_object() {
            return Err(EngineError::Other {
                pipeline: name.to_string(),
                message: "run context must be a JSON object".to_string(),
            });
        }
        // Bot-level constants are visible to every template.
        ctx["vars"] = json!(self.spec.bot.vars);
        let Some(pipeline) = self.spec.pipelines.get(name) else {
            return Err(EngineError::Other {
                pipeline: name.to_string(),
                message: format!("unknown pipeline '{name}'"),
            });
        };
        self.metrics.incr_one(names::PIPELINE_RUNS_TOTAL, &[("pipeline", name)]);
        let started = std::time::Instant::now();
        let fut = self.run_steps(name, pipeline, ctx, depth);
        let outcome = tokio::time::timeout(pipeline.timeout.0, fut).await;
        // Observed for every outcome: a duration metric that only sees
        // successes hides exactly the slow runs worth watching.
        self.metrics.incr(
            names::PIPELINE_DURATION_SECONDS_TOTAL,
            &[("pipeline", name)],
            started.elapsed().as_secs_f64(),
        );
        match outcome {
            Ok(Ok(output)) => Ok(output),
            Ok(Err(e)) => {
                self.metrics.incr_one(names::PIPELINE_FAILURES_TOTAL, &[("pipeline", name)]);
                Err(e)
            }
            Err(_) => {
                self.metrics.incr_one(names::PIPELINE_FAILURES_TOTAL, &[("pipeline", name)]);
                Err(EngineError::Timeout {
                    pipeline: name.to_string(),
                    timeout: humantime::format_duration(pipeline.timeout.0).to_string(),
                })
            }
        }
    }

    async fn run_steps(
        &self,
        name: &str,
        pipeline: &PipelineSpec,
        ctx: &mut Value,
        depth: usize,
    ) -> Result<String, EngineError> {
        // Guarantee a steps object for step outputs.
        if !ctx.get("steps").is_some_and(Value::is_object) {
            ctx["steps"] = json!({});
        }

        // DAG mode is opt-in: any step with depends_on switches the whole
        // pipeline to dependency-ordered execution.
        if pipeline.steps.iter().any(|s| s.depends_on.is_some()) {
            return self.run_dag(name, pipeline, ctx, depth).await;
        }

        // Linear execution: a step marked `always` still runs when the
        // pipeline is already failing (the other steps are skipped).
        let mut first_error: Option<EngineError> = None;
        for step in &pipeline.steps {
            if first_error.is_some() && !step.always {
                continue;
            }
            if let Some(when) = &step.when {
                let pass = self.expr.eval_bool(when, ctx).map_err(|e| EngineError::Step {
                    step: step.id.clone(),
                    source: e.into(),
                })?;
                if !pass {
                    continue;
                }
            }
            let outcome = self.run_step_with_retry(name, step, ctx, depth).await;
            match outcome {
                Ok(v) => {
                    ctx["steps"][step.id.as_str()] = v;
                }
                Err(e) => match pipeline.on_error {
                    OnError::Simple(OnErrorPolicy::Continue) => {
                        tracing::warn!(pipeline = name, step = %step.id, error = %e, "step failed; continuing");
                        ctx["steps"][step.id.as_str()] = json!({ "error": e.to_string() });
                    }
                    _ => {
                        self.metrics.incr_one(
                            names::STEP_FAILURES_TOTAL,
                            &[("pipeline", name), ("step", step.id.as_str())],
                        );
                        if first_error.is_none() {
                            first_error = Some(EngineError::Step { step: step.id.clone(), source: e });
                        } else {
                            // An `always` step failed while the pipeline was
                            // already failing: the first error wins.
                            tracing::error!(pipeline = name, step = %step.id, error = %e, "always step failed");
                            ctx["steps"][step.id.as_str()] = json!({ "error": e.to_string() });
                        }
                    }
                },
            }
        }

        if let Some(e) = first_error {
            return Err(e);
        }

        self.render_output(name, pipeline, ctx)
    }

    /// DAG execution: steps with all dependencies complete run concurrently;
    /// a failed step (stop policy) cancels in-flight steps and fails the
    /// pipeline; `continue` records the error and lets dependents run
    /// (they see the recorded error and fail loudly if they need the data).
    /// A step skipped by `when` counts as `Skipped`, never as a success.
    /// `always` steps are not part of the DAG — they run afterwards.
    async fn run_dag(
        &self,
        name: &str,
        pipeline: &PipelineSpec,
        ctx: &mut Value,
        depth: usize,
    ) -> Result<String, EngineError> {
        let always_steps: Vec<&StepSpec> =
            pipeline.steps.iter().filter(|s| s.always).collect();
        let dag = self.run_dag_steps(name, pipeline, ctx, depth).await;
        let always = self.run_always_steps(name, &always_steps, ctx, depth).await;
        match (dag, always) {
            (Err(e), _) => Err(e),
            (Ok(()), Err(e)) => Err(e),
            (Ok(()), Ok(())) => self.render_output(name, pipeline, ctx),
        }
    }

    /// Run the `always` steps after the main execution. Their failure is
    /// recorded in `steps.<id>` and fails the pipeline only when nothing
    /// else failed before.
    async fn run_always_steps(
        &self,
        name: &str,
        steps: &[&StepSpec],
        ctx: &mut Value,
        depth: usize,
    ) -> Result<(), EngineError> {
        let mut first_error: Option<EngineError> = None;
        for step in steps {
            if let Some(when) = &step.when {
                match self.expr.eval_bool(when, ctx) {
                    Ok(true) => {}
                    Ok(false) => continue,
                    Err(e) => {
                        first_error.get_or_insert(EngineError::Step {
                            step: step.id.clone(),
                            source: e.into(),
                        });
                        continue;
                    }
                }
            }
            match self.run_step_with_retry(name, step, ctx, depth).await {
                Ok(v) => {
                    ctx["steps"][step.id.as_str()] = v;
                }
                Err(e) => {
                    self.metrics.incr_one(
                        names::STEP_FAILURES_TOTAL,
                        &[("pipeline", name), ("step", step.id.as_str())],
                    );
                    ctx["steps"][step.id.as_str()] = json!({ "error": e.to_string() });
                    if first_error.is_none() {
                        first_error =
                            Some(EngineError::Step { step: step.id.clone(), source: e });
                    } else {
                        tracing::error!(pipeline = name, step = %step.id, error = %e, "always step failed");
                    }
                }
            }
        }
        match first_error {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    async fn run_dag_steps(
        &self,
        name: &str,
        pipeline: &PipelineSpec,
        ctx: &mut Value,
        depth: usize,
    ) -> Result<(), EngineError> {
        use futures::stream::StreamExt;

        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum DagStatus {
            Pending,
            Running,
            Success,
            Failed,
            Skipped,
        }

        let steps: Vec<&StepSpec> = pipeline.steps.iter().filter(|s| !s.always).collect();
        let deps_of: std::collections::HashMap<&str, Vec<&str>> = steps
            .iter()
            .map(|s| {
                (
                    s.id.as_str(),
                    s.depends_on
                        .iter()
                        .flatten()
                        .map(String::as_str)
                        .collect::<Vec<_>>(),
                )
            })
            .collect();
        let mut statuses: std::collections::HashMap<String, DagStatus> = steps
            .iter()
            .map(|s| (s.id.clone(), DagStatus::Pending))
            .collect();
        // Completed step outputs live directly in ctx["steps"]; launching
        // futures capture a clone of the context at launch time.
        let mut running: FuturesUnordered<
            std::pin::Pin<Box<dyn futures::Future<Output = (String, Result<Value, StepError>)> + Send>>,
        > = FuturesUnordered::new();

        loop {
            // Launch every pending step whose dependencies are all successful.
            for step in &steps {
                if statuses.get(step.id.as_str()) != Some(&DagStatus::Pending) {
                    continue;
                }
                let deps = deps_of.get(step.id.as_str()).cloned().unwrap_or_default();
                let dep_states: Vec<DagStatus> = deps
                    .iter()
                    .map(|d| statuses.get(*d).copied().unwrap_or(DagStatus::Pending))
                    .collect();
                let rule = step.trigger_rule.unwrap_or(TriggerRule::AllSuccess);
                let any_dep_failed = dep_states
                    .iter()
                    .any(|s| *s == DagStatus::Failed);
                let all_terminal = dep_states.iter().all(|s| {
                    matches!(
                        s,
                        DagStatus::Success | DagStatus::Failed | DagStatus::Skipped
                    )
                });
                match rule {
                    TriggerRule::AllSuccess => {
                        if dep_states.iter().any(|s| {
                            matches!(s, DagStatus::Failed | DagStatus::Skipped)
                        }) {
                            // A dependency failed: the step can never run.
                            // With a stop policy the whole pipeline fails
                            // below; with `continue` the step is skipped
                            // (no entry in steps).
                            statuses.insert(step.id.clone(), DagStatus::Skipped);
                            tracing::warn!(pipeline = name, step = %step.id, "step skipped: dependency failed");
                            continue;
                        }
                        if !dep_states.iter().all(|s| *s == DagStatus::Success) {
                            continue; // still waiting
                        }
                    }
                    TriggerRule::AllDone => {
                        // Run once every dependency is terminal, whatever
                        // the outcome: cleanup/report steps.
                        if !all_terminal {
                            continue; // still waiting
                        }
                    }
                    TriggerRule::OneFailed => {
                        // Wait for every dependency: a later one may still
                        // succeed, and the pipeline-level policy decides
                        // whether failures propagate at all.
                        if !all_terminal {
                            continue;
                        }
                        if !any_dep_failed {
                            statuses.insert(step.id.clone(), DagStatus::Skipped);
                            tracing::debug!(pipeline = name, step = %step.id, "step skipped: one_failed without failures");
                            continue;
                        }
                    }
                }
                // `when` gate, evaluated at launch time.
                if let Some(when) = &step.when {
                    let pass = self.expr.eval_bool(when, ctx).map_err(|e| {
                        EngineError::Step { step: step.id.clone(), source: e.into() }
                    })?;
                    if !pass {
                        // Skipped, not successful: an `all_success`
                        // dependent must not run on data that was never
                        // produced (Airflow semantics).
                        statuses.insert(step.id.clone(), DagStatus::Skipped);
                        tracing::debug!(pipeline = name, step = %step.id, "when falsy: skipped");
                        continue;
                    }
                }
                let step_ctx = ctx.clone();
                let step_name = name.to_string();
                let id = step.id.clone();
                let step_ref = *step;
                let engine = self;
                running.push(Box::pin(async move {
                    let result = engine
                        .run_step_with_retry(&step_name, step_ref, &step_ctx, depth)
                        .await;
                    (id, result)
                }));
                statuses.insert(step.id.clone(), DagStatus::Running);
            }

            // Nothing left to launch and nothing running → done.
            if running.is_empty() {
                if statuses
                    .values()
                    .all(|s| matches!(s, DagStatus::Success | DagStatus::Skipped))
                {
                    break;
                }
                // Pending steps whose deps failed under a stop policy were
                // handled by early return; unreachable pending steps would
                // mean a validation gap — fail loudly.
                let stuck: Vec<&str> = steps
                    .iter()
                    .filter(|s| statuses.get(s.id.as_str()) == Some(&DagStatus::Pending))
                    .map(|s| s.id.as_str())
                    .collect();
                if !stuck.is_empty() {
                    return Err(EngineError::Other {
                        pipeline: name.to_string(),
                        message: format!("steps stuck waiting for dependencies: {}", stuck.join(", ")),
                    });
                }
                break;
            }

            // Process one completion, then re-evaluate launches.
            if let Some((id, result)) = running.next().await {
                match result {
                    Ok(v) => {
                        statuses.insert(id.clone(), DagStatus::Success);
                        ctx["steps"][id.as_str()] = v;
                    }
                    Err(e) => {
                        statuses.insert(id.clone(), DagStatus::Failed);
                        self.metrics.incr_one(
                            names::STEP_FAILURES_TOTAL,
                            &[("pipeline", name), ("step", id.as_str())],
                        );
                        match pipeline.on_error {
                            OnError::Simple(OnErrorPolicy::Continue) => {
                                tracing::warn!(pipeline = name, step = %id, error = %e, "step failed; continuing");
                                ctx["steps"][id.as_str()] = json!({ "error": e.to_string() });
                            }
                            _ => {
                                // Dropping `running` cancels in-flight steps.
                                return Err(EngineError::Step { step: id, source: e });
                            }
                        }
                    }
                }
            }
        }

        Ok(())
    }

    /// foreach execution: render the loop source, run the step operation per
    /// item with the loop variable injected, collect results in input order.
    /// Sequential by default; `parallel: true` bounds concurrency with
    /// `max_concurrent` (default 5) while preserving order. A failed item
    /// fails the whole step (per-item error handling is a future extension).
    async fn run_foreach(
        &self,
        step: &StepSpec,
        ctx: &Value,
        depth: usize,
    ) -> Result<Value, StepError> {
        use futures::stream::StreamExt;

        let foreach_tpl = step.foreach.as_deref().expect("guarded by run_step_once");
        let rendered = self.expr.render(foreach_tpl, ctx)?;
        let source: Value =
            serde_json::from_str(&rendered).unwrap_or(Value::String(rendered));
        let Some(items) = source.as_array() else {
            return Err(StepError::Datasource(DsError::Other(format!(
                "step '{}': foreach must render to a JSON array, got {}",
                step.id,
                match &source {
                    Value::Null => "null",
                    Value::Bool(_) => "a boolean",
                    Value::Number(_) => "a number",
                    Value::String(_) => "a string",
                    Value::Object(_) => "an object",
                    Value::Array(_) => "an array",
                }
            ))));
        };
        let var = step.as_var.clone().unwrap_or_else(|| "item".to_string());
        let inject = |item: Value| -> Value {
            let mut c = ctx.clone();
            c[&var] = item;
            c
        };

        let fail = |i: usize, e: StepError| -> StepError {
            StepError::Datasource(DsError::Other(format!(
                "step '{}': foreach item {i} failed: {e}",
                step.id
            )))
        };

        if step.parallel {
            let max = step.max_concurrent.unwrap_or(5).max(1);
            let results: Vec<Result<Value, StepError>> = futures::stream::iter(
                items
                    .iter()
                    .cloned()
                    .map(|item| {
                        let c = inject(item);
                        async move { self.run_operation(step, &c, depth).await }
                    }),
            )
            .buffered(max)
            .collect()
            .await;
            let mut out = Vec::with_capacity(items.len());
            for (i, r) in results.into_iter().enumerate() {
                out.push(r.map_err(|e| fail(i, e))?);
            }
            Ok(Value::Array(out))
        } else {
            let mut out = Vec::with_capacity(items.len());
            for (i, item) in items.iter().enumerate() {
                let c = inject(item.clone());
                let r = self
                    .run_operation(step, &c, depth)
                    .await
                    .map_err(|e| fail(i, e))?;
                out.push(r);
            }
            Ok(Value::Array(out))
        }
    }

    /// Sensor execution: run the operation, place the output at
    /// `steps.<id>`, evaluate the condition; re-run with `delay` pauses
    /// until it passes or `max_attempts` runs out. Errors from the
    /// operation propagate immediately (the retry layer handles them).
    async fn run_until(
        &self,
        step: &StepSpec,
        until_tpl: &str,
        ctx: &Value,
        depth: usize,
    ) -> Result<Value, StepError> {
        let attempts = step.until_max_attempts.unwrap_or(10).max(1);
        let delay = step.until_delay.as_ref().map(|d| d.0).unwrap_or(Duration::from_secs(5));
        for attempt in 1..=attempts {
            let result = self.run_operation(step, ctx, depth).await?;
            let mut probe = ctx.clone();
            probe["steps"][&step.id] = result.clone();
            let pass = self
                .expr
                .eval_bool(until_tpl, &probe)
                .map_err(|e| {
                    StepError::Datasource(DsError::Other(format!(
                        "step '{}': until condition failed to evaluate: {e}",
                        step.id
                    )))
                })?;
            if pass {
                return Ok(result);
            }
            tracing::debug!(step = %step.id, attempt, attempts, "until condition not met yet");
            if attempt < attempts {
                tokio::time::sleep(delay).await;
            }
        }
        Err(StepError::Datasource(DsError::Other(format!(
            "step '{}': until condition not met after {attempts} attempt(s)",
            step.id
        ))))
    }

    async fn run_step_with_retry(
        &self,
        pipeline: &str,
        step: &StepSpec,
        ctx: &Value,
        depth: usize,
    ) -> Result<Value, StepError> {
        let retry = step.retry.clone().unwrap_or_default();
        let attempts = retry.attempts.max(1);
        for attempt in 0..attempts {
            if attempt > 0 {
                let delay = backoff_delay(&retry, attempt, jitter_seed(pipeline, &step.id));
                tokio::time::sleep(delay).await;
            }

            // Cache lookup (before the call, on each attempt). The TTL is
            // enforced by the cache itself; expired entries read as misses.
            let key = self.cache_key_for(step, ctx);
            if let Some(cached) = key.as_ref().and_then(|k| self.cache.get(k)) {
                tracing::debug!(step = %step.id, "cache hit");
                return Ok(cached);
            }

            let fut = self.run_step_once(step, ctx, depth);
            let outcome = match &step.timeout {
                Some(t) => match tokio::time::timeout(t.0, fut).await {
                    Ok(r) => r,
                    Err(_) => Err(StepError::Datasource(DsError::Other(format!(
                        "step timed out after {}",
                        humantime::format_duration(t.0)
                    )))),
                },
                None => fut.await,
            };

            match outcome {
                Ok(v) => {
                    if let (Some(ttl), Some(k)) = (self.cache_ttl(step), key) {
                        self.cache.put(k, v.clone(), ttl);
                    }
                    return Ok(v);
                }
                Err(e) => {
                    tracing::warn!(pipeline, step = %step.id, attempt = attempt + 1, attempts, error = %e, "step attempt failed");
                    if attempt + 1 >= attempts {
                        return Err(e);
                    }
                }
            }
        }
        unreachable!("retry loop always returns on the last attempt")
    }

    async fn run_step_once(
        &self,
        step: &StepSpec,
        ctx: &Value,
        depth: usize,
    ) -> Result<Value, StepError> {
        // foreach: run the step operation once per item of a rendered array.
        if step.foreach.is_some() {
            return self.run_foreach(step, ctx, depth).await;
        }
        // until: poll the operation until the condition passes.
        if let Some(until_tpl) = &step.until {
            return self.run_until(step, until_tpl, ctx, depth).await;
        }
        self.run_operation(step, ctx, depth).await
    }

    /// Run one iteration of the step operation (or nested pipeline) against
    /// the given context.
    async fn run_operation(
        &self,
        step: &StepSpec,
        ctx: &Value,
        depth: usize,
    ) -> Result<Value, StepError> {
        let ds_kind = step
            .datasource
            .as_deref()
            .and_then(|n| self.spec.datasources.get(n));
        match step.kind(ds_kind) {
            Some(StepKind::Lua) => {
                let Some(lua_spec) = &step.lua else {
                    return Ok(Value::Null);
                };
                // Resolve input: render the template, parse as JSON.
                let input_json = match &lua_spec.input {
                    Some(tpl) => {
                        let rendered = self.expr.render(tpl, ctx)?;
                        serde_json::from_str(&rendered)
                            .unwrap_or(Value::String(rendered))
                    }
                    None => ctx.clone(),
                };
                // Load and execute the Lua script.
                let script = match &lua_spec.script {
                    Some(s) => s.clone(),
                    None => {
                        let path = lua_spec.script_file.as_deref().unwrap_or_default();
                        let resolved = if std::path::Path::new(path).is_absolute() {
                            std::path::PathBuf::from(path)
                        } else {
                            std::env::current_dir()
                                .unwrap_or_default()
                                .join(path)
                        };
                        std::fs::read_to_string(&resolved).map_err(|e| {
                            StepError::Datasource(DsError::Other(format!(
                                "cannot read lua script '{}': {e}",
                                resolved.display()
                            )))
                        })?
                    }
                };
                let function = lua_spec
                    .function
                    .as_deref()
                    .unwrap_or("transform")
                    .to_string();
                // Off the worker thread: the interpreter is synchronous, so a
                // runaway script would pin a tokio worker and neither the
                // step nor the pipeline timeout could fire.
                let result = tokio::task::spawn_blocking(move || {
                    crate::lua::run_lua_transform(&script, &function, &input_json)
                })
                .await
                .map_err(|e| {
                    StepError::Datasource(DsError::Other(format!(
                        "lua transform task failed: {e}"
                    )))
                })??;
                Ok(result)
            }
            Some(StepKind::Wasm) => {
                let Some(wasm_spec) = &step.wasm else {
                    return Ok(Value::Null);
                };
                // Render input template → JSON bytes.
                let input_json = match &wasm_spec.input {
                    Some(tpl) => {
                        let rendered = self.expr.render(tpl, ctx)?;
                        serde_json::from_str(&rendered)
                            .unwrap_or(Value::String(rendered))
                    }
                    None => ctx.clone(),
                };
                // Load WASM module from file.
                let module_path = if std::path::Path::new(&wasm_spec.module).is_absolute() {
                    std::path::PathBuf::from(&wasm_spec.module)
                } else {
                    std::env::current_dir()
                        .unwrap_or_default()
                        .join(&wasm_spec.module)
                };
                let wasm_bytes = std::fs::read(&module_path).map_err(|e| {
                    StepError::Datasource(DsError::Other(format!(
                        "cannot read wasm module '{}': {e}",
                        module_path.display()
                    )))
                })?;
                let function = wasm_spec
                    .function
                    .as_deref()
                    .unwrap_or("transform")
                    .to_string();
                let out = tokio::task::spawn_blocking(move || {
                    crate::wasm::run_wasm_transform(&wasm_bytes, &function, &input_json)
                })
                .await
                .map_err(|e| {
                    StepError::Datasource(DsError::Other(format!(
                        "wasm transform task failed: {e}"
                    )))
                })??;
                Ok(out)
            }
            Some(StepKind::Log) => {
                let Some(log_spec) = &step.log else {
                    return Ok(json!({"logged": true}));
                };
                let message = self.expr.render(&log_spec.message, ctx)?;
                match log_spec.level {
                    crate::spec::pipeline::LogLevel::Debug => tracing::debug!("{message}"),
                    crate::spec::pipeline::LogLevel::Info => tracing::info!("{message}"),
                    crate::spec::pipeline::LogLevel::Warn => tracing::warn!("{message}"),
                    crate::spec::pipeline::LogLevel::Error => tracing::error!("{message}"),
                }
                Ok(json!({ "logged": true, "message": message }))
            }
            Some(StepKind::Metric) => {
                let Some(ms) = &step.metric else {
                    return Ok(Value::Null);
                };
                let mut labels: Vec<(&str, String)> = Vec::new();
                for (k, tpl) in ms.labels.iter().flatten() {
                    let rendered = self.expr.render(tpl, ctx)?;
                    labels.push((k.as_str(), rendered));
                }
                let owned: Vec<(&str, &str)> =
                    labels.iter().map(|(k, v)| (*k, v.as_str())).collect();
                let value = ms.value.unwrap_or(1.0);
                let total = self.metrics.incr(&ms.name, &owned, value);
                Ok(json!({ "name": ms.name, "total": total }))
            }
            Some(StepKind::Template) => {
                let t = step.template.as_deref().unwrap_or_default();
                Ok(Value::String(self.expr.render(t, ctx)?))
            }
            Some(StepKind::Pipeline) => {
                let name = step.pipeline.as_deref().unwrap_or_default();
                let mut child = self.build_nested_context(name, step, ctx)?;
                let out = self
                    .run_pipeline_at(name, &mut child, depth + 1)
                    .await
                    .map_err(|e| {
                        StepError::Datasource(DsError::Other(format!(
                            "nested pipeline '{name}' failed: {e}"
                        )))
                    })?;
                Ok(Value::String(out))
            }
            // Datasource-backed kinds: primary plus the fallback chain,
            // tried in order — first success wins; an exhausted chain
            // reports every per-datasource reason.
            _ => {
                let plan = self.build_call_plan(step, ctx).await?;
                let cx = RenderCx { expr: &self.expr, ctx };
                let mut failures = Vec::new();
                for (ds_name, ds, op, args) in plan {
                    // Budget first: a rejected call must not hold a
                    // concurrency permit either.
                    if let Err(e) = self.check_llm_budget(&ds_name, ctx).await {
                        failures.push(format!("{ds_name}: {e}"));
                        continue;
                    }
                    // Per datasource-type concurrency limit (Airflow pools).
                    let _permit = match self
                        .spec
                        .datasources
                        .get(ds_name.as_str())
                        .and_then(|d| self.concurrency.for_type(d.type_name()))
                    {
                        Some(sem) => Some(
                            sem.acquire_owned()
                                .await
                                .expect("the datasource semaphore is never closed"),
                        ),
                        None => None,
                    };
                    match ds.call(&op, args.clone(), cx).await {
                        Ok(v) => return Ok(v),
                        Err(e) => {
                            tracing::warn!(step = %step.id, datasource = %ds_name, error = %e, "datasource call failed");
                            failures.push(format!("{ds_name}: {e}"));
                        }
                    }
                }
                Err(StepError::Datasource(DsError::Other(format!(
                    "all datasource(s) failed — {}",
                    failures.join("; ")
                ))))
            }
        }
    }

    /// Build the child context for a nested pipeline step: fresh `steps`,
    /// rendered argument map, everything else inherited (user, message,
    /// state, run_id, i18n object).
    fn build_nested_context(
        &self,
        name: &str,
        step: &StepSpec,
        ctx: &Value,
    ) -> Result<Value, StepError> {
        let mut child = ctx.clone();
        child["steps"] = json!({});
        let mut args = serde_json::Map::new();
        if let Some(map) = step.args.as_ref().and_then(|a| a.as_map()) {
            for (k, tpl) in map {
                let rendered = self.expr.render(tpl, ctx)?;
                args.insert(k.clone(), Value::String(rendered));
            }
        }
        child["args"] = Value::Object(args);
        let _ = name;
        Ok(child)
    }

    /// Build the primary call plus the fallback chain: `(datasource name,
    /// ds, operation name, rendered args)`. LLM budget checks run per
    /// attempt, inside the chain loop.
    async fn build_call_plan(
        &self,
        step: &StepSpec,
        ctx: &Value,
    ) -> Result<Vec<(String, Arc<dyn crate::ds::Datasource>, String, DsArgs)>, StepError> {
        let ds_kind = step
            .datasource
            .as_deref()
            .and_then(|n| self.spec.datasources.get(n));
        let kind = step.kind(ds_kind).ok_or_else(|| {
            StepError::Datasource(DsError::Other(
                "step defines no operation (spec validation gap)".to_string(),
            ))
        })?;
        let primary = step.datasource.as_deref().unwrap_or_default().to_string();
        let mut chain = vec![primary.clone()];
        chain.extend(step.fallback_datasources.iter().flatten().cloned());

        let mut plan = Vec::new();
        for ds_name in &chain {
            let ds = self.registry.get(ds_name)?;
            let op_args = match kind {
                StepKind::Query => {
                    let aname = step.action.as_deref().unwrap_or_default();
                    let binds = self.render_query_binds(ds_name, aname, step, ctx)?;
                    (aname.to_string(), DsArgs::Binds(binds))
                }
                StepKind::Endpoint => {
                    let aname = step.action.as_deref().unwrap_or_default();
                    (aname.to_string(), DsArgs::None)
                }
                StepKind::Llm => {
                    // The budget is checked per attempt in `run_operation`,
                    // right before the call: a fallback datasource that is
                    // never reached must not spend its budget.
                    let mut messages = Vec::new();
                    for m in step.messages.iter().flatten() {
                        let content = self.expr.render(&m.content, ctx)?;
                        messages.push((m.role.to_string(), content));
                    }
                    let overrides = step.overrides.clone().unwrap_or_default();
                    let json_mode = step.response_format
                        == Some(crate::spec::pipeline::LlmResponseFormat::Json);
                    (
                        String::new(),
                        DsArgs::Messages { messages, overrides, json_mode },
                    )
                }
                StepKind::Exec => {
                    let mut args = Vec::new();
                    for list in step.args.iter().flat_map(|a| a.as_list()) {
                        for a in list {
                            args.push(self.expr.render(a, ctx)?);
                        }
                    }
                    (String::new(), DsArgs::Exec(args))
                }
                StepKind::Redis => {
                    let cname = step.action.as_deref().unwrap_or_default();
                    (cname.to_string(), DsArgs::None)
                }
                StepKind::S3 => {
                    let oname = step.action.as_deref().unwrap_or_default();
                    // Check datasource type: plugin uses named params.
                    if let Some(DatasourceSpec::Plugin(_)) = self.spec.datasources.get(ds_name) {
                        let mut named = std::collections::BTreeMap::new();
                        for (k, tpl) in step.params.iter().flatten() {
                            let rendered = self.expr.render(tpl, ctx)?;
                            named.insert(k.clone(), rendered);
                        }
                        (oname.to_string(), DsArgs::Named(named))
                    } else {
                        (oname.to_string(), DsArgs::None)
                    }
                }
                StepKind::Plugin => {
                    let oname = step.action.as_deref().unwrap_or_default();
                    let mut named = std::collections::BTreeMap::new();
                    for (k, tpl) in step.params.iter().flatten() {
                        let rendered = self.expr.render(tpl, ctx)?;
                        named.insert(k.clone(), rendered);
                    }
                    (oname.to_string(), DsArgs::Named(named))
                }
                StepKind::Action => {
                    let aname = step.action.as_deref().unwrap_or_default();
                    let mut named = std::collections::BTreeMap::new();
                    for (k, tpl) in step.params.iter().flatten() {
                        let rendered = self.expr.render(tpl, ctx)?;
                        named.insert(k.clone(), rendered);
                    }
                    (aname.to_string(), DsArgs::Named(named))
                }
                StepKind::Template | StepKind::Pipeline | StepKind::Metric | StepKind::Log | StepKind::Lua | StepKind::Wasm => unreachable!(),
            };
            let (op, args) = op_args;
            plan.push((ds_name.clone(), ds, op, args));
        }
        Ok(plan)
    }

    /// Per-datasource daily LLM budget, persisted via the state store and
    /// checked before the API call: increment-then-check (rejected attempts
    /// count toward the counter), fail closed on store errors, no network
    /// traffic on rejection. Scheduled and event runs have no user id and
    /// draw from the shared "system" bucket. A no-op for every other
    /// datasource type.
    async fn check_llm_budget(&self, ds_name: &str, ctx: &Value) -> Result<(), StepError> {
        let Some(DatasourceSpec::Llm(cfg)) = self.spec.datasources.get(ds_name) else {
            return Ok(());
        };
        let Some(limits) = &cfg.limits else {
            return Ok(());
        };
        let user = ctx
            .get("user")
            .and_then(|u| u.get("id"))
            .and_then(Value::as_i64)
            .map(|id| id.to_string())
            .unwrap_or_else(|| crate::limits::SYSTEM_BUCKET.to_string());
        let day = chrono::Utc::now().format("%Y-%m-%d");
        let key = format!("llm_budget/{ds_name}#{user}/{day}");
        let count = self.state.incr_counter(&key).await;
        if count > u64::from(limits.per_day) {
            // Counted here, not on every attempt: the metric name promises
            // rejections.
            self.metrics
                .incr_one(names::LLM_BUDGET_REJECTED_TOTAL, &[("datasource", ds_name)]);
            return Err(StepError::Datasource(DsError::Other(format!(
                "LLM budget exceeded ({count} call(s) today, limit {per_day}); the counter resets at midnight UTC",
                per_day = limits.per_day
            ))));
        }
        Ok(())
    }

    fn render_query_binds(
        &self,
        ds_name: &str,
        qname: &str,
        step: &StepSpec,
        ctx: &Value,
    ) -> Result<Vec<Value>, StepError> {
        let queries = match self.spec.datasources.get(ds_name) {
            Some(DatasourceSpec::Postgres(p)) => &p.actions,
            Some(DatasourceSpec::Mysql(m)) => &m.actions,
            Some(DatasourceSpec::Sqlite(s)) => &s.actions,
            Some(DatasourceSpec::Clickhouse(c)) => &c.actions,
            _ => {
                return Err(StepError::Datasource(DsError::Other(format!(
                    "datasource '{ds_name}' does not support named queries"
                ))));
            }
        };
        let Some(q) = queries.get(qname) else {
            return Err(StepError::Datasource(DsError::Other(format!(
                "unknown query '{qname}' in datasource '{ds_name}'"
            ))));
        };
        let empty_params = std::collections::BTreeMap::new();
        let params = step.params.as_ref().unwrap_or(&empty_params);
        let mut binds = Vec::with_capacity(q.params.len());
        for pname in &q.params {
            let tpl = params.get(pname).ok_or_else(|| {
                StepError::Datasource(DsError::Other(format!(
                    "missing value for query parameter '{pname}'"
                )))
            })?;
            binds.push(Value::String(self.expr.render(tpl, ctx)?));
        }
        Ok(binds)
    }

    /// TTL for the step: step-level cache overrides the datasource-level one.
    fn cache_ttl(&self, step: &StepSpec) -> Option<Duration> {
        if let Some(c) = &step.cache {
            return Some(c.ttl.0);
        }
        let ds_name = step.datasource.as_deref()?;
        let ds_kind = step
            .datasource
            .as_deref()
            .and_then(|n| self.spec.datasources.get(n));
        match (step.kind(ds_kind), self.spec.datasources.get(ds_name)) {
            (Some(StepKind::Query), Some(DatasourceSpec::Postgres(p))) => p
                .actions
                .get(step.action.as_deref().unwrap_or_default())
                .and_then(|q| q.cache.as_ref())
                .map(|c| c.ttl.0),
            (Some(StepKind::Query), Some(DatasourceSpec::Mysql(m))) => m
                .actions
                .get(step.action.as_deref().unwrap_or_default())
                .and_then(|q| q.cache.as_ref())
                .map(|c| c.ttl.0),
            (Some(StepKind::Query), Some(DatasourceSpec::Sqlite(s))) => s
                .actions
                .get(step.action.as_deref().unwrap_or_default())
                .and_then(|q| q.cache.as_ref())
                .map(|c| c.ttl.0),
            (Some(StepKind::Query), Some(DatasourceSpec::Clickhouse(c))) => c
                .actions
                .get(step.action.as_deref().unwrap_or_default())
                .and_then(|q| q.cache.as_ref())
                .map(|c| c.ttl.0),
            (Some(StepKind::Endpoint), Some(DatasourceSpec::Http(h))) => h
                .actions
                .get(step.action.as_deref().unwrap_or_default())
                .and_then(|e| e.cache.as_ref())
                .map(|c| c.ttl.0),
            _ => None,
        }
    }

    /// Cache key over (datasource, operation, rendered inputs). http inputs
    /// are rendered inside the datasource, so handler args stand in for them.
    fn cache_key_for(&self, step: &StepSpec, ctx: &Value) -> Option<String> {
        let ds_kind = step
            .datasource
            .as_deref()
            .and_then(|n| self.spec.datasources.get(n));
        let kind = step.kind(ds_kind)?;
        // lua/wasm steps carry no datasource, so they are keyed under their
        // own namespace. The leading separator keeps it disjoint from every
        // datasource name: `cache_key` joins its parts with the same byte.
        let ds_name = match kind {
            StepKind::Lua => "\u{1f}lua",
            StepKind::Wasm => "\u{1f}wasm",
            _ => step.datasource.as_deref()?,
        };
        let cx = RenderCx { expr: &self.expr, ctx };
        let input = match kind {
            StepKind::Query => {
                // A query without parameters is cacheable too: a missing
                // `params` map must not disable the datasource-level cache.
                let empty = std::collections::BTreeMap::new();
                let params = step.params.as_ref().unwrap_or(&empty);
                let mut rendered = serde_json::Map::new();
                for (k, v) in params {
                    match self.expr.render(v, ctx) {
                        Ok(r) => {
                            rendered.insert(k.clone(), Value::String(r));
                        }
                        Err(_) => return None, // unrenderable: no caching
                    }
                }
                Value::Object(rendered)
            }
            StepKind::Endpoint => {
                // The endpoint templates its path, query, headers and body
                // against the whole run context inside the datasource, so the
                // key must cover the rendered request. Keying on handler
                // args alone would hand one user's cached response to
                // another user whose args happen to match.
                let Some(DatasourceSpec::Http(http)) = self.spec.datasources.get(ds_name) else {
                    return None;
                };
                let Some(endpoint) = http.actions.get(step.action.as_deref().unwrap_or_default())
                else {
                    return None;
                };
                let mut rendered = serde_json::Map::new();
                let mut put = |key: String, value: Value| {
                    rendered.insert(key, value);
                };
                match crate::ds::render_str(&cx, "cache key path", &endpoint.path) {
                    Ok(v) => put("path".to_string(), Value::String(v)),
                    Err(_) => return None, // unrenderable: no caching
                }
                for (k, tpl) in &endpoint.query {
                    match crate::ds::render_str(&cx, "cache key query", tpl) {
                        Ok(v) => put(format!("query.{k}"), Value::String(v)),
                        Err(_) => return None,
                    }
                }
                for (k, tpl) in http.headers.iter().chain(endpoint.headers.iter()) {
                    match crate::ds::render_str(&cx, "cache key header", tpl) {
                        Ok(v) => put(format!("header.{k}"), Value::String(v)),
                        Err(_) => return None,
                    }
                }
                if let Some(body) = &endpoint.body {
                    match crate::ds::render_body(&cx, "cache key body", body) {
                        Ok(v) => put("body".to_string(), v),
                        Err(_) => return None,
                    }
                }
                Value::Object(rendered)
            }
            StepKind::Llm => {
                let mut rendered = Vec::new();
                for m in step.messages.iter().flatten() {
                    match self.expr.render(&m.content, ctx) {
                        Ok(r) => rendered.push(json!({"role": m.role, "content": r})),
                        Err(_) => return None,
                    }
                }
                // Sampling options change the answer: two steps with the
                // same prompt but another temperature or JSON mode must not
                // share a cache entry.
                let overrides = step
                    .overrides
                    .as_ref()
                    .map(|o| {
                        json!({
                            "temperature": o.temperature,
                            "max_tokens": o.max_tokens,
                            "top_p": o.top_p,
                        })
                    })
                    .unwrap_or(Value::Null);
                json!({
                    "messages": rendered,
                    "overrides": overrides,
                    "json_mode": step.response_format.is_some(),
                })
            }
            StepKind::Exec => {
                let mut rendered = Vec::new();
                for list in step.args.iter().flat_map(|a| a.as_list()) {
                    for a in list {
                        match self.expr.render(a, ctx) {
                            Ok(r) => rendered.push(Value::String(r)),
                            Err(_) => return None,
                        }
                    }
                }
                Value::Array(rendered)
            }
            StepKind::Action => {
                let empty = std::collections::BTreeMap::new();
                let params = step.params.as_ref().unwrap_or(&empty);
                let mut rendered = serde_json::Map::new();
                for (k, v) in params {
                    match self.expr.render(v, ctx) {
                        Ok(r) => {
                            rendered.insert(k.clone(), Value::String(r));
                        }
                        Err(_) => return None,
                    }
                }
                Value::Object(rendered)
            }
            StepKind::Redis => {
                // The command parts are templated inside the datasource,
                // so a constant key would serve one user the value of
                // another.
                let Some(DatasourceSpec::Redis(redis)) = self.spec.datasources.get(ds_name)
                else {
                    return None;
                };
                let Some(parts) = redis.actions.get(step.action.as_deref().unwrap_or_default())
                else {
                    return None;
                };
                let mut rendered = Vec::with_capacity(parts.len());
                for tpl in parts {
                    match crate::ds::render_str(&cx, "cache key redis command", tpl) {
                        Ok(v) => rendered.push(Value::String(v)),
                        Err(_) => return None,
                    }
                }
                Value::Array(rendered)
            }
            StepKind::S3 => {
                // Reads only: a cached put/delete would skip the write.
                let Some(DatasourceSpec::S3(s3)) = self.spec.datasources.get(ds_name) else {
                    return None;
                };
                let Some(op) = s3.actions.get(step.action.as_deref().unwrap_or_default())
                else {
                    return None;
                };
                if let Some(get) = &op.get {
                    match crate::ds::render_str(&cx, "cache key s3 get", get) {
                        Ok(v) => json!({ "get": v }),
                        Err(_) => return None,
                    }
                } else if let Some(list) = &op.list {
                    let prefix = match &list.prefix {
                        Some(tpl) => match crate::ds::render_str(&cx, "cache key s3 prefix", tpl)
                        {
                            Ok(v) => v,
                            Err(_) => return None,
                        },
                        None => String::new(),
                    };
                    json!({ "list": prefix })
                } else {
                    return None; // put/delete are side effects
                }
            }
            StepKind::Plugin => {
                let empty = std::collections::BTreeMap::new();
                let params = step.params.as_ref().unwrap_or(&empty);
                let mut rendered = serde_json::Map::new();
                for (k, v) in params {
                    match self.expr.render(v, ctx) {
                        Ok(r) => {
                            rendered.insert(k.clone(), Value::String(r));
                        }
                        Err(_) => return None,
                    }
                }
                Value::Object(rendered)
            }
            StepKind::Lua | StepKind::Wasm => {
                // The transform is deterministic for a given script and
                // input, so it is cacheable — but only under a key that
                // covers both.
                let (script, script_file, function, input_tpl) = match (&step.lua, &step.wasm) {
                    (Some(lua), _) => (
                        lua.script.clone().unwrap_or_default(),
                        lua.script_file.clone().unwrap_or_default(),
                        lua.function.clone().unwrap_or_else(|| "transform".to_string()),
                        lua.input.clone(),
                    ),
                    (_, Some(wasm)) => (
                        String::new(),
                        wasm.module.clone(),
                        wasm.function.clone().unwrap_or_else(|| "transform".to_string()),
                        wasm.input.clone(),
                    ),
                    _ => return None,
                };
                let input = match input_tpl {
                    Some(tpl) => match self.expr.render(&tpl, ctx) {
                        Ok(r) => r,
                        Err(_) => return None,
                    },
                    None => ctx.to_string(),
                };
                json!({
                    "script": script,
                    "script_file": script_file,
                    "function": function,
                    "input": input,
                })
            }
            // Nested runs and side-effect steps are never cached: a cached
            // metric or log step would skip the side effect on the next run.
            StepKind::Pipeline | StepKind::Metric | StepKind::Log => return None,
            StepKind::Template => return None,
        };
        let op = step.action.as_deref().unwrap_or("");
        Some(cache_key(ds_name, op, &input.to_string()))
    }

    fn render_output(
        &self,
        name: &str,
        pipeline: &PipelineSpec,
        ctx: &Value,
    ) -> Result<String, EngineError> {
        let out_id = pipeline
            .output
            .clone()
            .or_else(|| {
                pipeline
                    .steps
                    .iter()
                    .rev()
                    .find(|s| s.template.is_some())
                    .map(|s| s.id.clone())
            })
            .or_else(|| {
                // Nested-pipeline-only pipelines: the last nested step's
                // output (a string) is the result.
                pipeline
                    .steps
                    .iter()
                    .rev()
                    .find(|s| s.pipeline.is_some())
                    .map(|s| s.id.clone())
            })
            .ok_or_else(|| EngineError::Other {
                pipeline: name.to_string(),
                message: "no output step".to_string(),
            })?;
        let value = ctx
            .get("steps")
            .and_then(|s| s.get(&out_id))
            .ok_or_else(|| EngineError::Other {
                pipeline: name.to_string(),
                message: format!("output step '{out_id}' produced no result (skipped by 'when'?)"),
            })?;
        Ok(stringify_output(value))
    }
}

/// Stable per-(pipeline, step) seed for the retry jitter.
fn jitter_seed(pipeline: &str, step: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    pipeline.hash(&mut hasher);
    step.hash(&mut hasher);
    hasher.finish()
}

fn backoff_delay(
    retry: &crate::spec::pipeline::RetrySpec,
    attempt: u32,
    seed: u64,
) -> Duration {
    // attempt is >= 1 here; exponential growth capped at max_backoff.
    let factor = 2u32.saturating_pow(attempt.saturating_sub(1));
    let nominal = retry
        .backoff
        .0
        .saturating_mul(factor)
        .min(retry.max_backoff.0);
    if nominal.is_zero() {
        return nominal;
    }
    // Spread retries out: a pure exponential backoff makes runs that failed
    // together retry together. The jitter only ever shortens the wait, so
    // max_backoff stays a cap.
    let mut x = seed ^ (u64::from(attempt) << 32);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 31;
    let shorten = (x % 200) as f64 / 1000.0; // 0.0 ..= 0.199
    nominal.mul_f64(1.0 - shorten)
}

fn stringify_output(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => serde_json::to_string_pretty(other)
            .unwrap_or_else(|_| other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_grows_caps_and_jitters_down() {
        let retry = crate::spec::pipeline::RetrySpec {
            attempts: 10,
            backoff: crate::spec::de::HumanDuration::new(Duration::from_secs(2)),
            max_backoff: crate::spec::de::HumanDuration::new(Duration::from_secs(5)),
        };
        let nominal = |attempt: u32| {
            let factor = 2u32.saturating_pow(attempt.saturating_sub(1));
            retry
                .backoff
                .0
                .saturating_mul(factor)
                .min(retry.max_backoff.0)
        };
        for attempt in [1u32, 2, 3, 9] {
            let delay = backoff_delay(&retry, attempt, 42);
            let cap = nominal(attempt);
            assert!(delay <= cap, "jitter must never lengthen the wait");
            assert!(
                delay >= cap.mul_f64(0.8),
                "jitter must stay within 20 % of the nominal delay"
            );
        }
        // Different steps desynchronize: two runs that failed together must
        // not retry in lockstep.
        assert_ne!(backoff_delay(&retry, 3, 1), backoff_delay(&retry, 3, 2));
    }

    fn engine_for(spec_src: &str) -> (Arc<crate::spec::BotSpec>, Engine) {
        let spec = Arc::new(crate::spec::load_spec_from_str(spec_src).expect("spec must be valid"));
        let engine = Engine::new(
            spec.clone(),
            crate::ds::DsRegistry::default(),
            Arc::new(TtlCache::new()),
            Arc::new(Expr::new()),
            Arc::new(MetricsRegistry::new()),
            Arc::new(crate::state::MemoryStateStore::new()),
            Arc::new(crate::limits::Concurrency::default()),
        );
        (spec, engine)
    }

    #[cfg(feature = "http")]
    #[test]
    fn http_cache_key_covers_the_rendered_request() {
        let spec_src = r#"
version: 1
bot:
  token: t
datasources:
  api:
    type: http
    base_url: https://example.test
    actions:
      get:
        method: GET
        path: "/users/{{ args.id }}"
        query:
          q: "{{ args.q }}"
        headers:
          X-User: "{{ user.id }}"
        cache:
          ttl: 30s
pipelines:
  p:
    output: s
    steps:
      - id: s
        datasource: api
        action: get
"#;
        let (spec, engine) = engine_for(spec_src);
        let step = &spec.pipelines["p"].steps[0];
        let ctx = |id: &str, q: &str, uid: i64| {
            json!({
                "args": {"id": id, "q": q},
                "user": {"id": uid},
                "message": {},
                "state": {},
                "steps": {}
            })
        };
        let base_key = engine
            .cache_key_for(step, &ctx("1", "x", 10))
            .expect("http steps are cacheable");
        assert_eq!(base_key, engine.cache_key_for(step, &ctx("1", "x", 10)).unwrap());
        assert_ne!(
            base_key,
            engine.cache_key_for(step, &ctx("2", "x", 10)).unwrap(),
            "a different rendered path must not share a cache entry"
        );
        assert_ne!(
            base_key,
            engine.cache_key_for(step, &ctx("1", "y", 10)).unwrap(),
            "a different rendered query must not share a cache entry"
        );
        assert_ne!(
            base_key,
            engine.cache_key_for(step, &ctx("1", "x", 11)).unwrap(),
            "a different rendered header must not share a cache entry"
        );
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn a_parameterless_query_is_still_cacheable() {
        let spec_src = r#"
version: 1
bot:
  token: t
datasources:
  db:
    type: postgres
    dsn: postgres://user:pass@localhost:5432/db
    actions:
      all:
        sql: "SELECT 1"
        cache:
          ttl: 30s
pipelines:
  p:
    output: s
    steps:
      - id: s
        datasource: db
        action: all
        params: {}
"#;
        let (spec, engine) = engine_for(spec_src);
        let step = &spec.pipelines["p"].steps[0];
        let ctx = json!({"args": {}, "user": {}, "message": {}, "state": {}, "steps": {}});
        assert!(
            engine.cache_key_for(step, &ctx).is_some(),
            "a query without params must not disable the declared cache"
        );
    }

    #[cfg(feature = "redis")]
    #[test]
    fn redis_cache_key_covers_the_rendered_command() {
        let spec_src = r#"
version: 1
bot:
  token: t
datasources:
  kv:
    type: redis
    url: redis://127.0.0.1:6379/0
    actions:
      get:
        - GET
        - "counter:{{ args.name }}"
pipelines:
  p:
    output: s
    steps:
      - id: s
        datasource: kv
        action: get
        cache:
          ttl: 5m
"#;
        let (spec, engine) = engine_for(spec_src);
        let step = &spec.pipelines["p"].steps[0];
        let ctx = |name: &str| {
            json!({"args": {"name": name}, "user": {}, "message": {}, "state": {}, "steps": {}})
        };
        let daily = engine.cache_key_for(step, &ctx("daily")).expect("cacheable");
        let monthly = engine.cache_key_for(step, &ctx("monthly")).expect("cacheable");
        assert_ne!(
            daily, monthly,
            "a templated redis command must not serve one user the value of another"
        );
    }

    #[cfg(feature = "s3")]
    #[test]
    fn s3_reads_are_keyed_and_writes_are_never_cached() {
        let spec_src = r#"
version: 1
bot:
  token: t
datasources:
  store:
    type: s3
    url: memory://
    actions:
      load:
        get: "reports/{{ args.name }}.txt"
      list_reports:
        list:
          prefix: "reports/{{ args.name }}"
      save:
        put:
          key: "reports/{{ args.name }}.txt"
          body: "x"
pipelines:
  p:
    output: load
    steps:
      - id: load
        datasource: store
        action: load
        cache:
          ttl: 5m
      - id: list
        datasource: store
        action: list_reports
        cache:
          ttl: 5m
      - id: save
        datasource: store
        action: save
"#;
        let (spec, engine) = engine_for(spec_src);
        let steps = &spec.pipelines["p"].steps;
        let ctx = |name: &str| {
            json!({"args": {"name": name}, "user": {}, "message": {}, "state": {}, "steps": {}})
        };
        assert_ne!(
            engine.cache_key_for(&steps[0], &ctx("daily")).expect("cacheable"),
            engine.cache_key_for(&steps[0], &ctx("monthly")).expect("cacheable"),
            "an s3 get must not serve one user's object to another"
        );
        assert_ne!(
            engine.cache_key_for(&steps[1], &ctx("daily")).expect("cacheable"),
            engine.cache_key_for(&steps[1], &ctx("monthly")).expect("cacheable"),
            "an s3 list must be keyed by its rendered prefix"
        );
        assert!(
            engine.cache_key_for(&steps[2], &ctx("daily")).is_none(),
            "a put is a side effect and must never be cached"
        );
    }

    #[cfg(feature = "plugin")]
    #[test]
    fn plugin_cache_key_covers_the_rendered_params() {
        let spec_src = r#"
version: 1
bot:
  token: t
datasources:
  ext:
    type: plugin
    command: ["/bin/cat"]
    actions:
      echo: {}
pipelines:
  p:
    output: s
    steps:
      - id: s
        datasource: ext
        action: echo
        params:
          name: "{{ args.name }}"
        cache:
          ttl: 1m
"#;
        let (spec, engine) = engine_for(spec_src);
        let step = &spec.pipelines["p"].steps[0];
        let ctx = |name: &str| {
            json!({"args": {"name": name}, "user": {}, "message": {}, "state": {}, "steps": {}})
        };
        assert_ne!(
            engine.cache_key_for(step, &ctx("a")).expect("cacheable"),
            engine.cache_key_for(step, &ctx("b")).expect("cacheable"),
            "plugin params are templated: they must be part of the key"
        );
    }

    #[test]
    fn lua_cache_key_covers_script_and_input() {
        let spec_src = r#"
version: 1
bot:
  token: t
pipelines:
  p:
    output: s
    steps:
      - id: s
        lua:
          script: "return input"
          function: main
          input: "{{ args.name }}"
        cache:
          ttl: 1m
  q:
    output: s
    steps:
      - id: s
        lua:
          script: "return input .. '!'"
          function: main
          input: "{{ args.name }}"
        cache:
          ttl: 1m
"#;
        let (spec, engine) = engine_for(spec_src);
        let ctx = |name: &str| {
            json!({"args": {"name": name}, "user": {}, "message": {}, "state": {}, "steps": {}})
        };
        let p = &spec.pipelines["p"].steps[0];
        let q = &spec.pipelines["q"].steps[0];
        assert_ne!(
            engine.cache_key_for(p, &ctx("a")).expect("cacheable"),
            engine.cache_key_for(p, &ctx("b")).expect("cacheable"),
            "a different rendered input must not share a cache entry"
        );
        assert_ne!(
            engine.cache_key_for(p, &ctx("a")).expect("cacheable"),
            engine.cache_key_for(q, &ctx("a")).expect("cacheable"),
            "a different script must not share a cache entry"
        );
    }

    #[test]
    fn side_effect_steps_have_no_cache_key() {
        let spec_src = r#"
version: 1
bot:
  token: t
pipelines:
  p:
    output: s
    steps:
      - id: m
        metric:
          name: yambo_test_total
          value: 1
      - id: l
        log:
          message: "hello"
      - id: s
        template: "ok"
"#;
        let (spec, engine) = engine_for(spec_src);
        let steps = &spec.pipelines["p"].steps;
        let ctx = json!({"args": {}, "user": {}, "message": {}, "state": {}, "steps": {}});
        assert!(engine.cache_key_for(&steps[0], &ctx).is_none(), "metric steps are side effects");
        assert!(engine.cache_key_for(&steps[1], &ctx).is_none(), "log steps are side effects");
    }

    #[test]
    fn stringify_passthrough() {
        assert_eq!(stringify_output(&Value::String("x".into())), "x");
        assert_eq!(stringify_output(&json!({"a": 1})), "{\n  \"a\": 1\n}");
    }
}
