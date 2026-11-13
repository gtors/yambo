//! Engine integration tests over real (local, non-network) exec datasources.

use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;

use serde_json::json;

use yambo_core::cache::TtlCache;
use yambo_core::ds::build_registry;
use yambo_core::engine::Engine;
use yambo_core::expr::Expr;
use yambo_core::metrics::MetricsRegistry;
use yambo_core::spec::{load_spec_from_str, BotSpec};

const SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  sh:
    type: exec
    argv: ["/bin/echo"]
    timeout: 5s
  fail:
    type: exec
    argv: ["/bin/false"]
    timeout: 5s
  sleeper:
    type: exec
    argv: ["/bin/sleep"]
    timeout: 3s
pipelines:
  demo:
    steps:
      - id: e
        datasource: sh
        args: ["hello", "{{ args.name }}"]
      - id: t
        template: "got {{ steps.e.stdout }}"
  when_skip:
    steps:
      - id: skip
        when: "args.run == false"
        datasource: sh
        args: ["nope"]
      - id: t
        template: "ok"
  when_run:
    steps:
      - id: run
        when: "args.run == true"
        datasource: sh
        args: ["ran"]
      - id: t
        template: "ran: {{ steps.run.stdout }}"
  retry_fail:
    on_error: continue
    steps:
      - id: f
        datasource: fail
        args: ["x"]
        retry:
          attempts: 2
          backoff: 1ms
          max_backoff: 5ms
      - id: t
        template: "recorded: {{ steps.f.error }}"
  timeout_step:
    output: s
    steps:
      - id: s
        datasource: sleeper
        args: ["5"]
        timeout: 200ms
  fail_fast:
    steps:
      - id: f
        datasource: fail
        args: ["x"]
      - id: t
        template: "unreachable"
"#;

const LLM_GATED_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  brain:
    type: llm
    provider: openai-compatible
    base_url: https://api.openai.com/v1
    api_key: sk-test
    model: gpt-4o-mini
    limits:
      per_day: 0
pipelines:
  gated:
    output: s
    steps:
      - id: s
        datasource: brain
        messages:
          - role: user
            content: "hi"
"#;

fn setup() -> (Arc<BotSpec>, Engine) {
    setup_with(SPEC)
}

fn setup_with(spec_src: &str) -> (Arc<BotSpec>, Engine) {
    let spec = Arc::new(load_spec_from_str(spec_src).expect("spec must be valid"));
    let registry = build_registry(&spec, Arc::new(MetricsRegistry::new())).expect("registry builds");
    let expr = Arc::new(Expr::new());
    let engine = Engine::new(
        spec.clone(),
        registry,
        Arc::new(TtlCache::new()),
        expr,
        Arc::new(MetricsRegistry::new()),
        Arc::new(yambo_core::state::MemoryStateStore::new()),
        Arc::new(yambo_core::limits::Concurrency::default()),
    );
    (spec, engine)
}

fn base_ctx(extra_args: serde_json::Value) -> serde_json::Value {
    json!({
        "args": extra_args,
        "user": {"id": 1, "first_name": "Ada"},
        "message": {"text": ""},
        "state": {},
        "steps": {}
    })
}

#[tokio::test]
async fn exec_then_template_pipeline() {
    let (_spec, engine) = setup();
    let mut ctx = base_ctx(json!({"name": "world"}));
    let out = engine.run_pipeline("demo", &mut ctx).await.unwrap();
    assert!(out.contains("got hello world"), "unexpected output: {out}");
    assert!(ctx["steps"]["e"]["exit_code"] == 0);
}

#[tokio::test]
async fn when_skips_step() {
    let (_spec, engine) = setup();
    // `when: args.run == false` is falsy here, so the step is skipped.
    let mut ctx = base_ctx(json!({"run": true}));
    let out = engine.run_pipeline("when_skip", &mut ctx).await.unwrap();
    assert_eq!(out, "ok");
    assert!(ctx["steps"].get("skip").is_none(), "skipped step must not run");
}

#[tokio::test]
async fn when_passes_runs_step() {
    let (_spec, engine) = setup();
    let mut ctx = base_ctx(json!({"run": true}));
    let out = engine.run_pipeline("when_run", &mut ctx).await.unwrap();
    assert!(out.contains("ran: ran"), "unexpected output: {out}");
}

#[tokio::test]
async fn on_error_continue_records_error() {
    let (_spec, engine) = setup();
    let mut ctx = base_ctx(json!({}));
    let out = engine.run_pipeline("retry_fail", &mut ctx).await.unwrap();
    assert!(
        out.contains("recorded:"),
        "template must render the recorded error: {out}"
    );
    let err = ctx["steps"]["f"]["error"].as_str().unwrap();
    assert!(err.contains("exit code 1"), "error must mention exit code: {err}");
}

#[tokio::test]
async fn step_timeout_is_an_error() {
    let (_spec, engine) = setup();
    let mut ctx = base_ctx(json!({}));
    let err = engine
        .run_pipeline("timeout_step", &mut ctx)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("timed out"), "unexpected error: {err}");
}

#[tokio::test]
async fn fail_fast_stops_pipeline() {
    let (_spec, engine) = setup();
    let mut ctx = base_ctx(json!({}));
    let err = engine.run_pipeline("fail_fast", &mut ctx).await.unwrap_err();
    assert!(err.to_string().contains("step 'f'"), "unexpected error: {err}");
    // The pipeline stops before the template step runs.
    assert!(ctx["steps"].get("t").is_none());
}

#[tokio::test]
async fn llm_budget_is_checked_before_the_api_call() {
    // llm_per_day: 0 rejects the step before any network traffic.
    let (_spec, engine) = setup_with(LLM_GATED_SPEC);
    let mut ctx = base_ctx(json!({}));
    let err = engine.run_pipeline("gated", &mut ctx).await.unwrap_err();
    assert!(err.to_string().contains("LLM budget exceeded"), "unexpected error: {err}");
}

// ---- nested pipelines ----

const NESTED_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  sh:
    type: exec
    argv: ["/bin/echo"]
    timeout: 5s
pipelines:
  inner:
    steps:
      - id: e
        datasource: sh
        args: ["inner sees", "{{ args.word }}"]
      - id: t
        template: "{{ steps.e.stdout }}"
  outer:
    steps:
      - id: call
        pipeline: inner
        args: { word: "{{ args.w }}" }
      - id: t
        template: "outer got: {{ steps.call }}"
"#;

#[tokio::test]
async fn nested_pipeline_runs_with_args() {
    let spec = Arc::new(load_spec_from_str(NESTED_SPEC).expect("spec must be valid"));
    let registry = build_registry(&spec, Arc::new(MetricsRegistry::new())).expect("registry builds");
    let expr = Arc::new(Expr::new());
    let engine = Engine::new(
        spec,
        registry,
        Arc::new(TtlCache::new()),
        expr,
        Arc::new(MetricsRegistry::new()),
        Arc::new(yambo_core::state::MemoryStateStore::new()),
        Arc::new(yambo_core::limits::Concurrency::default()),
    );
    let mut ctx = base_ctx(json!({"w": "world"}));
    let out = engine.run_pipeline("outer", &mut ctx).await.unwrap();
    assert!(
        out.contains("outer got: inner sees world"),
        "unexpected output: {out}"
    );
    // The nested pipeline's steps are isolated from the parent.
    assert!(ctx["steps"].get("e").is_none(), "inner steps must stay isolated");
    assert!(ctx["steps"].get("call").is_some());
}

const DEEP_SPEC_PREFIX: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  sh:
    type: exec
    argv: ["/bin/echo"]
    timeout: 5s
pipelines:
"#;

#[tokio::test]
async fn nesting_depth_is_capped() {
    // chain: p9 -> p8 -> ... -> p0 (10 pipelines) exceeds the depth cap of 8
    let mut yaml = String::from(DEEP_SPEC_PREFIX);
    for i in (0..10).rev() {
        yaml.push_str(&format!("  p{i}:\n    steps:\n"));
        if i == 0 {
            yaml.push_str("      - id: t\n        template: \"bottom\"\n");
        } else {
            yaml.push_str(&format!("      - id: call\n        pipeline: p{}\n", i - 1));
        }
    }
    let spec = Arc::new(load_spec_from_str(&yaml).expect("spec must be valid"));
    let registry = build_registry(&spec, Arc::new(MetricsRegistry::new())).expect("registry builds");
    let expr = Arc::new(Expr::new());
    let engine = Engine::new(
        spec,
        registry,
        Arc::new(TtlCache::new()),
        expr,
        Arc::new(MetricsRegistry::new()),
        Arc::new(yambo_core::state::MemoryStateStore::new()),
        Arc::new(yambo_core::limits::Concurrency::default()),
    );
    let mut ctx = base_ctx(json!({}));
    let err = engine.run_pipeline("p9", &mut ctx).await.unwrap_err();
    assert!(
        err.to_string().contains("nesting deeper than 8"),
        "unexpected error: {err}"
    );
}

// ---- datasource fallbacks ----

const FALLBACK_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  broken:
    type: exec
    argv: ["/definitely/not/a/real/binary/yambo"]
    timeout: 5s
  working:
    type: exec
    argv: ["/bin/echo"]
    timeout: 5s
pipelines:
  resilient:
    steps:
      - id: e
        datasource: broken
        fallback_datasources: [working]
        args: ["fallback works"]
      - id: t
        template: "{{ steps.e.stdout }}"
"#;

#[tokio::test]
async fn datasource_fallback_chain() {
    let spec = Arc::new(load_spec_from_str(FALLBACK_SPEC).expect("spec must be valid"));
    let registry = build_registry(&spec, Arc::new(MetricsRegistry::new())).expect("registry builds");
    let expr = Arc::new(Expr::new());
    let engine = Engine::new(
        spec,
        registry,
        Arc::new(TtlCache::new()),
        expr,
        Arc::new(MetricsRegistry::new()),
        Arc::new(yambo_core::state::MemoryStateStore::new()),
        Arc::new(yambo_core::limits::Concurrency::default()),
    );
    let mut ctx = base_ctx(json!({}));
    let out = engine.run_pipeline("resilient", &mut ctx).await.unwrap();
    assert!(out.contains("fallback works"), "unexpected output: {out}");
}

const ALL_FAIL_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  broken_a:
    type: exec
    argv: ["/definitely/not/a/real/binary/yambo"]
  broken_b:
    type: exec
    argv: ["/also/not/real"]
pipelines:
  doomed:
    output: e
    steps:
      - id: e
        datasource: broken_a
        fallback_datasources: [broken_b]
        args: []
"#;

#[tokio::test]
async fn exhausted_fallback_chain_reports_all_reasons() {
    let spec = Arc::new(load_spec_from_str(ALL_FAIL_SPEC).expect("spec must be valid"));
    let registry = build_registry(&spec, Arc::new(MetricsRegistry::new())).expect("registry builds");
    let expr = Arc::new(Expr::new());
    let engine = Engine::new(
        spec,
        registry,
        Arc::new(TtlCache::new()),
        expr,
        Arc::new(MetricsRegistry::new()),
        Arc::new(yambo_core::state::MemoryStateStore::new()),
        Arc::new(yambo_core::limits::Concurrency::default()),
    );
    let mut ctx = base_ctx(json!({}));
    let err = engine.run_pipeline("doomed", &mut ctx).await.unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("all datasource(s) failed")
            && msg.contains("broken_a")
            && msg.contains("broken_b"),
        "unexpected error: {msg}"
    );
}

// ---- DAG pipelines ----

use std::time::Duration as StdDuration;


const DAG_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  slow:
    type: exec
    argv: ["/bin/sleep"]
    timeout: 5s
  sh:
    type: exec
    argv: ["/bin/echo"]
    timeout: 5s
pipelines:
  fanout:
    steps:
      - id: a
        datasource: slow
        args: ["0.3"]
      - id: b
        datasource: slow
        args: ["0.3"]
      - id: join
        datasource: sh
        args: ["joined"]
      - id: render
        depends_on: [a, b]
        template: "{{ steps.a.stdout }}|{{ steps.b.stdout }}|{{ steps.join.stdout }}"
"#;

#[tokio::test]
async fn dag_runs_independent_steps_concurrently() {
    let spec = Arc::new(load_spec_from_str(DAG_SPEC).expect("spec must be valid"));
    let registry = build_registry(&spec, Arc::new(MetricsRegistry::new())).expect("registry builds");
    let expr = Arc::new(Expr::new());
    let engine = Engine::new(
        spec,
        registry,
        Arc::new(TtlCache::new()),
        expr,
        Arc::new(MetricsRegistry::new()),
        Arc::new(yambo_core::state::MemoryStateStore::new()),
        Arc::new(yambo_core::limits::Concurrency::default()),
    );
    let mut ctx = base_ctx(json!({}));
    let started = std::time::Instant::now();
    let out = engine.run_pipeline("fanout", &mut ctx).await.unwrap();
    let elapsed = started.elapsed();
    // Two 300ms sleeps run concurrently: total ~300ms, not 600ms.
    assert!(elapsed < StdDuration::from_millis(550), "concurrent execution expected, took {elapsed:?}");
    assert!(out.contains("0.30|0.30|joined") || out.contains("0.3|0.3|joined") || (out.contains("|") && out.contains("joined")), "unexpected output: {out}");
    // The join step has no depends_on and template deps — it runs when ready;
    // render only depends on a and b, both present.
    assert!(ctx["steps"].get("join").is_some());
}

const DAG_SKIP_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  sh:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  gated:
    steps:
      - id: maybe
        when: "args.run == true"
        datasource: sh
        args: ["ran"]
      - id: child
        depends_on: [maybe]
        datasource: sh
        args: ["child"]
      - id: t
        template: "done"
"#;

#[tokio::test]
async fn a_when_skipped_dag_step_does_not_unlock_its_dependents() {
    let (_spec, engine) = setup_with(DAG_SKIP_SPEC);
    let mut ctx = base_ctx(json!({"run": false}));
    let out = engine.run_pipeline("gated", &mut ctx).await.unwrap();
    assert_eq!(out, "done");
    assert!(ctx["steps"].get("maybe").is_none(), "the gated step must not run");
    assert!(
        ctx["steps"].get("child").is_none(),
        "an all_success dependent of a skipped step must not run"
    );
}

const DAG_FAIL_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  fail:
    type: exec
    argv: ["/bin/false"]
  sh:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  doomed:
    steps:
      - id: boom
        datasource: fail
        args: ["x"]
      - id: child
        depends_on: [boom]
        datasource: sh
        args: ["child"]
      - id: independent
        datasource: sh
        args: ["independent"]
      - id: t
        depends_on: [child, independent]
        template: "{{ steps.independent.stdout }}"
"#;

#[tokio::test]
async fn dag_failure_cancels_and_fails_pipeline() {
    let spec = Arc::new(load_spec_from_str(DAG_FAIL_SPEC).expect("spec must be valid"));
    let registry = build_registry(&spec, Arc::new(MetricsRegistry::new())).expect("registry builds");
    let expr = Arc::new(Expr::new());
    let engine = Engine::new(
        spec,
        registry,
        Arc::new(TtlCache::new()),
        expr,
        Arc::new(MetricsRegistry::new()),
        Arc::new(yambo_core::state::MemoryStateStore::new()),
        Arc::new(yambo_core::limits::Concurrency::default()),
    );
    let mut ctx = base_ctx(json!({}));
    let err = engine.run_pipeline("doomed", &mut ctx).await.unwrap_err();
    assert!(err.to_string().contains("step 'boom'"), "unexpected error: {err}");
    // The dependent child never ran (skipped / cancelled).
    assert!(ctx["steps"].get("child").is_none(), "dependent must not run");
}

// ---- log steps ----

const LOG_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  sh:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  with_log:
    steps:
      - id: e
        datasource: sh
        args: ["data"]
      - id: audit
        log:
          level: warn
          message: "processed {{ steps.e.stdout }} for {{ user.first_name }}"
      - id: t
        template: "done"
"#;

#[tokio::test]
async fn log_step_emits_tracing_event() {
    let spec = Arc::new(load_spec_from_str(LOG_SPEC).expect("spec must be valid"));
    let registry = build_registry(&spec, Arc::new(MetricsRegistry::new())).expect("registry builds");
    let expr = Arc::new(Expr::new());
    let engine = Engine::new(
        spec,
        registry,
        Arc::new(TtlCache::new()),
        expr,
        Arc::new(MetricsRegistry::new()),
        Arc::new(yambo_core::state::MemoryStateStore::new()),
        Arc::new(yambo_core::limits::Concurrency::default()),
    );
    let mut ctx = base_ctx(json!({}));
    let out = engine.run_pipeline("with_log", &mut ctx).await.unwrap();
    assert_eq!(out, "done");
    assert_eq!(ctx["steps"]["audit"]["logged"], true);
    let msg = ctx["steps"]["audit"]["message"].as_str().unwrap();
    assert!(msg.contains("processed data"), "unexpected: {msg}");
    assert!(msg.contains("for Ada"), "unexpected: {msg}");
}

// ---- DAG trigger rules ----

const TRIGGER_RULES_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  fail:
    type: exec
    argv: ["/bin/false"]
  sh:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  alert_on_failure:
    on_error: continue
    steps:
      - id: fetch
        datasource: fail
        args: ["x"]
      - id: alert
        depends_on: [fetch]
        trigger_rule: one_failed
        template: "ALERT: {{ steps.fetch.error }}"
      - id: done
        depends_on: [alert]
        template: "{{ steps.alert }}"
  quiet_when_ok:
    on_error: continue
    steps:
      - id: fetch
        datasource: sh
        args: ["data"]
      - id: alert
        depends_on: [fetch]
        trigger_rule: one_failed
        template: "ALERT"
      - id: done
        depends_on: [fetch, alert]
        trigger_rule: all_done
        template: "{{ steps.fetch.stdout }}"
  cleanup_always:
    on_error: continue
    steps:
      - id: fetch
        datasource: fail
        args: ["x"]
      - id: cleanup
        depends_on: [fetch]
        trigger_rule: all_done
        template: "cleanup after {{ steps.fetch.error }}"
      - id: done
        depends_on: [cleanup]
        template: "{{ steps.cleanup }}"
"#;

async fn run_trigger_pipeline(name: &str) -> Result<String, yambo_core::engine::EngineError> {
    let spec = Arc::new(load_spec_from_str(TRIGGER_RULES_SPEC).expect("spec must be valid"));
    let registry = build_registry(&spec, Arc::new(MetricsRegistry::new())).expect("registry builds");
    let expr = Arc::new(Expr::new());
    let engine = Engine::new(
        spec,
        registry,
        Arc::new(TtlCache::new()),
        expr,
        Arc::new(MetricsRegistry::new()),
        Arc::new(yambo_core::state::MemoryStateStore::new()),
        Arc::new(yambo_core::limits::Concurrency::default()),
    );
    let mut ctx = base_ctx(json!({}));
    engine.run_pipeline(name, &mut ctx).await
}

#[tokio::test]
async fn one_failed_alert_runs_when_a_dependency_fails() {
    let out = run_trigger_pipeline("alert_on_failure").await.unwrap();
    assert!(
        out.contains("ALERT:"),
        "one_failed alert must run after a failure: {out}"
    );
}

#[tokio::test]
async fn one_failed_alert_is_skipped_when_everything_succeeds() {
    let out = run_trigger_pipeline("quiet_when_ok").await.unwrap();
    assert!(
        !out.contains("ALERT") && out.contains("data"),
        "alert must be skipped on success, output from the data: {out}"
    );
}

#[tokio::test]
async fn all_done_runs_regardless_of_dependency_failure() {
    let out = run_trigger_pipeline("cleanup_always").await.unwrap();
    assert!(
        out.contains("cleanup after"),
        "all_done cleanup must run after a failed dependency: {out}"
    );
}

// ---- foreach steps ----

const FOREACH_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  sh:
    type: exec
    argv: ["/bin/echo"]
  fail:
    type: exec
    argv: ["/bin/false"]
  sleep:
    type: exec
    argv: ["/bin/sleep"]
pipelines:
  greet_each:
    steps:
      - id: loop
        foreach: '["alpha", "beta"]'
        template: "hi {{ item }}"
      - id: t
        template: "{% for r in steps.loop %}{{ r }};{% endfor %}"
  nested_each:
    steps:
      - id: loop
        foreach: '[{"n": "A"}, {"n": "B"}]'
        as: who
        pipeline: greet_one
        args: { name: "{{ who.n }}" }
      - id: t
        template: "{{ steps.loop | tojson }}"
  greet_one:
    steps:
      - id: t
        template: "greet {{ args.name }}"
  parallel_each:
    steps:
      - id: loop
        foreach: '["0.3", "0.3", "0.3", "0.3"]'
        parallel: true
        max_concurrent: 4
        datasource: sleep
        args: ["{{ item }}"]
      - id: t
        template: "{{ steps.loop | length }} done"
  bounded_each:
    steps:
      - id: loop
        foreach: '["0.3", "0.3", "0.3", "0.3"]'
        parallel: true
        max_concurrent: 2
        datasource: sleep
        args: ["{{ item }}"]
      - id: t
        template: "{{ steps.loop | length }} done"
  failing_each:
    on_error: continue
    steps:
      - id: loop
        foreach: '["a", "b"]'
        datasource: fail
        args: ["{{ item }}"]
      - id: t
        template: "got {{ steps.loop.error }}"
  failing_each_stop:
    steps:
      - id: loop
        foreach: '["a", "b"]'
        datasource: fail
        args: ["{{ item }}"]
      - id: t
        template: "unreachable"
  scalar_each:
    steps:
      - id: loop
        foreach: '"just a string"'
        template: "{{ item }}"
      - id: t
        template: "{{ steps.loop }}"
"#;

async fn run_foreach_pipeline(name: &str) -> Result<String, yambo_core::engine::EngineError> {
    let spec = Arc::new(load_spec_from_str(FOREACH_SPEC).expect("spec must be valid"));
    let registry = build_registry(&spec, Arc::new(MetricsRegistry::new())).expect("registry builds");
    let expr = Arc::new(Expr::new());
    let engine = Engine::new(
        spec,
        registry,
        Arc::new(TtlCache::new()),
        expr,
        Arc::new(MetricsRegistry::new()),
        Arc::new(yambo_core::state::MemoryStateStore::new()),
        Arc::new(yambo_core::limits::Concurrency::default()),
    );
    let mut ctx = base_ctx(json!({}));
    engine.run_pipeline(name, &mut ctx).await
}

#[tokio::test]
async fn foreach_runs_operation_per_item_in_order() {
    let out = run_foreach_pipeline("greet_each").await.unwrap();
    assert_eq!(out, "hi alpha;hi beta;");
}

#[tokio::test]
async fn foreach_nested_pipeline_receives_the_item_via_as() {
    let out = run_foreach_pipeline("nested_each").await.unwrap();
    assert!(
        out.contains("greet A") && out.contains("greet B"),
        "nested pipeline must see the loop variable: {out}"
    );
}

#[tokio::test]
async fn foreach_parallel_is_bounded_by_max_concurrent() {
    let started = std::time::Instant::now();
    let out = run_foreach_pipeline("parallel_each").await.unwrap();
    assert_eq!(out, "4 done");
    let elapsed = started.elapsed();
    // Four 300ms sleeps at concurrency 4: ~300ms, not 1200ms.
    assert!(
        elapsed < StdDuration::from_millis(700),
        "parallel execution expected, took {elapsed:?}"
    );

    // Concurrency 2: two waves of two → at least 600ms.
    let started = std::time::Instant::now();
    let out = run_foreach_pipeline("bounded_each").await.unwrap();
    assert_eq!(out, "4 done");
    let elapsed = started.elapsed();
    assert!(
        elapsed >= StdDuration::from_millis(600),
        "bounded concurrency expected two waves, took {elapsed:?}"
    );
}

#[tokio::test]
async fn foreach_item_failure_is_recorded_under_continue_policy() {
    // The pipeline uses on_error: continue, so the failed foreach is
    // recorded on the step (naming the item index) instead of aborting.
    let out = run_foreach_pipeline("failing_each").await.unwrap();
    assert!(
        out.contains("got step 'loop': foreach item 0 failed"),
        "continue policy must record the foreach failure: {out}"
    );
}

#[tokio::test]
async fn foreach_item_failure_fails_the_pipeline_under_stop_policy() {
    let err = run_foreach_pipeline("failing_each_stop").await.unwrap_err();
    assert!(
        err.to_string().contains("foreach item 0 failed"),
        "stop policy must fail the pipeline naming the item: {err}"
    );
}

#[tokio::test]
async fn foreach_rejects_a_non_array_source() {
    let err = run_foreach_pipeline("scalar_each").await.unwrap_err();
    assert!(
        err.to_string().contains("must render to a JSON array"),
        "unexpected error: {err}"
    );
}

// ---- until (sensor) steps ----

#[tokio::test]
async fn until_polls_until_the_condition_passes() {
    // A counter script: prints "attempt 1", "attempt 2", ... each run.
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("poll.sh");
    let counter = dir.path().join("counter");
    std::fs::write(
        &script,
        "#!/bin/sh\nn=$(cat \"$1\" 2>/dev/null || echo 0); n=$((n+1)); printf '%s' \"$n\" > \"$1\"; echo \"attempt $n\"\n",
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let spec_src = format!(
        r#"
version: 1
bot:
  token: test-token
datasources:
  poll:
    type: exec
    argv: ["{script}", "{counter}"]
pipelines:
  wait_ready:
    steps:
      - id: wait
        datasource: poll
        args: []
        until: "{{{{ steps.wait.stdout | trim == 'attempt 3' }}}}"
        delay: 0s
        max_attempts: 5
      - id: t
        template: "{{{{ steps.wait.stdout | trim }}}}"
"#,
        script = script.display(),
        counter = counter.display(),
    );
    let spec = Arc::new(load_spec_from_str(&spec_src).expect("spec must be valid"));
    let registry = build_registry(&spec, Arc::new(MetricsRegistry::new())).expect("registry builds");
    let expr = Arc::new(Expr::new());
    let engine = Engine::new(
        spec,
        registry,
        Arc::new(TtlCache::new()),
        expr,
        Arc::new(MetricsRegistry::new()),
        Arc::new(yambo_core::state::MemoryStateStore::new()),
        Arc::new(yambo_core::limits::Concurrency::default()),
    );
    let mut ctx = base_ctx(json!({}));
    let out = engine.run_pipeline("wait_ready", &mut ctx).await.unwrap();
    assert_eq!(out, "attempt 3", "poll must stop at attempt 3");
    // Exactly three attempts ran.
    let ran: u32 = std::fs::read_to_string(&counter).unwrap().trim().parse().unwrap();
    assert_eq!(ran, 3, "the poll must stop as soon as the condition passes");
}

#[tokio::test]
async fn until_exhausts_max_attempts_and_fails() {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("poll.sh");
    let counter = dir.path().join("counter");
    std::fs::write(
        &script,
        "#!/bin/sh\nn=$(cat \"$1\" 2>/dev/null || echo 0); n=$((n+1)); printf '%s' \"$n\" > \"$1\"; echo never\n",
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let spec_src = format!(
        r#"
version: 1
bot:
  token: test-token
datasources:
  poll:
    type: exec
    argv: ["{script}", "{counter}"]
pipelines:
  hopeless:
    steps:
      - id: wait
        datasource: poll
        args: []
        until: "{{{{ steps.wait.stdout | trim == 'done' }}}}"
        delay: 0s
        max_attempts: 2
      - id: t
        template: "{{{{ steps.wait.stdout }}}}"
"#,
        script = script.display(),
        counter = counter.display(),
    );
    let spec = Arc::new(load_spec_from_str(&spec_src).expect("spec must be valid"));
    let registry = build_registry(&spec, Arc::new(MetricsRegistry::new())).expect("registry builds");
    let expr = Arc::new(Expr::new());
    let engine = Engine::new(
        spec,
        registry,
        Arc::new(TtlCache::new()),
        expr,
        Arc::new(MetricsRegistry::new()),
        Arc::new(yambo_core::state::MemoryStateStore::new()),
        Arc::new(yambo_core::limits::Concurrency::default()),
    );
    let mut ctx = base_ctx(json!({}));
    let err = engine
        .run_pipeline("hopeless", &mut ctx)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("until condition not met after 2 attempt(s)"),
        "unexpected error: {err}"
    );
    let ran: u32 = std::fs::read_to_string(&counter).unwrap().trim().parse().unwrap();
    assert_eq!(ran, 2, "exactly max_attempts calls must run");
}

const VARS_SPEC: &str = r#"
version: 1
bot:
  token: test-token
  vars:
    company: "Acme"
    support: { email: "help@acme.test" }
pipelines:
  greet:
    steps:
      - id: t
        template: "{{ vars.company }} — {{ vars.support.email }}"
"#;

#[tokio::test]
async fn bot_vars_are_visible_to_templates() {
    let (_spec, engine) = setup_with(VARS_SPEC);
    let mut ctx = base_ctx(json!({}));
    let out = engine.run_pipeline("greet", &mut ctx).await.unwrap();
    assert!(out.contains("Acme — help@acme.test"), "unexpected output: {out}");
}

const ALWAYS_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  fail:
    type: exec
    argv: ["/bin/false"]
    timeout: 5s
  ok:
    type: exec
    argv: ["/bin/echo"]
    timeout: 5s
pipelines:
  cleanup_on_failure:
    steps:
      - id: work
        datasource: ok
        args: ["work"]
      - id: boom
        datasource: fail
        args: ["x"]
      - id: release
        always: true
        datasource: ok
        args: ["released"]
      - id: never
        datasource: ok
        args: ["never"]
      - id: t
        template: "done"
  cleanup_in_dag:
    steps:
      - id: work
        datasource: ok
        args: ["work"]
      - id: boom
        datasource: fail
        args: ["x"]
      - id: release
        always: true
        datasource: ok
        args: ["released"]
      - id: t
        template: "done"
"#;

#[tokio::test]
async fn always_step_runs_after_a_failure() {
    let (_spec, engine) = setup_with(ALWAYS_SPEC);
    let mut ctx = base_ctx(json!({}));
    let err = engine.run_pipeline("cleanup_on_failure", &mut ctx).await.unwrap_err();
    assert!(err.to_string().contains("boom"), "unexpected error: {err}");
    // The always step ran, the step after it did not.
    assert_eq!(
        ctx["steps"]["release"]["stdout"].as_str().map(str::trim),
        Some("released"),
        "the always step must run: {ctx}"
    );
    assert!(ctx["steps"].get("never").is_none(), "later steps must be skipped: {ctx}");
}

#[tokio::test]
async fn always_step_runs_after_a_dag_failure() {
    let (_spec, engine) = setup_with(ALWAYS_SPEC);
    let mut ctx = base_ctx(json!({}));
    let err = engine.run_pipeline("cleanup_in_dag", &mut ctx).await.unwrap_err();
    assert!(err.to_string().contains("boom"), "unexpected error: {err}");
    assert_eq!(
        ctx["steps"]["release"]["stdout"].as_str().map(str::trim),
        Some("released"),
        "the always step must run: {ctx}"
    );
}

const CONCURRENCY_SPEC: &str = r#"
version: 1
bot:
  token: test-token
  limits:
    concurrency:
      max_runs: 1
      per_datasource:
        exec: 1
datasources:
  slow:
    type: exec
    argv: ["/bin/sleep"]
    timeout: 5s
pipelines:
  slow:
    steps:
      - id: s
        datasource: slow
        args: ["0.2"]
      - id: t
        template: "done"
"#;

#[tokio::test]
async fn per_datasource_limit_serializes_calls() {
    let spec = Arc::new(load_spec_from_str(CONCURRENCY_SPEC).expect("spec must be valid"));
    let concurrency = Arc::new(yambo_core::limits::Concurrency::new(
        spec.bot.limits.concurrency.as_ref(),
    ));
    let registry = build_registry(&spec, Arc::new(MetricsRegistry::new())).expect("registry builds");
    let engine = Arc::new(Engine::new(
        spec,
        registry,
        Arc::new(TtlCache::new()),
        Arc::new(Expr::new()),
        Arc::new(MetricsRegistry::new()),
        Arc::new(yambo_core::state::MemoryStateStore::new()),
        concurrency,
    ));
    let started = std::time::Instant::now();
    let mut handles = Vec::new();
    for _ in 0..2 {
        let engine = engine.clone();
        handles.push(tokio::spawn(async move {
            let mut ctx = base_ctx(json!({}));
            engine.run_pipeline("slow", &mut ctx).await.unwrap();
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    // Two 200ms calls, serialized by the limit: at least ~400ms.
    assert!(
        started.elapsed() >= std::time::Duration::from_millis(350),
        "the calls must be serialized: {:?}",
        started.elapsed()
    );
}
