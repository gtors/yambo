//! Dry-run tests: pipelines execute against mock datasources — no external
//! calls. Coverage gaps surface as errors naming the datasource and op.

use std::sync::Arc;

use serde_json::json;
use yambo_core::dryrun::{dry_run_pipeline, DryRunMocks};
use yambo_core::spec::load_spec_from_str;

const SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  analytics:
    type: postgres
    dsn: postgres://localhost/app
    actions:
      stats:
        sql: "SELECT count() AS cnt FROM users"
        params: []
  brain:
    type: llm
    provider: openai-compatible
    base_url: https://api.example.com/v1
    api_key: dummy
    model: gpt-4o-mini
  sh:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  report:
    steps:
      - id: stats
        datasource: analytics
        action: stats
        params: {}
      - id: t
        template: "Users: {{ steps.stats.rows[0].cnt }}"
  summarize:
    steps:
      - id: s
        datasource: brain
        messages:
          - role: user
            content: "summarize {{ args.topic }}"
      - id: t
        template: "{{ steps.s }}"
  bulk:
    steps:
      - id: rows
        datasource: analytics
        action: stats
        params: {}
      - id: loop
        foreach: "{{ steps.rows.rows }}"
        template: "row {{ item.cnt }}"
      - id: t
        template: "{% for r in steps.loop %}{{ r }};{% endfor %}"
"#;

const MOCKS: &str = r#"
analytics:
  stats:
    rows: [{cnt: 42}, {cnt: 43}]
brain:
  default: "TLDR: ok"
"#;

fn mocks(raw: &str) -> DryRunMocks {
    DryRunMocks::from_yaml_str(raw).expect("mocks must parse")
}

#[tokio::test]
async fn dry_run_mocks_a_named_query() {
    let spec = Arc::new(load_spec_from_str(SPEC).expect("spec must be valid"));
    let out = dry_run_pipeline(spec, "report", json!({}), mocks(MOCKS)).await;
    assert_eq!(
        out.error, None,
        "dry-run must succeed with full mock coverage"
    );
    assert_eq!(out.output.as_deref(), Some("Users: 42"));
    assert_eq!(out.steps["stats"]["rows"][0]["cnt"], json!(42));
}

#[tokio::test]
async fn dry_run_llm_uses_the_default_mock() {
    let spec = Arc::new(load_spec_from_str(SPEC).expect("spec must be valid"));
    let out = dry_run_pipeline(
        spec,
        "summarize",
        json!({"topic": "cats"}),
        mocks(MOCKS),
    )
    .await;
    assert_eq!(out.error, None);
    assert_eq!(out.output.as_deref(), Some("TLDR: ok"));
}

#[tokio::test]
async fn dry_run_foreach_over_mocked_rows() {
    let spec = Arc::new(load_spec_from_str(SPEC).expect("spec must be valid"));
    let out = dry_run_pipeline(spec, "bulk", json!({}), mocks(MOCKS)).await;
    assert_eq!(out.error, None);
    assert_eq!(out.output.as_deref(), Some("row 42;row 43;"));
}

#[tokio::test]
async fn dry_run_fails_without_mock_coverage() {
    let spec = Arc::new(load_spec_from_str(SPEC).expect("spec must be valid"));
    let out = dry_run_pipeline(spec, "report", json!({}), mocks("")).await;
    let err = out.error.expect("missing mocks must fail");
    assert!(
        err.contains("no mock for operation 'stats'"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn dry_run_rejects_unknown_pipeline_and_bad_args() {
    let spec = Arc::new(load_spec_from_str(SPEC).expect("spec must be valid"));
    let out = dry_run_pipeline(spec.clone(), "nope", json!({}), mocks(MOCKS)).await;
    assert!(out.error.unwrap().contains("unknown pipeline 'nope'"));

    let out = dry_run_pipeline(spec, "report", json!("scalar"), mocks(MOCKS)).await;
    assert!(out.error.unwrap().contains("must be a JSON object"));
}
