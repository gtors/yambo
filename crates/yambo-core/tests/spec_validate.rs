//! Spec validation tests: cross-reference checks, duplicates, trigger rules.
//! Each negative fixture must produce an error mentioning the expected issue.

use yambo_core::spec::load_spec_from_str;

fn valid_bot(token: &str) -> String {
    format!(
        r#"
version: 1
bot:
  token: {token}
datasources:
  proc:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  demo:
    steps:
      - id: e
        datasource: proc
        args: ["hello"]
      - id: t
        template: "{{{{ steps.e.stdout }}}}"
handlers:
  - on:
      command: go
    pipeline: demo
"#
    )
}

#[test]
fn valid_spec_loads() {
    let spec = load_spec_from_str(&valid_bot("t1")).unwrap();
    assert_eq!(spec.version, 1);
    assert_eq!(spec.handlers.len(), 1);
}

#[test]
fn unknown_fields_are_rejected() {
    let src = valid_bot("t1").replace("token: t1", "tokken: t1");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("unknown field"), "unexpected error: {err}");
}

#[test]
fn unknown_pipeline_reference() {
    let src = valid_bot("t1").replace("pipeline: demo", "pipeline: missing");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("unknown pipeline 'missing'"), "unexpected error: {err}");
}

#[test]
fn duplicate_step_ids() {
    let src = valid_bot("t1").replace(
        "- id: t",
        "- id: e\n      - id: t",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("duplicate step id 'e'"), "unexpected error: {err}");
}

#[test]
fn step_without_operation_is_rejected() {
    // A step that declares no operation field at all (only an unknown one)
    // must be rejected.
    let src = valid_bot("t1").replace("args: [\"hello\"]", "placeholder: 1");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(
        err.contains("unknown field") || err.contains("no operation"),
        "unexpected error: {err}"
    );
}

#[test]
fn missing_env_variable_fails_fast_with_name() {
    let src = valid_bot("${YAMBO_TEST_DEFINITELY_MISSING_VAR}");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(
        err.contains("YAMBO_TEST_DEFINITELY_MISSING_VAR"),
        "unexpected error: {err}"
    );
}

#[test]
fn invalid_regex_is_rejected() {
    let src = valid_bot("t1").replace("command: go", "regex: \"[unclosed\"");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("invalid regex"), "unexpected error: {err}");
}

#[test]
fn unknown_datasource_reference() {
    let src = valid_bot("t1").replace("datasource: proc", "datasource: ghost");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("unknown datasource 'ghost'"), "unexpected error: {err}");
}

#[test]
fn wrong_version_is_rejected() {
    let src = valid_bot("t1").replace("version: 1", "version: 99");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("spec version"), "unexpected error: {err}");
}

#[test]
fn persistence_sqlite_requires_url() {
    let src = valid_bot("t1").replace(
        "datasources:",
        "persistence:\n  backend: sqlite\ndatasources:",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("sqlite backend requires 'url'"), "unexpected error: {err}");
}

#[test]
fn persistence_sqlite_url_scheme_is_checked() {
    let src = valid_bot("t1").replace(
        "datasources:",
        "persistence:\n  backend: sqlite\n  url: postgres://x/y\ndatasources:",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("requires a 'sqlite://...' url"), "unexpected error: {err}");
}

#[test]
fn persistence_postgres_scheme_is_checked() {
    let src = valid_bot("t1").replace(
        "datasources:",
        "persistence:\n  backend: postgres\n  url: sqlite://x.db\ndatasources:",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("requires a 'postgres://...' url"), "unexpected error: {err}");
}

#[test]
fn persistence_memory_rejects_url() {
    let src = valid_bot("t1").replace(
        "datasources:",
        "persistence:\n  backend: memory\n  url: sqlite://x.db\ndatasources:",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("'url' is only valid"), "unexpected error: {err}");
}

#[test]
fn persistence_sqlite_with_url_is_valid() {
    let src = valid_bot("t1").replace(
        "datasources:",
        "persistence:\n  backend: sqlite\n  url: sqlite://state.db?mode=rwc\ndatasources:",
    );
    let spec = load_spec_from_str(&src).unwrap();
    assert_eq!(spec.persistence.backend, yambo_core::spec::PersistenceBackend::Sqlite);
}

#[test]
fn inline_button_needs_exactly_one_action() {
    // A button with neither `url` nor `callback` is rejected; build the
    // fixture precisely (a reply-only handler).
    let src = format!(
        r#"
version: 1
bot:
  token: t1
handlers:
  - on: "*"
    reply:
      text: hi
      markup:
        inline:
          - - text: Go
"#
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("exactly one of url/callback"), "unexpected error: {err}");
}

#[test]
fn progress_requires_pipeline() {
    let src = format!(
        r#"
version: 1
bot:
  token: t1
handlers:
  - on:
      command: x
    reply:
      text: hi
    progress: "wait..."
"#
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("'progress' is only valid with a pipeline"), "unexpected error: {err}");
}

#[test]
fn validation_collects_multiple_errors() {
    let src = format!(
        r#"
version: 99
bot:
  token: t1
handlers:
  - on:
      command: x
    pipeline: missing_pipeline
  - on:
      command: x
    reply:
      text: hi
  - on:
      command: y
    reply:
      text: hi
    progress: "wait..."
"#
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    // Version error + several handler errors, all collected together.
    assert!(err.contains("spec version"), "unexpected error: {err}");
    assert!(err.contains("unknown pipeline"), "unexpected error: {err}");
    assert!(err.contains("duplicate command"), "unexpected error: {err}");
    assert!(err.contains("'progress' is only valid"), "unexpected error: {err}");
}

// ---- dialogs ----

fn valid_dialog_bot() -> String {
    format!(
        r#"
version: 1
bot:
  token: t1
datasources:
  proc:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  demo:
    steps:
      - id: e
        datasource: proc
        args: ["{{{{ args.name }}}}", "{{{{ args.day }}}}", "ok"]
      - id: t
        template: "done"
dialogs:
  args_form:
    steps:
      - id: name
        question: "Name?"
      - id: day
        question: "Date?"
        validate:
          type: date
handlers:
  - on:
      command: go
    dialog: args_form
    pipeline: demo
"#
    )
}

#[test]
fn dialog_spec_loads() {
    let spec = load_spec_from_str(&valid_dialog_bot()).unwrap();
    assert_eq!(spec.dialogs.len(), 1);
    let handler = &spec.handlers[0];
    assert_eq!(handler.dialog.as_deref(), Some("args_form"));
}

#[test]
fn unknown_dialog_reference() {
    let src = valid_dialog_bot().replace("dialog: args_form", "dialog: missing_form");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("unknown dialog 'missing_form'"), "unexpected error: {err}");
}

#[test]
fn dialog_requires_pipeline() {
    let src = valid_dialog_bot().replace("    pipeline: demo\n", "");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("'dialog' requires 'pipeline'"), "unexpected error: {err}");
}

#[test]
fn dialog_rejects_reply() {
    let src = valid_dialog_bot().replace(
        "    dialog: args_form\n    pipeline: demo\n",
        "    dialog: args_form\n    pipeline: demo\n    reply:\n      text: hi\n",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("cannot be combined with 'reply'"), "unexpected error: {err}");
}

#[test]
fn dialog_duplicate_step_ids() {
    let src = valid_dialog_bot().replace(
        "- id: day",
        "- id: name",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("duplicate step id 'name'"), "unexpected error: {err}");
}

#[test]
fn dialog_unknown_validate_type() {
    let src = valid_dialog_bot().replace("type: date", "type: telepathy");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("unknown field") || err.contains("unknown variant"), "unexpected error: {err}");
}

#[test]
fn dialog_regex_requires_pattern() {
    let src = valid_dialog_bot().replace("type: date", "type: regex");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("'regex' requires 'pattern'"), "unexpected error: {err}");
}

#[test]
fn dialog_choices_callback_budget() {
    let src = valid_dialog_bot().replace(
        "handlers:",
        r#"
      - id: pick
        question: "Pick one:"
        choices:
          - [ { text: "A", value: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" } ]
handlers:"#,
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("callback data is"), "unexpected error: {err}");
}

// ---- schedules ----

fn valid_schedule_bot() -> String {
    format!(
        r#"
version: 1
bot:
  token: t1
datasources:
  proc:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  demo:
    steps:
      - id: e
        datasource: proc
        args: ["hello"]
      - id: t
        template: "done"
schedules:
  morning:
    cron: "0 9 * * 1-5"
    pipeline: demo
    chat: -100123
    args:
      day: "monday"
"#
    )
}

#[test]
fn schedule_spec_loads() {
    let spec = load_spec_from_str(&valid_schedule_bot()).unwrap();
    assert_eq!(spec.schedules.len(), 1);
    let s = spec.schedules.get("morning").unwrap();
    assert_eq!(s.pipeline, "demo");
    assert_eq!(s.chat, -100123);
}

#[test]
fn schedule_invalid_cron() {
    let src = valid_schedule_bot().replace("cron: \"0 9 * * 1-5\"", "cron: \"not a cron\"");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("invalid cron expression"), "unexpected error: {err}");
}

#[test]
fn schedule_unknown_pipeline() {
    let src = valid_schedule_bot().replace("pipeline: demo", "pipeline: ghost");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("unknown pipeline 'ghost'"), "unexpected error: {err}");
}

// ---- limits ----

#[test]
fn limits_rate_zero_max_rejected() {
    let src = valid_bot("t1").replace(
        "bot:\n  token: t1",
        "bot:\n  token: t1\n  limits:\n    rate:\n      window: 1m\n      max: 0",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("max must be positive"), "unexpected error: {err}");
}

#[test]
fn limits_rate_zero_window_rejected() {
    let src = valid_bot("t1").replace(
        "bot:\n  token: t1",
        "bot:\n  token: t1\n  limits:\n    rate:\n      window: 0s\n      max: 5",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("window must be positive"), "unexpected error: {err}");
}

#[test]
fn llm_datasource_per_day_zero_is_legal() {
    let src = valid_bot("t1").replace(
        "datasources:\n  proc:",
        "datasources:\n  brain:\n    type: llm\n    provider: openai-compatible\n    base_url: https://api.openai.com/v1\n    api_key: k\n    model: m\n    limits:\n      per_day: 0\n  proc:",
    );
    let spec = load_spec_from_str(&src).unwrap();
    let per_day = match spec.datasources.get("brain").unwrap() {
        yambo_core::spec::ds::DatasourceSpec::Llm(cfg) => cfg.limits.as_ref().unwrap().per_day,
        _ => panic!("expected llm datasource"),
    };
    assert_eq!(per_day, 0);
}

#[test]
fn handler_rate_zero_max_rejected() {
    let src = valid_bot("t1").replace(
        "  - on:\n      command: go\n    pipeline: demo",
        "  - on:\n      command: go\n    pipeline: demo\n    rate:\n      window: 1m\n      max: 0",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("max must be positive"), "unexpected error: {err}");
}

#[test]
fn handler_rate_and_outbound_parse() {
    let src = valid_bot("t1")
        .replace(
            "bot:\n  token: t1",
            "bot:\n  token: t1\n  limits:\n    rate:\n      window: 30s\n      max: 3\n      exempt_admins: true\n      message: \"slow down\"\n    outbound:\n      per_chat: 2s\n      global_max: 20\n      retries: 1",
        )
        .replace(
            "  - on:\n      command: go\n    pipeline: demo",
            "  - on:\n      command: go\n    pipeline: demo\n    rate:\n      window: 1h\n      max: 2",
        );
    let spec = load_spec_from_str(&src).unwrap();
    let rate = spec.bot.limits.rate.as_ref().expect("bot-level rate");
    assert_eq!(rate.max, 3);
    assert!(rate.exempt_admins);
    assert_eq!(rate.message.as_deref(), Some("slow down"));
    let out = spec.bot.limits.outbound.as_ref().expect("outbound");
    assert_eq!(out.per_chat.0, std::time::Duration::from_secs(2));
    assert_eq!(out.global_max, 20);
    assert_eq!(out.retries, 1);
    let handler_rate = spec.handlers[0].rate.as_ref().expect("handler rate");
    assert_eq!(handler_rate.max, 2);
    assert_eq!(handler_rate.window.0, std::time::Duration::from_secs(3600));
}

#[test]
fn outbound_defaults_follow_telegram() {
    let spec = load_spec_from_str(&valid_bot("t1")).unwrap();
    assert!(spec.bot.limits.outbound.is_none());
    let defaults = yambo_core::spec::OutboundSpec::default();
    assert_eq!(defaults.per_chat.0, std::time::Duration::from_secs(1));
    assert_eq!(defaults.global_max, 30);
    assert_eq!(defaults.retries, 3);
}

#[test]
fn outbound_global_max_ceiling_enforced() {
    let src = valid_bot("t1").replace(
        "bot:\n  token: t1",
        "bot:\n  token: t1\n  limits:\n    outbound:\n      global_max: 5000",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("global_max must not exceed"), "unexpected error: {err}");
}

#[test]
fn rate_message_template_is_checked() {
    let src = valid_bot("t1").replace(
        "bot:\n  token: t1",
        "bot:\n  token: t1\n  limits:\n    rate:\n      window: 1m\n      max: 2\n      message: \"{{ unclosed\"",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("bot.limits.rate message"), "unexpected error: {err}");
}


// ---- webhook ----

#[test]
fn webhook_valid_spec_loads() {
    let src = valid_bot("t1").replace(
        "bot:\n  token: t1",
        "bot:\n  token: t1\n  webhook:\n    url: https://example.com/tg/secret-hook\n    address: 0.0.0.0:8080\n    secret_token: my-token_1",
    );
    let spec = load_spec_from_str(&src).unwrap();
    let wh = spec.bot.webhook.as_ref().unwrap();
    assert_eq!(wh.address, "0.0.0.0:8080");
    assert_eq!(wh.secret_token.as_deref(), Some("my-token_1"));
}

#[test]
fn webhook_url_must_be_https() {
    let src = valid_bot("t1").replace(
        "bot:\n  token: t1",
        "bot:\n  token: t1\n  webhook:\n    url: http://example.com/hook\n    address: 0.0.0.0:8080",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("url must use https"), "unexpected error: {err}");
}

#[test]
fn webhook_url_port_must_be_telegram_supported() {
    let src = valid_bot("t1").replace(
        "bot:\n  token: t1",
        "bot:\n  token: t1\n  webhook:\n    url: https://example.com:9090/hook\n    address: 0.0.0.0:9090",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("use 443, 80, 88 or 8443"), "unexpected error: {err}");
}

#[test]
fn webhook_address_must_parse() {
    let src = valid_bot("t1").replace(
        "bot:\n  token: t1",
        "bot:\n  token: t1\n  webhook:\n    url: https://example.com/hook\n    address: not-an-address",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("invalid address"), "unexpected error: {err}");
}

#[test]
fn webhook_secret_token_charset_is_checked() {
    let src = valid_bot("t1").replace(
        "bot:\n  token: t1",
        "bot:\n  token: t1\n  webhook:\n    url: https://example.com/hook\n    address: 0.0.0.0:8080\n    secret_token: \"bad token with spaces\"",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("may only contain"), "unexpected error: {err}");
}

// ---- nested pipelines ----

#[test]
fn nested_pipeline_cycle_rejected() {
    let src = format!(
        r#"
version: 1
bot:
  token: t1
pipelines:
  a:
    steps:
      - id: call
        pipeline: b
  b:
    steps:
      - id: call
        pipeline: a
"#
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("cycle detected"), "unexpected error: {err}");
}

#[test]
fn nested_pipeline_unknown_target() {
    let src = format!(
        r#"
version: 1
bot:
  token: t1
pipelines:
  a:
    steps:
      - id: call
        pipeline: ghost
"#
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("unknown pipeline 'ghost'"), "unexpected error: {err}");
}

#[test]
fn nested_pipeline_takes_only_pipeline_and_args() {
    let src = format!(
        r#"
version: 1
bot:
  token: t1
datasources:
  proc:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  inner:
    steps:
      - id: t
        template: "x"
  outer:
    steps:
      - id: call
        pipeline: inner
        args: [ "wrong shape" ]
"#
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(
        err.contains("nested pipeline steps take only 'pipeline' and 'args'")
            || err.contains("must be a map"),
        "unexpected error: {err}"
    );
}

// ---- fallbacks ----

#[test]
fn fallback_datasource_unknown_rejected() {
    let src = valid_bot("t1").replace(
        "args: [\"hello\"]",
        "args: [\"hello\"]\n        fallback_datasources: [ghost]",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("unknown fallback datasource 'ghost'"), "unexpected error: {err}");
}

#[test]
fn fallback_datasource_kind_mismatch_rejected() {
    let src = valid_bot("t1")
        .replace(
            "datasources:",
            "datasources:\n  http_ds:\n    type: http\n    base_url: https://x.com\n    actions:\n      e1:\n        path: /x\n",
        )
        .replace(
            "args: [\"hello\"]",
            "args: [\"hello\"]\n        fallback_datasources: [http_ds]",
        );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(
        err.contains("is a http, primary is a exec"),
        "unexpected error: {err}"
    );
}

#[test]
fn on_error_fallback_cycle_rejected() {
    let src = format!(
        r#"
version: 1
bot:
  token: t1
datasources:
  proc:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  a:
    on_error:
      fallback: b
    steps:
      - id: t
        template: "a"
  b:
    on_error:
      fallback: a
    steps:
      - id: t
        template: "b"
"#
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("on_error fallback cycle detected"), "unexpected error: {err}");
}

#[test]
fn on_error_fallback_unknown_pipeline_rejected() {
    // Build precisely: pipeline demo gets on_error fallback to missing.
    let src = valid_bot("t1").replace(
        "pipelines:\n  demo:",
        "pipelines:\n  demo:\n    on_error:\n      fallback: missing_fb",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(
        err.contains("on_error fallback references unknown pipeline 'missing_fb'"),
        "unexpected error: {err}"
    );
}

// ---- dialog chains ----

#[test]
fn dialog_chain_valid_spec() {
    let src = format!(
        r#"
version: 1
bot:
  token: t1
pipelines:
  final:
    steps:
      - id: t
        template: "ordered"
handlers:
  - on: {{ command: shop }}
    dialog: cart
    pipeline: final
dialogs:
  cart:
    steps:
      - id: item
        question: "What?"
    next: delivery
  delivery:
    steps:
      - id: method
        question: "How?"
    next: payment
  payment:
    steps:
      - id: pay
        question: "Pay how?"
"#
    );
    let spec = load_spec_from_str(&src).unwrap();
    // Collector dialogs (with next) are valid without pipeline on the handler.
    assert!(spec.handlers[0].pipeline.is_some());
}

#[test]
fn dialog_chain_cycle_rejected() {
    let src = format!(
        r#"
version: 1
bot:
  token: t1
handlers:
  - on: {{ command: shop }}
    dialog: a
    pipeline: final
pipelines:
  final:
    steps:
      - id: t
        template: "x"
dialogs:
  a:
    steps:
      - id: q1
        question: "1"
    next: b
  b:
    steps:
      - id: q2
        question: "2"
    next: a
"#
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("cycle"), "unexpected error: {err}");
}

#[test]
fn dialog_chain_unknown_next_rejected() {
    let src = format!(
        r#"
version: 1
bot:
  token: t1
handlers:
  - on: {{ command: shop }}
    dialog: a
    pipeline: final
pipelines:
  final:
    steps:
      - id: t
        template: "x"
dialogs:
  a:
    steps:
      - id: q1
        question: "1"
    next: ghost
"#
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("unknown dialog 'ghost'"), "unexpected error: {err}");
}

#[test]
fn dialog_chain_duplicate_step_id_rejected() {
    let src = format!(
        r#"
version: 1
bot:
  token: t1
pipelines:
  final:
    steps:
      - id: t
        template: "x"
handlers:
  - on: {{ command: shop }}
    dialog: a
    pipeline: final
dialogs:
  a:
    steps:
      - id: shared
        question: "1"
    next: b
  b:
    steps:
      - id: shared
        question: "2"
"#
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("duplicate step id 'shared'"), "unexpected error: {err}");
}

#[test]
fn unknown_trigger_rule_value_is_rejected() {
    let src = format!(
        r#"
version: 1
bot:
  token: t1
datasources:
  sh:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  p:
    steps:
      - id: a
        datasource: sh
        args: ["x"]
      - id: b
        depends_on: [a]
        trigger_rule: whenever
        template: "{{{{ steps.a.stdout }}}}"
"#
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(
        err.contains("unknown variant") || err.contains("whenever"),
        "unexpected error: {err}"
    );
}


#[test]
fn foreach_reserved_as_name_is_rejected() {
    let src = r#"
version: 1
bot:
  token: t1
datasources:
  sh:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  p:
    steps:
      - id: loop
        foreach: '["a"]'
        as: args
        template: "{{ item }}"
      - id: t
        template: "{{ steps.loop }}"
"#;
    let err = load_spec_from_str(src).unwrap_err().to_string();
    assert!(
        err.contains("collides with a reserved context key"),
        "unexpected error: {err}"
    );
}

#[test]
fn foreach_zero_max_concurrent_is_rejected() {
    let src = r#"
version: 1
bot:
  token: t1
datasources:
  sh:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  p:
    steps:
      - id: loop
        foreach: '["a"]'
        parallel: true
        max_concurrent: 0
        template: "{{ item }}"
      - id: t
        template: "{{ steps.loop }}"
"#;
    let err = load_spec_from_str(src).unwrap_err().to_string();
    assert!(
        err.contains("max_concurrent must be at least 1"),
        "unexpected error: {err}"
    );
}


#[test]
fn unknown_schedule_timezone_is_rejected() {
    let src = r#"
version: 1
bot:
  token: t1
pipelines:
  p:
    steps:
      - id: t
        template: "x"
schedules:
  daily:
    cron: "0 9 * * 1-5"
    pipeline: p
    chat: -100123
    tz: "Mars/Olympus"
"#;
    let err = load_spec_from_str(src).unwrap_err().to_string();
    assert!(
        err.contains("unknown IANA timezone"),
        "unexpected error: {err}"
    );
}


#[test]
fn until_with_foreach_is_rejected() {
    let src = r#"
version: 1
bot:
  token: t1
datasources:
  sh:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  p:
    steps:
      - id: loop
        foreach: '["a"]'
        until: "{{ steps.loop == 'x' }}"
        template: "{{ item }}"
      - id: t
        template: "{{ steps.loop }}"
"#;
    let err = load_spec_from_str(src).unwrap_err().to_string();
    assert!(
        err.contains("until cannot be combined with foreach"),
        "unexpected error: {err}"
    );
}

#[test]
fn until_zero_max_attempts_is_rejected() {
    let src = r#"
version: 1
bot:
  token: t1
datasources:
  sh:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  p:
    steps:
      - id: wait
        datasource: sh
        args: []
        until: "{{ steps.wait.exit_code == 0 }}"
        max_attempts: 0
      - id: t
        template: "{{ steps.wait }}"
"#;
    let err = load_spec_from_str(src).unwrap_err().to_string();
    assert!(
        err.contains("max_attempts must be at least 1"),
        "unexpected error: {err}"
    );
}

// ---------------------------------------------------------------- events

fn bot_with_event(token: &str) -> String {
    format!(
        r#"
version: 1
bot:
  token: {token}
pipelines:
  demo:
    steps:
      - id: t
        template: "{{{{ event.payload.id }}}}"
events:
  orders:
    type: nats
    url: nats://localhost:4222
    subject: orders
    pipeline: demo
"#
    )
}

#[test]
fn event_source_loads() {
    let spec = load_spec_from_str(&bot_with_event("t1")).unwrap();
    assert_eq!(spec.events.len(), 1);
    assert_eq!(spec.events["orders"].pipeline(), "demo");
}

#[test]
fn event_with_unknown_pipeline_is_rejected() {
    let src = bot_with_event("t1").replace("pipeline: demo", "pipeline: ghost");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("unknown pipeline 'ghost'"), "unexpected error: {err}");
}

#[test]
fn event_with_broken_filter_is_rejected() {
    let src = bot_with_event("t1").replace(
        "subject: orders",
        "subject: orders\n    filter: \"{{ event.payload. }}\"",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("event 'orders' filter"), "unexpected error: {err}");
}

// ------------------------------------------------------------- plugins

#[test]
fn plugin_registry_entry_is_accepted() {
    let src = r#"
version: 1
bot:
  token: t1
plugins:
  orders:
    command: ["python3", "/srv/plugins/orders.py", "--serve"]
    env: { RUST_LOG: warn }
datasources:
  orders_api:
    type: plugin
    plugin: orders
    actions:
      get_order: {}
pipelines:
  demo:
    steps:
      - id: t
        template: "ok"
handlers:
  - on:
      command: go
    pipeline: demo
"#;
    let spec = load_spec_from_str(src).expect("spec must be valid");
    assert_eq!(spec.plugins.len(), 1);
    assert_eq!(spec.plugins["orders"].command[0], "python3");
}

#[test]
fn unknown_plugin_is_rejected() {
    let src = r#"
version: 1
bot:
  token: t1
datasources:
  orders_api:
    type: plugin
    plugin: ghost
    actions:
      get_order: {}
pipelines:
  demo:
    steps:
      - id: t
        template: "ok"
handlers:
  - on:
      command: go
    pipeline: demo
"#;
    let err = load_spec_from_str(src).unwrap_err().to_string();
    assert!(err.contains("unknown plugin 'ghost'"), "unexpected error: {err}");
}

#[test]
fn plugin_without_command_or_registry_entry_is_rejected() {
    let src = r#"
version: 1
bot:
  token: t1
datasources:
  orders_api:
    type: plugin
    actions:
      get_order: {}
pipelines:
  demo:
    steps:
      - id: t
        template: "ok"
handlers:
  - on:
      command: go
    pipeline: demo
"#;
    let err = load_spec_from_str(src).unwrap_err().to_string();
    assert!(err.contains("plugin command must not be empty"), "unexpected error: {err}");
}

// ---- review hardening ----

#[test]
fn a_webhook_without_a_secret_token_is_rejected() {
    let src = valid_bot("t1").replace(
        "bot:\n  token: t1",
        "bot:\n  token: t1\n  webhook:\n    url: https://example.com/hook\n    address: 0.0.0.0:8080",
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("secret_token is required"), "unexpected error: {err}");
}

#[test]
fn commands_are_normalized_and_empty_triggers_rejected() {
    // `/Go@mybot` is the command the transport hands over as `go`.
    let src = valid_bot("t1").replace("      command: go", "      command: /Go@mybot");
    let spec = load_spec_from_str(&src).unwrap();
    assert_eq!(spec.handlers.len(), 1);

    let src = valid_bot("t1").replace("      command: go", "      command: \"\"");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("empty after normalization"), "unexpected error: {err}");
}

#[test]
fn sql_placeholders_must_match_the_declared_params() {
    let src = r#"
version: 1
bot:
  token: t1
datasources:
  db:
    type: postgres
    dsn: postgres://u:p@localhost/db
    actions:
      q:
        sql: "SELECT * FROM t WHERE a = $1 AND b = $2"
        params: [a]
pipelines:
  demo:
    steps:
      - id: t
        template: "ok"
handlers:
  - on:
      command: go
    pipeline: demo
"#;
    let err = load_spec_from_str(src).unwrap_err().to_string();
    assert!(
        err.contains("placeholder $2 has no declared parameter"),
        "unexpected error: {err}"
    );

    let src = src.replace("params: [a]", "params: [a, b, c]");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(
        err.contains("parameter 'c' is declared but $3 is not used"),
        "unexpected error: {err}"
    );
}

#[test]
fn a_callback_trigger_over_the_telegram_limit_is_rejected() {
    let long = "x".repeat(65);
    let src = format!(
        r#"
version: 1
bot:
  token: t1
pipelines:
  demo:
    steps:
      - id: t
        template: "ok"
handlers:
  - on:
      callback: "{long}"
    pipeline: demo
"#
    );
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("over the Telegram limit"), "unexpected error: {err}");
}

#[test]
fn a_prometheus_range_query_needs_both_ends() {
    let src = r#"
version: 1
bot:
  token: t1
datasources:
  prom:
    type: prometheus
    url: http://prometheus:9090
    actions:
      load:
        query: "node_load1"
        start: "-1h"
pipelines:
  demo:
    steps:
      - id: t
        template: "ok"
handlers:
  - on:
      command: go
    pipeline: demo
"#;
    let err = load_spec_from_str(src).unwrap_err().to_string();
    assert!(err.contains("needs both 'start' and 'end'"), "unexpected error: {err}");
}

#[test]
fn a_malformed_redis_url_is_rejected() {
    let src = r#"
version: 1
bot:
  token: t1
datasources:
  kv:
    type: redis
    url: redis://host/notanumber
    actions:
      get:
        - GET
        - "k"
pipelines:
  demo:
    steps:
      - id: t
        template: "ok"
handlers:
  - on:
      command: go
    pipeline: demo
"#;
    let err = load_spec_from_str(src).unwrap_err().to_string();
    assert!(err.contains("redis url must look like"), "unexpected error: {err}");
}

#[test]
fn cache_on_a_side_effect_step_is_rejected() {
    let src = r#"
version: 1
bot:
  token: t1
pipelines:
  demo:
    steps:
      - id: m
        metric:
          name: yambo_test_total
          value: 1
        cache:
          ttl: 1m
      - id: t
        template: "ok"
        cache:
          ttl: 1m
handlers:
  - on:
      command: go
    pipeline: demo
"#;
    let err = load_spec_from_str(src).unwrap_err().to_string();
    assert!(
        err.contains("'cache' is not supported for metric, log, template and nested pipeline steps"),
        "unexpected error: {err}"
    );
}

#[test]
fn an_absolute_endpoint_path_needs_the_opt_in() {
    let src = r#"
version: 1
bot:
  token: t1
datasources:
  api:
    type: http
    base_url: https://example.test
    actions:
      other:
        path: "http://169.254.169.254/latest/meta-data"
pipelines:
  demo:
    steps:
      - id: t
        template: "ok"
handlers:
  - on:
      command: go
    pipeline: demo
"#;
    let err = load_spec_from_str(src).unwrap_err().to_string();
    assert!(err.contains("allow_absolute"), "unexpected error: {err}");
}

#[test]
fn a_collector_dialog_still_needs_a_pipeline() {
    let src = r#"
version: 1
bot:
  token: t1
dialogs:
  first:
    steps:
      - id: a
        question: "A?"
    next: second
  second:
    steps:
      - id: b
        question: "B?"
pipelines:
  demo:
    steps:
      - id: t
        template: "ok"
handlers:
  - on:
      command: go
    dialog: first
"#;
    let err = load_spec_from_str(src).unwrap_err().to_string();
    assert!(err.contains("'dialog' requires 'pipeline'"), "unexpected error: {err}");
    assert!(
        !err.contains("must define 'pipeline' or 'reply'"),
        "the dialog case must not be reported twice: {err}"
    );
}

// ---- kafka failure policy ----

const KAFKA_EVENT_SPEC: &str = r#"
version: 1
bot:
  token: t1
pipelines:
  demo:
    steps:
      - id: t
        template: "ok"
events:
  orders:
    type: kafka
    brokers: localhost:9092
    topic: orders
    pipeline: demo
    on_failure: POLICY
handlers:
  - on:
      command: go
    pipeline: demo
"#;

#[cfg(feature = "kafka")]
#[test]
fn kafka_on_failure_skip_is_accepted() {
    let spec = load_spec_from_str(&KAFKA_EVENT_SPEC.replace("POLICY", "skip")).unwrap();
    let yambo_core::spec::events::EventSpec::Kafka(k) = &spec.events["orders"] else {
        panic!("expected a kafka event source");
    };
    assert_eq!(
        k.on_failure,
        yambo_core::spec::events::KafkaFailurePolicy::Skip
    );
}

#[cfg(feature = "kafka")]
#[test]
fn kafka_on_failure_defaults_to_stop() {
    let src = KAFKA_EVENT_SPEC.replace("    on_failure: POLICY
", "");
    let spec = load_spec_from_str(&src).unwrap();
    let yambo_core::spec::events::EventSpec::Kafka(k) = &spec.events["orders"] else {
        panic!("expected a kafka event source");
    };
    assert_eq!(
        k.on_failure,
        yambo_core::spec::events::KafkaFailurePolicy::Stop
    );
}

#[test]
fn kafka_on_failure_rejects_an_unknown_policy() {
    let err = load_spec_from_str(&KAFKA_EVENT_SPEC.replace("POLICY", "retry"))
        .unwrap_err()
        .to_string();
    assert!(err.contains("unknown variant"), "unexpected error: {err}");
    assert!(err.contains("retry"), "unexpected error: {err}");
}

#[test]
fn on_failure_is_rejected_for_other_brokers() {
    let src = r#"
version: 1
bot:
  token: t1
pipelines:
  demo:
    steps:
      - id: t
        template: "ok"
events:
  jobs:
    type: amqp
    url: amqp://guest:guest@localhost:5672/%2f
    queue: jobs
    pipeline: demo
    on_failure: skip
handlers:
  - on:
      command: go
    pipeline: demo
"#;
    let err = load_spec_from_str(src).unwrap_err().to_string();
    assert!(err.contains("unknown field"), "unexpected error: {err}");
    assert!(err.contains("on_failure"), "unexpected error: {err}");
}

#[test]
fn proxy_accepts_socks5_and_http() {
    let src = valid_bot("t1").replace(
        "token: t1",
        "token: t1\n  proxy: socks5://user:pass@127.0.0.1:1080",
    );
    let spec = load_spec_from_str(&src).unwrap();
    assert_eq!(
        spec.bot.proxy.as_deref(),
        Some("socks5://user:pass@127.0.0.1:1080")
    );
    let src = valid_bot("t1").replace("token: t1", "token: t1\n  proxy: http://127.0.0.1:3128");
    assert!(load_spec_from_str(&src).is_ok());
}

#[test]
fn proxy_with_an_unsupported_scheme_is_rejected() {
    let src = valid_bot("t1").replace("token: t1", "token: t1\n  proxy: ftp://127.0.0.1:21");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("bot.proxy"), "unexpected error: {err}");
    assert!(err.contains("unsupported scheme"), "unexpected error: {err}");
}

#[test]
fn proxy_without_a_host_is_rejected() {
    let src = valid_bot("t1").replace("token: t1", "token: t1\n  proxy: socks5://");
    let err = load_spec_from_str(&src).unwrap_err().to_string();
    assert!(err.contains("bot.proxy"), "unexpected error: {err}");
}
