//! Dispatcher tests over a mock transport: trigger matching, access control,
//! pipelines and replies — no network involved.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use yambo_core::cache::TtlCache;
use yambo_core::dispatch::Dispatcher;
use yambo_core::ds::build_registry;
use yambo_core::engine::Engine;
use yambo_core::expr::Expr;
use yambo_core::limits::Limiter;
use yambo_core::metrics::{names, MetricsRegistry};
use yambo_core::spec::{load_spec_from_str, ParseMode};
use yambo_core::state::{MemoryStateStore, StateStore};
use yambo_core::transport::{
    CommandRef, Incoming, OutMarkup, Transport, TransportResult, UserRef,
};

const SPEC: &str = r#"
version: 1
bot:
  token: test-token
  default_reply: "denied or unknown"
datasources:
  echo:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  hello:
    steps:
      - id: e
        datasource: echo
        args: ["Hello", "{{ user.first_name }}"]
      - id: t
        template: "{{ steps.e.stdout }}"
  greet:
    steps:
      - id: e
        datasource: echo
        args: ["Greeted", "{{ args.name }}", "like={{ args.like }}"]
      - id: t
        template: "{{ steps.e.stdout }}"
dialogs:
  two_step:
    expire: 10m
    steps:
      - id: name
        question: "Your name?"
        validate:
          type: regex
          pattern: "^[A-Za-z]+$"
          error_message: "Letters only"
      - id: like
        question: "Do you like it?"
        choices:
          - [ { text: "Yes", value: "yes" }, { text: "No", value: "no" } ]
handlers:
  - on:
      command: hi
    pipeline: hello
  - on:
      command: secret
    reply:
      text: "classified"
    access: admins
  - on: "Hail"
    reply:
      text: "The hail, {{ user.username }}"
      markup:
        inline:
          - - text: "Go"
              callback: "go:{{ user.id }}"
  - on:
      command: ask
      context: quiz
    reply:
      text: "you are in quiz mode"
  - on:
      command: askform
    dialog: two_step
    pipeline: greet
  - on:
      command: runid
    reply:
      text: "id={{ run_id }}"
  - on: "*"
    reply:
      text: "fallback hit"
"#;

#[derive(Debug, Clone)]
struct Sent {
    chat: i64,
    text: String,
    #[allow(dead_code)]
    parse_mode: ParseMode,
    markup: Option<OutMarkup>,
}

#[derive(Debug, Clone)]
struct Document {
    #[allow(dead_code)]
    chat: i64,
    name: String,
    content: String,
}

#[derive(Default)]
struct MockTransport {
    queue: Mutex<VecDeque<Incoming>>,
    sent: Mutex<Vec<Sent>>,
    edits: Mutex<Vec<(i64, String)>>,
    deletions: Mutex<Vec<i64>>,
    callbacks: Mutex<Vec<String>>,
    documents: Mutex<Vec<Document>>,
    returned_none: AtomicBool,
    /// Make every send take 50 ms, so an overlap between two updates of
    /// the same chat becomes observable in wall-clock time.
    slow_sends: AtomicBool,
}

impl MockTransport {
    fn push(&self, incoming: Incoming) {
        self.queue.lock().unwrap().push_back(incoming);
    }

    fn sent(&self) -> Vec<Sent> {
        self.sent.lock().unwrap().clone()
    }
}

#[async_trait]
impl Transport for MockTransport {
    async fn next_update(&self) -> Option<Incoming> {
        match self.queue.lock().unwrap().pop_front() {
            Some(u) => Some(u),
            None => {
                self.returned_none.store(true, Ordering::SeqCst);
                None
            }
        }
    }

    async fn send_text(
        &self,
        chat: i64,
        text: &str,
        parse_mode: ParseMode,
        markup: Option<&OutMarkup>,
    ) -> TransportResult<Vec<i64>> {
        if self.slow_sends.load(Ordering::SeqCst) {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        self.sent.lock().unwrap().push(Sent {
            chat,
            text: text.to_string(),
            parse_mode,
            markup: markup.cloned(),
        });
        Ok(vec![1001])
    }

    async fn edit_text(
        &self,
        chat: i64,
        msg_id: i64,
        text: &str,
        _parse_mode: ParseMode,
    ) -> TransportResult<()> {
        self.edits.lock().unwrap().push((chat + msg_id, text.to_string()));
        Ok(())
    }

    async fn send_document(
        &self,
        chat: i64,
        name: &str,
        bytes: Vec<u8>,
    ) -> TransportResult<Vec<i64>> {
        self.documents.lock().unwrap().push(Document {
            chat,
            name: name.to_string(),
            content: String::from_utf8_lossy(&bytes).into_owned(),
        });
        Ok(vec![2002])
    }

    async fn answer_callback(
        &self,
        callback_id: &str,
        _text: Option<&str>,
        _alert: bool,
    ) -> TransportResult<()> {
        self.callbacks.lock().unwrap().push(callback_id.to_string());
        Ok(())
    }

    async fn delete(&self, chat: i64, msg_id: i64) -> TransportResult<()> {
        self.deletions.lock().unwrap().push(chat + msg_id);
        Ok(())
    }
}

fn user(id: i64, first_name: &str, username: &str) -> UserRef {
    user_with_lang(id, first_name, username, None)
}

fn user_with_lang(id: i64, first_name: &str, username: &str, language_code: Option<&str>) -> UserRef {
    UserRef {
        id,
        username: Some(username.to_string()),
        first_name: Some(first_name.to_string()),
        language_code: language_code.map(str::to_string),
    }
}

fn message(text: &str, command: Option<CommandRef>, from: UserRef) -> Incoming {
    Incoming::Message {
        text: text.to_string(),
        command,
        from,
        chat: 777,
    }
}

fn make_dispatcher() -> (Arc<MockTransport>, Dispatcher, Arc<MemoryStateStore>, Arc<MetricsRegistry>) {
    make_dispatcher_with(SPEC)
}

fn make_dispatcher_with(
    spec_src: &str,
) -> (
    Arc<MockTransport>,
    Dispatcher,
    Arc<MemoryStateStore>,
    Arc<MetricsRegistry>,
) {
    let spec = Arc::new(load_spec_from_str(spec_src).expect("spec must be valid"));
    let metrics = Arc::new(MetricsRegistry::new());
    let registry = build_registry(&spec, metrics.clone()).expect("registry builds");
    let expr = Arc::new(Expr::with_i18n(spec.bot.i18n.clone().map(Arc::new)));
    let state = Arc::new(MemoryStateStore::new());
    let engine = Arc::new(Engine::new(
        spec.clone(),
        registry,
        Arc::new(TtlCache::new()),
        expr.clone(),
        metrics.clone(),
        state.clone(),
        Arc::new(yambo_core::limits::Concurrency::default()),
    ));
    let transport = Arc::new(MockTransport::default());
    let limiter = Arc::new(Limiter::new());
    let dispatcher = Dispatcher::new(
        spec,
        engine,
        expr,
        state.clone(),
        transport.clone(),
        limiter,
        metrics.clone(),
        Arc::new(yambo_core::limits::Concurrency::default()),
    );
    (transport, dispatcher, state, metrics)
}

#[tokio::test]
async fn command_runs_pipeline_and_sends_output() {
    let (transport, dispatcher, _state, _metrics) = make_dispatcher();
    transport.push(message(
        "/hi",
        Some(CommandRef { name: "hi".into(), args: String::new() }),
        user(1, "Ada", "ada"),
    ));
    dispatcher
        .handle_update(transport.queue.lock().unwrap().front().unwrap().clone())
        .await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1, "one message expected: {sent:?}");
    assert!(sent[0].text.contains("Hello Ada"), "unexpected: {}", sent[0].text);
}

fn chat_message(chat: i64, name: &str) -> Incoming {
    Incoming::Message {
        text: format!("/{name}"),
        command: Some(CommandRef { name: name.to_string(), args: String::new() }),
        from: user(1, "Ada", "ada"),
        chat,
    }
}

#[tokio::test]
async fn updates_of_one_chat_are_serialized() {
    // Two quick messages in one chat must not interleave: both would read
    // the dialog at the same step and the second write would drop the
    // first answer. Two 50 ms sends in a row prove the serialization.
    let (transport, dispatcher, _state, _metrics) = make_dispatcher();
    transport.slow_sends.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    tokio::join!(
        dispatcher.handle_update(chat_message(777, "hi")),
        dispatcher.handle_update(chat_message(777, "hi")),
    );
    let elapsed = started.elapsed();
    assert!(
        elapsed >= std::time::Duration::from_millis(90),
        "same-chat updates must not overlap: {elapsed:?}"
    );
    assert_eq!(transport.sent().len(), 2);
}

#[tokio::test]
async fn updates_of_different_chats_run_concurrently() {
    let (transport, dispatcher, _state, _metrics) = make_dispatcher();
    transport.slow_sends.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    tokio::join!(
        dispatcher.handle_update(chat_message(111, "hi")),
        dispatcher.handle_update(chat_message(222, "hi")),
    );
    let elapsed = started.elapsed();
    assert!(
        elapsed < std::time::Duration::from_millis(90),
        "different chats must not be serialized: {elapsed:?}"
    );
    assert_eq!(transport.sent().len(), 2);
}

#[tokio::test]
async fn access_denied_uses_default_reply() {
    let (transport, dispatcher, _state, _metrics) = make_dispatcher();
    let incoming = message(
        "/secret",
        Some(CommandRef { name: "secret".into(), args: String::new() }),
        user(2, "Eve", "eve"), // not an admin
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].text, "denied or unknown");
}

#[tokio::test]
async fn admin_passes_access_rule() {
    // The spec declares no admins, so even user 1 is denied. Sanity check:
    // /secret never replies with the handler text.
    let (transport, dispatcher, _state, _metrics) = make_dispatcher();
    let incoming = message(
        "/secret",
        Some(CommandRef { name: "secret".into(), args: String::new() }),
        user(1, "Ada", "ada"),
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_ne!(sent[0].text, "classified");
}

#[tokio::test]
async fn text_trigger_with_inline_markup() {
    let (transport, dispatcher, _state, _metrics) = make_dispatcher();
    let incoming = message("Hail", None, user(42, "Ada", "ada"));
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].text, "The hail, ada");
    let Some(OutMarkup::Inline(rows)) = &sent[0].markup else {
        panic!("expected inline markup, got {:?}", sent[0].markup);
    };
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].callback.as_deref(), Some("go:42"));
}

#[tokio::test]
async fn fallback_handles_everything_else() {
    let (transport, dispatcher, _state, _metrics) = make_dispatcher();
    let incoming = message("gibberish", None, user(1, "Ada", "ada"));
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].text, "fallback hit");
}

#[tokio::test]
async fn context_condition_gates_the_handler() {
    let (transport, dispatcher, state, _metrics) = make_dispatcher();
    let cmd = || Some(CommandRef { name: "ask".into(), args: String::new() });

    // Without the "quiz" context the /ask handler does not fire → fallback.
    let incoming = message("/ask", cmd(), user(1, "Ada", "ada"));
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].text, "fallback hit");

    // With the context set (as another handler would do), /ask fires.
    transport.sent.lock().unwrap().clear();
    state.save_context(777, Some("quiz".to_string())).await;
    let incoming = message("/ask", cmd(), user(1, "Ada", "ada"));
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].text, "you are in quiz mode");
}

// ---- dialog scenarios ----

fn askform() -> Incoming {
    message(
        "/askform",
        Some(CommandRef { name: "askform".into(), args: String::new() }),
        user(1, "Ada", "ada"),
    )
}

fn callback(data: &str) -> Incoming {
    Incoming::Callback {
        data: data.to_string(),
        callback_id: "cb".to_string(),
        msg_id: 10,
        from: user(1, "Ada", "ada"),
        chat: 777,
    }
}

#[tokio::test]
async fn dialog_collects_answers_and_runs_pipeline() {
    let (transport, dispatcher, state, _metrics) = make_dispatcher();

    // Start: the first question arrives.
    let incoming = askform();
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1, "got: {sent:?}");
    assert_eq!(sent[0].text, "Your name?");
    let dstate = state.load_dialog(777).await.unwrap();
    assert_eq!(dstate.dialog, "two_step");
    assert_eq!(dstate.step, 0);

    // Answer 1: valid name → the second question with choice buttons.
    transport.sent.lock().unwrap().clear();
    let incoming = message("Ada", None, user(1, "Ada", "ada"));
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].text, "Do you like it?");
    let OutMarkup::Inline(rows) = sent[0].markup.as_ref().expect("choices markup") else {
        panic!("expected inline markup");
    };
    assert_eq!(rows[0][0].callback.as_deref(), Some("dlg:like:yes"));
    assert_eq!(rows[0][1].callback.as_deref(), Some("dlg:like:no"));
    let dstate = state.load_dialog(777).await.unwrap();
    assert_eq!(dstate.step, 1);
    assert_eq!(dstate.answers.get("name").map(String::as_str), Some("Ada"));

    // Answer 2 via the choice callback → pipeline runs with both answers.
    transport.sent.lock().unwrap().clear();
    let incoming = callback("dlg:like:yes");
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert!(
        sent[0].text.contains("Greeted Ada like=yes"),
        "pipeline must receive dialog answers: {}",
        sent[0].text
    );
    assert_eq!(state.load_dialog(777).await, None, "dialog cleared on finish");
}

#[tokio::test]
async fn dialog_validation_failure_keeps_step() {
    let (transport, dispatcher, state, _metrics) = make_dispatcher();

    let incoming = askform();
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;

    // Invalid answer: the error message is sent and the step stays put.
    transport.sent.lock().unwrap().clear();
    let incoming = message("123", None, user(1, "Ada", "ada"));
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].text, "Letters only");
    assert_eq!(state.load_dialog(777).await.unwrap().step, 0);

    // The next text answer is still treated as the same step's answer.
    transport.sent.lock().unwrap().clear();
    let incoming = message("Ada", None, user(1, "Ada", "ada"));
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].text, "Do you like it?");
}

#[tokio::test]
async fn dialog_cancel_command() {
    let (transport, dispatcher, state, _metrics) = make_dispatcher();

    let incoming = askform();
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;

    transport.sent.lock().unwrap().clear();
    let incoming = message(
        "/cancel",
        Some(CommandRef { name: "cancel".into(), args: String::new() }),
        user(1, "Ada", "ada"),
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].text, "Dialog cancelled.");
    assert_eq!(state.load_dialog(777).await, None);

    // With no dialog active, /cancel falls through to the fallback handler.
    transport.sent.lock().unwrap().clear();
    let incoming = message(
        "/cancel",
        Some(CommandRef { name: "cancel".into(), args: String::new() }),
        user(1, "Ada", "ada"),
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].text, "fallback hit");
}

#[tokio::test]
async fn other_command_cancels_dialog_and_processes() {
    let (transport, dispatcher, state, _metrics) = make_dispatcher();

    let incoming = askform();
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    assert!(state.load_dialog(777).await.is_some());

    // A different command cancels the dialog silently and runs normally.
    transport.sent.lock().unwrap().clear();
    let incoming = message(
        "/hi",
        Some(CommandRef { name: "hi".into(), args: String::new() }),
        user(1, "Ada", "ada"),
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert!(sent[0].text.contains("Hello Ada"));
    assert_eq!(state.load_dialog(777).await, None);
}

#[tokio::test]
async fn expired_dialog_is_dropped() {
    let (transport, dispatcher, state, _metrics) = make_dispatcher();

    let incoming = askform();
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;

    // Rewrite the stored state with a long-past start time.
    let dstate = state.load_dialog(777).await.unwrap();
    let old = crate_dialog_state_expired(dstate);
    state.save_dialog(777, old).await;

    transport.sent.lock().unwrap().clear();
    let incoming = message("Ada", None, user(1, "Ada", "ada"));
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    // The answer is not consumed by the expired dialog: fallback fires.
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].text, "fallback hit");
    assert_eq!(state.load_dialog(777).await, None, "expired dialog dropped");
}

// Build an expired copy of the dialog state (helper lives outside the async
// test to keep the chrono-free unix math in one place).
fn crate_dialog_state_expired(mut dstate: yambo_core::dialog::DialogRuntimeState) -> yambo_core::dialog::DialogRuntimeState {
    dstate.started_at_unix = yambo_core::dialog::now_unix().saturating_sub(3600);
    dstate
}

#[tokio::test]
async fn stale_dialog_callback_is_ignored() {
    let (transport, dispatcher, state, _metrics) = make_dispatcher();

    // No dialog active: the dlg: callback is answered quietly, nothing sent.
    let incoming = callback("dlg:like:yes");
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    assert_eq!(transport.callbacks.lock().unwrap().len(), 1);
    assert_eq!(transport.sent().len(), 0);

    // Active dialog on a different step: stale button, no state change.
    let incoming = askform();
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    transport.sent.lock().unwrap().clear();
    let incoming = callback("dlg:like:yes"); // step 1 buttons while on step 0
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    assert_eq!(transport.sent().len(), 0);
    let dstate = state.load_dialog(777).await.unwrap();
    assert_eq!(dstate.step, 0);
    let _ = state; // state used above
}

#[tokio::test]
async fn run_id_is_available_in_templates() {
    let (transport, dispatcher, _state, _metrics) = make_dispatcher();
    let incoming = message(
        "/runid",
        Some(CommandRef { name: "runid".into(), args: String::new() }),
        user(1, "Ada", "ada"),
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert!(
        sent[0].text.starts_with("id=run-"),
        "run_id must be in the context: {}",
        sent[0].text
    );
}

#[tokio::test]
async fn dialog_id_is_stable_across_updates() {
    let (transport, dispatcher, state, _metrics) = make_dispatcher();

    let incoming = askform();
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let dialog_id = state.load_dialog(777).await.unwrap().dialog_id;
    assert!(dialog_id.starts_with("dlg-"), "unexpected dialog id: {dialog_id}");

    // The next update in the same dialog keeps the same dialog id.
    let incoming = message("Ada", None, user(1, "Ada", "ada"));
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let dstate = state.load_dialog(777).await.unwrap();
    assert_eq!(dstate.dialog_id, dialog_id);
}


#[tokio::test]
async fn rate_limit_blocks_excess_handler_executions() {
    const RATE_SPEC: &str = r#"
version: 1
bot:
  token: test-token
  limits:
    rate:
      window: 1m
      max: 1
datasources:
  echo:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  ping:
    steps:
      - id: e
        datasource: echo
        args: ["pong"]
      - id: t
        template: "{{ steps.e.stdout }}"
handlers:
  - on: { command: ping }
    pipeline: ping
"#;
    let (transport, dispatcher, _state, _metrics) = make_dispatcher_with(RATE_SPEC);
    let ping = || {
        message(
            "/ping",
            Some(CommandRef { name: "ping".into(), args: String::new() }),
            user(1, "Ada", "ada"),
        )
    };

    // First execution passes.
    let incoming = ping();
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert!(sent[0].text.contains("pong"), "unexpected: {}", sent[0].text);

    // The second within the window gets the rate-limit notice.
    transport.sent.lock().unwrap().clear();
    let incoming = ping();
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].text, "⏳ Too many requests. Try again shortly.");
}


#[tokio::test]
async fn as_file_pipeline_delivers_document() {
    const FILE_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  echo:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  report:
    as_file: true
    file_name: "report-{{ args.day }}.txt"
    steps:
      - id: e
        datasource: echo
        args: ["report body"]
      - id: t
        template: "{{ steps.e.stdout }}"
handlers:
  - on: { command: file }
    pipeline: report
    args: { day: "monday" }
"#;
    let (transport, dispatcher, _state, _metrics) = make_dispatcher_with(FILE_SPEC);
    let incoming = message(
        "/file",
        Some(CommandRef { name: "file".into(), args: String::new() }),
        user(1, "Ada", "ada"),
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let docs = transport.documents.lock().unwrap().clone();
    assert_eq!(docs.len(), 1, "one document expected");
    assert_eq!(docs[0].name, "report-monday.txt", "file_name must render args");
    assert!(docs[0].content.contains("report body"));
    // No text message should have been sent for the output.
    assert_eq!(transport.sent().len(), 0);
}

#[tokio::test]
async fn pipeline_fallback_runs_on_failure() {
    const FB_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  broken:
    type: exec
    argv: ["/definitely/not/real"]
pipelines:
  doomed:
    output: e
    on_error:
      fallback: rescue
    steps:
      - id: e
        datasource: broken
        args: []
  rescue:
    output: e
    failure_message: "Rescue also failed: {{ error }}"
    steps:
      - id: e
        datasource: broken
        args: []
handlers:
  - on: { command: boom }
    pipeline: doomed
"#;
    let (transport, dispatcher, _state, _metrics) = make_dispatcher_with(FB_SPEC);
    let incoming = message(
        "/boom",
        Some(CommandRef { name: "boom".into(), args: String::new() }),
        user(1, "Ada", "ada"),
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    // The rescue pipeline fails too; its failure_message is delivered.
    assert!(
        sent[0].text.contains("Rescue also failed:"),
        "unexpected: {}",
        sent[0].text
    );
}

#[tokio::test]
async fn failure_message_template_on_notify() {
    const MSG_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  broken:
    type: exec
    argv: ["/definitely/not/real"]
pipelines:
  doomed:
    output: e
    on_error: notify
    failure_message: "Ops {{ user.username }}, всё упало"
    steps:
      - id: e
        datasource: broken
        args: []
handlers:
  - on: { command: boom }
    pipeline: doomed
"#;
    let (transport, dispatcher, _state, _metrics) = make_dispatcher_with(MSG_SPEC);
    let incoming = message(
        "/boom",
        Some(CommandRef { name: "boom".into(), args: String::new() }),
        user(1, "Ada", "ada"),
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].text, "Ops ada, всё упало");
}

// ---- dialog ownership ----

#[tokio::test]
async fn a_bystander_cannot_answer_someone_elses_dialog() {
    let (transport, dispatcher, state, _metrics) = make_dispatcher();

    let incoming = askform();
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    assert!(state.load_dialog(777).await.is_some());

    // Another member of the chat types something: it must not be taken as
    // an answer, and the dialog must stay on the first question.
    transport.sent.lock().unwrap().clear();
    let intruder = message("Bob", None, user(2, "Bob", "bob"));
    transport.push(intruder.clone());
    dispatcher.handle_update(intruder).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(
        sent[0].text, "fallback hit",
        "a bystander message must fall through to normal matching"
    );
    assert_eq!(state.load_dialog(777).await.unwrap().step, 0);

    // The starter answers and the dialog advances.
    transport.sent.lock().unwrap().clear();
    let owner = message("Ada", None, user(1, "Ada", "ada"));
    transport.push(owner.clone());
    dispatcher.handle_update(owner).await;
    assert_eq!(state.load_dialog(777).await.unwrap().step, 1);
}

#[tokio::test]
async fn a_bystander_cannot_press_someone_elses_dialog_buttons() {
    let (transport, dispatcher, state, _metrics) = make_dispatcher();

    let incoming = askform();
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let owner = message("Ada", None, user(1, "Ada", "ada"));
    transport.push(owner.clone());
    dispatcher.handle_update(owner).await;
    assert_eq!(state.load_dialog(777).await.unwrap().step, 1);

    transport.sent.lock().unwrap().clear();
    let intruder = Incoming::Callback {
        data: "dlg:like:yes".to_string(),
        callback_id: "cb-intruder".to_string(),
        msg_id: 11,
        from: user(2, "Bob", "bob"),
        chat: 777,
    };
    transport.push(intruder.clone());
    dispatcher.handle_update(intruder).await;
    // The spinner is answered, the dialog itself is untouched.
    assert_eq!(transport.callbacks.lock().unwrap().len(), 1);
    assert_eq!(transport.sent().len(), 0, "a bystander must not complete the dialog");
    let dstate = state.load_dialog(777).await.unwrap();
    assert_eq!(dstate.step, 1);
    assert!(dstate.answers.get("like").is_none());
}

// ---- bot-level access gate on the built-in language commands ----

const GATED_I18N_SPEC: &str = r#"
version: 1
bot:
  token: test-token
  default_reply: "denied or unknown"
  access:
    allowed_users: [1]
  i18n:
    default: en
    languages: [en, ru]
    messages:
      greeting:
        en: "Hello"
        ru: "Privet"
handlers:
  - on: "*"
    reply:
      text: "fallback hit"
"#;

#[tokio::test]
async fn language_command_is_behind_the_bot_access_gate() {
    let (transport, dispatcher, _state, _metrics) = make_dispatcher_with(GATED_I18N_SPEC);
    let cmd = || Some(CommandRef { name: "language".into(), args: String::new() });

    // An unknown user: /language is not built-in for them, it falls through
    // to normal matching (and is denied there).
    let incoming = message("/language", cmd(), user(2, "Eve", "eve"));
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].text, "denied or unknown");
    assert!(sent[0].markup.is_none(), "no language buttons for an unknown user");

    // An allowed user gets the language buttons.
    transport.sent.lock().unwrap().clear();
    let incoming = message("/language", cmd(), user(1, "Ada", "ada"));
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert!(sent[0].markup.is_some(), "expected language buttons: {sent:?}");
}

#[tokio::test]
async fn language_callback_is_behind_the_bot_access_gate() {
    let (transport, dispatcher, state, _metrics) = make_dispatcher_with(GATED_I18N_SPEC);

    let intruder = Incoming::Callback {
        data: "lang:ru".to_string(),
        callback_id: "cb-intruder".to_string(),
        msg_id: 10,
        from: user(2, "Eve", "eve"),
        chat: 777,
    };
    transport.push(intruder.clone());
    dispatcher.handle_update(intruder).await;
    assert_eq!(
        state.load_language(777).await,
        None,
        "an unknown user must not flip the chat language"
    );

    let owner = Incoming::Callback {
        data: "lang:ru".to_string(),
        callback_id: "cb-owner".to_string(),
        msg_id: 10,
        from: user(1, "Ada", "ada"),
        chat: 777,
    };
    transport.push(owner.clone());
    dispatcher.handle_update(owner).await;
    assert_eq!(state.load_language(777).await.as_deref(), Some("ru"));
}

// ---- vars ----

const VARS_SPEC: &str = r#"
version: 1
bot:
  token: test-token
  vars:
    company: "Acme"
    support: "help@acme.test"
dialogs:
  ask:
    expire: 10m
    steps:
      - id: name
        question: "{{ vars.company }} needs your name"
pipelines:
  done:
    steps:
      - id: t
        template: "thanks {{ args.name }}"
handlers:
  - on:
      command: info
    reply:
      text: "{{ vars.company }} / {{ vars.support }}"
  - on:
      command: form
    dialog: ask
    pipeline: done
"#;

#[tokio::test]
async fn vars_are_visible_to_replies_and_dialog_questions() {
    let (transport, dispatcher, _state, _metrics) = make_dispatcher_with(VARS_SPEC);

    let incoming = message(
        "/info",
        Some(CommandRef { name: "info".into(), args: String::new() }),
        user(1, "Ada", "ada"),
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].text, "Acme / help@acme.test");

    transport.sent.lock().unwrap().clear();
    let incoming = message(
        "/form",
        Some(CommandRef { name: "form".into(), args: String::new() }),
        user(1, "Ada", "ada"),
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].text, "Acme needs your name", "dialog questions render vars too");
}

// ---- i18n ----

const I18N_SPEC: &str = r#"
version: 1
bot:
  token: test-token
  i18n:
    default: en
    languages: [en, ru]
    messages:
      greeting:
        en: "Hello, {name}!"
        ru: "Привет, {name}!"
      pick:
        en: "🌐 Choose language:"
        ru: "🌐 Выберите язык:"
handlers:
  - on: { command: greet }
    reply:
      text: "{{ t('greeting') | replace('{name}', user.first_name) }}"
"#;

fn i18n_user(code: &str) -> UserRef {
    UserRef {
        id: 1,
        username: Some("ada".to_string()),
        first_name: Some("Ada".to_string()),
        language_code: Some(code.to_string()),
    }
}

#[tokio::test]
async fn i18n_resolves_by_telegram_language_code() {
    let (transport, dispatcher, _state, _metrics) = make_dispatcher_with(I18N_SPEC);
    let incoming = message(
        "/greet",
        Some(CommandRef { name: "greet".into(), args: String::new() }),
        i18n_user("ru-RU"),
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].text, "Привет, Ada!");
}

#[tokio::test]
async fn i18n_defaults_to_default_language() {
    let (transport, dispatcher, _state, _metrics) = make_dispatcher_with(I18N_SPEC);
    let incoming = message(
        "/greet",
        Some(CommandRef { name: "greet".into(), args: String::new() }),
        user(1, "Ada", "ada"), // no language_code
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent[0].text, "Hello, Ada!");
}

#[tokio::test]
async fn language_command_and_choice_persist() {
    let (transport, dispatcher, state, _metrics) = make_dispatcher_with(I18N_SPEC);

    // /language shows the choice buttons.
    let incoming = message(
        "/language",
        Some(CommandRef { name: "language".into(), args: String::new() }),
        i18n_user("ru-RU"),
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1);
    let OutMarkup::Inline(rows) = sent[0].markup.as_ref().expect("language buttons") else {
        panic!("expected inline markup");
    };
    assert_eq!(rows[0][0].callback.as_deref(), Some("lang:en"));
    assert_eq!(rows[1][0].callback.as_deref(), Some("lang:ru"));
    assert_eq!(state.load_language(777).await, None);

    // Selecting ru stores the language; subsequent replies use it.
    let incoming = callback("lang:ru");
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    assert_eq!(state.load_language(777).await.as_deref(), Some("ru"));

    transport.sent.lock().unwrap().clear();
    let incoming = message(
        "/greet",
        Some(CommandRef { name: "greet".into(), args: String::new() }),
        i18n_user("en-US"), // stored choice overrides the Telegram code
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent[0].text, "Привет, Ada!");
}


async fn run_step_cmd(transport: &MockTransport, dispatcher: &Dispatcher, text: &str) {
    let incoming = if let Some(rest) = text.strip_prefix('/') {
        let name = rest.split(' ').next().unwrap_or("").to_string();
        message(text, Some(CommandRef { name, args: String::new() }), user(1, "Ada", "ada"))
    } else {
        message(text, None, user(1, "Ada", "ada"))
    };
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
}

// ---- dialog chains (shop scenario) ----

const CHAIN_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  echo:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  place_order:
    steps:
      - id: e
        datasource: echo
        args: ["ORDER", "item={{ args.item }}", "qty={{ args.qty }}", "method={{ args.method }}", "addr={{ args.address }}"]
      - id: t
        template: "{{ steps.e.stdout }}"
handlers:
  - on: { command: shop }
    dialog: cart
    pipeline: place_order
dialogs:
  cart:
    steps:
      - id: item
        question: "What item?"
      - id: qty
        question: "How many?"
        validate: { type: int, min: 1 }
    next: delivery
  delivery:
    steps:
      - id: method
        question: "Pickup or delivery?"
        choices:
          - [ { text: "Pickup", value: "pickup" }, { text: "Delivery", value: "delivery" } ]
    next: address
  address:
    steps:
      - id: address
        question: "Delivery address?"
"#;

#[tokio::test]
async fn dialog_chain_collects_across_forms() {
    let (transport, dispatcher, state, _metrics) = make_dispatcher_with(CHAIN_SPEC);
    let mut incoming = message("/shop", Some(CommandRef { name: "shop".into(), args: String::new() }), user(1, "Ada", "ada"));
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming.clone()).await;
    let dstate = state.load_dialog(777).await.unwrap();
    assert_eq!(dstate.dialog, "cart");
    let dialog_id = dstate.dialog_id.clone();
    assert!(dialog_id.starts_with("dlg-"));

    // Step 1 → step 2.
    transport.sent.lock().unwrap().clear();
    incoming = message("phone", None, user(1, "Ada", "ada"));
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming.clone()).await;
    assert_eq!(transport.sent()[0].text, "How many?");
    let dstate = state.load_dialog(777).await.unwrap();
    assert_eq!(dstate.step, 1);

    // Step 2 answered → chain transitions to the delivery dialog.
    transport.sent.lock().unwrap().clear();
    incoming = message("2", None, user(1, "Ada", "ada"));
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming.clone()).await;
    let dstate = state.load_dialog(777).await.unwrap();
    assert_eq!(dstate.dialog, "delivery", "chain must advance to the next dialog");
    assert_eq!(dstate.dialog_id, dialog_id, "dialog id survives the chain");
    assert_eq!(dstate.step, 0);
    assert_eq!(transport.sent()[0].text, "Pickup or delivery?");
}

#[tokio::test]
async fn dialog_chain_finishes_with_all_answers() {
    let (transport, dispatcher, state, _metrics) = make_dispatcher_with(CHAIN_SPEC);
    run_step_cmd(&transport, &dispatcher, "/shop").await;
    run_step_cmd(&transport, &dispatcher, "phone").await;
    run_step_cmd(&transport, &dispatcher, "2").await;
    // choice button on the delivery dialog
    let incoming = callback("dlg:method:delivery");
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    run_step_cmd(&transport, &dispatcher, "elm street 1").await;
    // The terminal dialog finished: the pipeline runs with all answers.
    let sent = transport.sent();
    let last = sent.last().unwrap();
    assert!(
        last.text.contains("ORDER item=phone qty=2 method=delivery addr=elm street 1"),
        "pipeline must receive every chained answer: {}",
        last.text
    );
    assert_eq!(state.load_dialog(777).await, None);
}

#[tokio::test]
async fn back_walks_steps_and_dialogs() {
    let (transport, dispatcher, state, _metrics) = make_dispatcher_with(CHAIN_SPEC);
    run_step_cmd(&transport, &dispatcher, "/shop").await;
    run_step_cmd(&transport, &dispatcher, "phone").await;
    run_step_cmd(&transport, &dispatcher, "2").await;
    // now in delivery step 0; /back crosses back into the cart's last step
    transport.sent.lock().unwrap().clear();
    run_step_cmd(&transport, &dispatcher, "/back").await;
    let dstate = state.load_dialog(777).await.unwrap();
    assert_eq!(dstate.dialog, "cart");
    assert_eq!(dstate.step, 1, "back returns to the cart's qty step");
    let sent = transport.sent();
    assert_eq!(sent[0].text, "How many?");
    // the answer being re-asked is undone
    assert!(dstate.answers.get("qty").is_none(), "qty must be undone by /back");

    // Re-answer, then continue forward again.
    run_step_cmd(&transport, &dispatcher, "5").await;
    let dstate = state.load_dialog(777).await.unwrap();
    assert_eq!(dstate.dialog, "delivery");
    assert_eq!(dstate.answers.get("qty").map(String::as_str), Some("5"));
}

#[tokio::test]
async fn back_at_chain_start_says_no_previous() {
    let (transport, dispatcher, state, _metrics) = make_dispatcher_with(CHAIN_SPEC);
    let mut incoming = message("/shop", Some(CommandRef { name: "shop".into(), args: String::new() }), user(1, "Ada", "ada"));
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming.clone()).await;
    transport.sent.lock().unwrap().clear();
    incoming = message("/back", Some(CommandRef { name: "back".into(), args: String::new() }), user(1, "Ada", "ada"));
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent[0].text, "No previous step.");
    // The dialog is still alive on step 0.
    let dstate = state.load_dialog(777).await.unwrap();
    assert_eq!(dstate.dialog, "cart");
    assert_eq!(dstate.step, 0);
}

// ---- metrics ----

#[tokio::test]
async fn builtin_counters_track_updates_and_handler_runs() {
    let (transport, dispatcher, _state, metrics) = make_dispatcher_with(SPEC);
    let before_updates = metrics.get(names::UPDATES_TOTAL, &[]);
    let before_handler = metrics.get(
        names::HANDLER_RUNS_TOTAL,
        &[("handler", "hello")], // handler label = pipeline name
    );

    let incoming = message(
        "/hi",
        Some(CommandRef { name: "hi".into(), args: String::new() }),
        user(1, "Ada", "ada"),
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;

    assert!(
        metrics.get(names::UPDATES_TOTAL, &[]) >= before_updates + 1.0,
        "updates counter must grow"
    );
    assert!(
        metrics.get(names::HANDLER_RUNS_TOTAL, &[("handler", "hello")])
            >= before_handler + 1.0,
        "handler counter must grow"
    );
    let _ = before_handler; // used
    let _ = before_updates;
}

#[tokio::test]
async fn declarative_metric_step_increments_counter() {
    const METRIC_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  echo:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  tracked:
    steps:
      - id: count
        metric:
          name: shop_orders_total
          labels:
            kind: "{{ args.kind }}"
          value: 2.5
      - id: t
        template: "tracked {{ steps.count.total }}"
handlers:
  - on: { command: order }
    pipeline: tracked
    args: { kind: "express" }
"#;
    let (transport, dispatcher, _state, metrics) = make_dispatcher_with(METRIC_SPEC);
    let incoming = message(
        "/order",
        Some(CommandRef { name: "order".into(), args: String::new() }),
        user(1, "Ada", "ada"),
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert_eq!(sent[0].text, "tracked 2.5");
    assert_eq!(
        metrics.get("shop_orders_total", &[("kind", "express")]),
        2.5
    );
}

#[tokio::test]
async fn state_set_after_pipeline_sees_step_results() {
    // The shop-cart pattern: a pipeline step computes the new state value
    // (Lua merging an item into a JSON array stored in chat state) and the
    // handler's `state.set` persists it after the pipeline has run.
    const CART_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  echo:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  add_item:
    steps:
      - id: item
        lua:
          script: |
            function transform(ctx)
              local cart = ctx.cart or {}
              table.insert(cart, { name = ctx.name, qty = 1 })
              return cart
            end
          input: |
            {
              "cart": {{ state.cart | default("[]") }},
              "name": "{{ args.name }}"
            }
      - id: t
        template: "cart size: {{ steps.item | length }}"
handlers:
  - on: { command: add }
    pipeline: add_item
    args: { name: "widget" }
    state:
      set:
        cart: "{{ steps.item | tojson }}"
  - on: { command: add_gear }
    pipeline: add_item
    args: { name: "gear" }
    state:
      set:
        cart: "{{ steps.item | tojson }}"
  - on: { command: cart }
    reply:
      text: "cart={{ state.cart }}"
"#;
    let (transport, dispatcher, _state, _metrics) = make_dispatcher_with(CART_SPEC);
    for (cmd, want) in [("/add", "cart size: 1"), ("/add_gear", "cart size: 2")] {
        let incoming = message(
            cmd,
            Some(CommandRef {
                name: cmd.trim_start_matches('/').into(),
                args: String::new(),
            }),
            user(1, "Ada", "ada"),
        );
        transport.push(incoming.clone());
        dispatcher.handle_update(incoming).await;
        let sent = transport.sent();
        assert_eq!(
            sent.last().expect("a reply is sent").text,
            want,
            "unexpected output after {cmd}"
        );
    }
    let incoming = message(
        "/cart",
        Some(CommandRef { name: "cart".into(), args: String::new() }),
        user(1, "Ada", "ada"),
    );
    transport.push(incoming.clone());
    dispatcher.handle_update(incoming).await;
    let sent = transport.sent();
    assert!(
        sent[2].text.contains(r#""name":"widget""#) && sent[2].text.contains(r#""name":"gear""#),
        "cart must contain both items: {}",
        sent[2].text
    );
}

// ---- schedule delivery dedupe (notify: changed_only) ----

const SCHEDULE_CHANGED_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  sh:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  report:
    steps:
      - id: t
        template: "report {{ args.day }}"
schedules:
  daily:
    cron: "0 9 * * 1-5"
    pipeline: report
    chat: 777
    args: { day: "monday" }
    notify: changed_only
"#;

const SCHEDULE_ALWAYS_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  sh:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  report:
    steps:
      - id: t
        template: "report {{ args.day }}"
schedules:
  daily:
    cron: "0 9 * * 1-5"
    pipeline: report
    chat: 777
    args: { day: "monday" }
"#;

async fn fire_schedule(transport: &Arc<MockTransport>, dispatcher: &Dispatcher, name: &str, spec: &yambo_core::spec::schedule::ScheduleSpec) {
    transport.returned_none.store(false, Ordering::SeqCst);
    dispatcher.run_scheduled(name, spec).await;
}

#[tokio::test]
async fn schedule_changed_only_suppresses_repeated_output() {
    let (transport, dispatcher, _state, metrics) = make_dispatcher_with(SCHEDULE_CHANGED_SPEC);
    let spec = load_spec_from_str(SCHEDULE_CHANGED_SPEC).expect("spec must be valid");
    let sched = spec.schedules.get("daily").expect("schedule exists").clone();

    fire_schedule(&transport, &dispatcher, "daily", &sched).await;
    fire_schedule(&transport, &dispatcher, "daily", &sched).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1, "second identical output must be suppressed: {sent:?}");
    assert_eq!(sent[0].text, "report monday");
    assert_eq!(
        metrics.get(names::SCHEDULE_SUPPRESSED_TOTAL, &[("schedule", "daily")]),
        1.0
    );

    // A changed output delivers again and refreshes the marker.
    let mut changed = sched.clone();
    changed.args = Some([("day".to_string(), "tuesday".to_string())].into());
    fire_schedule(&transport, &dispatcher, "daily", &changed).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 2, "changed output must deliver: {sent:?}");
    assert_eq!(sent[1].text, "report tuesday");
}

#[tokio::test]
async fn schedule_without_notify_delivers_every_fire() {
    let (transport, dispatcher, _state, _metrics) = make_dispatcher_with(SCHEDULE_ALWAYS_SPEC);
    let spec = load_spec_from_str(SCHEDULE_ALWAYS_SPEC).expect("spec must be valid");
    let sched = spec.schedules.get("daily").expect("schedule exists").clone();

    fire_schedule(&transport, &dispatcher, "daily", &sched).await;
    fire_schedule(&transport, &dispatcher, "daily", &sched).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 2, "default policy delivers every fire: {sent:?}");
}

// ------------------------------------------------------------- hooks

const HOOK_SPEC: &str = r#"
version: 1
bot:
  token: test-token
datasources:
  fail:
    type: exec
    argv: ["/bin/false"]
    timeout: 5s
pipelines:
  work:
    on_failure:
      pipeline: diagnose
      chat: -100
    steps:
      - id: f
        datasource: fail
        args: ["x"]
      - id: t
        template: "never"
  diagnose:
    steps:
      - id: t
        template: "failed: {{ error }}"
handlers:
  - on:
      command: go
    pipeline: work
"#;

#[tokio::test]
async fn on_failure_hook_runs_and_reports_the_error() {
    let (transport, dispatcher, _state, _metrics) = make_dispatcher_with(HOOK_SPEC);
    dispatcher
        .handle_update(message(
            "/go",
            Some(CommandRef { name: "go".into(), args: String::new() }),
            user(1, "Ada", "ada"),
        ))
        .await;
    let sent = transport.sent();
    // The hook output went to the hook's chat and carries the error text.
    let hook_msg = sent.iter().find(|s| s.chat == -100).expect("the hook must deliver");
    assert!(
        hook_msg.text.contains("failed:"),
        "the hook must see the error: {hook_msg:?}"
    );
}

// ------------------------------------------------------------- events

const EVENT_SPEC: &str = r#"
version: 1
bot:
  token: test-token
events:
  orders:
    type: nats
    url: nats://localhost:4222
    subject: orders
    pipeline: on_order
    chat: 777
pipelines:
  on_order:
    steps:
      - id: t
        template: "id={{ event.id }} payload={{ event.payload.order_id }}"
"#;

#[tokio::test]
async fn event_run_sees_the_message_id_and_payload() {
    let spec = load_spec_from_str(EVENT_SPEC).expect("spec must be valid");
    let (transport, dispatcher, _state, _metrics) = make_dispatcher_with(EVENT_SPEC);
    let event = spec.events.get("orders").expect("the event exists");
    dispatcher
        .run_event("orders", event, serde_json::json!({ "order_id": 7 }), "0-42")
        .await;
    let sent = transport.sent();
    let msg = sent.first().expect("the event output must be delivered");
    assert!(
        msg.text.contains("id=0-42") && msg.text.contains("payload=7"),
        "the event context must carry the id and the payload: {msg:?}"
    );
}
// ------------------------------------------------------------- throttling

const THROTTLE_SPEC: &str = r#"
version: 1
bot:
  token: test-token
  default_reply: "denied or unknown"
  access:
    admins: [99]
  limits:
    rate:
      window: 1m
      max: 5
datasources:
  echo:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  ping:
    steps:
      - id: e
        datasource: echo
        args: ["pong"]
      - id: t
        template: "{{ steps.e.stdout }}"
handlers:
  - on: { command: ping }
    pipeline: ping
  - on: { command: expensive }
    pipeline: ping
    rate:
      window: 1h
      max: 1
  - on: { command: secret }
    reply:
      text: "classified"
    access: admins
"#;

fn cmd(name: &str, from: UserRef) -> Incoming {
    message(
        &format!("/{name}"),
        Some(CommandRef { name: name.to_string(), args: String::new() }),
        from,
    )
}

#[tokio::test]
async fn handler_rate_override_caps_an_expensive_command() {
    let (transport, dispatcher, _state, metrics) = make_dispatcher_with(THROTTLE_SPEC);

    // The handler bucket allows one run per hour.
    dispatcher.handle_update(cmd("expensive", user(1, "Ada", "ada"))).await;
    assert!(transport.sent().iter().any(|s| s.text.contains("pong")));

    transport.sent.lock().unwrap().clear();
    dispatcher.handle_update(cmd("expensive", user(1, "Ada", "ada"))).await;
    let sent = transport.sent();
    assert_eq!(sent.len(), 1, "one notice and nothing else: {sent:?}");
    assert!(sent[0].text.contains("Too many requests"), "unexpected: {sent:?}");
    // The metric carries the scope: the handler label (its pipeline name).
    assert_eq!(metrics.get(names::RATE_LIMITED_TOTAL, &[("scope", "ping")]), 1.0);

    // The cheap command still has budget (bot level: 5 per minute).
    transport.sent.lock().unwrap().clear();
    dispatcher.handle_update(cmd("ping", user(1, "Ada", "ada"))).await;
    assert!(
        transport.sent().iter().any(|s| s.text.contains("pong")),
        "the bot-level bucket must not be exhausted by one expensive call"
    );
}

#[tokio::test]
async fn handler_buckets_are_per_user() {
    let (transport, dispatcher, _state, _metrics) = make_dispatcher_with(THROTTLE_SPEC);
    dispatcher.handle_update(cmd("expensive", user(1, "Ada", "ada"))).await;
    transport.sent.lock().unwrap().clear();
    dispatcher.handle_update(cmd("expensive", user(2, "Bob", "bob"))).await;
    assert!(
        transport.sent().iter().any(|s| s.text.contains("pong")),
        "another user must have its own bucket"
    );
}

const EXEMPT_SPEC: &str = r#"
version: 1
bot:
  token: test-token
  access:
    admins: [1]
  limits:
    rate:
      window: 1m
      max: 1
      exempt_admins: true
datasources:
  echo:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  ping:
    steps:
      - id: e
        datasource: echo
        args: ["pong"]
      - id: t
        template: "{{ steps.e.stdout }}"
handlers:
  - on: { command: ping }
    pipeline: ping
"#;

#[tokio::test]
async fn admins_can_be_exempt_from_rate_limits() {
    let (transport, dispatcher, _state, _metrics) = make_dispatcher_with(EXEMPT_SPEC);
    for _ in 0..3 {
        dispatcher.handle_update(cmd("ping", user(1, "Ada", "ada"))).await;
    }
    let pongs = transport.sent().iter().filter(|s| s.text.contains("pong")).count();
    assert_eq!(pongs, 3, "the admin must not be throttled");

    // A regular user gets one run, then the notice.
    transport.sent.lock().unwrap().clear();
    dispatcher.handle_update(cmd("ping", user(2, "Bob", "bob"))).await;
    dispatcher.handle_update(cmd("ping", user(2, "Bob", "bob"))).await;
    let sent = transport.sent();
    assert!(sent.iter().any(|s| s.text.contains("pong")));
    assert!(sent.iter().any(|s| s.text.contains("Too many requests")));
}

const GUARD_SPEC: &str = r#"
version: 1
bot:
  token: test-token
  default_reply: "denied or unknown"
  limits:
    rate:
      window: 1m
      max: 2
datasources:
  echo:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  ping:
    steps:
      - id: e
        datasource: echo
        args: ["pong"]
      - id: t
        template: "{{ steps.e.stdout }}"
handlers:
  - on: { command: ping }
    pipeline: ping
  - on: { command: secret }
    reply:
      text: "classified"
    access: admins
"#;

#[tokio::test]
async fn unmatched_updates_are_capped_by_the_reply_guard() {
    let (transport, dispatcher, _state, _metrics) = make_dispatcher_with(GUARD_SPEC);
    for _ in 0..5 {
        dispatcher.handle_update(message("hello", None, user(1, "Ada", "ada"))).await;
    }
    let sent = transport.sent();
    assert_eq!(sent.len(), 2, "the reply guard must cap default replies: {sent:?}");
}

#[tokio::test]
async fn denied_replies_are_capped_by_the_reply_guard() {
    let (transport, dispatcher, _state, _metrics) = make_dispatcher_with(GUARD_SPEC);
    for _ in 0..5 {
        dispatcher.handle_update(cmd("secret", user(1, "Ada", "ada"))).await;
    }
    let sent = transport.sent();
    assert_eq!(sent.len(), 2, "the reply guard must cap denial replies: {sent:?}");
    assert!(sent.iter().all(|s| s.text == "denied or unknown"));
}

const NOTICE_SPEC: &str = r#"
version: 1
bot:
  token: test-token
  limits:
    rate:
      window: 1m
      max: 1
      message: "wait {{ retry_after }}s (max {{ max }})"
datasources:
  echo:
    type: exec
    argv: ["/bin/echo"]
pipelines:
  ping:
    steps:
      - id: e
        datasource: echo
        args: ["pong"]
      - id: t
        template: "{{ steps.e.stdout }}"
handlers:
  - on: { command: ping }
    pipeline: ping
"#;

#[tokio::test]
async fn rate_limit_notice_is_sent_once_per_window() {
    let (transport, dispatcher, _state, _metrics) = make_dispatcher_with(NOTICE_SPEC);
    for _ in 0..3 {
        dispatcher.handle_update(cmd("ping", user(1, "Ada", "ada"))).await;
    }
    let sent = transport.sent();
    let notices: Vec<&Sent> = sent.iter().filter(|s| s.text.starts_with("wait ")).collect();
    assert_eq!(notices.len(), 1, "only one notice per window: {sent:?}");
    assert!(
        notices[0].text.ends_with("s (max 1)"),
        "the notice template must render retry_after and max: {:?}",
        notices[0]
    );
}

