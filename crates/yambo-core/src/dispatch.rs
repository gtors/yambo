//! Update dispatching: trigger matching, access control and the reply /
//! pipeline / progress flow.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{json, Value};
use tracing::Instrument;

use crate::dialog::{self, DialogRuntimeState};
use crate::engine::{Engine, EngineError};
use crate::expr::Expr;
use crate::limits::{Limiter, RATE_LIMITED_TEXT};
use crate::metrics::{names, MetricsRegistry};
use crate::spec::dialog::DialogSpec;
use crate::spec::handler::{AccessRule, HandlerSpec, MarkupSpec, ResolvedTrigger, BaseTrigger};
use crate::spec::pipeline::{OnError, OnErrorPolicy};
use crate::spec::{ParseMode, RateSpec};
use crate::state::StateStore;
use crate::transport::{
    CommandRef, Incoming, OutInlineButton, OutMarkup, Transport, UserRef, MAX_MESSAGE_CHARS,
};

/// A handler bound to its resolved trigger, in spec order with fallbacks
/// moved to the end. `index` is the position in this (reordered) list and is
/// what dialog state references when completing a run.
pub struct ResolvedHandler {
    pub index: usize,
    pub trigger: ResolvedTrigger,
    pub spec: HandlerSpec,
}

/// What happened to a broker message. The consumer decides whether to
/// acknowledge it: a failed run must not be acked, or the message is lost
/// for good.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventOutcome {
    /// The pipeline ran, or the filter rejected the message: acknowledge.
    Handled,
    /// The pipeline (or its setup) failed: do not acknowledge — let the
    /// broker redeliver or dead-letter the message.
    Failed,
}

/// Which pipeline hook to run.
#[derive(Debug, Clone, Copy)]
enum HookKind {
    Success,
    Failure,
}

pub struct Dispatcher {
    spec: Arc<crate::spec::BotSpec>,
    handlers: Vec<ResolvedHandler>,
    engine: Arc<Engine>,
    expr: Arc<Expr>,
    state: Arc<dyn StateStore>,
    transport: Arc<dyn Transport>,
    limiter: Arc<Limiter>,
    metrics: Arc<MetricsRegistry>,
    concurrency: Arc<crate::limits::Concurrency>,
    /// One lock per chat: updates of the same chat must not interleave
    /// (two quick answers would both read the dialog at the same step and
    /// the second write would drop the first answer).
    chat_locks: std::sync::Mutex<
        std::collections::HashMap<i64, Arc<tokio::sync::Mutex<()>>>,
    >,
}

impl Dispatcher {
    /// Build a dispatcher from a validated spec. Trigger resolution is
    /// re-run here; validation guarantees it succeeds.
    pub fn new(
        spec: Arc<crate::spec::BotSpec>,
        engine: Arc<Engine>,
        expr: Arc<Expr>,
        state: Arc<dyn StateStore>,
        transport: Arc<dyn Transport>,
        limiter: Arc<Limiter>,
        metrics: Arc<MetricsRegistry>,
        concurrency: Arc<crate::limits::Concurrency>,
    ) -> Self {
        let mut handlers: Vec<ResolvedHandler> = Vec::with_capacity(spec.handlers.len());
        let mut fallbacks: Vec<ResolvedHandler> = Vec::new();
        for h in &spec.handlers {
            let trigger = h
                .on
                .resolve()
                .expect("spec validation passed: trigger resolves");
            let resolved = ResolvedHandler { index: 0, trigger, spec: h.clone() };
            if matches!(resolved.trigger.base, BaseTrigger::Fallback) {
                fallbacks.push(resolved);
            } else {
                handlers.push(resolved);
            }
        }
        handlers.extend(fallbacks);
        // Index = position in the final (reordered) list; dialog runtime
        // state references handlers by this index.
        for (i, h) in handlers.iter_mut().enumerate() {
            h.index = i;
        }
        Dispatcher {
            spec,
            handlers,
            engine,
            expr,
            state,
            transport,
            limiter,
            metrics,
            concurrency,
            chat_locks: std::sync::Mutex::new(std::collections::HashMap::new()),
        }
    }

    /// The lock for one chat, created on first use. Idle entries are
    /// pruned once the map grows past the threshold, so a bot in many
    /// chats does not accumulate locks forever.
    fn chat_lock(&self, chat: i64) -> Arc<tokio::sync::Mutex<()>> {
        const PRUNE_THRESHOLD: usize = 4096;
        let mut map = self.chat_locks.lock().expect("chat lock map poisoned");
        if map.len() > PRUNE_THRESHOLD {
            map.retain(|_, lock| Arc::strong_count(lock) > 1 || lock.try_lock().is_err());
        }
        map.entry(chat)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    /// Per-user throttling for handler executions, applied after access
    /// control: the bot-level bucket plus, when the handler declares one,
    /// its own bucket. A rejection consumes nothing and sends at most one
    /// notice per window.
    async fn rate_limit_ok(&self, from: &UserRef, chat: i64, handler: &ResolvedHandler) -> bool {
        let bot_rate = self.spec.bot.limits.rate.as_ref();
        let handler_rate = handler.spec.rate.as_ref();
        if bot_rate.is_none() && handler_rate.is_none() {
            return true;
        }
        if let Some(rate) = bot_rate {
            let key = format!("handler/{}", from.id);
            if !self.is_exempt(from, rate) && !self.limiter.check(&key, rate.window.0, rate.max) {
                self.notify_rate_limited(from, chat, rate, "bot", &key).await;
                return false;
            }
        }
        if let Some(rate) = handler_rate {
            let key = format!("handler/{}/{}", handler.index, from.id);
            if !self.is_exempt(from, rate) && !self.limiter.check(&key, rate.window.0, rate.max) {
                let scope = handler_label(handler);
                self.notify_rate_limited(from, chat, rate, &scope, &key).await;
                return false;
            }
        }
        true
    }

    fn is_exempt(&self, from: &UserRef, rate: &RateSpec) -> bool {
        rate.exempt_admins && self.spec.bot.access.admins.contains(&from.id)
    }

    /// Count and log a rate-limit rejection, then send the notice — at most
    /// once per window per scope and user, so a flood of updates cannot
    /// become a flood of notices.
    async fn notify_rate_limited(
        &self,
        from: &UserRef,
        chat: i64,
        rate: &RateSpec,
        scope: &str,
        bucket_key: &str,
    ) {
        self.metrics
            .incr_one(names::RATE_LIMITED_TOTAL, &[("scope", scope)]);
        tracing::warn!(user = from.id, scope, window = ?rate.window.0, max = rate.max, "rate limited");
        let notice_key = format!("notice/{scope}/{}", from.id);
        if !self.limiter.should_notify(&notice_key, rate.window.0) {
            return;
        }
        let text = self.render_rate_notice(from, chat, rate, bucket_key).await;
        let _ = self
            .transport
            .send_text(chat, &text, ParseMode::Plain, None)
            .await;
    }

    /// Render `rate.message` (or the built-in notice) with `retry_after`,
    /// `window`, `max`, `user` and — when i18n is configured — `lang`.
    async fn render_rate_notice(
        &self,
        from: &UserRef,
        chat: i64,
        rate: &RateSpec,
        bucket_key: &str,
    ) -> String {
        let Some(tpl) = rate.message.as_deref() else {
            return RATE_LIMITED_TEXT.to_string();
        };
        let wait = self.limiter.retry_after(bucket_key);
        let retry_after = (wait.as_secs_f64().ceil() as u64).max(1);
        let mut ctx = json!({
            "retry_after": retry_after,
            "window": rate.window.0.as_secs(),
            "max": rate.max,
            "user": self.user_value(from, chat),
            "vars": self.spec.bot.vars,
        });
        if self.spec.bot.i18n.is_some() {
            ctx["lang"] = json!(self.resolve_language(chat, from).await);
        }
        match self.expr.render(tpl, &ctx) {
            Ok(text) => text,
            Err(e) => {
                tracing::warn!("failed to render rate-limit notice: {e}");
                RATE_LIMITED_TEXT.to_string()
            }
        }
    }

    /// Cap the unsolicited replies one user can trigger — access denials,
    /// no-match `default_reply`, callback answers and `/language`. Without
    /// this a flood of updates becomes a flood of outbound messages.
    fn reply_allowed(&self, from: &UserRef) -> bool {
        let Some(rate) = &self.spec.bot.limits.rate else {
            return true;
        };
        if self.is_exempt(from, rate) {
            return true;
        }
        self.limiter
            .check(&format!("reply/{}", from.id), rate.window.0, rate.max)
    }

    pub async fn handle_update(&self, incoming: Incoming) {
        // Root span for this update: every log line inside (dispatch, engine
        // steps, datasources, delivery) carries the run id in JSON mode.
        // `instrument` keeps the future Send (an entered() guard is not).
        self.metrics.incr_one(names::UPDATES_TOTAL, &[]);
        let run_id = crate::ids::new_id("run");
        // Updates of one chat run one after another: a dialog must not see
        // two answers at once, and replies must keep their order.
        let chat = match &incoming {
            Incoming::Message { chat, .. } | Incoming::Callback { chat, .. } => *chat,
        };
        let lock = self.chat_lock(chat);
        let _guard = lock.lock().await;
        match incoming {
            Incoming::Message { text, command, from, chat } => {
                self.handle_message(text, command, from, chat, &run_id)
                    .instrument(tracing::info_span!(parent: None, "run", run_id = %run_id))
                    .await;
            }
            Incoming::Callback { data, callback_id, msg_id, from, chat } => {
                self.handle_callback(data, callback_id, msg_id, from, chat, &run_id)
                    .instrument(tracing::info_span!(parent: None, "run", run_id = %run_id))
                    .await;
            }
        }
    }

    async fn handle_message(
        &self,
        text: String,
        command: Option<CommandRef>,
        from: UserRef,
        chat: i64,
        run_id: &str,
    ) {
        // Built-in /language: shows language choice buttons when the i18n
        // catalog has more than one language.
        if let Some(cmd) = &command {
            // Built-in, but still behind the bot-level gate: an unknown user
            // must not be able to flip the chat's language.
            if cmd.name == "language" && self.access_allowed(&from, None) {
                if self.reply_allowed(&from) {
                    self.show_language_choices(chat).await;
                }
                return;
            }
        }
        // An active dialog intercepts before trigger matching — but only
        // for the user who started it (or an admin). Dialog state is per
        // chat: without this check any member of a group could answer
        // someone else's questions and run that handler's pipeline.
        if let Some(dstate) = self.state.load_dialog(chat).await {
            let is_admin = self.spec.bot.access.admins.contains(&from.id);
            if dialog::may_act(&dstate, from.id, is_admin) {
                let intercepted = self
                    .maybe_handle_dialog_message(dstate, &text, command.as_ref(), &from, chat, run_id)
                    .await;
                if intercepted {
                    return;
                }
            }
        }
        let state_map = self.state.load_state(chat).await;
        let context = self.state.load_context(chat).await;
        let Some(handler) =
            self.find_handler(&text, command.as_ref(), None, &context, &state_map)
        else {
            self.send_default_reply(&from, chat).await;
            return;
        };
        if !self.access_allowed(&from, handler.spec.access.as_ref()) {
            tracing::warn!(user = from.id, handler = %handler_label(handler), "access denied");
            self.send_default_reply(&from, chat).await;
            return;
        }
        if !self.rate_limit_ok(&from, chat, handler).await {
            return;
        }
        self.metrics.incr_one(names::HANDLER_RUNS_TOTAL, &[("handler", &handler_label(handler))]);
        let mut ctx = self.build_context(&from, chat, &text, command.as_ref(), &state_map, run_id).await;
        self.run_handler(handler, chat, &mut ctx).await;
    }

    async fn handle_callback(
        &self,
        data: String,
        callback_id: String,
        msg_id: i64,
        from: UserRef,
        chat: i64,
        run_id: &str,
    ) {
        // Dialog choice buttons carry the synthetic `dlg:` prefix and are
        // handled by the active dialog, not by handler matching. Dialog flows
        // are exempt from throttling (a form must stay completable), so their
        // callback answer bypasses the reply guard.
        if let Some(rest) = data.strip_prefix(dialog::CALLBACK_PREFIX) {
            let _ = self.transport.answer_callback(&callback_id, None, false).await;
            self.handle_dialog_callback(rest, &from, chat, run_id).await;
            return;
        }

        // Answer the callback to stop the client spinner — unless the reply
        // guard says this user is flooding us with callbacks.
        let may_reply = self.reply_allowed(&from);
        if may_reply {
            let _ = self.transport.answer_callback(&callback_id, None, false).await;
        }

        // Built-in language choice buttons carry the `lang:` prefix. The
        // buttons sit in a message every chat member can press, so the
        // bot-level gate applies here as it does to `/language`.
        if let Some(code) = data.strip_prefix("lang:") {
            if may_reply && self.access_allowed(&from, None) {
                self.apply_language_choice(code, chat).await;
            }
            return;
        }

        let state_map = self.state.load_state(chat).await;
        let context = self.state.load_context(chat).await;
        let Some(handler) =
            self.find_handler("", None, Some(&data), &context, &state_map)
        else {
            return;
        };
        if !self.access_allowed(&from, handler.spec.access.as_ref()) {
            tracing::warn!(user = from.id, handler = %handler_label(handler), "access denied (callback)");
            if may_reply {
                let _ = self
                    .transport
                    .answer_callback(&callback_id, Some("Access denied"), true)
                    .await;
            }
            return;
        }
        if !self.rate_limit_ok(&from, chat, handler).await {
            return;
        }
        self.metrics.incr_one(names::HANDLER_RUNS_TOTAL, &[("handler", &handler_label(handler))]);
        // Callback data acts as the message text inside templates.
        let mut ctx = self.build_context(&from, chat, &data, None, &state_map, run_id).await;
        if let Some(pipeline) = &handler.spec.pipeline {
            let progress = self
                .send_progress(handler, chat, &ctx)
                .await;
            self.run_pipeline_and_deliver(handler, pipeline, chat, &mut ctx, progress)
                .await;
        } else if let Some(reply) = &handler.spec.reply {
            match self.render_reply(reply, &ctx) {
                Ok((text, markup, parse_mode)) => {
                    let _ = self
                        .transport
                        .send_text(chat, &text, parse_mode, markup.as_ref())
                        .await;
                    self.apply_effects(handler, chat, &ctx).await;
                }
                Err(e) => self.report_error(chat, None, &e).await,
            }
        }
        let _ = msg_id; // callbacks answer via answer_callback; message left intact
    }

    // ---- dialog flow ----

    /// Intercept an update for an active dialog. Returns true when consumed.
    async fn maybe_handle_dialog_message(
        &self,
        dstate: DialogRuntimeState,
        text: &str,
        command: Option<&CommandRef>,
        from: &UserRef,
        chat: i64,
        run_id: &str,
    ) -> bool {
        let Some(spec) = self.spec.dialogs.get(&dstate.dialog) else {
            // Spec changed since the dialog started: drop the stale state.
            self.state.clear_dialog(chat).await;
            return false;
        };
        if dialog::is_expired(&dstate, spec.expire.0) {
            tracing::info!(chat, dialog = %dstate.dialog, dialog_id = %dstate.dialog_id, "dialog expired; dropping");
            self.state.clear_dialog(chat).await;
            return false;
        }
        if let Some(cmd) = command {
            if cmd.name == dialog::CANCEL_COMMAND {
                self.state.clear_dialog(chat).await;
                let _ = self
                    .transport
                    .send_text(chat, dialog::CANCELLED_TEXT, ParseMode::Plain, None)
                    .await;
                return true;
            }
            if cmd.name == dialog::BACK_COMMAND {
                self.handle_dialog_back(&dstate, from, chat).await;
                return true;
            }
            // Commands always work: cancel silently and process normally.
            self.state.clear_dialog(chat).await;
            return false;
        }
        self.handle_dialog_answer(&dstate, spec, text, from, chat, run_id).await;
        true
    }

    /// Built-in `/back`: the previous step of the current dialog, or — at
    /// its first step — the last step of the dialog this one chains from.
    /// The answer of the step being re-asked is undone; the rest of the
    /// collected answers is kept (re-answers overwrite).
    async fn handle_dialog_back(&self, dstate: &DialogRuntimeState, from: &UserRef, chat: i64) {
        // The lookup is a guard: an unknown dialog resets dialog state.
        let Some(_spec) = self.spec.dialogs.get(&dstate.dialog) else {
            self.state.clear_dialog(chat).await;
            return;
        };
        let (target_dialog, target_step) = if dstate.step > 0 {
            (dstate.dialog.clone(), dstate.step - 1)
        } else {
            // First step of this dialog: walk back into the chaining dialog.
            let Some(prev_name) = self
                .spec
                .dialogs
                .iter()
                .find(|(_, d)| d.next.as_deref() == Some(dstate.dialog.as_str()))
                .map(|(n, _)| n.clone())
            else {
                let _ = self
                    .transport
                    .send_text(chat, dialog::NO_PREVIOUS_STEP_TEXT, ParseMode::Plain, None)
                    .await;
                return;
            };
            let Some(prev_spec) = self.spec.dialogs.get(&prev_name) else {
                return;
            };
            let last = prev_spec.steps.len().saturating_sub(1);
            (prev_name, last)
        };
        let mut answers = dstate.answers.clone();
        if let Some(step) = self.spec.dialogs.get(&target_dialog).and_then(|s| s.steps.get(target_step)) {
            answers.remove(step.id.as_str()); // undo the answer being re-asked
        }
        let new_state = DialogRuntimeState {
            dialog: target_dialog.clone(),
            dialog_id: dstate.dialog_id.clone(),
            handler: dstate.handler,
            step: target_step,
            answers: answers.clone(),
            started_at_unix: dstate.started_at_unix,
            user_id: dstate.user_id,
        };
        self.state.save_dialog(chat, new_state).await;
        let Some(target_spec) = self.spec.dialogs.get(&target_dialog) else {
            return;
        };
        let lang = self.resolve_language(chat, from).await;
        let mut dialog_ctx = json!({
            "user": self.user_value(from, chat),
            "state": state_map_to_value(&self.state.load_state(chat).await),
            "vars": self.spec.bot.vars,
        });
        if self.spec.bot.i18n.is_some() {
            dialog_ctx["lang"] = json!(lang);
        }
        self.ask_step(target_spec, target_step, chat, &dialog_ctx, &answers)
            .await;
    }

    async fn handle_dialog_callback(&self, rest: &str, from: &UserRef, chat: i64, run_id: &str) {
        let Some(dstate) = self.state.load_dialog(chat).await else {
            return; // stale buttons: no active dialog
        };
        let is_admin = self.spec.bot.access.admins.contains(&from.id);
        if !dialog::may_act(&dstate, from.id, is_admin) {
            return; // someone else's dialog: not ours to press
        }
        let Some(spec) = self.spec.dialogs.get(&dstate.dialog) else {
            self.state.clear_dialog(chat).await;
            return;
        };
        if dialog::is_expired(&dstate, spec.expire.0) {
            self.state.clear_dialog(chat).await;
            return;
        }
        let Some((step_id, value)) = rest.split_once(':') else {
            return;
        };
        let current_step = spec.steps.get(dstate.step).map(|s| s.id.as_str());
        if current_step == Some(step_id) {
            self.handle_dialog_answer(&dstate, spec, value, from, chat, run_id).await;
        }
        // A mismatched step means stale buttons; ignore quietly.
    }

    async fn handle_dialog_answer(
        &self,
        dstate: &DialogRuntimeState,
        spec: &DialogSpec,
        answer: &str,
        from: &UserRef,
        chat: i64,
        run_id: &str,
    ) {
        let Some(step) = spec.steps.get(dstate.step) else {
            self.state.clear_dialog(chat).await;
            return;
        };
        let state_map = self.state.load_state(chat).await;
        let answers_json = answers_value(&dstate.answers);
        let vctx = json!({
            "answer": answer,
            "user": self.user_value(from, chat),
            "state": state_map_to_value(&state_map),
            "answers": answers_json,
        });
        if let Err(reason) =
            dialog::validate_answer(step.validate.as_ref(), answer, &self.expr, &vctx)
        {
            tracing::debug!(chat, step = %step.id, reason = %reason, "dialog answer rejected");
            let message = step
                .validate
                .as_ref()
                .and_then(|v| v.error_message.clone())
                .unwrap_or_else(|| dialog::DEFAULT_ERROR_MESSAGE.to_string());
            let _ = self
                .transport
                .send_text(chat, &message, ParseMode::Plain, None)
                .await;
            return; // step unchanged
        }

        let mut answers = dstate.answers.clone();
        answers.insert(step.id.clone(), answer.to_string());
        let next = dstate.step + 1;
        if next < spec.steps.len() {
            self.state
                .save_dialog(
                    chat,
                    DialogRuntimeState {
                        dialog: dstate.dialog.clone(),
                        dialog_id: dstate.dialog_id.clone(),
                        handler: dstate.handler,
                        step: next,
                        answers: answers.clone(),
                        started_at_unix: dstate.started_at_unix,
                        user_id: dstate.user_id,
                    },
                )
                .await;
            let lang = self.resolve_language(chat, from).await;
            let mut dialog_ctx = json!({
                "user": self.user_value(from, chat),
                "state": state_map_to_value(&state_map),
                "vars": self.spec.bot.vars,
            });
            if self.spec.bot.i18n.is_some() {
                dialog_ctx["lang"] = json!(lang);
            }
            self.ask_step(spec, next, chat, &dialog_ctx, &answers).await;
        } else if let Some(next_dialog) = &spec.next {
            // Chain transition: answers carry over; the terminal dialog of
            // the chain triggers the starting handler's pipeline.
            self.state
                .save_dialog(
                    chat,
                    DialogRuntimeState {
                        dialog: next_dialog.clone(),
                        dialog_id: dstate.dialog_id.clone(),
                        handler: dstate.handler,
                        step: 0,
                        answers: answers.clone(),
                        started_at_unix: dstate.started_at_unix,
                        user_id: dstate.user_id,
                    },
                )
                .await;
            if let Some(next_spec) = self.spec.dialogs.get(next_dialog) {
                let lang = self.resolve_language(chat, from).await;
                let mut dialog_ctx = json!({
                    "user": self.user_value(from, chat),
                    "state": state_map_to_value(&state_map),
                    "vars": self.spec.bot.vars,
                });
                if self.spec.bot.i18n.is_some() {
                    dialog_ctx["lang"] = json!(lang);
                }
                self.ask_step(next_spec, 0, chat, &dialog_ctx, &answers).await;
            }
        } else {
            self.finish_dialog(dstate, chat, from, answer, &state_map, answers, run_id)
                .await;
        }
    }

    async fn finish_dialog(
        &self,
        dstate: &DialogRuntimeState,
        chat: i64,
        from: &UserRef,
        last_answer: &str,
        state_map: &BTreeMap<String, String>,
        answers: BTreeMap<String, String>,
        run_id: &str,
    ) {
        self.state.clear_dialog(chat).await;
        self.metrics.incr_one(names::DIALOGS_COMPLETED_TOTAL, &[("dialog", dstate.dialog.as_str())]);
        let Some(handler) = self.handlers.get(dstate.handler) else {
            tracing::error!(chat, "dialog references a stale handler index");
            return;
        };
        let Some(pipeline) = handler.spec.pipeline.clone() else {
            // Rejected by validation; defensive.
            return;
        };
        let mut ctx = self.build_context(from, chat, last_answer, None, state_map, run_id).await;
        if let Err(e) = self.render_handler_args(handler, &mut ctx) {
            self.report_error(chat, None, &e).await;
            return;
        }
        // Dialog answers overlay the handler's own args.
        let mut args = ctx
            .get("args")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        for (k, v) in answers {
            args.insert(k, Value::String(v));
        }
        ctx["args"] = Value::Object(args);
        let progress = self.send_progress(handler, chat, &ctx).await;
        self.run_pipeline_and_deliver(handler, &pipeline, chat, &mut ctx, progress)
            .await;
    }

    async fn start_dialog(
        &self,
        handler: &ResolvedHandler,
        dialog_name: &str,
        chat: i64,
        ctx: &Value,
    ) {
        let Some(spec) = self.spec.dialogs.get(dialog_name) else {
            // Rejected by validation; defensive.
            self.report_error(chat, None, &format!("unknown dialog '{dialog_name}'"))
                .await;
            return;
        };
        let dstate = DialogRuntimeState {
            dialog: dialog_name.to_string(),
            dialog_id: crate::ids::new_id("dlg"),
            handler: handler.index,
            step: 0,
            answers: BTreeMap::new(),
            started_at_unix: dialog::now_unix(),
            // Only this user (or an admin) may answer from now on.
            user_id: ctx
                .get("user")
                .and_then(|u| u.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or(0),
        };
        self.metrics.incr_one(names::DIALOGS_STARTED_TOTAL, &[("dialog", dialog_name)]);
        tracing::info!(chat, dialog = %dialog_name, dialog_id = %dstate.dialog_id, "dialog started");
        self.state.save_dialog(chat, dstate).await;
        self.ask_step(spec, 0, chat, ctx, &BTreeMap::new()).await;
    }

    /// Ask a dialog step: rendered question plus optional choice buttons.
    async fn ask_step(
        &self,
        spec: &DialogSpec,
        idx: usize,
        chat: i64,
        ctx: &Value,
        answers: &BTreeMap<String, String>,
    ) {
        let Some(step) = spec.steps.get(idx) else {
            return;
        };
        let dialog_ctx = json!({
            "user": ctx.get("user").cloned().unwrap_or(Value::Null),
            "state": ctx.get("state").cloned().unwrap_or(json!({})),
            "answers": answers_value(answers),
            "vars": self.spec.bot.vars,
        });
        let question = match self.expr.render(&step.question, &dialog_ctx) {
            Ok(q) => q,
            Err(e) => {
                self.report_error(chat, None, &format!("failed to render dialog question: {e}"))
                    .await;
                return;
            }
        };
        let markup = step.choices.as_ref().map(|rows| {
            let out_rows = rows
                .iter()
                .map(|row| {
                    row.iter()
                        .map(|c| OutInlineButton {
                            text: self
                                .expr
                                .render(&c.text, &dialog_ctx)
                                .unwrap_or_else(|_| c.text.clone()),
                            url: None,
                            callback: Some(dialog::callback_data(&step.id, &c.value)),
                        })
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>();
            OutMarkup::Inline(out_rows)
        });
        let _ = self
            .transport
            .send_text(chat, &question, self.spec.bot.parse_mode, markup.as_ref())
            .await;
    }

    fn find_handler(
        &self,
        text: &str,
        command: Option<&crate::transport::CommandRef>,
        callback: Option<&str>,
        context: &Option<String>,
        state: &BTreeMap<String, String>,
    ) -> Option<&ResolvedHandler> {
        self.handlers
            .iter()
            .find(|h| {
                !matches!(h.trigger.base, BaseTrigger::Fallback)
                    && self.matches(&h.trigger, text, command, callback, context, state)
            })
            .or_else(|| {
                self.handlers.iter().find(|h| {
                    matches!(h.trigger.base, BaseTrigger::Fallback)
                        && self.matches(&h.trigger, text, command, callback, context, state)
                })
            })
    }

    fn matches(
        &self,
        trigger: &ResolvedTrigger,
        text: &str,
        command: Option<&crate::transport::CommandRef>,
        callback: Option<&str>,
        context: &Option<String>,
        state: &BTreeMap<String, String>,
    ) -> bool {
        let base_ok = match &trigger.base {
            BaseTrigger::Command(cmds) => command
                .map(|c| cmds.contains(&c.name))
                .unwrap_or(false),
            BaseTrigger::Text(texts) => texts.iter().any(|t| t == text),
            BaseTrigger::Regex(re) => re.is_match(text),
            BaseTrigger::Callback(data) => callback.map(|d| d == data).unwrap_or(false),
            BaseTrigger::Fallback => true,
        };
        if !base_ok {
            return false;
        }
        if let Some(required) = &trigger.context {
            if context.as_deref() != Some(required.as_str()) {
                return false;
            }
        }
        for cond in &trigger.state {
            let ok = match (cond.present, &cond.eq, &cond.neq) {
                (Some(want), _, _) => state.contains_key(&cond.key) == want,
                (_, Some(v), _) => state.get(&cond.key).map(String::as_str) == Some(v.as_str()),
                (_, _, Some(v)) => state.get(&cond.key).map(String::as_str) != Some(v.as_str()),
                (None, None, None) => true,
            };
            if !ok {
                return false;
            }
        }
        true
    }

    fn access_allowed(&self, from: &crate::transport::UserRef, rule: Option<&AccessRule>) -> bool {
        let admin = self.spec.bot.access.admins.contains(&from.id);
        // Handler-level rule first.
        let rule_ok = match rule {
            None => true,
            Some(AccessRule::Admins) => admin,
            Some(AccessRule::Users(users)) => admin || users.contains(&from.id),
        };
        if !rule_ok {
            return false;
        }
        // Bot-level gate: empty allowlist means everyone.
        let gate = self.spec.bot.access.allowed_users.is_empty()
            || admin
            || self.spec.bot.access.allowed_users.contains(&from.id);
        gate
    }

    /// Render the handler's `args` templates into `ctx["args"]`.
    fn render_handler_args(&self, handler: &ResolvedHandler, ctx: &mut Value) -> Result<(), String> {
        let Some(args) = &handler.spec.args else {
            return Ok(());
        };
        let mut rendered = serde_json::Map::new();
        for (k, tpl) in args {
            match self.expr.render(tpl, ctx) {
                Ok(v) => {
                    rendered.insert(k.clone(), Value::String(v));
                }
                Err(e) => {
                    return Err(format!("failed to render arg '{k}': {e}"));
                }
            }
        }
        ctx["args"] = Value::Object(rendered);
        Ok(())
    }

    fn user_value(&self, from: &UserRef, chat: i64) -> Value {
        json!({
            "id": from.id,
            "username": from.username,
            "first_name": from.first_name,
            "chat_id": chat,
            "is_admin": self.spec.bot.access.admins.contains(&from.id),
        })
    }

    async fn build_context(
        &self,
        from: &UserRef,
        chat: i64,
        text: &str,
        command: Option<&CommandRef>,
        state_map: &BTreeMap<String, String>,
        run_id: &str,
    ) -> Value {
        let user = self.user_value(from, chat);
        let message = json!({
            "text": text,
            "command": command.map(|c| json!(c.name)).unwrap_or(Value::Null),
            "command_args": command.map(|c| json!(c.args)).unwrap_or(Value::Null),
        });
        let state = state_map_to_value(state_map);
        let lang = self.resolve_language(chat, from).await;
        let mut ctx = json!({
            "args": {},
            "user": user,
            "message": message,
            "state": state,
            "steps": {},
            "run_id": run_id,
            // Documented as readable by every template, not only by pipeline
            // steps: handler args, replies, progress and dialog questions
            // render before the engine ever runs.
            "vars": self.spec.bot.vars,
        });
        if self.spec.bot.i18n.is_some() {
            ctx["lang"] = json!(lang);
        }
        ctx
    }

    /// Resolve the chat language: stored choice → Telegram language_code
    /// prefix match → catalog default. Empty string when i18n is off.
    async fn resolve_language(&self, chat: i64, from: &UserRef) -> String {
        let Some(i18n) = &self.spec.bot.i18n else {
            return String::new();
        };
        let stored = self.state.load_language(chat).await;
        i18n.pick_language(stored.as_deref(), from.language_code.as_deref())
    }



    async fn run_handler(
        &self,
        handler: &ResolvedHandler,
        chat: i64,
        ctx: &mut Value,
    ) {
        if let Err(e) = self.render_handler_args(handler, ctx) {
            self.report_error(chat, None, &e).await;
            return;
        }

        if let Some(dialog_name) = &handler.spec.dialog {
            self.start_dialog(handler, dialog_name, chat, ctx).await;
        } else if let Some(pipeline) = &handler.spec.pipeline {
            let progress = self.send_progress(handler, chat, ctx).await;
            self.run_pipeline_and_deliver(handler, pipeline, chat, ctx, progress)
                .await;
        } else if let Some(reply) = &handler.spec.reply {
            match self.render_reply(reply, ctx) {
                Ok((text, markup, parse_mode)) => {
                    let _ = self
                        .transport
                        .send_text(chat, &text, parse_mode, markup.as_ref())
                        .await;
                    self.apply_effects(handler, chat, ctx).await;
                }
                Err(e) => self.report_error(chat, None, &e).await,
            }
        }
    }

    async fn send_progress(
        &self,
        handler: &ResolvedHandler,
        chat: i64,
        ctx: &Value,
    ) -> Option<i64> {
        let progress = handler.spec.progress.as_deref()?;
        match self.expr.render(progress, ctx) {
            Ok(text) => self
                .transport
                .send_text(chat, &text, ParseMode::Plain, None)
                .await
                .ok()
                .and_then(|ids| ids.first().copied()),
            Err(e) => {
                tracing::warn!("failed to render progress: {e}");
                None
            }
        }
    }

    async fn run_pipeline_and_deliver(
        &self,
        handler: &ResolvedHandler,
        pipeline: &str,
        chat: i64,
        ctx: &mut Value,
        progress_msg: Option<i64>,
    ) {
        // The run slot covers the pipeline only: holding it through paced
        // delivery would make `max_runs` throttle outgoing messages too.
        let outcome = {
            let _permit = self.concurrency.acquire_run().await;
            self.engine.run_pipeline(pipeline, ctx).await
        };
        match outcome {
            Ok(output) => {
                let as_file = self
                    .spec
                    .pipelines
                    .get(pipeline)
                    .map(|p| p.as_file)
                    .unwrap_or(false);
                if as_file {
                    self.deliver_as_file(chat, progress_msg, pipeline, ctx, &output)
                        .await;
                } else {
                    self.deliver(chat, progress_msg, &output, self.spec.bot.parse_mode)
                        .await;
                }
                self.apply_effects(handler, chat, ctx).await;
                self.run_hook(pipeline, HookKind::Success, ctx, None).await;
            }
            Err(e) => {
                let message = e.to_string();
                self.handle_pipeline_failure(Some(handler), pipeline, chat, ctx, progress_msg, e)
                    .await;
                self.run_hook(pipeline, HookKind::Failure, ctx, Some(&message))
                    .await;
            }
        }
    }

    /// Run the pipeline's `on_success` / `on_failure` hook (Airflow
    /// callbacks). The hook is a side-effect pipeline: it sees the run
    /// context of the pipeline that triggered it (plus `error` on failure),
    /// its output is logged and delivered to the hook's chat when one is
    /// set. A failing hook never changes the original outcome.
    async fn run_hook(
        &self,
        pipeline: &str,
        kind: HookKind,
        ctx: &Value,
        error: Option<&str>,
    ) {
        let Some(hook) = self
            .spec
            .pipelines
            .get(pipeline)
            .and_then(|p| match kind {
                HookKind::Success => p.on_success.clone(),
                HookKind::Failure => p.on_failure.clone(),
            })
        else {
            return;
        };
        let mut hook_ctx = ctx.clone();
        if let Some(e) = error {
            hook_ctx["error"] = Value::String(e.to_string());
        }
        let outcome = {
            let _permit = self.concurrency.acquire_run().await;
            self.engine.run_pipeline(&hook.pipeline, &mut hook_ctx).await
        };
        match outcome {
            Ok(output) => {
                tracing::info!(pipeline = %hook.pipeline, "hook finished");
                if let Some(chat) = hook.chat {
                    let _ = self
                        .transport
                        .send_text(chat, &output, self.spec.bot.parse_mode, None)
                        .await;
                }
            }
            Err(e) => {
                tracing::error!(pipeline = %hook.pipeline, error = %e, "hook failed");
            }
        }
    }

    /// Failure handling per the pipeline's `on_error`: a fallback pipeline
    /// runs with the same context (its output replaces the failure notice;
    /// its own policy governs a double failure), otherwise the configured
    /// failure message is delivered.
    // Boxed: fallback chains recurse through this fn (acyclic per validation).
    fn handle_pipeline_failure<'a>(
        &'a self,
        handler: Option<&'a ResolvedHandler>,
        pipeline: &'a str,
        chat: i64,
        ctx: &'a mut Value,
        progress_msg: Option<i64>,
        e: EngineError,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(self.handle_pipeline_failure_inner(handler, pipeline, chat, ctx, progress_msg, e))
    }

    async fn handle_pipeline_failure_inner(
        &self,
        handler: Option<&ResolvedHandler>,
        pipeline: &str,
        chat: i64,
        ctx: &mut Value,
        progress_msg: Option<i64>,
        e: EngineError,
    ) {
        tracing::error!(pipeline, error = %e, "pipeline failed");
        let on_error = self
            .spec
            .pipelines
            .get(pipeline)
            .map(|p| p.on_error.clone())
            .unwrap_or_default();
        if let OnError::Fallback { fallback: fb } = &on_error {
            if self.spec.pipelines.contains_key(fb) {
                ctx["pipeline_error"] = json!(e.to_string());
                let fallback = {
                    let _permit = self.concurrency.acquire_run().await;
                    self.engine.run_pipeline(fb, ctx).await
                };
                match fallback {
                    Ok(output) => {
                        let as_file = self
                            .spec
                            .pipelines
                            .get(fb)
                            .map(|p| p.as_file)
                            .unwrap_or(false);
                        if as_file {
                            self.deliver_as_file(chat, progress_msg, fb, ctx, &output).await;
                        } else {
                            self.deliver(chat, progress_msg, &output, self.spec.bot.parse_mode)
                                .await;
                        }
                        if let Some(h) = handler {
                            self.apply_effects(h, chat, ctx).await;
                        }
                        return;
                    }
                    Err(e2) => {
                        // The chain is acyclic (validation), so this terminates.
                        return self
                            .handle_pipeline_failure(handler, fb, chat, ctx, progress_msg, e2)
                            .await;
                    }
                }
            }
        }
        let text = self.pipeline_failure_text(pipeline, &e, Some(ctx));
        self.deliver_error(chat, progress_msg, &text).await;
    }

    /// Deliver the pipeline output as a document. A progress message cannot
    /// carry the attachment, so it is deleted first.
    async fn deliver_as_file(
        &self,
        chat: i64,
        progress_msg: Option<i64>,
        pipeline: &str,
        ctx: &Value,
        output: &str,
    ) {
        if let Some(msg_id) = progress_msg {
            let _ = self.transport.delete(chat, msg_id).await;
        }
        let name_tpl = self
            .spec
            .pipelines
            .get(pipeline)
            .map(|p| p.file_name.clone())
            .unwrap_or_else(|| "output.txt".to_string());
        let name = match self.expr.render(&name_tpl, ctx) {
            Ok(n) => n,
            Err(e) => {
                tracing::warn!("failed to render pipeline file_name: {e}");
                name_tpl
            }
        };
        if let Err(e) = self
            .transport
            .send_document(chat, &name, output.as_bytes().to_vec())
            .await
        {
            tracing::error!(pipeline, error = %e, "failed to send document");
        }
    }

    /// User-facing failure text per the pipeline's `on_error` policy and
    /// `failure_message` template. Shared by handler-triggered and
    /// scheduled runs.
    fn pipeline_failure_text(
        &self,
        pipeline: &str,
        e: &EngineError,
        ctx: Option<&Value>,
    ) -> String {
        let Some(pl) = self.spec.pipelines.get(pipeline) else {
            return format!("⚠️ Pipeline failed:\n{e}");
        };
        // The failure template renders against the run context plus `error`.
        let mut err_ctx = ctx.cloned().unwrap_or(json!({}));
        err_ctx["error"] = json!(e.to_string());
        match pl.on_error.simple_or_notify() {
            // Continue never reaches here: failed steps are recorded on the
            // step output inside the engine.
            OnErrorPolicy::Notify | OnErrorPolicy::Continue => pl
                .failure_message
                .as_deref()
                .and_then(|tpl| self.expr.render(tpl, &err_ctx).ok())
                .unwrap_or_else(|| format!("⚠️ Pipeline failed:\n{e}")),
            OnErrorPolicy::Abort => pl
                .failure_message
                .as_deref()
                .and_then(|tpl| self.expr.render(tpl, &err_ctx).ok())
                .unwrap_or_else(|| "⚠️ Pipeline failed.".to_string()),
        }
    }

    /// Run a pipeline on a schedule fire. Scheduled runs have no user or
    /// message context; the output (and the failure notice) is delivered to
    /// the schedule's target chat.
    pub async fn run_scheduled(
        &self,
        schedule_name: &str,
        spec: &crate::spec::schedule::ScheduleSpec,
    ) {
        let run_id = crate::ids::new_id("run");
        let span = tracing::info_span!(
            parent: None,
            "schedule",
            run_id = %run_id,
            schedule = schedule_name,
            pipeline = %spec.pipeline,
            chat = spec.chat,
        );
        self.run_scheduled_inner(schedule_name, spec, &run_id)
            .instrument(span)
            .await;
    }

    async fn run_scheduled_inner(
        &self,
        schedule_name: &str,
        spec: &crate::spec::schedule::ScheduleSpec,
        run_id: &str,
    ) {
        tracing::info!("schedule firing");
        let state_map = self.state.load_state(spec.chat).await;
        let mut ctx = json!({
            "args": {},
            // Scheduled runs have no user identity; templates must not
            // depend on `user.*` or `message.*` (missing keys fail loudly).
            "user": { "chat_id": spec.chat, "is_admin": false },
            "message": Value::Null,
            "state": state_map_to_value(&state_map),
            "steps": {},
            "run_id": run_id,
            "vars": self.spec.bot.vars,
        });
        if let Some(args) = &spec.args {
            let mut rendered = serde_json::Map::new();
            for (k, tpl) in args {
                match self.expr.render(tpl, &ctx) {
                    Ok(v) => {
                        rendered.insert(k.clone(), Value::String(v));
                    }
                    Err(e) => {
                        self.report_error(
                            spec.chat,
                            None,
                            &format!("failed to render schedule arg '{k}': {e}"),
                        )
                        .await;
                        return;
                    }
                }
            }
            ctx["args"] = Value::Object(rendered);
        }
        let outcome = {
            let _permit = self.concurrency.acquire_run().await;
            self.engine.run_pipeline(&spec.pipeline, &mut ctx).await
        };
        match outcome {
            Ok(output) => {
                // `notify: changed_only` dedupe: compare with the previous
                // successful run's output before delivering. The marker is
                // saved after delivery — a crash in between repeats once.
                let changed_only =
                    spec.notify == Some(crate::spec::schedule::NotifyMode::ChangedOnly);
                let suppressed = changed_only
                    && self
                        .state
                        .load_schedule_output(schedule_name)
                        .await
                        .as_deref()
                        == Some(output.as_str());
                if suppressed {
                    tracing::info!(schedule = schedule_name, "output unchanged; delivery suppressed");
                    self.metrics.incr_one(
                        names::SCHEDULE_SUPPRESSED_TOTAL,
                        &[("schedule", schedule_name)],
                    );
                } else {
                    let _ = self
                        .transport
                        .send_text(spec.chat, &output, self.spec.bot.parse_mode, None)
                        .await;
                    if changed_only {
                        self.state
                            .save_schedule_output(schedule_name, &output)
                            .await;
                    }
                }
                // The pipeline succeeded either way: hooks follow the run,
                // not the delivery.
                self.run_hook(&spec.pipeline, HookKind::Success, &ctx, None).await;
            }
            Err(e) => {
                tracing::error!(schedule = schedule_name, pipeline = %spec.pipeline, error = %e, "scheduled pipeline failed");
                let message = e.to_string();
                self.handle_pipeline_failure(None, &spec.pipeline, spec.chat, &mut ctx.clone(), None, e)
                    .await;
                self.run_hook(&spec.pipeline, HookKind::Failure, &ctx, Some(&message))
                    .await;
            }
        }
    }

    /// Run a pipeline triggered by a broker message. Event runs have no user
    /// identity; the payload sits under `event.payload` in the run context.
    /// The output (and the failure notice) is delivered to the event's chat
    /// when one is configured.
    pub async fn run_event(
        &self,
        event_name: &str,
        spec: &crate::spec::events::EventSpec,
        payload: Value,
        message_id: &str,
    ) -> EventOutcome {
        let run_id = crate::ids::new_id("run");
        let span = tracing::info_span!(
            parent: None,
            "event",
            run_id = %run_id,
            event = %event_name,
            pipeline = %spec.pipeline(),
        );
        self.run_event_inner(event_name, spec, payload, message_id, &run_id)
            .instrument(span)
            .await
    }

    async fn run_event_inner(
        &self,
        event_name: &str,
        spec: &crate::spec::events::EventSpec,
        payload: Value,
        message_id: &str,
        run_id: &str,
    ) -> EventOutcome {
        let mut ctx = json!({
            "args": {},
            "event": {
                "name": event_name,
                "source": spec.source(),
                // Broker message id — use it to make the pipeline idempotent.
                "id": message_id,
                "payload": payload,
            },
            // Event runs have no user identity; templates must not depend on
            // `user.*` or `message.*` (missing keys fail loudly).
            "user": { "id": 0, "chat_id": 0, "is_admin": false, "username": "event" },
            "message": Value::Null,
            "state": {},
            "steps": {},
            "run_id": run_id,
            "vars": self.spec.bot.vars,
        });
        if let Some(args) = spec.args() {
            let mut rendered = serde_json::Map::new();
            for (k, tpl) in args {
                match self.expr.render(tpl, &ctx) {
                    Ok(v) => {
                        rendered.insert(k.clone(), Value::String(v));
                    }
                    Err(e) => {
                        tracing::error!(event = %event_name, error = %e, "failed to render event arg");
                        return EventOutcome::Failed;
                    }
                }
            }
            ctx["args"] = Value::Object(rendered);
        }
        if let Some(filter) = spec.filter() {
            match self.expr.eval_bool(filter, &ctx) {
                Ok(true) => {}
                Ok(false) => {
                    tracing::info!(event = %event_name, "event filtered out");
                    // Not ours: acknowledging is correct, nothing failed.
                    return EventOutcome::Handled;
                }
                Err(e) => {
                    tracing::error!(event = %event_name, error = %e, "event filter failed");
                    return EventOutcome::Failed;
                }
            }
        }
        let outcome = {
            let _permit = self.concurrency.acquire_run().await;
            self.engine.run_pipeline(spec.pipeline(), &mut ctx).await
        };
        match outcome {
            Ok(output) => {
                if let Some(chat) = spec.chat() {
                    let _ = self
                        .transport
                        .send_text(chat, &output, self.spec.bot.parse_mode, None)
                        .await;
                }
                self.run_hook(spec.pipeline(), HookKind::Success, &ctx, None).await;
                EventOutcome::Handled
            }
            Err(e) => {
                tracing::error!(event = %event_name, pipeline = %spec.pipeline(), error = %e, "event pipeline failed");
                let message = e.to_string();
                if let Some(chat) = spec.chat() {
                    self.handle_pipeline_failure(
                        None,
                        spec.pipeline(),
                        chat,
                        &mut ctx.clone(),
                        None,
                        e,
                    )
                    .await;
                }
                self.run_hook(spec.pipeline(), HookKind::Failure, &ctx, Some(&message))
                    .await;
                // Not acknowledged: the broker may redeliver or dead-letter.
                EventOutcome::Failed
            }
        }
    }

    async fn deliver(
        &self,
        chat: i64,
        progress_msg: Option<i64>,
        output: &str,
        parse_mode: ParseMode,
    ) {
        match progress_msg {
            Some(msg_id) => {
                if output.chars().count() <= MAX_MESSAGE_CHARS {
                    if let Err(e) = self
                        .transport
                        .edit_text(chat, msg_id, output, parse_mode)
                        .await
                    {
                        tracing::warn!("failed to edit progress message: {e}");
                    }
                } else {
                    // Too long for an edit: drop the progress message and
                    // send the output in chunks.
                    let _ = self.transport.delete(chat, msg_id).await;
                    let _ = self
                        .transport
                        .send_text(chat, output, parse_mode, None)
                        .await;
                }
            }
            None => {
                let _ = self.transport.send_text(chat, output, parse_mode, None).await;
            }
        }
    }

    async fn deliver_error(&self, chat: i64, progress_msg: Option<i64>, message: &str) {
        match progress_msg {
            Some(msg_id) => {
                let _ = self
                    .transport
                    .edit_text(chat, msg_id, message, ParseMode::Plain)
                    .await;
            }
            None => {
                let _ = self
                    .transport
                    .send_text(chat, message, ParseMode::Plain, None)
                    .await;
            }
        }
    }

    async fn report_error(&self, chat: i64, progress_msg: Option<i64>, message: &str) {
        tracing::error!("{message}");
        self.deliver_error(chat, progress_msg, &format!("⚠️ Error: {message}"))
            .await;
    }

    fn render_reply(
        &self,
        reply: &crate::spec::handler::ReplySpec,
        ctx: &Value,
    ) -> Result<(String, Option<OutMarkup>, ParseMode), String> {
        let text = self.expr.render(&reply.text, ctx).map_err(|e| e.to_string())?;
        let markup = match &reply.markup {
            Some(m) => Some(self.render_markup(m, ctx)?),
            None => None,
        };
        let parse_mode = reply.parse_mode.unwrap_or(self.spec.bot.parse_mode);
        Ok((text, markup, parse_mode))
    }

    fn render_markup(&self, markup: &MarkupSpec, ctx: &Value) -> Result<OutMarkup, String> {
        if let Some(rows) = &markup.keyboard {
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let mut buttons = Vec::with_capacity(row.len());
                for b in row {
                    buttons.push(self.expr.render(b, ctx).map_err(|e| e.to_string())?);
                }
                out.push(buttons);
            }
            return Ok(OutMarkup::Keyboard(out));
        }
        if let Some(rows) = &markup.inline {
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let mut buttons = Vec::with_capacity(row.len());
                for b in row {
                    buttons.push(OutInlineButton {
                        text: self.expr.render(&b.text, ctx).map_err(|e| e.to_string())?,
                        url: render_opt(&self.expr, b.url.as_deref(), ctx)?,
                        callback: render_opt(&self.expr, b.callback.as_deref(), ctx)?,
                    });
                }
                out.push(buttons);
            }
            return Ok(OutMarkup::Inline(out));
        }
        Err("markup defines neither keyboard nor inline".to_string())
    }

    /// Apply context/state effects after a successful handler run.
    async fn apply_effects(&self, handler: &ResolvedHandler, chat: i64, ctx: &Value) {
        if let Some(op) = &handler.spec.context {
            if let Some(v) = &op.set {
                match self.expr.render(v, ctx) {
                    Ok(rendered) => self.state.save_context(chat, Some(rendered)).await,
                    Err(e) => tracing::error!("failed to render context.set: {e}"),
                }
            }
            if op.delete.is_some() {
                self.state.save_context(chat, None).await;
            }
        }
        if let Some(op) = &handler.spec.state {
            // Applied key by key: a failed read must never turn into "delete
            // everything", and a concurrent run must not lose keys it never
            // touched.
            let mut set = BTreeMap::new();
            if let Some(templates) = &op.set {
                for (k, tpl) in templates {
                    match self.expr.render(tpl, ctx) {
                        Ok(v) => {
                            set.insert(k.clone(), v);
                        }
                        Err(e) => tracing::error!("failed to render state.set '{k}': {e}"),
                    }
                }
            }
            let delete: Vec<String> = op.delete.clone().unwrap_or_default();
            if !set.is_empty() || !delete.is_empty() {
                self.state.mutate_state(chat, &set, &delete).await;
            }
        }
    }

    /// `bot.default_reply` for a denied or unmatched update, subject to the
    /// reply guard: a spamming user gets a few replies, then silence.
    async fn send_default_reply(&self, from: &UserRef, chat: i64) {
        let Some(reply) = &self.spec.bot.default_reply else {
            return;
        };
        if !self.reply_allowed(from) {
            tracing::debug!(user = from.id, "unsolicited reply suppressed by the reply guard");
            return;
        }
        let _ = self
            .transport
            .send_text(chat, reply, ParseMode::Plain, None)
            .await;
    }

    /// Built-in `/language`: one inline button per catalog language.
    async fn show_language_choices(&self, chat: i64) {
        let Some(i18n) = &self.spec.bot.i18n else {
            return;
        };
        let rows: Vec<Vec<OutInlineButton>> = i18n
            .languages
            .iter()
            .map(|code| {
                vec![OutInlineButton {
                    text: format!("🌐 {code}"),
                    url: None,
                    callback: Some(format!("lang:{code}")),
                }]
            })
            .collect();
        let _ = self
            .transport
            .send_text(
                chat,
                "🌐 Choose language:",
                ParseMode::Plain,
                Some(&OutMarkup::Inline(rows)),
            )
            .await;
    }

    /// Store the user's language choice (validated against the catalog).
    async fn apply_language_choice(&self, code: &str, chat: i64) {
        let Some(i18n) = &self.spec.bot.i18n else {
            return;
        };
        if !i18n.languages.iter().any(|l| l == code) {
            return; // stale/foreign button
        }
        self.state.save_language(chat, Some(code.to_string())).await;
        let _ = self
            .transport
            .send_text(chat, &format!("🌐 Language: {code}"), ParseMode::Plain, None)
            .await;
    }
}

fn render_opt(expr: &Expr, template: Option<&str>, ctx: &Value) -> Result<Option<String>, String> {
    match template {
        Some(t) => expr.render(t, ctx).map(Some).map_err(|e| e.to_string()),
        None => Ok(None),
    }
}


fn handler_label(h: &ResolvedHandler) -> String {
    h.spec
        .description
        .clone()
        .or_else(|| h.spec.pipeline.clone())
        .unwrap_or_else(|| "<unnamed>".to_string())
}

fn state_map_to_value(state: &BTreeMap<String, String>) -> Value {
    state
        .iter()
        .map(|(k, v)| (k.clone(), Value::String(v.clone())))
        .collect::<serde_json::Map<String, Value>>()
        .into()
}

fn answers_value(answers: &BTreeMap<String, String>) -> Value {
    state_map_to_value(answers)
}
