//! Bot API transport adapter for yambo, built on teloxide.
//!
//! Implements `yambo_core::transport::Transport` over long polling
//! (`getUpdates`), with outgoing chunking and the progress → edit flow.
//! Both modes take an optional outgoing proxy (`bot.proxy`), SOCKS5 included.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use teloxide::prelude::*;
use teloxide::update_listeners::AsUpdateStream;

// StreamExt for the webhook listener bridge.
use futures::StreamExt;
use teloxide::types::{
    CallbackQuery, InlineKeyboardButton, InlineKeyboardButtonKind, InlineKeyboardMarkup,
    KeyboardButton, KeyboardMarkup, MaybeInaccessibleMessage, Message, ParseMode as TgParseMode,
    ReplyMarkup, Update, UpdateKind, User as TgUser,
};
use yambo_core::spec::{ParseMode, WebhookSpec};
use yambo_core::transport::{
    chunk_text, CommandRef, Incoming, OutInlineButton, OutMarkup, Transport, TransportError,
    TransportResult, UserRef, MAX_MESSAGE_CHARS,
};

/// Where incoming updates come from: getUpdates long polling or a webhook
/// server bridged into a channel.
enum Source {
    Polling {
        /// Next getUpdates offset (last seen update id + 1). The std Mutex
        /// guard is never held across an await point.
        offset: Mutex<i32>,
        /// Updates fetched but not handed out yet. `getUpdates` answers
        /// with a whole batch: returning only its first update while the
        /// offset moves past the batch would drop every other one.
        pending: Mutex<VecDeque<Incoming>>,
    },
    Webhook {
        /// tokio Mutex: guards are held across awaits.
        rx: tokio::sync::Mutex<tokio::sync::mpsc::Receiver<Incoming>>,
    },
}

pub struct TeloxideTransport {
    bot: teloxide::Bot,
    source: Source,
}

/// Long-poll wait asked of Telegram (`getUpdates` `timeout`), in seconds.
const POLL_TIMEOUT_SECS: u32 = 50;

/// Slack for the answer to arrive once the long-poll wait expires.
const POLL_ANSWER_SLACK: Duration = Duration::from_secs(15);

/// How long a request may take on the polling client.
///
/// teloxide's default client gives up after 17 s, tuned for its own 10 s
/// long poll. That cuts a 50 s poll short: every `getUpdates` fails with a
/// timeout, the loop retries, and no update is ever delivered. The client
/// timeout has to outlive the long-poll wait — teloxide says so in its own
/// note on `default_reqwest_settings`.
fn polling_request_timeout() -> Duration {
    Duration::from_secs(u64::from(POLL_TIMEOUT_SECS)) + POLL_ANSWER_SLACK
}

impl TeloxideTransport {
    /// Long polling via `getUpdates` (the default mode). `proxy` is the
    /// optional `bot.proxy` URL (http/https/socks5/…).
    pub fn new_polling(token: &str, proxy: Option<&str>) -> Result<Self, TransportError> {
        Self::new_polling_with_api_url(token, proxy, None)
    }

    /// [`Self::new_polling`] against another Bot API server: a local
    /// `telegram-bot-api`, or a stub in tests. `api_url` is the base URL
    /// teloxide extends with `/bot<token>/<method>`.
    pub fn new_polling_with_api_url(
        token: &str,
        proxy: Option<&str>,
        api_url: Option<&str>,
    ) -> Result<Self, TransportError> {
        let mut bot = teloxide::Bot::with_client(
            token,
            build_client(proxy, Some(polling_request_timeout()))?,
        );
        if let Some(raw) = api_url {
            let url = reqwest::Url::parse(raw)
                .map_err(|e| TransportError::new(format!("invalid api url '{raw}': {e}")))?;
            bot = bot.set_api_url(url);
        }
        Ok(TeloxideTransport {
            bot,
            source: Source::Polling {
                offset: Mutex::new(0),
                pending: Mutex::new(VecDeque::new()),
            },
        })
    }

    /// Webhook mode: sets the webhook with Telegram, starts the built-in
    /// axum server on the configured address and bridges updates into a
    /// channel. The server lives for the whole process lifetime. The proxy
    /// applies to the outgoing Bot API calls (`set_webhook`, sends);
    /// Telegram posts updates to the listener directly.
    pub async fn new_webhook(
        token: &str,
        cfg: &WebhookSpec,
        proxy: Option<&str>,
    ) -> Result<Self, TransportError> {
        let bot = teloxide::Bot::with_client(token, build_client(proxy, None)?);
        let url = url::Url::parse(&cfg.url)
            .map_err(|e| TransportError::new(format!("invalid webhook url '{}': {e}", cfg.url)))?;
        let address: std::net::SocketAddr = cfg
            .address
            .parse()
            .map_err(|e| TransportError::new(format!("invalid webhook address '{}': {e}", cfg.address)))?;
        let mut options = teloxide::update_listeners::webhooks::Options::new(address, url);
        if let Some(path) = &cfg.path {
            options.path = path.clone();
        }
        // Validation requires it; refuse to serve an unauthenticated
        // listener even if a caller bypasses validation.
        let Some(token) = &cfg.secret_token else {
            return Err(TransportError::new(
                "webhook secret_token is required: without it anyone who can reach the listener can post updates"
            ));
        };
        options.secret_token = Some(token.clone());
        let listener = teloxide::update_listeners::webhooks::axum(bot.clone(), options)
            .await
            .map_err(|e| TransportError::new(format!("set_webhook failed: {e}")))?;

        // The listener is not dyn-compatible (GAT bound); bridge its stream
        // into a channel owned by the transport.
        let (tx, rx) = tokio::sync::mpsc::channel::<Incoming>(64);
        tokio::spawn(async move {
            let mut listener = Box::pin(listener);
            loop {
                let Some(update) = std::pin::pin!(listener.as_stream()).next().await else {
                    tracing::warn!("webhook listener closed");
                    break;
                };
                let update = match update {
                    Ok(u) => u,
                    Err(e) => match e {}, // Infallible
                };
                if let Some(incoming) = map_update(update) {
                    if tx.send(incoming).await.is_err() {
                        break; // transport dropped
                    }
                }
            }
        });
        tracing::info!("webhook server listening on {}", cfg.address);
        Ok(TeloxideTransport {
            bot,
            source: Source::Webhook { rx: tokio::sync::Mutex::new(rx) },
        })
    }

    fn offset_lock(&self) -> std::sync::MutexGuard<'_, i32> {
        let Source::Polling { offset, .. } = &self.source else {
            unreachable!("offset_lock is only called in polling mode");
        };
        offset.lock().expect("offset lock poisoned")
    }

    /// getUpdates loop: the next update id to fetch is the last id + 1.
    /// The std Mutex guards are never held across an await point.
    async fn next_polling_update(&self) -> Option<Incoming> {
        loop {
            if let Some(incoming) = self.take_pending() {
                return Some(incoming);
            }
            let offset = *self.offset_lock();
            let poll = self.bot.get_updates().offset(offset);
            match poll.timeout(POLL_TIMEOUT_SECS).send().await {
                Ok(updates) => self.absorb_batch(updates),
                Err(e) if is_auth_error(&e) => {
                    // A rejected token never recovers: stop instead of
                    // spinning forever on a broken credential.
                    tracing::error!("get_updates rejected the bot token: {e}; shutting down");
                    return None;
                }
                Err(e) => {
                    tracing::warn!("get_updates failed: {}; retrying in 3s", describe(&e));
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
            }
        }
    }

    fn take_pending(&self) -> Option<Incoming> {
        let Source::Polling { pending, .. } = &self.source else {
            return None;
        };
        pending.lock().expect("pending lock poisoned").pop_front()
    }

    /// Queue every mappable update of a fetched batch and move the offset
    /// past it.
    fn absorb_batch(&self, updates: Vec<Update>) {
        let Source::Polling { offset, pending } = &self.source else {
            return;
        };
        let mut pending = pending.lock().expect("pending lock poisoned");
        if let Some(next) = queue_batch(updates, |u| u.id.0 as i32, map_update, &mut pending) {
            *offset.lock().expect("offset lock poisoned") = next;
        }
    }
}

#[async_trait]
impl Transport for TeloxideTransport {
    async fn next_update(&self) -> Option<Incoming> {
        match &self.source {
            Source::Polling { .. } => self.next_polling_update().await,
            Source::Webhook { rx } => {
                let mut guard = rx.lock().await;
                guard.recv().await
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
        let chunks = chunk_text(text, MAX_MESSAGE_CHARS);
        let pm = to_tg_parse_mode(parse_mode);
        let rm = match markup {
            Some(m) => Some(to_reply_markup(m)?),
            None => None,
        };
        let last = chunks.len().saturating_sub(1);
        let mut ids = Vec::with_capacity(chunks.len());
        for (i, chunk) in chunks.iter().enumerate() {
            // The keyboard belongs to the last chunk only: repeating it under
            // every chunk of a long answer duplicates the buttons.
            let chunk_markup = if i == last { rm.as_ref() } else { None };
            let mut req = self.bot.send_message(teloxide::types::ChatId(chat), chunk);
            if let Some(pm) = &pm {
                req = req.parse_mode(pm.clone());
            }
            if let Some(rm) = chunk_markup {
                req = req.reply_markup(rm.clone());
            }
            match req.send().await {
                Ok(sent) => ids.push(sent.id.0 as i64),
                Err(e) if pm.is_some() && is_parse_error(&e) => {
                    // Broken markup (a chunk split an entity, or a template
                    // forgot to escape): resend as plain text instead of
                    // losing the reply.
                    tracing::warn!(chat, "telegram rejected the markup; resending as plain text: {e}");
                    let mut plain = self.bot.send_message(teloxide::types::ChatId(chat), chunk);
                    if let Some(rm) = chunk_markup {
                        plain = plain.reply_markup(rm.clone());
                    }
                    match plain.send().await {
                        Ok(sent) => ids.push(sent.id.0 as i64),
                        Err(e2) => return Err(to_transport_error(e2)),
                    }
                }
                Err(e) => return Err(to_transport_error(e)),
            }
        }
        Ok(ids)
    }

    async fn edit_text(
        &self,
        chat: i64,
        msg_id: i64,
        text: &str,
        parse_mode: ParseMode,
    ) -> TransportResult<()> {
        let mut req = self
            .bot
            .edit_message_text(teloxide::types::ChatId(chat), teloxide::types::MessageId(msg_id as i32), text);
        if let Some(pm) = to_tg_parse_mode(parse_mode) {
            req = req.parse_mode(pm);
        }
        match req.send().await {
            Ok(_) => Ok(()),
            // Editing a progress message to identical text is not an error.
            Err(teloxide::RequestError::Api(teloxide::ApiError::MessageNotModified)) => Ok(()),
            Err(e) if to_tg_parse_mode(parse_mode).is_some() && is_parse_error(&e) => {
                tracing::warn!(chat, "telegram rejected the markup; editing as plain text: {e}");
                self.bot
                    .edit_message_text(
                        teloxide::types::ChatId(chat),
                        teloxide::types::MessageId(msg_id as i32),
                        text,
                    )
                    .send()
                    .await
                    .map(|_| ())
                    .map_err(to_transport_error)
            }
            Err(e) => Err(to_transport_error(e)),
        }
    }

    async fn send_document(
        &self,
        chat: i64,
        name: &str,
        bytes: Vec<u8>,
    ) -> TransportResult<Vec<i64>> {
        let input = teloxide::types::InputFile::memory(bytes).file_name(name.to_string());
        let sent = self
            .bot
            .send_document(teloxide::types::ChatId(chat), input)
            .send()
            .await
            .map_err(to_transport_error)?;
        Ok(vec![sent.id.0 as i64])
    }

    async fn answer_callback(
        &self,
        callback_id: &str,
        text: Option<&str>,
        alert: bool,
    ) -> TransportResult<()> {
        let mut req = self.bot.answer_callback_query(callback_id);
        if let Some(t) = text {
            req = req.text(t).show_alert(alert);
        }
        req.send().await.map(|_| ()).map_err(to_transport_error)
    }

    async fn delete(&self, chat: i64, msg_id: i64) -> TransportResult<()> {
        self.bot
            .delete_message(teloxide::types::ChatId(chat), teloxide::types::MessageId(msg_id as i32))
            .send()
            .await
            .map(|_| ())
            .map_err(to_transport_error)
    }
}

/// Proxy schemes reqwest can dial; SOCKS needs its `socks` feature, which
/// this crate enables.
const PROXY_SCHEMES: [&str; 6] = ["http", "https", "socks4", "socks4a", "socks5", "socks5h"];

/// The Telegram HTTP client: teloxide's default settings (5 s connect
/// timeout, `tcp_nodelay`) plus an optional proxy and an optional total
/// request timeout. `request_timeout` replaces teloxide's 17 s default;
/// polling needs that, see [`polling_request_timeout`]. An explicit proxy
/// replaces the client's environment proxy (`HTTPS_PROXY` / `ALL_PROXY`).
fn build_client(
    proxy: Option<&str>,
    request_timeout: Option<Duration>,
) -> TransportResult<reqwest::Client> {
    let mut builder = teloxide::net::default_reqwest_settings();
    if let Some(timeout) = request_timeout {
        builder = builder.timeout(timeout);
    }
    if let Some(raw) = proxy {
        // `Proxy::all` only parses the URL: an unknown scheme would surface
        // later, on the first request. Reject it here instead.
        let url = reqwest::Url::parse(raw)
            .map_err(|e| TransportError::new(format!("invalid proxy '{raw}': {e}")))?;
        if !PROXY_SCHEMES.contains(&url.scheme()) {
            return Err(TransportError::new(format!(
                "invalid proxy '{raw}': unsupported scheme '{}' (use one of: {})",
                url.scheme(),
                PROXY_SCHEMES.join(", ")
            )));
        }
        if url.host_str().is_none_or(|h| h.is_empty()) {
            return Err(TransportError::new(format!("invalid proxy '{raw}': no host")));
        }
        let proxy = reqwest::Proxy::all(url)
            .map_err(|e| TransportError::new(format!("invalid proxy '{raw}': {e}")))?;
        builder = builder.proxy(proxy);
    }
    builder
        .build()
        .map_err(|e| TransportError::new(format!("building the Telegram HTTP client failed: {e}")))
}

/// Map a teloxide error, preserving Telegram's flood-control wait so the
/// pacing layer can retry instead of dropping the message.
fn to_transport_error(e: teloxide::RequestError) -> TransportError {
    match e {
        teloxide::RequestError::RetryAfter(secs) => TransportError::rate_limited(
            format!("flood control: retry after {}s", secs.seconds()),
            secs.duration(),
        ),
        other => TransportError::new(describe(&other)),
    }
}

/// The error with its causes appended.
///
/// teloxide prints a network failure as reqwest's top line only — "A
/// network error: error sending request for url (…)" — which hides whether
/// the request timed out, the proxy refused the connection or TLS failed.
/// A cause the message already ends with is not repeated: teloxide's own
/// line quotes the first one.
fn describe(e: &teloxide::RequestError) -> String {
    let mut out = e.to_string();
    let mut cause = std::error::Error::source(e);
    while let Some(err) = cause {
        let text = err.to_string();
        if !out.ends_with(&text) {
            out.push_str(": ");
            out.push_str(&text);
        }
        cause = std::error::Error::source(err);
    }
    out
}

/// Telegram rejected the message markup ("can't parse entities").
fn is_parse_error(e: &teloxide::RequestError) -> bool {
    matches!(
        e,
        teloxide::RequestError::Api(teloxide::ApiError::CantParseEntities(_))
    )
}

/// The bot token is invalid: polling can never succeed.
fn is_auth_error(e: &teloxide::RequestError) -> bool {
    matches!(
        e,
        teloxide::RequestError::Api(teloxide::ApiError::InvalidToken)
    )
}

/// Queue every mappable update of a fetched batch and return the next
/// getUpdates offset. Generic over the batch element so the batch handling
/// stays testable without a live Bot API: handing out only the first update
/// while advancing the offset past the batch would drop every other one.
fn queue_batch<T>(
    batch: Vec<T>,
    last_id: impl Fn(&T) -> i32,
    map: impl Fn(T) -> Option<Incoming>,
    pending: &mut VecDeque<Incoming>,
) -> Option<i32> {
    let next = batch.last().map(|last| last_id(last) + 1);
    for item in batch {
        if let Some(incoming) = map(item) {
            pending.push_back(incoming);
        }
    }
    next
}

fn map_update(update: Update) -> Option<Incoming> {
    match update.kind {
        UpdateKind::Message(m) => map_message(m),
        UpdateKind::CallbackQuery(q) => map_callback(q),
        UpdateKind::Error(err) => {
            tracing::error!(%err, "telegram reported an update error");
            None
        }
        _ => None,
    }
}

fn map_message(m: Message) -> Option<Incoming> {
    let text = m.text()?.to_string();
    let from = m.from.as_ref().map(user_ref)?;
    let chat = m.chat.id.0;
    let command = parse_command(&text);
    Some(Incoming::Message { text, command, from, chat })
}

fn map_callback(q: CallbackQuery) -> Option<Incoming> {
    let data = q.data?.clone();
    let from = user_ref(&q.from);
    let (chat, msg_id) = match q.message.as_ref()? {
        MaybeInaccessibleMessage::Regular(m) => (m.chat.id.0, m.id.0 as i64),
        MaybeInaccessibleMessage::Inaccessible(im) => (im.chat.id.0, im.message_id.0 as i64),
    };
    Some(Incoming::Callback {
        data,
        callback_id: q.id.clone(),
        msg_id,
        from,
        chat,
    })
}

fn user_ref(u: &TgUser) -> UserRef {
    UserRef {
        id: u.id.0 as i64,
        username: u.username.clone(),
        first_name: Some(u.first_name.clone()),
        language_code: u.language_code.clone(),
    }
}

fn parse_command(text: &str) -> Option<CommandRef> {
    let trimmed = text.trim_start();
    if !trimmed.starts_with('/') {
        return None;
    }
    let end = trimmed.find(char::is_whitespace).unwrap_or(trimmed.len());
    let word = &trimmed[1..end];
    if word.is_empty() {
        return None;
    }
    // Commands may carry an @botname suffix in groups.
    let name = word.split('@').next().unwrap_or(word).to_lowercase();
    if name.is_empty() {
        return None;
    }
    let args = trimmed[end..].trim().to_string();
    Some(CommandRef { name, args })
}

// Legacy Markdown stays the documented default (see docs/architecture.md,
// Locked design decisions); MarkdownV2 is opt-in per spec.
fn to_tg_parse_mode(mode: ParseMode) -> Option<TgParseMode> {
    match mode {
        #[allow(deprecated)]
        ParseMode::Markdown => Some(TgParseMode::Markdown),
        #[allow(deprecated)]
        ParseMode::MarkdownV2 => Some(TgParseMode::MarkdownV2),
        ParseMode::Html => Some(TgParseMode::Html),
        ParseMode::Plain => None,
    }
}

fn to_reply_markup(markup: &OutMarkup) -> TransportResult<ReplyMarkup> {
    match markup {
        OutMarkup::Keyboard(rows) => {
            let rows = rows
                .iter()
                .map(|row| row.iter().map(KeyboardButton::new).collect::<Vec<_>>())
                .collect::<Vec<_>>();
            Ok(ReplyMarkup::Keyboard(KeyboardMarkup::new(rows)))
        }
        OutMarkup::Inline(rows) => {
            let mut out_rows = Vec::with_capacity(rows.len());
            for row in rows {
                let mut out = Vec::with_capacity(row.len());
                for b in row {
                    out.push(to_inline_button(b)?);
                }
                out_rows.push(out);
            }
            Ok(ReplyMarkup::InlineKeyboard(InlineKeyboardMarkup::new(out_rows)))
        }
    }
}

fn to_inline_button(b: &OutInlineButton) -> TransportResult<InlineKeyboardButton> {
    let kind = match (&b.url, &b.callback) {
        (Some(u), _) => InlineKeyboardButtonKind::Url(
            url::Url::parse(u)
                .map_err(|e| TransportError::new(format!("invalid button url '{u}': {e}")))?,
        ),
        (_, Some(c)) => InlineKeyboardButtonKind::CallbackData(c.clone()),
        _ => InlineKeyboardButtonKind::CallbackData(String::new()),
    };
    Ok(InlineKeyboardButton::new(b.text.clone(), kind))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_commands() {
        let c = parse_command("/report").unwrap();
        assert_eq!(c.name, "report");
        assert_eq!(c.args, "");

        let c = parse_command("/report 2024-01-01 to 2024-02-01").unwrap();
        assert_eq!(c.name, "report");
        assert_eq!(c.args, "2024-01-01 to 2024-02-01");

        let c = parse_command("/Report@MyBot").unwrap();
        assert_eq!(c.name, "report");

        assert!(parse_command("hello").is_none());
        assert!(parse_command("/").is_none());
        assert!(parse_command("").is_none());
    }

    fn incoming(id: i32) -> Incoming {
        Incoming::Message {
            text: format!("m{id}"),
            command: None,
            from: UserRef {
                id: 1,
                username: None,
                first_name: None,
                language_code: None,
            },
            chat: 7,
        }
    }

    #[test]
    fn a_whole_batch_is_queued() {
        let mut pending = VecDeque::new();
        let next = queue_batch(
            vec![1, 2, 3],
            |id| *id,
            |id| Some(incoming(id)),
            &mut pending,
        );
        assert_eq!(next, Some(4), "the offset moves past the whole batch");
        assert_eq!(pending.len(), 3, "no update of the batch may be dropped");
        let texts: Vec<String> = pending
            .iter()
            .map(|i| match i {
                Incoming::Message { text, .. } => text.clone(),
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(texts, vec!["m1", "m2", "m3"], "order is preserved");
    }

    #[tokio::test]
    async fn a_webhook_without_a_secret_token_is_refused() {
        // Regression: the listener compared "no header" against "no
        // expected value" and accepted anything anyone posted.
        let cfg = WebhookSpec {
            url: "https://example.com/hook".to_string(),
            address: "127.0.0.1:8080".to_string(),
            path: None,
            secret_token: None,
        };
        let err = TeloxideTransport::new_webhook("123456:token", &cfg, None)
            .await
            .err()
            .expect("an unauthenticated listener must not start");
        assert!(
            err.message.contains("secret_token"),
            "unexpected error: {}",
            err.message
        );
    }

    #[test]
    fn unmappable_updates_are_skipped_but_still_advance_the_offset() {
        let mut pending = VecDeque::new();
        let next = queue_batch(
            vec![10, 11, 12],
            |id| *id,
            |id| (id % 2 == 0).then(|| incoming(id)),
            &mut pending,
        );
        assert_eq!(next, Some(13));
        assert_eq!(pending.len(), 2, "odd ids map to nothing");
    }

    #[test]
    fn proxy_urls_are_accepted_and_unknown_schemes_rejected() {
        // Building a client does no I/O: the URL is only parsed.
        assert!(build_client(None, None).is_ok());
        for url in [
            "socks5://127.0.0.1:1080",
            "socks5://user:pass@127.0.0.1:1080",
            "socks5h://127.0.0.1:1080",
            "http://127.0.0.1:3128",
            "https://127.0.0.1:3128",
        ] {
            assert!(
                build_client(Some(url), Some(polling_request_timeout())).is_ok(),
                "{url} should be accepted"
            );
        }
        let err = build_client(Some("ftp://127.0.0.1:21"), None).unwrap_err();
        assert!(
            err.message.contains("invalid proxy") && err.message.contains("unsupported scheme"),
            "unexpected error: {}",
            err.message
        );
        assert!(build_client(Some("socks5://"), None).is_err());
        assert!(build_client(Some("127.0.0.1:1080"), None).is_err());
        assert!(TeloxideTransport::new_polling("123456:token", Some("ftp://127.0.0.1:21")).is_err());
    }

    #[test]
    fn the_polling_client_outlives_the_long_poll_wait() {
        // teloxide's default client gives up after 17 s, so a 50 s poll would
        // never come back; tests/long_poll.rs shows what that looks like
        // against a Bot API stub.
        let timeout = polling_request_timeout();
        assert!(timeout > Duration::from_secs(u64::from(POLL_TIMEOUT_SECS)));
        assert!(
            timeout > Duration::from_secs(17),
            "teloxide's default cuts the poll short"
        );
    }

    #[tokio::test]
    async fn the_cause_of_a_network_error_is_not_hidden() {
        // Nothing listens on port 1: the connection is refused at once.
        let refused = reqwest::Client::new()
            .get("http://127.0.0.1:1/")
            .send()
            .await
            .expect_err("nothing listens on port 1");
        let err = teloxide::RequestError::from(refused);
        let described = describe(&err);
        assert!(
            described.contains("connect"),
            "the cause is missing from the message: {described}"
        );
    }

    #[tokio::test]
    async fn a_timeout_is_reported_with_its_cause() {
        // A peer that accepts the connection and never answers: the request
        // runs into the client timeout. This is what a cut-off long poll
        // looked like in the log before `describe`.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("address");
        tokio::spawn(async move {
            // Hold the accepted socket: dropping it would close the
            // connection and the client would report that, not a timeout.
            let socket = listener.accept().await.expect("accept");
            tokio::time::sleep(Duration::from_secs(30)).await;
            drop(socket);
        });

        let client = build_client(None, Some(Duration::from_millis(500))).expect("client");
        let timed_out = client
            .get(format!("http://{addr}/"))
            .send()
            .await
            .expect_err("the request must time out");
        let err = teloxide::RequestError::from(timed_out);
        let described = describe(&err);
        assert!(
            described.contains("timed out"),
            "the timeout is not visible in the message: {described}"
        );
    }
}
