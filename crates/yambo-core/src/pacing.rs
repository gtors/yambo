//! Outbound pacing and flood-control handling.
//!
//! [`PacedTransport`] wraps any [`Transport`] and keeps the bot inside
//! Telegram's published send limits: about one message per second per chat
//! and ~30 messages per second across all chats. Going over makes the Bot
//! API answer `429` with a `retry_after`, and a rejected send is a silently
//! lost reply — so the wrapper spaces calls instead of dropping them.
//!
//! - Every outbound call reserves a global slot (and, for chat-scoped calls,
//!   a per-chat slot) and sleeps until it arrives. The reservation happens
//!   under a short lock; the sleep never holds it.
//! - A flood-control rejection (`TransportError::retry_after`) is retried
//!   after the requested wait, up to `retries` times. Waits longer than
//!   [`MAX_RETRY_WAIT`] are not retried: blocking a task for minutes is
//!   worse than losing one message.
//! - Long texts are chunked here, so the chunks of one reply are paced
//!   individually instead of going out as a burst.
//! - `send_document` is paced but never retried: the trait consumes the
//!   bytes, so a retry would have nothing to send.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;

use crate::spec::{OutboundSpec, ParseMode};
use crate::transport::{
    chunk_text, Incoming, OutMarkup, Transport, TransportResult, MAX_MESSAGE_CHARS,
};

/// Longest `retry_after` the wrapper waits for. Telegram can ask for
/// minutes (a chat that is being flooded); the send is dropped instead.
pub const MAX_RETRY_WAIT: Duration = Duration::from_secs(30);

/// Per-chat slots are pruned once the map grows past this many entries.
const CHAT_PRUNE_THRESHOLD: usize = 4096;

struct PaceState {
    /// Next free global slot.
    next_global: Instant,
    /// chat id → next free slot for that chat.
    chats: HashMap<i64, Instant>,
}

/// A [`Transport`] decorator that paces outbound calls and retries
/// flood-control rejections.
pub struct PacedTransport {
    inner: Arc<dyn Transport>,
    per_chat: Duration,
    /// Spacing between two global slots; `None` = no global cap.
    global_interval: Option<Duration>,
    retries: u32,
    state: Mutex<PaceState>,
}

impl PacedTransport {
    /// Wrap `inner`. `None` uses [`OutboundSpec::default`] (Telegram's
    /// published limits).
    pub fn new(inner: Arc<dyn Transport>, spec: Option<&OutboundSpec>) -> Self {
        let cfg = spec.cloned().unwrap_or_default();
        let global_interval =
            (cfg.global_max > 0).then(|| Duration::from_secs(1) / cfg.global_max);
        PacedTransport {
            inner,
            per_chat: cfg.per_chat.0,
            global_interval,
            retries: cfg.retries,
            state: Mutex::new(PaceState {
                next_global: Instant::now(),
                chats: HashMap::new(),
            }),
        }
    }

    /// Reserve the next slot and sleep until it arrives. `chat: None`
    /// applies the global gate only (callback answers have no chat pacing).
    async fn gate(&self, chat: Option<i64>) {
        let now = Instant::now();
        let mut at = now;
        {
            let mut state = self.state.lock().expect("pacing lock poisoned");
            if let Some(interval) = self.global_interval {
                let slot = state.next_global.max(now);
                state.next_global = slot + interval;
                at = at.max(slot);
            }
            if let Some(chat) = chat {
                if !self.per_chat.is_zero() {
                    let slot = state.chats.get(&chat).copied().unwrap_or(now).max(now);
                    state.chats.insert(chat, slot + self.per_chat);
                    at = at.max(slot);
                    if state.chats.len() > CHAT_PRUNE_THRESHOLD {
                        // A slot in the past is the same as no entry at all:
                        // a fresh reservation starts at `now`.
                        state.chats.retain(|_, next| *next > now);
                    }
                }
            }
        }
        if at > now {
            tokio::time::sleep(at - now).await;
        }
    }
}

/// One paced call: gate, run, retry flood-control rejections. The call
/// expression is re-evaluated per attempt, so borrowed arguments stay valid.
macro_rules! paced_call {
    ($self:expr, $what:expr, $chat:expr, $call:expr) => {{
        let mut tries: u32 = 0;
        loop {
            $self.gate($chat).await;
            match $call.await {
                Ok(value) => break Ok(value),
                Err(e) => {
                    let Some(wait) = e.retry_after else {
                        break Err(e);
                    };
                    if tries >= $self.retries || wait > MAX_RETRY_WAIT {
                        tracing::warn!(what = $what, tries, ?wait, "flood control: giving up");
                        break Err(e);
                    }
                    tries += 1;
                    tracing::warn!(
                        what = $what,
                        tries,
                        ?wait,
                        "flood control: waiting and retrying"
                    );
                    tokio::time::sleep(wait).await;
                }
            }
        }
    }};
}

#[async_trait]
impl Transport for PacedTransport {
    async fn next_update(&self) -> Option<Incoming> {
        // Incoming updates are not paced.
        self.inner.next_update().await
    }

    async fn send_text(
        &self,
        chat: i64,
        text: &str,
        parse_mode: ParseMode,
        markup: Option<&OutMarkup>,
    ) -> TransportResult<Vec<i64>> {
        let mut ids = Vec::new();
        let chunks = chunk_text(text, MAX_MESSAGE_CHARS);
        let last = chunks.len().saturating_sub(1);
        for (i, chunk) in chunks.into_iter().enumerate() {
            // Buttons belong to the end of a reply: a chunked answer would
            // otherwise repeat the same keyboard under every message.
            let chunk_markup = if i == last { markup } else { None };
            let sent = paced_call!(
                self,
                "send_text",
                Some(chat),
                self.inner.send_text(chat, &chunk, parse_mode, chunk_markup)
            )?;
            ids.extend(sent);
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
        paced_call!(
            self,
            "edit_text",
            Some(chat),
            self.inner.edit_text(chat, msg_id, text, parse_mode)
        )
    }

    async fn send_document(
        &self,
        chat: i64,
        name: &str,
        bytes: Vec<u8>,
    ) -> TransportResult<Vec<i64>> {
        // Paced but never retried: `bytes` is consumed by the inner call.
        self.gate(Some(chat)).await;
        self.inner.send_document(chat, name, bytes).await
    }

    async fn answer_callback(
        &self,
        callback_id: &str,
        text: Option<&str>,
        alert: bool,
    ) -> TransportResult<()> {
        paced_call!(
            self,
            "answer_callback",
            None,
            self.inner.answer_callback(callback_id, text, alert)
        )
    }

    async fn delete(&self, chat: i64, msg_id: i64) -> TransportResult<()> {
        paced_call!(self, "delete", Some(chat), self.inner.delete(chat, msg_id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::spec::de::HumanDuration;
    use crate::transport::TransportError;

    /// Records call instants and can reject the next N calls with a 429.
    #[derive(Default)]
    struct Recorder {
        calls: Mutex<Vec<(Instant, i64)>>,
        /// Whether each send_text call carried markup.
        markups: Mutex<Vec<bool>>,
        failures: AtomicUsize,
        retry_after: Mutex<Duration>,
    }

    impl Recorder {
        fn record(&self, chat: i64) -> TransportResult<()> {
            self.calls.lock().unwrap().push((Instant::now(), chat));
            if self.failures.load(Ordering::SeqCst) > 0 {
                self.failures.fetch_sub(1, Ordering::SeqCst);
                let wait = *self.retry_after.lock().unwrap();
                return Err(TransportError::rate_limited("429 Too Many Requests", wait));
            }
            Ok(())
        }

        fn calls(&self) -> Vec<(Instant, i64)> {
            self.calls.lock().unwrap().clone()
        }

        fn markups(&self) -> Vec<bool> {
            self.markups.lock().unwrap().clone()
        }

        fn reject_next(&self, n: usize, wait: Duration) {
            self.failures.store(n, Ordering::SeqCst);
            *self.retry_after.lock().unwrap() = wait;
        }
    }

    #[async_trait]
    impl Transport for Recorder {
        async fn next_update(&self) -> Option<Incoming> {
            None
        }

        async fn send_text(
            &self,
            chat: i64,
            _text: &str,
            _parse_mode: ParseMode,
            markup: Option<&OutMarkup>,
        ) -> TransportResult<Vec<i64>> {
            self.markups.lock().unwrap().push(markup.is_some());
            self.record(chat)?;
            Ok(vec![1])
        }

        async fn edit_text(
            &self,
            chat: i64,
            _msg_id: i64,
            _text: &str,
            _parse_mode: ParseMode,
        ) -> TransportResult<()> {
            self.record(chat)
        }

        async fn send_document(
            &self,
            chat: i64,
            _name: &str,
            _bytes: Vec<u8>,
        ) -> TransportResult<Vec<i64>> {
            self.record(chat)?;
            Ok(vec![1])
        }

        async fn answer_callback(
            &self,
            _callback_id: &str,
            _text: Option<&str>,
            _alert: bool,
        ) -> TransportResult<()> {
            self.record(-1)
        }

        async fn delete(&self, chat: i64, _msg_id: i64) -> TransportResult<()> {
            self.record(chat)
        }
    }

    fn spec(per_chat: Duration, global_max: u32, retries: u32) -> OutboundSpec {
        OutboundSpec {
            per_chat: HumanDuration::new(per_chat),
            global_max,
            retries,
        }
    }

    #[tokio::test]
    async fn same_chat_sends_are_spaced() {
        let rec = Arc::new(Recorder::default());
        let paced = PacedTransport::new(
            rec.clone(),
            Some(&spec(Duration::from_millis(40), 0, 0)),
        );
        for _ in 0..3 {
            paced.send_text(7, "hi", ParseMode::Plain, None).await.unwrap();
        }
        let calls = rec.calls();
        assert_eq!(calls.len(), 3);
        for pair in calls.windows(2) {
            assert!(
                pair[1].0.duration_since(pair[0].0) >= Duration::from_millis(35),
                "sends to one chat must be spaced: {pair:?}"
            );
        }
    }

    #[tokio::test]
    async fn per_chat_spacing_does_not_apply_across_chats() {
        let rec = Arc::new(Recorder::default());
        let paced = PacedTransport::new(
            rec.clone(),
            Some(&spec(Duration::from_secs(5), 0, 0)),
        );
        let start = Instant::now();
        for chat in 1..=3 {
            paced.send_text(chat, "hi", ParseMode::Plain, None).await.unwrap();
        }
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "different chats must not wait for each other"
        );
        assert_eq!(rec.calls().len(), 3);
    }

    #[tokio::test]
    async fn global_cap_spaces_calls_across_chats() {
        let rec = Arc::new(Recorder::default());
        // 20 messages per second → 50ms apart.
        let paced = PacedTransport::new(rec.clone(), Some(&spec(Duration::ZERO, 20, 0)));
        for chat in 1..=3 {
            paced.send_text(chat, "hi", ParseMode::Plain, None).await.unwrap();
        }
        let calls = rec.calls();
        for pair in calls.windows(2) {
            assert!(
                pair[1].0.duration_since(pair[0].0) >= Duration::from_millis(40),
                "the global cap must space calls across chats: {pair:?}"
            );
        }
    }

    #[tokio::test]
    async fn flood_control_is_retried_after_the_requested_wait() {
        let rec = Arc::new(Recorder::default());
        rec.reject_next(1, Duration::from_millis(60));
        let paced = PacedTransport::new(rec.clone(), Some(&spec(Duration::ZERO, 0, 3)));
        let start = Instant::now();
        paced.send_text(1, "hi", ParseMode::Plain, None).await.unwrap();
        assert!(
            start.elapsed() >= Duration::from_millis(55),
            "retry_after must be honored"
        );
        assert_eq!(rec.calls().len(), 2, "one rejected attempt plus one retry");
    }

    #[tokio::test]
    async fn retries_are_bounded() {
        let rec = Arc::new(Recorder::default());
        rec.reject_next(10, Duration::from_millis(5));
        let paced = PacedTransport::new(rec.clone(), Some(&spec(Duration::ZERO, 0, 2)));
        let err = paced
            .send_text(1, "hi", ParseMode::Plain, None)
            .await
            .unwrap_err();
        assert!(err.retry_after.is_some());
        assert_eq!(rec.calls().len(), 3, "first attempt plus two retries");
    }

    #[tokio::test]
    async fn long_waits_are_not_retried() {
        let rec = Arc::new(Recorder::default());
        rec.reject_next(1, MAX_RETRY_WAIT + Duration::from_secs(1));
        let paced = PacedTransport::new(rec.clone(), Some(&spec(Duration::ZERO, 0, 3)));
        let start = Instant::now();
        assert!(
            paced
                .send_text(1, "hi", ParseMode::Plain, None)
                .await
                .is_err()
        );
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "a long retry_after must not block the task"
        );
        assert_eq!(rec.calls().len(), 1);
    }

    #[tokio::test]
    async fn buttons_go_out_with_the_last_chunk_only() {
        let rec = Arc::new(Recorder::default());
        let paced = PacedTransport::new(rec.clone(), Some(&spec(Duration::ZERO, 0, 0)));
        let markup = OutMarkup::Keyboard(vec![vec!["Yes".to_string()]]);
        let text = "x".repeat(MAX_MESSAGE_CHARS * 2 + 10);
        paced
            .send_text(1, &text, ParseMode::Plain, Some(&markup))
            .await
            .unwrap();
        let markups = rec.markups();
        assert_eq!(markups, vec![false, false, true], "only the last chunk carries the keyboard");
        // A short reply is a single chunk and keeps its buttons.
        paced
            .send_text(1, "short", ParseMode::Plain, Some(&markup))
            .await
            .unwrap();
        assert_eq!(rec.markups().last(), Some(&true));
    }

    #[tokio::test]
    async fn chunks_of_one_reply_are_paced() {
        let rec = Arc::new(Recorder::default());
        let paced = PacedTransport::new(
            rec.clone(),
            Some(&spec(Duration::from_millis(30), 0, 0)),
        );
        let text = "x".repeat(MAX_MESSAGE_CHARS * 2 + 10);
        paced.send_text(1, &text, ParseMode::Plain, None).await.unwrap();
        let calls = rec.calls();
        assert_eq!(calls.len(), 3, "one inner send per chunk");
        for pair in calls.windows(2) {
            assert!(
                pair[1].0.duration_since(pair[0].0) >= Duration::from_millis(25),
                "chunks must be paced individually: {pair:?}"
            );
        }
    }

    #[tokio::test]
    async fn documents_are_paced_but_not_retried() {
        let rec = Arc::new(Recorder::default());
        rec.reject_next(1, Duration::from_millis(10));
        let paced = PacedTransport::new(rec.clone(), Some(&spec(Duration::ZERO, 0, 3)));
        assert!(
            paced
                .send_document(1, "f.txt", b"x".to_vec())
                .await
                .is_err()
        );
        assert_eq!(rec.calls().len(), 1, "consumed bytes cannot be retried");
    }

    #[tokio::test]
    async fn idle_chat_slots_are_pruned() {
        let rec = Arc::new(Recorder::default());
        let paced = PacedTransport::new(
            rec.clone(),
            Some(&spec(Duration::from_nanos(1), 0, 0)),
        );
        for chat in 0..(CHAT_PRUNE_THRESHOLD as i64 + 10) {
            paced.gate(Some(chat)).await;
        }
        let kept = paced.state.lock().unwrap().chats.len();
        assert!(
            kept <= CHAT_PRUNE_THRESHOLD,
            "idle per-chat slots must be pruned, kept {kept}"
        );
    }
}
