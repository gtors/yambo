//! Transport abstraction: the entire Telegram surface the core sees.
//! Concrete adapters (Bot API / teloxide, later MTProto / ferogram) live in
//! their own crates and implement this trait.

use std::time::Duration;

use async_trait::async_trait;

use crate::spec::ParseMode;

/// A failed outbound call. `retry_after` is set only for flood-control
/// rejections (Telegram's `429` / `retry_after`); `pacing::PacedTransport`
/// waits that long and retries, every other error is returned as is.
#[derive(Debug, Clone, thiserror::Error)]
#[error("telegram transport error: {message}")]
pub struct TransportError {
    pub message: String,
    pub retry_after: Option<Duration>,
}

impl TransportError {
    pub fn new(message: impl Into<String>) -> Self {
        TransportError { message: message.into(), retry_after: None }
    }

    /// A flood-control rejection: the call may be repeated after
    /// `retry_after`.
    pub fn rate_limited(message: impl Into<String>, retry_after: Duration) -> Self {
        TransportError { message: message.into(), retry_after: Some(retry_after) }
    }
}

impl From<String> for TransportError {
    fn from(message: String) -> Self {
        TransportError::new(message)
    }
}

pub type TransportResult<T> = Result<T, TransportError>;

/// A Telegram user reduced to what handlers need.
#[derive(Debug, Clone)]
pub struct UserRef {
    pub id: i64,
    pub username: Option<String>,
    pub first_name: Option<String>,
    /// Telegram `language_code` (BCP-47-ish, e.g. `en-US`); may be absent.
    pub language_code: Option<String>,
}

/// Parsed `/command args` from a message.
#[derive(Debug, Clone)]
pub struct CommandRef {
    /// Lowercased command word without the leading `/` and any `@bot` suffix.
    pub name: String,
    /// Everything after the command word.
    pub args: String,
}

/// Outgoing keyboard markup.
#[derive(Debug, Clone)]
pub enum OutMarkup {
    /// Reply keyboard rows of plain button texts.
    Keyboard(Vec<Vec<String>>),
    /// Inline keyboard rows of buttons.
    Inline(Vec<Vec<OutInlineButton>>),
}

#[derive(Debug, Clone)]
pub struct OutInlineButton {
    pub text: String,
    pub url: Option<String>,
    pub callback: Option<String>,
}

/// Incoming update reduced to what the dispatcher needs.
#[derive(Debug, Clone)]
pub enum Incoming {
    Message {
        text: String,
        command: Option<CommandRef>,
        from: UserRef,
        chat: i64,
    },
    Callback {
        data: String,
        callback_id: String,
        msg_id: i64,
        from: UserRef,
        chat: i64,
    },
}

#[async_trait]
pub trait Transport: Send + Sync {
    /// Poll the next update. Returns None when the transport is shutting
    /// down; the runtime then exits its loop.
    async fn next_update(&self) -> Option<Incoming>;

    /// Send text. Long texts are chunked by the adapter. Returns the ids of
    /// all sent messages.
    async fn send_text(
        &self,
        chat: i64,
        text: &str,
        parse_mode: ParseMode,
        markup: Option<&OutMarkup>,
    ) -> TransportResult<Vec<i64>>;

    /// Edit an existing message's text (progress → result flow).
    async fn edit_text(
        &self,
        chat: i64,
        msg_id: i64,
        text: &str,
        parse_mode: ParseMode,
    ) -> TransportResult<()>;

    /// Send a document (file attachment) built from in-memory bytes.
    async fn send_document(
        &self,
        chat: i64,
        name: &str,
        bytes: Vec<u8>,
    ) -> TransportResult<Vec<i64>>;

    async fn answer_callback(
        &self,
        callback_id: &str,
        text: Option<&str>,
        alert: bool,
    ) -> TransportResult<()>;

    async fn delete(&self, chat: i64, msg_id: i64) -> TransportResult<()>;
}

/// Telegram Bot API text length limit, with headroom for chunking.
pub const MAX_MESSAGE_CHARS: usize = 4000;

/// Split text into chunks of at most `MAX_MESSAGE_CHARS`, preferring line
/// boundaries, with a hard cut as fallback.
pub fn chunk_text(text: &str, max_chars: usize) -> Vec<String> {
    if text.chars().count() <= max_chars {
        return vec![text.to_string()];
    }
    let mut chunks = Vec::new();
    let mut current = String::new();
    let mut current_len = 0usize;
    for line in text.split_inclusive('\n') {
        let line_len = line.chars().count();
        if line_len > max_chars {
            // Hard-split an oversized line.
            if !current.is_empty() {
                chunks.push(std::mem::take(&mut current));
                current_len = 0;
            }
            let mut piece = String::new();
            let mut piece_len = 0usize;
            for c in line.chars() {
                piece.push(c);
                piece_len += 1;
                if piece_len == max_chars {
                    chunks.push(std::mem::take(&mut piece));
                    piece_len = 0;
                }
            }
            if !piece.is_empty() {
                current = piece;
                current_len = piece_len;
            }
            continue;
        }
        if current_len + line_len > max_chars {
            chunks.push(std::mem::take(&mut current));
            current_len = 0;
        }
        current.push_str(line);
        current_len += line_len;
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    if chunks.is_empty() {
        chunks.push(String::new());
    }
    chunks
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_text_is_one_chunk() {
        assert_eq!(chunk_text("hello", 100), vec!["hello"]);
    }

    #[test]
    fn splits_on_lines() {
        let text = "a\n".repeat(60); // 120 chars
        let chunks = chunk_text(&text, 100);
        assert_eq!(chunks.len(), 2);
        assert!(chunks.iter().all(|c| c.chars().count() <= 100));
        assert_eq!(chunks.concat(), text);
    }

    #[test]
    fn hard_splits_oversized_lines() {
        let text = "x".repeat(250);
        let chunks = chunk_text(&text, 100);
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks.concat(), text);
        assert!(chunks.iter().all(|c| c.chars().count() <= 100));
    }

    #[test]
    fn unicode_counted_by_chars() {
        let text = "ж".repeat(250);
        let chunks = chunk_text(&text, 100);
        assert!(chunks.iter().all(|c| c.chars().count() <= 100));
        assert_eq!(chunks.concat().chars().count(), 250);
    }
}
