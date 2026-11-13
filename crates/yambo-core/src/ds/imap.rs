//! IMAP datasource: read mailboxes from a pipeline step.
//!
//! The IMAP client is synchronous, so the work runs in a blocking task.
//! Messages are returned as JSON objects with the parsed `From`, `Subject`
//! and `Date` headers plus the (truncated) body text.
//!
//! Every network phase is bounded: the connect (which reads the server
//! greeting inside the crate) gets a deadline, and the mailbox exchange runs
//! with a socket read timeout — a server that accepts TCP and then says
//! nothing must not pin a blocking-pool thread forever.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use imap::{ClientBuilder, ConnectionMode, TlsKind};
use serde_json::{json, Value};

use super::{render_str, Datasource, DsArgs, DsError, DsResult, RenderCx};
use crate::spec::ds::{ImapAction, ImapDs as ImapConfig, MailTls};

/// Bodies are truncated to keep the run context small.
const MAX_BODY_CHARS: usize = 4000;

/// Connect attempts that blew their deadline and are still stuck in the
/// crate's greeting read. Capped: a server that accepts TCP and never
/// answers must not pile up threads.
static STUCK_CONNECTS: AtomicUsize = AtomicUsize::new(0);
const MAX_STUCK_CONNECTS: usize = 4;

pub struct Imap {
    host: String,
    port: u16,
    username: String,
    password: String,
    tls: MailTls,
    actions: BTreeMap<String, ImapAction>,
    timeout: Duration,
}

impl Imap {
    pub fn new(cfg: &ImapConfig) -> Self {
        Imap {
            host: cfg.host.clone(),
            port: cfg.port,
            username: cfg.username.clone(),
            password: cfg.password.clone(),
            tls: cfg.tls,
            actions: cfg.actions.clone(),
            timeout: cfg.timeout.0,
        }
    }

    /// Connect with a deadline. `ClientBuilder::connect()` reads the server
    /// greeting inside the call and the crate exposes no hook to put a
    /// socket timeout on it, so the attempt runs on a blocking task that is
    /// abandoned after `timeout` — and counted, see [`STUCK_CONNECTS`].
    async fn connect(&self, tls: MailTls) -> DsResult<imap::Client<imap::Connection>> {
        if STUCK_CONNECTS.load(Ordering::Relaxed) >= MAX_STUCK_CONNECTS {
            return Err(DsError::Other(format!(
                "imap {}:{} is not answering ({MAX_STUCK_CONNECTS} connect attempts stuck); \
                 refusing to start another",
                self.host, self.port
            )));
        }
        let host = self.host.clone();
        let port = self.port;
        let mut handle = tokio::task::spawn_blocking(move || {
            ClientBuilder::new(host, port)
                .mode(connection_mode(tls))
                .tls_kind(TlsKind::Rust)
                .connect()
        });
        match tokio::time::timeout(self.timeout, &mut handle).await {
            Ok(Ok(Ok(client))) => with_read_timeout(client, self.timeout).map_err(DsError::Other),
            Ok(Ok(Err(e))) => Err(DsError::Other(format!("connect failed: {e}"))),
            Ok(Err(e)) => Err(DsError::Other(format!("connect worker failed: {e}"))),
            Err(_) => {
                // A blocking task cannot be cancelled: count it so repeated
                // attempts cannot exhaust the blocking pool.
                STUCK_CONNECTS.fetch_add(1, Ordering::Relaxed);
                tokio::spawn(async move {
                    let _ = handle.await;
                    STUCK_CONNECTS.fetch_sub(1, Ordering::Relaxed);
                });
                Err(DsError::Other(format!(
                    "imap {}:{} did not answer within {}",
                    self.host,
                    self.port,
                    humantime::format_duration(self.timeout)
                )))
            }
        }
    }
}

fn connection_mode(tls: MailTls) -> ConnectionMode {
    match tls {
        MailTls::Implicit => ConnectionMode::Tls,
        MailTls::Starttls => ConnectionMode::StartTls,
        MailTls::None => ConnectionMode::Plaintext,
    }
}

/// Put a socket read timeout on a freshly connected client. The builder
/// gives no access to the stream, so the boxed connection is taken back out
/// and wrapped in a new client; the greeting has already been read, hence
/// `greeting_read`. Fails when the crate still holds buffered bytes (a
/// server that sent more than its greeting).
fn with_read_timeout(
    client: imap::Client<imap::Connection>,
    timeout: Duration,
) -> Result<imap::Client<imap::Connection>, String> {
    use imap::extensions::idle::SetReadTimeout;
    let mut conn = client
        .into_inner()
        .map_err(|e| format!("connection is not reusable: {e}"))?;
    conn.set_read_timeout(Some(timeout))
        .map_err(|e| format!("cannot set the read timeout: {e}"))?;
    let mut client = imap::Client::new(conn);
    client.greeting_read = true;
    Ok(client)
}

/// Everything the blocking worker needs.
struct FetchRequest {
    username: String,
    password: String,
    mailbox: String,
    limit: u32,
    unread_only: bool,
    with_body: bool,
}

#[async_trait]
impl Datasource for Imap {
    async fn check(&self) -> Result<(), String> {
        tokio::time::timeout(
            self.timeout,
            tokio::net::TcpStream::connect((self.host.as_str(), self.port)),
        )
        .await
        .map_err(|_| {
            format!(
                "imap {host}:{port} unreachable: timed out after {timeout}",
                host = self.host,
                port = self.port,
                timeout = humantime::format_duration(self.timeout)
            )
        })?
        .map(|_| ())
        .map_err(|e| {
            format!(
                "imap {host}:{port} unreachable: {e}",
                host = self.host,
                port = self.port
            )
        })
    }

    async fn call(&self, op: &str, _args: DsArgs, cx: RenderCx<'_>) -> DsResult<Value> {
        let Some(action) = self.actions.get(op) else {
            return Err(DsError::Other(format!("unknown action '{op}'")));
        };
        let mailbox = match &action.mailbox {
            Some(tpl) => render_str(&cx, &format!("imap action '{op}' mailbox"), tpl)?,
            None => "INBOX".to_string(),
        };
        let client = self.connect(self.tls).await?;
        let req = FetchRequest {
            username: self.username.clone(),
            password: self.password.clone(),
            mailbox,
            limit: action.limit.unwrap_or(10),
            unread_only: action.unread_only,
            with_body: action.body,
        };
        let op_name = op.to_string();
        tokio::time::timeout(
            self.timeout,
            tokio::task::spawn_blocking(move || read_mailbox(client, req)),
        )
        .await
        .map_err(|_| {
            DsError::Other(format!(
                "imap action '{op_name}': timed out after {}",
                humantime::format_duration(self.timeout)
            ))
        })?
        .map_err(|e| DsError::Other(format!("imap action '{op_name}': worker failed: {e}")))?
        .map_err(DsError::Other)
    }
}

/// Log in, select the mailbox and fetch the most recent messages.
fn read_mailbox(client: imap::Client<imap::Connection>, req: FetchRequest) -> Result<Value, String> {
    let mut session = client
        .login(&req.username, &req.password)
        .map_err(|(e, _)| format!("login failed: {e}"))?;
    let mailbox = session
        .select(&req.mailbox)
        .map_err(|e| format!("select '{}' failed: {e}", req.mailbox))?;
    let exists = mailbox.exists;
    if exists == 0 {
        let _ = session.logout();
        return Ok(json!([]));
    }
    let first = exists.saturating_sub(req.limit.max(1) - 1).max(1);
    let fetches = session
        .fetch(format!("{first}:*"), "(BODY.PEEK[] FLAGS UID)")
        .map_err(|e| format!("fetch failed: {e}"))?;

    let mut messages = Vec::new();
    for fetch in fetches.iter() {
        let flags: Vec<String> = fetch.flags().iter().map(|f| f.to_string()).collect();
        if req.unread_only
            && flags
                .iter()
                .any(|f| f.trim_start_matches('\\').eq_ignore_ascii_case("seen"))
        {
            continue;
        }
        let raw = fetch.body().unwrap_or_default();
        let (headers, body) = split_message(raw);
        messages.push(json!({
            "uid": fetch.uid,
            "flags": flags,
            "from": headers.get("from").cloned().unwrap_or_default(),
            "subject": headers.get("subject").cloned().unwrap_or_default(),
            "date": headers.get("date").cloned().unwrap_or_default(),
            "body": if req.with_body { body } else { String::new() },
        }));
    }
    let _ = session.logout();
    Ok(json!(messages))
}

/// Split a raw message into its headers and its body text.
fn split_message(raw: &[u8]) -> (BTreeMap<String, String>, String) {
    let text = String::from_utf8_lossy(raw);
    let (head, body) = match text.find("\r\n\r\n") {
        Some(idx) => (&text[..idx], &text[idx + 4..]),
        None => match text.find("\n\n") {
            Some(idx) => (&text[..idx], &text[idx + 2..]),
            None => (text.as_ref(), ""),
        },
    };
    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    let mut current: Option<String> = None;
    for line in head.lines() {
        if line.starts_with(' ') || line.starts_with('\t') {
            // Folded header: append to the previous one.
            if let Some(name) = &current {
                let value = headers.entry(name.clone()).or_default();
                value.push(' ');
                value.push_str(line.trim());
            }
            continue;
        }
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim().to_lowercase();
        headers.insert(name.clone(), value.trim().to_string());
        current = Some(name);
    }
    let body = body.trim().chars().take(MAX_BODY_CHARS).collect::<String>();
    (headers, body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headers_and_body_are_split() {
        let raw = b"From: a@b\r\nSubject: hi\r\n\r\nbody text";
        let (headers, body) = split_message(raw);
        assert_eq!(headers.get("from").map(String::as_str), Some("a@b"));
        assert_eq!(headers.get("subject").map(String::as_str), Some("hi"));
        assert_eq!(body, "body text");
    }

    #[test]
    fn a_server_that_never_answers_is_bounded() {
        // A listener that accepts the connection and never writes a
        // greeting: the connect attempt must give up, not hang.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                // Hold the connection open, never answer.
                let mut held = Vec::new();
                while let Ok((sock, _)) = listener.accept().await {
                    held.push(sock);
                }
            });
            let ds = Imap::new(&ImapConfig {
                host: addr.ip().to_string(),
                port: addr.port(),
                username: "u".to_string(),
                password: "p".to_string(),
                tls: MailTls::None,
                timeout: crate::spec::de::HumanDuration::new(Duration::from_millis(200)),
                actions: BTreeMap::new(),
            });
            let started = std::time::Instant::now();
            let err = ds.connect(MailTls::None).await.unwrap_err().to_string();
            assert!(err.contains("did not answer"), "unexpected error: {err}");
            assert!(started.elapsed() < Duration::from_secs(5), "the deadline must hold");
        });
    }
}