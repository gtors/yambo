//! SMTP datasource: send mail from a pipeline step.
//!
//! Credentials come from the spec (usually `${ENV}` references). TLS modes:
//! `implicit` (TLS from the first byte), `starttls` (opportunistic upgrade)
//! and `none` (plaintext relay — only for trusted networks).

use std::collections::BTreeMap;

use async_trait::async_trait;
use lettre::message::{header::ContentType, Mailbox, Message, MultiPart, SinglePart};
use lettre::transport::smtp::authentication::Credentials;
use lettre::{AsyncSmtpTransport, AsyncTransport, Tokio1Executor};
use serde_json::{json, Value};

use super::{render_str, Datasource, DsArgs, DsError, DsResult, RenderCx};
use crate::spec::ds::{MailTls, SmtpAction, SmtpDs as SmtpConfig};

pub struct Smtp {
    transport: AsyncSmtpTransport<Tokio1Executor>,
    host: String,
    port: u16,
    from: String,
    actions: BTreeMap<String, SmtpAction>,
}

impl Smtp {
    pub fn new(cfg: &SmtpConfig) -> Result<Self, String> {
        // Never swap the security mode: a TLS construction failure
        // (missing root certs, a bad hostname) must fail the build
        // instead of silently downgrading to plaintext and offering the
        // credentials to whatever answers the port.
        let mut builder = match cfg.tls {
            MailTls::Implicit => AsyncSmtpTransport::<Tokio1Executor>::relay(&cfg.host),
            MailTls::Starttls => {
                AsyncSmtpTransport::<Tokio1Executor>::starttls_relay(&cfg.host)
            }
            MailTls::None => Ok(AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(
                &cfg.host,
            )),
        }
        .map_err(|e| {
            format!(
                "cannot build a {:?} transport for '{}': {e}",
                cfg.tls, cfg.host
            )
        })?;
        builder = builder.port(cfg.port);
        if let Some(user) = &cfg.username {
            builder = builder.credentials(Credentials::new(
                user.clone(),
                cfg.password.clone().unwrap_or_default(),
            ));
        }
        builder = builder.timeout(Some(cfg.timeout.0));
        Ok(Smtp {
            transport: builder.build(),
            host: cfg.host.clone(),
            port: cfg.port,
            from: cfg.from.clone(),
            actions: cfg.actions.clone(),
        })
    }
}

/// Render a list of address templates.
fn render_addresses(
    cx: &RenderCx<'_>,
    what: &str,
    list: &[String],
) -> DsResult<Vec<String>> {
    let mut out = Vec::with_capacity(list.len());
    for addr in list {
        let rendered = render_str(cx, what, addr)?;
        if !rendered.trim().is_empty() {
            out.push(rendered);
        }
    }
    Ok(out)
}

fn parse_mailbox(addr: &str) -> DsResult<Mailbox> {
    addr.parse::<Mailbox>()
        .map_err(|e| DsError::Other(format!("invalid address '{addr}': {e}")))
}

#[async_trait]
impl Datasource for Smtp {
    async fn check(&self) -> Result<(), String> {
        tokio::net::TcpStream::connect((self.host.as_str(), self.port))
            .await
            .map(|_| ())
            .map_err(|e| format!("smtp {host}:{port} unreachable: {e}", host = self.host, port = self.port))
    }

    async fn call(&self, op: &str, _args: DsArgs, cx: RenderCx<'_>) -> DsResult<Value> {
        let Some(action) = self.actions.get(op) else {
            return Err(DsError::Other(format!("unknown action '{op}'")));
        };
        let to = render_addresses(&cx, &format!("smtp action '{op}' to"), &action.to)?;
        if to.is_empty() {
            return Err(DsError::Other(format!(
                "smtp action '{op}': no recipients left after rendering"
            )));
        }
        let cc = render_addresses(&cx, &format!("smtp action '{op}' cc"), &action.cc)?;
        let bcc = render_addresses(&cx, &format!("smtp action '{op}' bcc"), &action.bcc)?;
        let subject = render_str(&cx, &format!("smtp action '{op}' subject"), &action.subject)?;
        let body = render_str(&cx, &format!("smtp action '{op}' body"), &action.body)?;

        let mut message = Message::builder()
            .from(parse_mailbox(&self.from)?)
            .subject(subject);
        for addr in &to {
            message = message.to(parse_mailbox(addr)?);
        }
        for addr in &cc {
            message = message.cc(parse_mailbox(addr)?);
        }
        for addr in &bcc {
            message = message.bcc(parse_mailbox(addr)?);
        }
        let message = if action.html {
            message
                .multipart(MultiPart::alternative().singlepart(
                    SinglePart::builder()
                        .header(ContentType::TEXT_HTML)
                        .body(body),
                ))
                .map_err(|e| DsError::Other(format!("smtp action '{op}': {e}")))?
        } else {
            message
                .body(body)
                .map_err(|e| DsError::Other(format!("smtp action '{op}': {e}")))?
        };

        self.transport
            .send(message)
            .await
            .map_err(|e| DsError::Other(format!("smtp action '{op}': send failed: {e}")))?;

        Ok(json!({ "sent": true, "to": to }))
    }
}
