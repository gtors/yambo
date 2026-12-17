//! Regression test for the polling client's request timeout.
//!
//! yambo asks Telegram to hold `getUpdates` for 50 s. teloxide's default
//! client gives up on every request after 17 s, which used to cut each held
//! poll short: the bot logged "get_updates failed: A network error: error
//! sending request for url (…/GetUpdates); retrying in 3s" forever and never
//! saw an update. The stub below holds the first poll longer than that
//! default, so a client that still gives up early shows up as a second
//! `getUpdates` call.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use yambo_core::spec::ParseMode;
use yambo_core::transport::{Incoming, Transport};
use yambo_teloxide::TeloxideTransport;

/// Longer than teloxide's default 17 s client timeout, shorter than the
/// 50 s long poll yambo asks Telegram for.
const HOLD: Duration = Duration::from_secs(19);

/// A message as the Bot API returns it.
const MESSAGE: &str = r#"{"message_id":42,"date":1581448857,"chat":{"id":7,"type":"private","username":"tester"},"from":{"id":1,"is_bot":false,"first_name":"Tester"},"text":"hello"}"#;

#[derive(Debug)]
struct Call {
    path: String,
    body: String,
    at: Instant,
}

/// A Bot API stub: the first `getUpdates` is held for [`HOLD`], every later
/// one answers at once. Records what it was asked.
async fn serve(listener: TcpListener, calls: Arc<Mutex<Vec<Call>>>) {
    let mut held = false;
    loop {
        let Ok((mut stream, _)) = listener.accept().await else {
            return;
        };
        let Some((path, body)) = read_request(&mut stream).await else {
            eprintln!("stub: peer hung up before a full request");
            continue;
        };
        eprintln!("stub: {path} {body}");
        calls.lock().expect("calls lock").push(Call {
            path: path.clone(),
            body,
            at: Instant::now(),
        });
        // teloxide spells the methods as in Rust: `GetUpdates`, `SendMessage`.
        let method = path
            .rsplit('/')
            .next()
            .unwrap_or_default()
            .to_ascii_lowercase();
        if method != "getupdates" {
            respond(&mut stream, &format!(r#"{{"ok":true,"result":{MESSAGE}}}"#)).await;
            continue;
        }
        if !held {
            held = true;
            tokio::time::sleep(HOLD).await;
        }
        let update = format!(r#"{{"update_id":1,"message":{MESSAGE}}}"#);
        respond(
            &mut stream,
            &format!(r#"{{"ok":true,"result":[{update}]}}"#),
        )
        .await;
    }
}

/// The request line's path and the body, or `None` when the peer hung up.
async fn read_request(stream: &mut TcpStream) -> Option<(String, String)> {
    let mut raw = Vec::new();
    let mut chunk = [0u8; 1024];
    let head_end = loop {
        if let Some(at) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
            break at + 4;
        }
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        raw.extend_from_slice(&chunk[..read]);
    };
    let head = String::from_utf8_lossy(&raw[..head_end]).into_owned();
    let path = head.lines().next()?.split_whitespace().nth(1)?.to_string();
    let length: usize = head
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.trim()
                .eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse().ok())?
        })
        .unwrap_or(0);
    let mut body = raw[head_end..].to_vec();
    while body.len() < length {
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..read]);
    }
    Some((path, String::from_utf8_lossy(&body).into_owned()))
}

async fn respond(stream: &mut TcpStream, body: &str) {
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    // A client that gave up on the request (the bug this test guards) closes
    // the socket: a failed write must not take the stub down.
    match stream.write_all(response.as_bytes()).await {
        Ok(()) => eprintln!("stub: answered with {} bytes", body.len()),
        Err(e) => eprintln!("stub: answer failed: {e}"),
    }
    let _ = stream.flush().await;
    let _ = stream.shutdown().await;
}

#[tokio::test]
async fn a_held_long_poll_is_not_cut_off_by_the_client_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind the stub");
    let addr = listener.local_addr().expect("stub address");
    let calls = Arc::new(Mutex::new(Vec::new()));
    let stub = tokio::spawn(serve(listener, calls.clone()));

    let transport = TeloxideTransport::new_polling_with_api_url(
        "123456:dummy",
        None,
        Some(&format!("http://{addr}")),
    )
    .expect("transport");

    let started = Instant::now();
    let incoming =
        match tokio::time::timeout(HOLD + Duration::from_secs(15), transport.next_update()).await {
            Ok(Some(incoming)) => incoming,
            other => {
                let calls = calls.lock().expect("calls lock");
                panic!("polling did not deliver an update: {other:?}; the stub saw {calls:?}");
            }
        };
    let waited = started.elapsed();

    let Incoming::Message { text, chat, .. } = incoming else {
        panic!("expected a message update");
    };
    assert_eq!(text, "hello");
    assert_eq!(chat, 7);

    transport
        .send_text(chat, "pong", ParseMode::Plain, None)
        .await
        .expect("the reply must reach the API");

    let calls = calls.lock().expect("calls lock");
    let timeline: Vec<String> = calls
        .iter()
        .map(|call| {
            format!(
                "{:.2?} {}",
                call.at.saturating_duration_since(started),
                call.path.rsplit('/').next().unwrap_or_default()
            )
        })
        .collect();
    let polls = calls
        .iter()
        .filter(|call| call.path.to_ascii_lowercase().ends_with("/getupdates"))
        .count();
    assert_eq!(
        polls, 1,
        "the held poll was cut off and retried: {timeline:?}"
    );
    assert!(
        waited >= HOLD,
        "the stub must really hold the poll, waited {waited:?}"
    );
    assert!(
        calls.iter().any(
            |call| call.path.to_ascii_lowercase().ends_with("/sendmessage")
                && call.body.contains("pong")
        ),
        "the reply never reached the API: {calls:?}"
    );

    stub.abort();
}
