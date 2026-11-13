//! Event triggers: pipelines run on messages pushed by a broker.
//!
//! One consumer task per event source. Every message runs the configured
//! pipeline with the payload in the run context (`event.payload`); a lost
//! connection is retried after a short delay. The tasks belong to the
//! current spec generation and are aborted on reload.
//!
//! Delivery semantics follow the broker: AMQP acks only a handled message
//! and rejects a failed one (requeue off, so a dead-letter queue takes
//! over); Kafka commits the offset per handled message; core NATS has no
//! acknowledgement at all. Messages of one source are processed in order,
//! one at a time — a slow pipeline therefore holds its consumer back.
//!
//! A failed Kafka message stops the consumer: the next message of the same
//! partition would commit offset+1 and cover the failed one, losing it for
//! good. The reconnect loop then re-reads the partition from the last
//! committed offset, so a poison message blocks its partition instead of
//! being dropped (at-least-once, no silent loss). A source may opt out
//! with `on_failure: skip`: the offset of the failed message is committed
//! and the consumer continues, so a poison message is dropped on purpose.

use std::sync::Arc;

#[cfg(any(feature = "nats", feature = "amqp", feature = "kafka"))]
use serde_json::Value;

use crate::dispatch::Dispatcher;
#[cfg(any(feature = "amqp", feature = "nats", feature = "kafka"))]
use crate::dispatch::EventOutcome;
use crate::spec::events::EventSpec;
#[cfg(feature = "kafka")]
use crate::spec::events::KafkaFailurePolicy;
use crate::spec::BotSpec;

/// Delay before a failed consumer is restarted.
#[cfg(any(feature = "nats", feature = "amqp", feature = "kafka"))]
const RECONNECT_DELAY: std::time::Duration = std::time::Duration::from_secs(5);

/// Start a consumer task per event source.
pub fn spawn_all(
    spec: &BotSpec,
    dispatcher: Arc<Dispatcher>,
) -> Vec<tokio::task::JoinHandle<()>> {
    spec.events
        .iter()
        .map(|(name, ev)| spawn(name.clone(), ev.clone(), dispatcher.clone()))
        .collect()
}

fn spawn(
    name: String,
    ev: EventSpec,
    dispatcher: Arc<Dispatcher>,
) -> tokio::task::JoinHandle<()> {
    let _ = &dispatcher; // used by the broker runners only
    match ev {
        #[cfg(feature = "amqp")]
        EventSpec::Amqp(_) => tokio::spawn(run_amqp(name, ev, dispatcher)),
        #[cfg(not(feature = "amqp"))]
        EventSpec::Amqp(_) => not_compiled(name, "amqp"),
        #[cfg(feature = "nats")]
        EventSpec::Nats(_) => tokio::spawn(run_nats(name, ev, dispatcher)),
        #[cfg(not(feature = "nats"))]
        EventSpec::Nats(_) => not_compiled(name, "nats"),
        #[cfg(feature = "kafka")]
        EventSpec::Kafka(_) => tokio::spawn(run_kafka(name, ev, dispatcher)),
        #[cfg(not(feature = "kafka"))]
        EventSpec::Kafka(_) => not_compiled(name, "kafka"),
    }
}

/// A broker that is not part of this build (validation rejects the spec
/// before this point — the task exists so the process still starts).
#[allow(dead_code)]
fn not_compiled(name: String, kind: &str) -> tokio::task::JoinHandle<()> {
    tracing::error!(event = %name, broker = kind, "event broker is not compiled in");
    tokio::spawn(async {})
}

/// What the Kafka consumer must do with a message after its pipeline run.
#[cfg(feature = "kafka")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KafkaAction {
    /// Commit the message offset.
    Commit,
    /// Commit the offset of a message whose pipeline failed and continue
    /// (`on_failure: skip`): the poison message is dropped on purpose.
    Skip,
    /// Stop the consumer: a later commit must not pass this offset.
    Stop,
}

#[cfg(feature = "kafka")]
fn kafka_action(outcome: EventOutcome, on_failure: KafkaFailurePolicy) -> KafkaAction {
    match outcome {
        EventOutcome::Handled => KafkaAction::Commit,
        EventOutcome::Failed => match on_failure {
            KafkaFailurePolicy::Stop => KafkaAction::Stop,
            KafkaFailurePolicy::Skip => KafkaAction::Skip,
        },
    }
}

/// What the AMQP consumer must do with a message after its pipeline run.
#[cfg(feature = "amqp")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AmqpAction {
    Ack,
    /// Reject without requeue: the queue's dead-letter policy takes over.
    Reject,
}

#[cfg(feature = "amqp")]
fn amqp_action(outcome: EventOutcome) -> AmqpAction {
    match outcome {
        EventOutcome::Handled => AmqpAction::Ack,
        EventOutcome::Failed => AmqpAction::Reject,
    }
}

/// A message payload: JSON when it parses, text otherwise.
#[cfg(any(feature = "nats", feature = "amqp", feature = "kafka"))]
fn decode_payload(bytes: &[u8]) -> Value {
    match serde_json::from_slice::<Value>(bytes) {
        Ok(v) => v,
        Err(_) => Value::String(String::from_utf8_lossy(bytes).into_owned()),
    }
}

// ---------------------------------------------------------------- NATS

#[cfg(feature = "nats")]
async fn run_nats(name: String, ev: EventSpec, dispatcher: Arc<Dispatcher>) {
    let EventSpec::Nats(cfg) = &ev else {
        return;
    };
    loop {
        match consume_nats(&name, &ev, cfg, &dispatcher).await {
            Ok(()) => tracing::warn!(event = %name, "nats subscription ended; reconnecting"),
            Err(e) => tracing::error!(event = %name, error = %e, "nats consumer failed"),
        }
        tokio::time::sleep(RECONNECT_DELAY).await;
    }
}

#[cfg(feature = "nats")]
async fn consume_nats(
    name: &str,
    ev: &EventSpec,
    cfg: &crate::spec::events::NatsEvent,
    dispatcher: &Dispatcher,
) -> Result<(), String> {
    use futures::StreamExt;

    let client = async_nats::connect(&cfg.url)
        .await
        .map_err(|e| e.to_string())?;
    let mut sub = client
        .subscribe(cfg.subject.clone())
        .await
        .map_err(|e| e.to_string())?;
    tracing::info!(event = %name, subject = %cfg.subject, "nats subscription started");
    while let Some(msg) = sub.next().await {
        let payload = decode_payload(&msg.payload);
        // Core NATS has no message id: generate one (it identifies the
        // delivery, not the broker message).
        let id = crate::ids::new_id("msg");
        // Core NATS is at-most-once: there is nothing to acknowledge, so a
        // failed run is simply gone. Log it loudly.
        if dispatcher.run_event(name, ev, payload, &id).await == EventOutcome::Failed {
            tracing::error!(event = %name, "event pipeline failed; core NATS cannot redeliver");
        }
    }
    Ok(())
}

// ---------------------------------------------------------------- AMQP

#[cfg(feature = "amqp")]
async fn run_amqp(name: String, ev: EventSpec, dispatcher: Arc<Dispatcher>) {
    let EventSpec::Amqp(cfg) = &ev else {
        return;
    };
    loop {
        match consume_amqp(&name, &ev, cfg, &dispatcher).await {
            Ok(()) => tracing::warn!(event = %name, "amqp consumer ended; reconnecting"),
            Err(e) => tracing::error!(event = %name, error = %e, "amqp consumer failed"),
        }
        tokio::time::sleep(RECONNECT_DELAY).await;
    }
}

#[cfg(feature = "amqp")]
async fn consume_amqp(
    name: &str,
    ev: &EventSpec,
    cfg: &crate::spec::events::AmqpEvent,
    dispatcher: &Dispatcher,
) -> Result<(), String> {
    use futures::StreamExt;
    use lapin::options::{
        BasicAckOptions, BasicConsumeOptions, BasicNackOptions, QueueDeclareOptions,
    };
    use lapin::types::{FieldTable, ShortString};

    let queue = ShortString::from(cfg.queue.as_str());
    let conn = lapin::Connection::connect(&cfg.url, lapin::ConnectionProperties::default())
        .await
        .map_err(|e| e.to_string())?;
    let channel = conn.create_channel().await.map_err(|e| e.to_string())?;
    channel
        .queue_declare(queue.clone(), QueueDeclareOptions::default(), FieldTable::default())
        .await
        .map_err(|e| e.to_string())?;
    let mut consumer = channel
        .basic_consume(
            queue.clone(),
            ShortString::from("yambo"),
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await
        .map_err(|e| e.to_string())?;
    tracing::info!(event = %name, queue = %cfg.queue, "amqp consumer started");
    while let Some(delivery) = consumer.next().await {
        let delivery = delivery.map_err(|e| e.to_string())?;
        let payload = decode_payload(&delivery.data);
        // The AMQP delivery tag identifies the message.
        let id = format!("{}", delivery.delivery_tag);
        match amqp_action(dispatcher.run_event(name, ev, payload, &id).await) {
            AmqpAction::Ack => {
                delivery
                    .ack(BasicAckOptions::default())
                    .await
                    .map_err(|e| e.to_string())?;
            }
            AmqpAction::Reject => {
                // Requeue would spin forever on a poison message: reject the
                // delivery and let the queue's dead-letter policy take over.
                tracing::error!(
                    event = %name,
                    delivery_tag = %id,
                    "event pipeline failed; rejecting the delivery"
                );
                delivery
                    .nack(BasicNackOptions {
                        requeue: false,
                        multiple: false,
                    })
                    .await
                    .map_err(|e| e.to_string())?;
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------- Kafka

#[cfg(feature = "kafka")]
async fn run_kafka(name: String, ev: EventSpec, dispatcher: Arc<Dispatcher>) {
    loop {
        match consume_kafka(&name, &ev, &dispatcher).await {
            Ok(()) => tracing::warn!(event = %name, "kafka consumer ended; reconnecting"),
            Err(e) => tracing::error!(event = %name, error = %e, "kafka consumer failed"),
        }
        tokio::time::sleep(RECONNECT_DELAY).await;
    }
}

#[cfg(feature = "kafka")]
async fn consume_kafka(
    name: &str,
    ev: &EventSpec,
    dispatcher: &Dispatcher,
) -> Result<(), String> {
    use futures::StreamExt;
    use rdkafka::config::FromClientConfig;
    use rdkafka::consumer::{CommitMode, Consumer};
    use rdkafka::Message;

    let EventSpec::Kafka(cfg) = ev else {
        return Ok(());
    };

    let consumer: rdkafka::consumer::StreamConsumer =
        rdkafka::consumer::StreamConsumer::from_config(
            rdkafka::config::ClientConfig::new()
                .set("bootstrap.servers", &cfg.brokers)
                .set("group.id", &cfg.group)
                .set("auto.offset.reset", "earliest")
                // Offsets are committed per message, after a successful run:
                // with the default auto-commit a failed pipeline would still
                // advance the offset and the message would be lost.
                .set("enable.auto.commit", "false"),
        )
        .map_err(|e| e.to_string())?;
    consumer.subscribe(&[&cfg.topic]).map_err(|e| e.to_string())?;
    tracing::info!(event = %name, topic = %cfg.topic, group = %cfg.group, "kafka consumer started");
    let mut stream = consumer.stream();
    while let Some(message) = stream.next().await {
        match message {
            Ok(msg) => {
                let payload = decode_payload(msg.payload().unwrap_or_default());
                // Partition + offset identify the message.
                let id = format!("{}-{}", msg.partition(), msg.offset());
                let outcome = dispatcher.run_event(name, ev, payload, &id).await;
                match kafka_action(outcome, cfg.on_failure) {
                    KafkaAction::Commit => {
                        if let Err(e) = consumer.commit_message(&msg, CommitMode::Async) {
                            tracing::warn!(event = %name, error = %e, "kafka offset commit failed");
                        }
                    }
                    KafkaAction::Skip => {
                        // The author opted into losing this message
                        // (`on_failure: skip`). Committing its own offset is
                        // what makes the skip durable: without the commit a
                        // restart would replay it, and the next message would
                        // cover it only as a side effect.
                        tracing::error!(
                            event = %name,
                            message = %id,
                            "event pipeline failed; skipping the message and committing its offset (on_failure: skip)"
                        );
                        if let Err(e) = consumer.commit_message(&msg, CommitMode::Async) {
                            tracing::warn!(event = %name, error = %e, "kafka offset commit failed");
                        }
                    }
                    KafkaAction::Stop => {
                        // Continuing would be unsafe: the next message of
                        // this partition commits offset+1, which also covers
                        // the failed one and loses it for good. Stop the
                        // consumer instead — the reconnect loop re-reads the
                        // partition from the last committed offset. A message
                        // that keeps failing therefore blocks its partition
                        // (at-least-once, no silent loss).
                        tracing::error!(
                            event = %name,
                            message = %id,
                            "event pipeline failed; stopping the consumer so the offset stays uncommitted"
                        );
                        return Ok(());
                    }
                }
            }
            Err(e) => tracing::error!(event = %name, error = %e, "kafka message failed"),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "kafka")]
    #[test]
    fn a_failed_kafka_message_is_never_committed() {
        assert_eq!(
            kafka_action(EventOutcome::Handled, KafkaFailurePolicy::Stop),
            KafkaAction::Commit
        );
        // Regression: the consumer used to continue after a failure, and
        // the next message's commit covered the failed offset.
        assert_eq!(
            kafka_action(EventOutcome::Failed, KafkaFailurePolicy::Stop),
            KafkaAction::Stop
        );
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn a_failed_kafka_message_is_skipped_only_on_request() {
        assert_eq!(
            kafka_action(EventOutcome::Failed, KafkaFailurePolicy::Skip),
            KafkaAction::Skip
        );
        // The policy covers failures only: a handled message (including one
        // the filter rejected) is committed either way.
        assert_eq!(
            kafka_action(EventOutcome::Handled, KafkaFailurePolicy::Skip),
            KafkaAction::Commit
        );
    }

    #[cfg(feature = "amqp")]
    #[test]
    fn a_failed_amqp_message_is_rejected_without_requeue() {
        assert_eq!(amqp_action(EventOutcome::Handled), AmqpAction::Ack);
        assert_eq!(amqp_action(EventOutcome::Failed), AmqpAction::Reject);
    }

    #[cfg(any(feature = "nats", feature = "amqp", feature = "kafka"))]
    #[test]
    fn a_payload_that_is_not_json_becomes_text() {
        assert_eq!(decode_payload(br#"{"a":1}"#), serde_json::json!({"a": 1}));
        assert_eq!(decode_payload(b"plain"), serde_json::json!("plain"));
    }
}
