//! Event trigger specifications: pipelines that run on broker messages.
//!
//! Unlike a schedule (a timer) an event is pushed by the broker: every
//! message that arrives runs the pipeline. The message payload is available
//! in the run context under `event.payload`.

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::Deserialize;

/// An event source is a tagged union on the `type` field.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum EventSpec {
    Amqp(AmqpEvent),
    Nats(NatsEvent),
    Kafka(KafkaEvent),
}

impl EventSpec {
    pub fn type_name(&self) -> &'static str {
        match self {
            EventSpec::Amqp(_) => "amqp",
            EventSpec::Nats(_) => "nats",
            EventSpec::Kafka(_) => "kafka",
        }
    }

    /// Pipeline run for every message.
    pub fn pipeline(&self) -> &str {
        match self {
            EventSpec::Amqp(e) => &e.pipeline,
            EventSpec::Nats(e) => &e.pipeline,
            EventSpec::Kafka(e) => &e.pipeline,
        }
    }

    /// Chat the pipeline output is delivered to (optional).
    pub fn chat(&self) -> Option<i64> {
        match self {
            EventSpec::Amqp(e) => e.chat,
            EventSpec::Nats(e) => e.chat,
            EventSpec::Kafka(e) => e.chat,
        }
    }

    /// Static pipeline arguments.
    pub fn args(&self) -> Option<&BTreeMap<String, String>> {
        match self {
            EventSpec::Amqp(e) => e.args.as_ref(),
            EventSpec::Nats(e) => e.args.as_ref(),
            EventSpec::Kafka(e) => e.args.as_ref(),
        }
    }

    /// Filter expression: the pipeline runs only when it evaluates truthy.
    pub fn filter(&self) -> Option<&str> {
        match self {
            EventSpec::Amqp(e) => e.filter.as_deref(),
            EventSpec::Nats(e) => e.filter.as_deref(),
            EventSpec::Kafka(e) => e.filter.as_deref(),
        }
    }

    /// The broker-level source name (queue, subject or topic).
    pub fn source(&self) -> &str {
        match self {
            EventSpec::Amqp(e) => &e.queue,
            EventSpec::Nats(e) => &e.subject,
            EventSpec::Kafka(e) => &e.topic,
        }
    }
}

/// AMQP (RabbitMQ) queue: one pipeline run per delivered message.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AmqpEvent {
    /// Broker URL, e.g. `amqp://guest:guest@localhost:5672/%2f`.
    pub url: String,
    /// Queue to consume (declared if missing).
    pub queue: String,
    /// Pipeline run for every message.
    pub pipeline: String,
    /// Chat the pipeline output is delivered to (optional).
    #[serde(default)]
    pub chat: Option<i64>,
    /// Static pipeline arguments (templates).
    #[serde(default)]
    pub args: Option<BTreeMap<String, String>>,
    /// Filter expression; the pipeline runs only when it is truthy.
    #[serde(default)]
    pub filter: Option<String>,
}

/// NATS subject subscription.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NatsEvent {
    /// Server URL, e.g. `nats://localhost:4222`.
    pub url: String,
    /// Subject to subscribe to (wildcards allowed).
    pub subject: String,
    /// Pipeline run for every message.
    pub pipeline: String,
    /// Chat the pipeline output is delivered to (optional).
    #[serde(default)]
    pub chat: Option<i64>,
    /// Static pipeline arguments (templates).
    #[serde(default)]
    pub args: Option<BTreeMap<String, String>>,
    /// Filter expression; the pipeline runs only when it is truthy.
    #[serde(default)]
    pub filter: Option<String>,
}

/// Kafka topic subscription (consumer group).
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct KafkaEvent {
    /// Comma-separated bootstrap brokers.
    pub brokers: String,
    /// Topic to consume.
    pub topic: String,
    /// Consumer group (default `yambo`).
    #[serde(default = "default_kafka_group")]
    pub group: String,
    /// Pipeline run for every message.
    pub pipeline: String,
    /// Chat the pipeline output is delivered to (optional).
    #[serde(default)]
    pub chat: Option<i64>,
    /// Static pipeline arguments (templates).
    #[serde(default)]
    pub args: Option<BTreeMap<String, String>>,
    /// Filter expression; the pipeline runs only when it is truthy.
    #[serde(default)]
    pub filter: Option<String>,
    /// What to do with a message whose pipeline failed (default `stop`).
    #[serde(default)]
    pub on_failure: KafkaFailurePolicy,
}

fn default_kafka_group() -> String {
    "yambo".to_string()
}

/// What the Kafka consumer does with a message whose pipeline failed.
///
/// Kafka has no dead-letter queue of its own: the only way to drop a
/// message is to commit its offset. `stop` (the default) never does that,
/// so nothing is lost silently; `skip` trades that guarantee for progress
/// when one poison message would otherwise block its partition forever.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum KafkaFailurePolicy {
    /// Leave the offset uncommitted and stop the consumer: the message is
    /// redelivered from the last committed offset after a restart.
    #[default]
    Stop,
    /// Commit the offset of the failed message and continue: the poison
    /// message is dropped on purpose.
    Skip,
}
