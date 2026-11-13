//! `HumanDuration`: a spec-friendly duration newtype parsed with humantime
//! syntax (`10s`, `2m`, `500ms`). Plain integers are accepted as seconds.
//!
//! A dedicated newtype (instead of `serde(with = ...)`) keeps the JSON Schema
//! a readable string and avoids the schemars derive special-casing of
//! `serde(with)` attributes.

use std::borrow::Cow;
use std::ops::Deref;
use std::time::Duration;

use schemars::{JsonSchema, Schema, SchemaGenerator};
use serde::de::{Unexpected, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HumanDuration(pub Duration);

impl HumanDuration {
    pub fn new(d: Duration) -> Self {
        HumanDuration(d)
    }
}

impl Deref for HumanDuration {
    type Target = Duration;

    fn deref(&self) -> &Duration {
        &self.0
    }
}

struct HumanDurationVisitor;

impl Visitor<'_> for HumanDurationVisitor {
    type Value = HumanDuration;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a duration like '10s'/'2m' or an integer number of seconds")
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
        humantime::parse_duration(v)
            .map(HumanDuration)
            .map_err(|e| E::custom(format!("invalid duration '{v}': {e}")))
    }

    fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
        Ok(HumanDuration(Duration::from_secs(v)))
    }

    fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
        if v < 0 {
            return Err(E::invalid_value(Unexpected::Signed(v), &self));
        }
        Ok(HumanDuration(Duration::from_secs(v as u64)))
    }
}

impl<'de> Deserialize<'de> for HumanDuration {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        de.deserialize_any(HumanDurationVisitor)
    }
}

impl Serialize for HumanDuration {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&humantime::format_duration(self.0).to_string())
    }
}

impl JsonSchema for HumanDuration {
    fn schema_name() -> Cow<'static, str> {
        "HumanDuration".into()
    }

    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        generator.subschema_for::<HumanDurationMirror>()
    }
}

/// Mirror used only for JSON Schema generation (renders as a string schema).
#[allow(dead_code)]
#[derive(JsonSchema)]
#[serde(transparent)]
struct HumanDurationMirror(String);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_humantime_strings() {
        let d: HumanDuration = serde_yaml_ng::from_str("'10s'").unwrap();
        assert_eq!(d.0, Duration::from_secs(10));
        let d: HumanDuration = serde_yaml_ng::from_str("'2m'").unwrap();
        assert_eq!(d.0, Duration::from_secs(120));
    }

    #[test]
    fn parses_integer_seconds() {
        let d: HumanDuration = serde_yaml_ng::from_str("5").unwrap();
        assert_eq!(d.0, Duration::from_secs(5));
    }

    #[test]
    fn rejects_bad_input() {
        assert!(serde_yaml_ng::from_str::<HumanDuration>("'abc'").is_err());
        assert!(serde_yaml_ng::from_str::<HumanDuration>("'-3'").is_err());
    }
}
