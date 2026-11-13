//! Dialog specifications: declarative multi-step forms that collect
//! parameters for a pipeline (see `dialog.rs` for the runtime).

use std::time::Duration;

use schemars::JsonSchema;
use serde::Deserialize;

use super::de::HumanDuration;

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DialogSpec {
    #[serde(default)]
    pub description: Option<String>,
    /// Idle time after which the dialog is silently dropped.
    #[serde(default = "default_expire")]
    pub expire: HumanDuration,
    /// When this dialog finishes successfully, immediately start the named
    /// dialog (a chain). Collected answers accumulate across the chain; the
    /// terminal dialog (without `next`) triggers the starting handler's
    /// pipeline with all of them. Chains must be acyclic.
    #[serde(default)]
    pub next: Option<String>,
    pub steps: Vec<DialogStepSpec>,
}

fn default_expire() -> HumanDuration {
    HumanDuration::new(Duration::from_secs(600))
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DialogStepSpec {
    pub id: String,
    /// Question text; a template (context: `user`, `state`, `answers`).
    pub question: String,
    /// Answer validation; defaults to non-empty text.
    #[serde(default)]
    pub validate: Option<ValidateSpec>,
    /// Inline-button choices; pressing a button stores `value` as the answer.
    #[serde(default)]
    pub choices: Option<Vec<Vec<Choice>>>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Choice {
    /// Button label; a template.
    pub text: String,
    /// Value stored as the answer when the button is pressed.
    pub value: String,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ValidateSpec {
    #[serde(default, rename = "type")]
    pub kind: FieldType,
    /// Pattern for `type: regex`.
    #[serde(default)]
    pub pattern: Option<String>,
    /// Boolean expression for `type: expr`
    /// (context: `answer`, `user`, `state`, `answers`).
    #[serde(default)]
    pub expr: Option<String>,
    /// Inclusive bounds for `type: int` / `type: float`.
    #[serde(default)]
    pub min: Option<f64>,
    #[serde(default)]
    pub max: Option<f64>,
    /// Reply shown when the answer is rejected.
    #[serde(default)]
    pub error_message: Option<String>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum FieldType {
    /// Any non-empty text (default).
    #[default]
    Text,
    Int,
    Float,
    Bool,
    /// Calendar date in `YYYY-MM-DD` form.
    Date,
    Regex,
    Expr,
}
