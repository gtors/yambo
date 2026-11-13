//! Template engine: minijinja is the single templating engine in yambo
//! (spec params, prompts, `when` conditions, reply rendering).

use std::sync::Arc;

use minijinja::{Environment, Value};

use crate::spec::i18n::I18nSpec;

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct ExprError {
    message: String,
}

impl ExprError {
    fn syntax(message: String) -> Self {
        ExprError { message }
    }
}

/// A configured minijinja environment with yambo filters and, when an i18n
/// catalog is loaded, the global `t("key")` translation function (it reads
/// the resolved `lang` from the template state).
#[derive(Debug)]
pub struct Expr {
    env: Environment<'static>,
}

impl Default for Expr {
    fn default() -> Self {
        Self::new()
    }
}

impl Expr {
    pub fn new() -> Self {
        Self::with_i18n(None)
    }

    /// Environment with an i18n catalog: registers the global `t` function.
    pub fn with_i18n(i18n: Option<Arc<I18nSpec>>) -> Self {
        let mut env = Environment::new();
        env.add_filter("tojson", tojson_filter);
        env.add_filter("tg_escape", tg_escape_filter);
        env.add_filter("tg_escape_v2", tg_escape_v2_filter);
        crate::filters::register(&mut env);
        if let Some(spec) = i18n {
            env.add_function("t", move |state: &minijinja::State<'_, '_>, key: String| -> Result<String, minijinja::Error> {
                let lang = state
                    .lookup("lang")
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_else(|| spec.default.clone());
                spec.resolve(&key, &lang).ok_or_else(|| {
                    minijinja::Error::new(
                        minijinja::ErrorKind::InvalidOperation,
                        format!("unknown i18n key '{key}'"),
                    )
                })
            });
        }
        Expr { env }
    }

    /// Render a template against the run context.
    pub fn render(&self, template: &str, ctx: &serde_json::Value) -> Result<String, ExprError> {
        self.env
            .render_str(template, Value::from_serialize(ctx))
            .map_err(|e| ExprError::syntax(e.to_string()))
    }

    /// Evaluate a boolean expression (`when` conditions). Accepts both a raw
    /// expression (`steps.users.rows | length > 0`) and a `{{ ... }}`-wrapped
    /// form for convenience.
    pub fn eval_bool(&self, expr: &str, ctx: &serde_json::Value) -> Result<bool, ExprError> {
        let compiled = self
            .env
            .compile_expression(&strip_braces(expr))
            .map_err(|e| ExprError::syntax(e.to_string()))?;
        let v = compiled
            .eval(Value::from_serialize(ctx))
            .map_err(|e| ExprError::syntax(e.to_string()))?;
        Ok(v.is_true())
    }

    /// Parse-check a template without rendering.
    pub fn check_template(&self, template: &str) -> Result<(), ExprError> {
        self.env
            .template_from_str(template)
            .map_err(|e| ExprError::syntax(e.to_string()))?;
        Ok(())
    }

    /// Parse-check a boolean expression without evaluating.
    pub fn check_expr(&self, expr: &str) -> Result<(), ExprError> {
        self.env
            .compile_expression(&strip_braces(expr))
            .map_err(|e| ExprError::syntax(e.to_string()))?;
        Ok(())
    }
}

/// `when` conditions may be written as raw expressions or `{{ ... }}`.
fn strip_braces(s: &str) -> &str {
    let t = s.trim();
    if t.starts_with("{{") && t.ends_with("}}") {
        t[2..t.len() - 2].trim()
    } else {
        t
    }
}

/// Serialize a value to compact JSON (same role as Jinja2's `tojson`).
fn tojson_filter(v: Value) -> Result<Value, minijinja::Error> {
    let s = serde_json::to_string(&v).map_err(|e| {
        minijinja::Error::new(
            minijinja::ErrorKind::InvalidOperation,
            format!("tojson failed: {e}"),
        )
    })?;
    Ok(Value::from(s))
}

/// Escape legacy-Markdown special characters (`_`, `*`, `` ` ``, `[`) so the
/// rendered text stays literal.
fn tg_escape_filter(v: Value) -> Result<Value, minijinja::Error> {
    let Some(s) = v.as_str() else {
        return Err(minijinja::Error::new(
            minijinja::ErrorKind::InvalidOperation,
            "tg_escape expects a string",
        ));
    };
    let mut out = String::with_capacity(s.len() * 2);
    for c in s.chars() {
        match c {
            '_' | '*' | '[' | '`' => {
                out.push('\\');
                out.push(c);
            }
            _ => out.push(c),
        }
    }
    Ok(Value::from(out))
}

/// Escape all MarkdownV2 special characters so rendered text stays literal.
fn tg_escape_v2_filter(v: Value) -> Result<Value, minijinja::Error> {
    let Some(s) = v.as_str() else {
        return Err(minijinja::Error::new(
            minijinja::ErrorKind::InvalidOperation,
            "tg_escape_v2 expects a string",
        ));
    };
    let mut out = String::with_capacity(s.len() * 2);
    for c in s.chars() {
        match c {
            '_' | '*' | '[' | ']' | '(' | ')' | '`' | '>' | '#' | '+' | '-' | '=' | '|'
            | '{' | '}' | '.' | '!' | '~' | '\\' => {
                out.push('\\');
                out.push(c);
            }
            _ => out.push(c),
        }
    }
    Ok(Value::from(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn renders_context() {
        let expr = Expr::new();
        let ctx = json!({"args": {"name": "world"}, "steps": {"s": {"text": "hi"}}});
        assert_eq!(expr.render("Hello {{ args.name }}", &ctx).unwrap(), "Hello world");
        assert_eq!(expr.render("{{ steps.s.text }}", &ctx).unwrap(), "hi");
    }

    #[test]
    fn tojson_and_length_filters() {
        let expr = Expr::new();
        let ctx = json!({"steps": {"users": {"rows": [1, 2, 3]}}});
        assert_eq!(expr.render("{{ steps.users.rows | tojson }}", &ctx).unwrap(), "[1,2,3]");
        assert_eq!(
            expr.render("{{ steps.users.rows | length }}", &ctx).unwrap(),
            "3"
        );
    }

    #[test]
    fn tg_escape_escapes_markdown_specials() {
        let expr = Expr::new();
        let ctx = json!({"v": "a_b*c[d`e"});
        assert_eq!(expr.render("{{ v | tg_escape }}", &ctx).unwrap(), "a\\_b\\*c\\[d\\`e");
    }

    #[test]
    fn tg_escape_v2_escapes_all_specials() {
        let expr = Expr::new();
        let ctx = json!({"v": "a_b*c[d]e(f)g`h>i#j+k-l=m|n{o}p.q!r~s\\t"});
        let expected = "a\\_b\\*c\\[d\\]e\\(f\\)g\\`h\\>i\\#j\\+k\\-l\\=m\\|n\\{o\\}p\\.q\\!r\\~s\\\\t";
        assert_eq!(expr.render("{{ v | tg_escape_v2 }}", &ctx).unwrap(), expected);
    }

    #[test]
    fn eval_bool_raw_and_braced() {
        let expr = Expr::new();
        let ctx = json!({"rows": [1]});
        assert!(expr.eval_bool("rows | length > 0", &ctx).unwrap());
        assert!(expr.eval_bool("{{ rows | length == 1 }}", &ctx).unwrap());
        assert!(!expr.eval_bool("rows | length > 5", &ctx).unwrap());
    }

    #[test]
    fn bad_template_reports_error() {
        let expr = Expr::new();
        assert!(expr.check_template("{{ unclosed").is_err());
        assert!(expr.check_expr("1 +").is_err());
    }

    #[test]
    fn undefined_reference_errors() {
        let expr = Expr::new();
        let ctx = json!({});
        assert!(expr.render("{{ args.missing }}", &ctx).is_err());
    }
}
