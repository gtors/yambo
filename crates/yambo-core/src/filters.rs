//! Template filters: the Ansible/Jinja helpers that minijinja does not
//! ship with. Registered by [`crate::expr::Expr`].

use minijinja::value::Kwargs;
use minijinja::{Environment, Error, ErrorKind, Value};

/// Register every yambo filter on the environment.
pub(crate) fn register(env: &mut Environment<'static>) {
    env.add_filter("fromjson", fromjson);
    env.add_filter("truncate", truncate);
    env.add_filter("combine", combine);
    env.add_filter("dict2items", dict2items);
    env.add_filter("items2dict", items2dict);
    env.add_filter("regex_replace", regex_replace);
    env.add_filter("regex_search", regex_search);
    env.add_filter("regex_findall", regex_findall);
    env.add_filter("ternary", ternary);
    env.add_filter("mandatory", mandatory);
    env.add_filter("flatten", flatten);
    env.add_filter("zip", zip);
    env.add_filter("difference", difference);
    env.add_filter("intersect", intersect);
}

fn err(message: &str) -> Error {
    Error::new(ErrorKind::InvalidOperation, message.to_string())
}

/// minijinja values → serde_json (the filters work on plain JSON).
fn to_json(v: &Value) -> Result<serde_json::Value, Error> {
    serde_json::to_value(v).map_err(|e| err(&format!("{e}")))
}

/// serde_json → minijinja value.
fn to_value(v: serde_json::Value) -> Value {
    Value::from_serialize(&v)
}

/// `fromjson`: parse a JSON string into a value (the counterpart of
/// `tojson`).
fn fromjson(v: Value) -> Result<Value, Error> {
    let Some(s) = v.as_str() else {
        return Err(err("fromjson expects a string"));
    };
    let parsed: serde_json::Value = serde_json::from_str(s)
        .map_err(|e| err(&format!("fromjson failed: {e}")))?;
    Ok(Value::from_serialize(&parsed))
}

/// `truncate`: cut a string to `length` characters (Ansible semantics: the
/// end marker counts towards the length).
fn truncate(
    value: Value,
    length: Option<usize>,
    end: Option<String>,
    kwargs: Kwargs,
) -> Result<Value, Error> {
    let length = match length {
        Some(l) => l,
        None => kwargs
            .get::<Option<usize>>("length")
            .ok()
            .flatten()
            .unwrap_or(255),
    };
    let end = match end {
        Some(e) => e,
        None => kwargs
            .get::<Option<String>>("end")
            .ok()
            .flatten()
            .unwrap_or_else(|| "...".to_string()),
    };
    let Some(s) = value.as_str() else {
        return Err(err("truncate expects a string"));
    };
    let chars: Vec<char> = s.chars().collect();
    if chars.len() <= length {
        return Ok(Value::from(s.to_string()));
    }
    let end_len = end.chars().count();
    if end_len >= length {
        return Ok(Value::from(end.chars().take(length).collect::<String>()));
    }
    let keep = length - end_len;
    Ok(Value::from(format!(
        "{}{}",
        chars[..keep].iter().collect::<String>(),
        end
    )))
}

/// `combine`: merge two objects; the second one wins.
fn combine(a: Value, b: Value) -> Result<Value, Error> {
    let (serde_json::Value::Object(mut map), serde_json::Value::Object(other)) =
        (to_json(&a)?, to_json(&b)?)
    else {
        return Err(err("combine expects two objects"));
    };
    for (k, v) in other {
        map.insert(k, v);
    }
    Ok(to_value(serde_json::Value::Object(map)))
}

/// `dict2items`: object → list of `{key, value}`.
fn dict2items(v: Value) -> Result<Value, Error> {
    let serde_json::Value::Object(map) = to_json(&v)? else {
        return Err(err("dict2items expects an object"));
    };
    let items: Vec<serde_json::Value> = map
        .into_iter()
        .map(|(k, val)| serde_json::json!({ "key": k, "value": val }))
        .collect();
    Ok(to_value(serde_json::Value::Array(items)))
}

/// `items2dict`: list of `{key, value}` → object.
fn items2dict(v: Value) -> Result<Value, Error> {
    let serde_json::Value::Array(items) = to_json(&v)? else {
        return Err(err("items2dict expects a list"));
    };
    let mut map = serde_json::Map::new();
    for item in items {
        let serde_json::Value::Object(obj) = item else {
            return Err(err("items2dict expects a list of {key, value} objects"));
        };
        let Some(serde_json::Value::String(key)) = obj.get("key") else {
            return Err(err("items2dict expects a list of {key, value} objects"));
        };
        let value = obj.get("value").cloned().unwrap_or(serde_json::Value::Null);
        map.insert(key.clone(), value);
    }
    Ok(to_value(serde_json::Value::Object(map)))
}

/// `regex_replace`: replace every match of a pattern. The replacement uses
/// the regex crate syntax (`$1`, `${name}`), not Ansible's `\1`.
fn regex_replace(value: Value, pattern: String, replacement: String) -> Result<Value, Error> {
    let re = regex::Regex::new(&pattern)
        .map_err(|e| err(&format!("regex_replace: invalid pattern: {e}")))?;
    let Some(s) = value.as_str() else {
        return Err(err("regex_replace expects a string"));
    };
    Ok(Value::from(
        re.replace_all(s, replacement.as_str()).to_string(),
    ))
}

/// `regex_search`: the first match, or nothing.
fn regex_search(value: Value, pattern: String) -> Result<Value, Error> {
    let re = regex::Regex::new(&pattern)
        .map_err(|e| err(&format!("regex_search: invalid pattern: {e}")))?;
    let Some(s) = value.as_str() else {
        return Err(err("regex_search expects a string"));
    };
    Ok(match re.find(s) {
        Some(m) => Value::from(m.as_str().to_string()),
        None => Value::from(()),
    })
}

/// `regex_findall`: every match as a list.
fn regex_findall(value: Value, pattern: String) -> Result<Value, Error> {
    let re = regex::Regex::new(&pattern)
        .map_err(|e| err(&format!("regex_findall: invalid pattern: {e}")))?;
    let Some(s) = value.as_str() else {
        return Err(err("regex_findall expects a string"));
    };
    let matches: Vec<Value> = re
        .find_iter(s)
        .map(|m| Value::from(m.as_str().to_string()))
        .collect();
    Ok(Value::from_iter(matches))
}

/// `ternary`: pick one of two values.
fn ternary(cond: Value, if_true: Value, if_false: Value) -> Result<Value, Error> {
    Ok(if cond.is_true() { if_true } else { if_false })
}

/// `mandatory`: fail when the value is undefined.
fn mandatory(value: Value, message: Option<String>) -> Result<Value, Error> {
    if value.is_undefined() || value.is_none() {
        return Err(err(&message.unwrap_or_else(|| "mandatory value is undefined".to_string())));
    }
    Ok(value)
}

/// `flatten`: flatten one level of nesting.
fn flatten(v: Value) -> Result<Value, Error> {
    let serde_json::Value::Array(items) = to_json(&v)? else {
        return Err(err("flatten expects a list"));
    };
    let mut out: Vec<serde_json::Value> = Vec::new();
    for item in items {
        match item {
            serde_json::Value::Array(inner) => out.extend(inner),
            other => out.push(other),
        }
    }
    Ok(to_value(serde_json::Value::Array(out)))
}

/// `zip`: pair up two lists.
fn zip(a: Value, b: Value) -> Result<Value, Error> {
    let (serde_json::Value::Array(x), serde_json::Value::Array(y)) = (to_json(&a)?, to_json(&b)?)
    else {
        return Err(err("zip expects two lists"));
    };
    let pairs: Vec<serde_json::Value> = x
        .into_iter()
        .zip(y)
        .map(|(p, q)| serde_json::Value::Array(vec![p, q]))
        .collect();
    Ok(to_value(serde_json::Value::Array(pairs)))
}

/// `difference`: items of the first list that are not in the second one.
fn difference(a: Value, b: Value) -> Result<Value, Error> {
    let (serde_json::Value::Array(x), serde_json::Value::Array(y)) = (to_json(&a)?, to_json(&b)?)
    else {
        return Err(err("difference expects two lists"));
    };
    let out: Vec<serde_json::Value> = x.into_iter().filter(|i| !y.contains(i)).collect();
    Ok(to_value(serde_json::Value::Array(out)))
}

/// `intersect`: items present in both lists.
fn intersect(a: Value, b: Value) -> Result<Value, Error> {
    let (serde_json::Value::Array(x), serde_json::Value::Array(y)) = (to_json(&a)?, to_json(&b)?)
    else {
        return Err(err("intersect expects two lists"));
    };
    let out: Vec<serde_json::Value> = x.into_iter().filter(|i| y.contains(i)).collect();
    Ok(to_value(serde_json::Value::Array(out)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use minijinja::Environment;

    fn render(template: &str, ctx: serde_json::Value) -> String {
        let mut env = Environment::new();
        register(&mut env);
        env.add_filter("tojson", |v: Value| {
            Ok(Value::from(
                serde_json::to_string(&v).map_err(|e| err(&format!("{e}")))?,
            ))
        });
        env.render_str(template, Value::from_serialize(&ctx)).unwrap()
    }

    #[test]
    fn fromjson_parses_a_json_string() {
        assert_eq!(
            render(r#"{{ '{"a": 1}' | fromjson | tojson }}"#, serde_json::json!({})),
            r#"{"a":1}"#
        );
    }

    #[test]
    fn combine_merges_objects() {
        assert_eq!(
            render(
                r#"{{ {'a': 1} | combine({'b': 2}) | tojson }}"#,
                serde_json::json!({})
            ),
            r#"{"a":1,"b":2}"#
        );
    }

    #[test]
    fn dict_round_trip() {
        assert_eq!(
            render(
                r#"{{ {'a': 1} | dict2items | items2dict | tojson }}"#,
                serde_json::json!({})
            ),
            r#"{"a":1}"#
        );
    }

    #[test]
    fn regex_helpers() {
        let ctx = serde_json::json!({"t": "order-42 shipped"});
        assert_eq!(render(r#"{{ t | regex_search('order-\d+') }}"#, ctx.clone()), "order-42");
        assert_eq!(
            render(r#"{{ t | regex_replace('order-(\d+)', 'id=$1') }}"#, ctx.clone()),
            "id=42 shipped"
        );
        assert_eq!(
            render(r#"{{ t | regex_findall('\d+') | tojson }}"#, ctx),
            r#"["42"]"#
        );
    }

    #[test]
    fn list_helpers() {
        let ctx = serde_json::json!({"a": [1, 2, 3], "b": [2, 3, 4]});
        assert_eq!(render(r#"{{ a | difference(b) | tojson }}"#, ctx.clone()), "[1]");
        assert_eq!(render(r#"{{ a | intersect(b) | tojson }}"#, ctx.clone()), "[2,3]");
        assert_eq!(render(r#"{{ a | zip(b) | tojson }}"#, ctx.clone()), "[[1,2],[2,3],[3,4]]");
        assert_eq!(
            render(r#"{{ [[1,2],[3]] | flatten | tojson }}"#, serde_json::json!({})),
            "[1,2,3]"
        );
    }

    #[test]
    fn truncate_cuts_to_the_requested_length() {
        let ctx = serde_json::json!({"t": "hello world"});
        assert_eq!(render(r#"{{ t | truncate(5) }}"#, ctx.clone()), "he...");
        assert_eq!(render(r#"{{ t | truncate(5, "~") }}"#, ctx.clone()), "hell~");
        // Short enough: unchanged.
        assert_eq!(render(r#"{{ t | truncate(20) }}"#, ctx), "hello world");
    }

    #[test]
    fn ternary_and_mandatory() {
        assert_eq!(
            render(r#"{{ true | ternary('yes', 'no') }}"#, serde_json::json!({})),
            "yes"
        );
        // A missing value is undefined: mandatory turns it into an error.
        let mut env = Environment::new();
        register(&mut env);
        let err = env
            .render_str(r#"{{ nope | mandatory('nope is required') }}"#, Value::from_serialize(&serde_json::json!({})))
            .unwrap_err();
        assert!(err.to_string().contains("nope is required"), "unexpected error: {err}");
    }
}
