//! Lua transformation runtime: sandboxed execution of Lua scripts for
//! step-level data transformation. Each call creates a fresh Lua state
//! with dangerous globals removed (no os, io, require, package).
//!
//! The script defines a `transform(data)` function (or a custom-named one)
//! that receives a Lua table (from JSON) and returns a table (serialized
//! back to JSON as the step output).

use mlua::{HookTriggers, Lua, LuaSerdeExt, Value as LuaValue, VmState};
use serde_json::Value;

use crate::ds::{DsError, DsResult};

/// VM instructions a single transform may execute before it is aborted.
/// Without a budget an endless loop pins the calling thread forever — the
/// step and pipeline timeouts cannot preempt a synchronous interpreter.
pub const MAX_LUA_INSTRUCTIONS: u32 = 20_000_000;

/// How often the budget hook fires (instructions between two checks).
const HOOK_EVERY: u32 = 1_000_000;

/// Sandbox a fresh Lua state: remove dangerous globals. Called after
/// `Lua::new()` which loads the standard library.
fn sandbox(lua: &Lua) {
    let globals = lua.globals();
    for name in ["os", "io", "require", "package", "dofile", "loadfile", "load"] {
        globals.set(name, mlua::Value::Nil).ok();
    }
}

/// Execute a Lua transformation: load the script, call the named function
/// with the JSON input, return the result as JSON.
pub fn run_lua_transform(script: &str, function: &str, input: &Value) -> DsResult<Value> {
    run_lua_transform_with_budget(script, function, input, MAX_LUA_INSTRUCTIONS)
}

/// Same transformation with an explicit instruction budget.
pub fn run_lua_transform_with_budget(
    script: &str,
    function: &str,
    input: &Value,
    budget: u32,
) -> DsResult<Value> {
    let lua = Lua::new();
    sandbox(&lua);

    // Bound the interpreter: an endless loop must fail instead of blocking
    // the thread that called us.
    let left = std::cell::Cell::new(budget);
    lua.set_hook(
        HookTriggers {
            every_nth_instruction: Some(HOOK_EVERY),
            ..HookTriggers::new()
        },
        move |_lua, _debug| {
            let remaining = left.get().saturating_sub(HOOK_EVERY);
            left.set(remaining);
            if remaining == 0 {
                Err(mlua::Error::runtime(format!(
                    "lua transform exceeded its budget of {budget} instructions"
                )))
            } else {
                Ok(VmState::Continue)
            }
        },
    );

    // Load the script (this registers the function in globals).
    lua.load(script)
        .exec()
        .map_err(|e| DsError::Other(format!("lua script error: {e}")))?;

    // Convert JSON input to a Lua table.
    let lua_input = lua
        .to_value(input)
        .map_err(|e| DsError::Other(format!("input serialization failed: {e}")))?;

    // Call the named function.
    let globals = lua.globals();
    let func: mlua::Function = globals
        .get(function)
        .map_err(|_| {
            DsError::Other(format!(
                "lua script does not define function '{function}'"
            ))
        })?;
    let result: LuaValue = func
        .call(lua_input)
        .map_err(|e| DsError::Other(format!("lua function '{function}' error: {e}")))?;

    // Convert the result back to JSON.
    lua.from_value(result)
        .map_err(|e| DsError::Other(format!("lua result serialization failed: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn inline_transform() {
        let script = r#"
            function transform(data)
                data.processed = true
                data.display = data.first .. " " .. data.last
                return data
            end
        "#;
        let input = json!({"first": "Ada", "last": "Lovelace"});
        let out = run_lua_transform(script, "transform", &input).unwrap();
        assert_eq!(out["processed"], true);
        assert_eq!(out["display"], "Ada Lovelace");
    }

    #[test]
    fn array_input() {
        let script = r#"
            function transform(items)
                local total = 0
                for _, item in ipairs(items) do
                    total = total + item.price
                end
                return { total = total, count = #items }
            end
        "#;
        let input = json!([{"price": 10}, {"price": 20}, {"price": 30}]);
        let out = run_lua_transform(script, "transform", &input).unwrap();
        assert_eq!(out["total"], 60);
        assert_eq!(out["count"], 3);
    }

    #[test]
    fn custom_function_name() {
        let script = r#"
            function normalize(data)
                data.normalized = true
                return data
            end
        "#;
        let input = json!({"a": 1});
        let out = run_lua_transform(script, "normalize", &input).unwrap();
        assert_eq!(out["normalized"], true);
    }

    #[test]
    fn missing_function_is_an_error() {
        let script = "x = 1";
        let input = json!({});
        let err = run_lua_transform(script, "transform", &input).unwrap_err();
        assert!(err.to_string().contains("does not define"), "unexpected: {err}");
    }

    #[test]
    fn sandbox_blocks_io() {
        let script = r#"
            function transform(data)
                local f = io.open("/etc/passwd", "r")
                return { data = data }
            end
        "#;
        let input = json!({});
        let err = run_lua_transform(script, "transform", &input).unwrap_err();
        assert!(err.to_string().contains("lua function"), "sandbox must block io: {err}");
    }

    #[test]
    fn endless_loop_is_stopped_by_the_instruction_budget() {
        let script = "function transform(data) while true do end end";
        let err = run_lua_transform_with_budget(script, "transform", &json!({}), 2_000_000)
            .unwrap_err();
        assert!(err.to_string().contains("budget"), "unexpected: {err}");
    }

    #[test]
    fn a_script_within_its_budget_still_runs() {
        let script = "function transform(data) return { n = 1 } end";
        let out = run_lua_transform_with_budget(script, "transform", &json!({}), 2_000_000)
            .unwrap();
        assert_eq!(out["n"], 1);
    }

    #[test]
    fn runtime_error_is_reported() {
        let script = r#"
            function transform(data)
                error("something went wrong: " .. tostring(data.missing_field))
            end
        "#;
        let input = json!({});
        let err = run_lua_transform(script, "transform", &input).unwrap_err();
        assert!(err.to_string().contains("something went wrong"), "unexpected: {err}");
    }
}
