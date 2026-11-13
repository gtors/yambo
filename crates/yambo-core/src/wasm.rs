//! WASM transformation runtime using wasmi (lightweight interpreter).
//!
//! The WASM module must export the standard transformation ABI:
//! - `memory` — linear memory
//! - `alloc(size: i32) -> i32` — allocate bytes, return offset
//! - `transform(ptr: i32, len: i32) -> i32` — process input at ptr/len,
//!   return offset to length-prefixed output (u32 LE length + data)
//! - `dealloc(ptr: i32, size: i32)` — free memory (optional)
//!
//! The host writes input JSON bytes to WASM memory, calls the transform
//! function, and reads back the output. The WASM environment has no
//! imports — it is fully sandboxed.

use wasmi::{Config, Engine, Linker, Module, Store};

use crate::ds::{DsError, DsResult};
use serde_json::Value;

/// Fuel (roughly one unit per instruction) a single transform may burn.
/// A module looping forever would otherwise pin the calling thread for good:
/// neither the step timeout nor the pipeline timeout can preempt a
/// synchronous interpreter.
pub const MAX_WASM_FUEL: u64 = 100_000_000;

/// Hard cap on the output length a module may declare. The length prefix is
/// read out of the module's own memory, so without a cap a bogus value turns
/// into a multi-gigabyte allocation before the bounds check can reject it.
pub const MAX_WASM_OUTPUT_BYTES: usize = 16 * 1024 * 1024;

/// Execute a WASM transformation: load the module, write input JSON to
/// memory, call the named function, read back the output.
pub fn run_wasm_transform(
    wasm_bytes: &[u8],
    function: &str,
    input: &Value,
) -> DsResult<Value> {
    run_wasm_transform_with_fuel(wasm_bytes, function, input, MAX_WASM_FUEL)
}

/// Same transformation with an explicit instruction budget.
pub fn run_wasm_transform_with_fuel(
    wasm_bytes: &[u8],
    function: &str,
    input: &Value,
    fuel: u64,
) -> DsResult<Value> {
    let mut config = Config::default();
    config.consume_fuel(true);
    let engine = Engine::new(&config);
    let module = Module::new(&engine, wasm_bytes)
        .map_err(|e| DsError::Other(format!("wasm module load failed: {e}")))?;
    let linker = <Linker<()>>::new(&engine);
    let mut store = Store::new(&engine, ());
    store
        .add_fuel(fuel)
        .map_err(|e| DsError::Other(format!("wasm fuel setup failed: {e}")))?;
    let instance_pre = linker
        .instantiate(&mut store, &module)
        .map_err(|e| DsError::Other(format!("wasm instantiation failed: {e}")))?;
    let instance = instance_pre.start(&mut store).map_err(|e| {
        DsError::Other(format!("wasm start function failed: {e}"))
    })?;
    let _ = instance;

    // Look up required exports.
    let memory = instance
        .get_memory(&mut store, "memory")
        .ok_or_else(|| DsError::Other("wasm module must export 'memory'".to_string()))?;
    let alloc = instance
        .get_typed_func::<i32, i32>(&store, "alloc")
        .map_err(|_| DsError::Other("wasm module must export 'alloc(i32) -> i32'".to_string()))?;
    let transform = instance
        .get_typed_func::<(i32, i32), i32>(&store, function)
        .map_err(|_| {
            DsError::Other(format!(
                "wasm module must export '{function}(i32, i32) -> i32'"
            ))
        })?;
    let dealloc = instance.get_typed_func::<(i32, i32), ()>(&store, "dealloc").ok();

    // Serialize input to JSON bytes.
    let input_bytes = serde_json::to_vec(input)
        .map_err(|e| DsError::Other(format!("input serialization failed: {e}")))?;
    let input_len = input_bytes.len() as i32;

    // Allocate input buffer in WASM memory.
    let input_ptr = alloc
        .call(&mut store, input_len)
        .map_err(|e| DsError::Other(format!("wasm alloc failed: {e}")))?;
    memory
        .write(&mut store, input_ptr as usize, &input_bytes)
        .map_err(|e| DsError::Other(format!("wasm memory write failed: {e}")))?;

    // Call the transform function.
    let output_ptr = transform
        .call(&mut store, (input_ptr, input_len))
        .map_err(|e| DsError::Other(format!("wasm transform failed: {e}")))?;

    // Read output: first 4 bytes = u32 LE output length, then data.
    let mut len_buf = [0u8; 4];
    memory
        .read(&mut store, output_ptr as usize, &mut len_buf)
        .map_err(|e| DsError::Other(format!("wasm memory read (len) failed: {e}")))?;
    let output_len = u32::from_le_bytes(len_buf) as usize;
    if output_len > MAX_WASM_OUTPUT_BYTES {
        return Err(DsError::Other(format!(
            "wasm output declares {output_len} bytes, over the {MAX_WASM_OUTPUT_BYTES} byte limit"
        )));
    }

    let mut output_bytes = vec![0u8; output_len];
    memory
        .read(&mut store, output_ptr as usize + 4, &mut output_bytes)
        .map_err(|e| DsError::Other(format!("wasm memory read (data) failed: {e}")))?;

    // Cleanup (best effort).
    if let Some(dealloc) = &dealloc {
        let _ = dealloc.call(&mut store, (input_ptr, input_len));
        let _ = dealloc.call(&mut store, (output_ptr, (output_len + 4) as i32));
    }

    // Parse the output as JSON.
    serde_json::from_slice(&output_bytes).map_err(|e| {
        DsError::Other(format!(
            "wasm output is not valid JSON: {e}: {}",
            String::from_utf8_lossy(&output_bytes[..output_len.min(output_bytes.len())])
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A minimal WASM module (in .wat text format, auto-parsed by wasmi)
    /// that implements the transformation ABI. The transform function
    /// copies the input and appends `"processed":true` — but for test
    /// simplicity, it just echoes the input length as a JSON string.
    const ECHO_WAT: &str = r#"
        (module
            (memory (export "memory") 1)
            (global $heap (mut i32) (i32.const 1024))
            (func (export "alloc") (param $size i32) (result i32)
                (local $ptr i32)
                (local.set $ptr (global.get $heap))
                (global.set $heap (i32.add (global.get $heap) (local.get $size)))
                (local.get $ptr))
            ;; Echo: allocate output (4-byte len prefix + data), copy input
            (func (export "transform") (param $ptr i32) (param $len i32) (result i32)
                (local $out i32)
                (local.set $out (call 0 (i32.add (i32.const 4) (local.get $len))))
                (i32.store (local.get $out) (local.get $len))
                (memory.copy
                    (i32.add (local.get $out) (i32.const 4))
                    (local.get $ptr)
                    (local.get $len))
                (local.get $out))
            (func (export "dealloc") (param $ptr i32) (param $size i32))
        )
    "#;

    #[test]
    fn endless_loop_runs_out_of_fuel() {
        let wat_src = r#"
            (module
                (memory (export "memory") 1)
                (func (export "alloc") (param i32) (result i32) (i32.const 0))
                (func (export "transform") (param i32) (param i32) (result i32)
                    (loop $forever (br $forever))
                    (i32.const 0)))
        "#;
        let bytes = wat::parse_str(wat_src).unwrap();
        let err = run_wasm_transform_with_fuel(&bytes, "transform", &serde_json::json!({}), 100_000)
            .unwrap_err();
        let msg = err.to_string().to_lowercase();
        assert!(msg.contains("fuel"), "unexpected: {err}");
    }

    #[test]
    fn oversized_output_is_rejected_before_allocation() {
        // The module declares a 2 GiB output: the host must refuse before
        // allocating anything.
        let wat_src = r#"
            (module
                (memory (export "memory") 1)
                (func (export "alloc") (param i32) (result i32) (i32.const 0))
                (func (export "transform") (param i32) (param i32) (result i32)
                    (i32.store (i32.const 0) (i32.const 0x7fffffff))
                    (i32.const 0)))
        "#;
        let bytes = wat::parse_str(wat_src).unwrap();
        let err = run_wasm_transform(&bytes, "transform", &serde_json::json!({})).unwrap_err();
        assert!(err.to_string().contains("byte limit"), "unexpected: {err}");
    }

    #[test]
    fn echo_transform() {
        let engine = Engine::default();
        let wasm_bytes = wat::parse_str(ECHO_WAT).unwrap();
        let module = Module::new(&engine, &wasm_bytes[..]).unwrap();
        let linker = <Linker<()>>::new(&engine);
        let mut store = Store::new(&engine, ());
        let instance = linker
            .instantiate(&mut store, &module)
            .and_then(|pre| pre.start(&mut store))
            .unwrap();

        let memory = instance.get_memory(&store, "memory").unwrap();
        let alloc = instance.get_typed_func::<i32, i32>(&store, "alloc").unwrap();
        let transform = instance
            .get_typed_func::<(i32, i32), i32>(&store, "transform")
            .unwrap();

        let input = br#"{"key": "value"}"#;
        let ptr = alloc.call(&mut store, input.len() as i32).unwrap();
        memory.write(&mut store, ptr as usize, input).unwrap();
        let out_ptr = transform.call(&mut store, (ptr, input.len() as i32)).unwrap();

        let mut len_buf = [0u8; 4];
        memory.read(&mut store, out_ptr as usize, &mut len_buf).unwrap();
        let out_len = u32::from_le_bytes(len_buf) as usize;

        let mut out_data = vec![0u8; out_len];
        memory.read(&mut store, out_ptr as usize + 4, &mut out_data).unwrap();
        assert_eq!(out_data, input);
    }
}
