//! Multi-file specs, with Ansible-style static import semantics.
//!
//! Two mechanisms, both resolved at **parse time** (before env expansion):
//!
//! 1. **`import` directive** — merges/splices the content of another file
//!    into the surrounding structure, alongside inline content:
//!
//!    ```yaml
//!    datasources:
//!      proc: {...}                    # inline entry
//!      import: analytics.yaml         # file's keys merge in (must be a mapping)
//!    handlers:
//!      - { on: {command: a}, reply: {text: hi} }   # inline item
//!      - import: handlers/report.yaml # file's items splice in here
//!      - { ... }                      # more inline items
//!    ```
//!
//!    In mappings, imported keys merge with the parent (duplicate keys are
//!    errors — no silent shadowing). In sequences, the directive item is
//!    replaced by the imported items at that position. The directive value
//!    is a path or a list of paths.
//!
//! 2. **`!include` tag** — node replacement shorthand:
//!    `key: !include file.yaml` makes the key's value exactly the file's
//!    content. Convenient for maximal-split setups where nothing is inline.
//!
//! `import` is a **reserved key** across the spec tree. In sequences it must
//! be the only key of the item; in mappings it cannot be combined as a data
//! key (a datasource named "import" is not expressible).
//!
//! Imports nest (imported files may import further files, resolving paths
//! relative to their own location); cycles are detected and reported with
//! the full chain; nesting depth is capped.

use std::path::{Path, PathBuf};

use serde_yaml_ng::Value;

use super::SpecError;

const MAX_IMPORT_DEPTH: usize = 16;

const IMPORT_KEY: &str = "import";
const INCLUDE_TAG: &str = "!include";

/// Expand all `import` directives and `!include` tags in the tree.
///
/// Imported files must resolve inside `base_dir` (the spec's directory)
/// unless `bot.imports.allow_outside: true` opts out: an import path must
/// not be able to read arbitrary host files.
pub fn expand(value: &mut Value, base_dir: &Path) -> Result<(), SpecError> {
    let root = base_dir.canonicalize().map_err(|e| {
        SpecError::Include(format!(
            "cannot resolve the spec directory '{}': {e}",
            base_dir.display()
        ))
    })?;
    let allow_outside = allow_outside_imports(value);
    let mut stack: Vec<PathBuf> = Vec::new();
    expand_node(value, base_dir, &root, allow_outside, &mut stack, 0)
}

/// `bot.imports.allow_outside` — read from the raw tree because imports
/// are expanded before deserialization.
fn allow_outside_imports(value: &Value) -> bool {
    value
        .get("bot")
        .and_then(|b| b.get("imports"))
        .and_then(|i| i.get("allow_outside"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
}

fn expand_node(
    value: &mut Value,
    base_dir: &Path,
    root: &Path,
    allow_outside: bool,
    stack: &mut Vec<PathBuf>,
    depth: usize,
) -> Result<(), SpecError> {
    if depth > MAX_IMPORT_DEPTH {
        return Err(SpecError::Include(format!(
            "import depth exceeds {MAX_IMPORT_DEPTH} (cycle?)"
        )));
    }
    match value {
        Value::Tagged(tagged) => {
            if tagged.tag != serde_yaml_ng::value::Tag::new(INCLUDE_TAG) {
                return Err(SpecError::Include(format!(
                    "unsupported tag '{}': only '{INCLUDE_TAG}' is supported",
                    tagged.tag
                )));
            }
            let Some(path_str) = tagged.value.as_str() else {
                return Err(SpecError::Include(
                    "!include expects a string file path".to_string(),
                ));
            };
            *value = load_and_expand(base_dir, path_str, root, allow_outside, stack, depth)?;
        }
        Value::Sequence(seq) => {
            // Take ownership so directive splicing cannot shift indices.
            let old = std::mem::take(seq);
            let mut items = Vec::with_capacity(old.len());
            for item in old {
                if is_import_item(&item)? {
                    let directive = item
                        .get(&Value::String(IMPORT_KEY.into()))
                        .expect("is_import_item checked the key exists");
                    for path in import_paths(directive)? {
                        let content =
                            load_and_expand(base_dir, &path, root, allow_outside, stack, depth)?;
                        match content {
                            // A file holding a list splices item-by-item; a
                            // single mapping counts as one list item.
                            Value::Sequence(imported) => items.extend(imported),
                            other => items.push(other),
                        }
                    }
                } else {
                    let mut item = item;
                    expand_node(
                        &mut item,
                        base_dir,
                        root,
                        allow_outside,
                        stack,
                        depth + 1,
                    )?;
                    items.push(item);
                }
            }
            *seq = items;
        }
        Value::Mapping(map) => {
            // The `import` key merges sibling content; remove it before
            // walking values.
            let import_value = map.remove(&Value::String(IMPORT_KEY.into()));
            if let Some(import_value) = import_value {
                for path in import_paths(&import_value)? {
                    let content =
                        load_and_expand(base_dir, &path, root, allow_outside, stack, depth)?;
                    let Value::Mapping(imported) = content else {
                        return Err(SpecError::Include(format!(
                            "import '{path}' must contain a mapping to merge here"
                        )));
                    };
                    merge_map(map, imported, &path)?;
                }
            }
            for (_, v) in map.iter_mut() {
                expand_node(v, base_dir, root, allow_outside, stack, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Sequence items: a mapping whose only key is `import` is a directive.
fn is_import_item(item: &Value) -> Result<bool, SpecError> {
    match item {
        Value::Mapping(map) => {
            let has = map.contains_key(&Value::String(IMPORT_KEY.into()));
            if has && map.len() != 1 {
                return Err(SpecError::Include(
                    "reserved key 'import' must be the only key of an import \
                     directive inside a list"
                        .to_string(),
                ));
            }
            Ok(has)
        }
        _ => Ok(false),
    }
}

/// Directive value: a path string or a list of path strings.
fn import_paths(value: &Value) -> Result<Vec<String>, SpecError> {
    match value {
        Value::String(s) => Ok(vec![s.clone()]),
        Value::Sequence(items) => {
            let mut paths = Vec::with_capacity(items.len());
            for item in items {
                match item.as_str() {
                    Some(s) => paths.push(s.to_string()),
                    None => {
                        return Err(SpecError::Include(
                            "import expects a file path or a list of file paths".to_string(),
                        ))
                    }
                }
            }
            Ok(paths)
        }
        _ => Err(SpecError::Include(
            "reserved key 'import' expects a file path or a list of file paths".to_string(),
        )),
    }
}

/// Merge an imported mapping into the parent; duplicate keys are errors.
fn merge_map(
    target: &mut serde_yaml_ng::Mapping,
    imported: serde_yaml_ng::Mapping,
    source: &str,
) -> Result<(), SpecError> {
    for (k, v) in imported {
        if target.contains_key(&k) {
            return Err(SpecError::Include(format!(
                "import '{source}': duplicate key '{}'",
                render_key(&k)
            )));
        }
        target.insert(k, v);
    }
    Ok(())
}

fn render_key(k: &Value) -> String {
    match k {
        Value::String(s) => s.clone(),
        other => format!("{other:?}"),
    }
}

/// Load one file, recursively expanding its imports (relative to its own
/// directory), with cycle detection through the stack of open files.
#[allow(clippy::too_many_arguments)]
fn load_and_expand(
    base_dir: &Path,
    path_str: &str,
    root: &Path,
    allow_outside: bool,
    stack: &mut Vec<PathBuf>,
    depth: usize,
) -> Result<Value, SpecError> {
    if depth + 1 > MAX_IMPORT_DEPTH {
        return Err(SpecError::Include(format!(
            "import depth exceeds {MAX_IMPORT_DEPTH} (cycle?)"
        )));
    }
    let path = resolve_path(base_dir, path_str);
    let canonical = path
        .canonicalize()
        .map_err(|e| SpecError::Include(format!("cannot read import '{path_str}': {e}")))?;
    if !allow_outside && !canonical.starts_with(root) {
        return Err(SpecError::Include(format!(
            "import '{path_str}' resolves to '{}', outside the spec directory '{}': \
             imports may not read arbitrary host files (set bot.imports.allow_outside: true \
             to opt in)",
            canonical.display(),
            root.display()
        )));
    }
    if let Some(start) = stack.iter().position(|p| *p == canonical) {
        let mut chain: Vec<String> = stack
            .iter()
            .skip(start)
            .chain(std::iter::once(&canonical))
            .map(|p| p.display().to_string())
            .collect();
        chain.push(chain[0].clone());
        return Err(SpecError::Include(format!(
            "import cycle detected: {}",
            chain.join(" -> ")
        )));
    }
    let raw = std::fs::read_to_string(&path).map_err(|e| {
        SpecError::Include(format!("cannot read import '{}': {e}", path.display()))
    })?;
    let mut content: Value = serde_yaml_ng::from_str(&raw)
        .map_err(|e| SpecError::Include(format!("{}: {e}", path.display())))?;
    let dir = path.parent().unwrap_or(Path::new(".")).to_path_buf();
    stack.push(canonical);
    let result = expand_node(&mut content, &dir, root, allow_outside, stack, depth + 1);
    stack.pop();
    result?;
    Ok(content)
}

fn resolve_path(base_dir: &Path, path_str: &str) -> PathBuf {
    let path = Path::new(path_str);
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        base_dir.join(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(yaml: &str) -> Value {
        serde_yaml_ng::from_str(yaml).expect("yaml parses")
    }

    fn write(path: &Path, yaml: &str) {
        std::fs::write(path, yaml).unwrap();
    }

    // ---- !include (node replacement) ----

    #[test]
    fn include_replaces_the_node() {
        let dir = tempfile::tempdir().unwrap();
        write(&dir.path().join("ds.yaml"), "proc:\n  type: exec\n  argv: [\"/bin/echo\"]\n");
        let mut value = parse("datasources: !include ds.yaml\n");
        expand(&mut value, dir.path()).unwrap();
        assert_eq!(value["datasources"]["proc"]["type"], parse("\"exec\""));
    }

    #[test]
    fn include_inside_sequence_items() {
        let dir = tempfile::tempdir().unwrap();
        write(
            &dir.path().join("h1.yaml"),
            "on:\n  command: a\nreply:\n  text: hi\n",
        );
        let yaml = "handlers:\n  - !include h1.yaml\n  - on: \"*\"\n    reply:\n      text: fb\n";
        let mut value = parse(yaml);
        expand(&mut value, dir.path()).unwrap();
        assert_eq!(value["handlers"][0]["on"]["command"], parse("a"));
        assert_eq!(value["handlers"][0]["reply"]["text"], parse("hi"));
        assert_eq!(value["handlers"][1]["reply"]["text"], parse("fb"));
    }

    #[test]
    fn imports_outside_the_spec_directory_are_rejected() {
        let outer = tempfile::tempdir().unwrap();
        let spec_dir = outer.path().join("spec");
        std::fs::create_dir(&spec_dir).unwrap();
        write(&outer.path().join("secret.yaml"), "x:\n  v: 1\n");
        write(&spec_dir.join("bot.yaml"), "import: ../secret.yaml\n");

        let mut value = parse("data:\n  import: bot.yaml\n");
        let err = expand(&mut value, &spec_dir).unwrap_err();
        assert!(
            err.to_string().contains("outside the spec directory"),
            "unexpected error: {err}"
        );

        // The opt-in allows it.
        let mut value = parse(
            "bot:\n  imports:\n    allow_outside: true\ndata:\n  import: bot.yaml\n",
        );
        expand(&mut value, &spec_dir).unwrap();
        assert_eq!(value["data"]["x"]["v"], parse("1"));
    }

    #[test]
    fn unknown_tags_are_rejected() {
        let mut value = parse("x: !unknown thing\n");
        let err = expand(&mut value, Path::new(".")).unwrap_err();
        assert!(err.to_string().contains("only '!include'"), "unexpected error: {err}");
    }

    // ---- import: map merging ----

    #[test]
    fn import_merges_map_alongside_inline_keys() {
        let dir = tempfile::tempdir().unwrap();
        write(
            &dir.path().join("ds.yaml"),
            "analytics:\n  type: exec\n  argv: [\"/bin/echo\"]\n",
        );
        let yaml =
            "datasources:\n  proc:\n    type: exec\n    argv: [\"/bin/true\"]\n  import: ds.yaml\n";
        let mut value = parse(yaml);
        expand(&mut value, dir.path()).unwrap();
        assert_eq!(value["datasources"]["proc"]["type"], parse("\"exec\""));
        assert_eq!(value["datasources"]["analytics"]["type"], parse("\"exec\""));
    }

    #[test]
    fn import_map_conflict_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        write(&dir.path().join("ds.yaml"), "proc:\n  type: exec\n  argv: [\"/bin/echo\"]\n");
        let yaml =
            "datasources:\n  proc:\n    type: exec\n    argv: [\"/bin/true\"]\n  import: ds.yaml\n";
        let mut value = parse(yaml);
        let err = expand(&mut value, dir.path()).unwrap_err();
        assert!(
            err.to_string().contains("duplicate key 'proc'"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn import_works_for_nested_maps() {
        let dir = tempfile::tempdir().unwrap();
        write(
            &dir.path().join("q.yaml"),
            "q1:\n  sql: SELECT 1\n  params: []\nq2:\n  sql: SELECT 2\n  params: []\n",
        );
        let yaml =
            "datasources:\n  db:\n    type: postgres\n    dsn: x\n    queries:\n      import: q.yaml\n";
        let mut value = parse(yaml);
        expand(&mut value, dir.path()).unwrap();
        assert_eq!(
            value["datasources"]["db"]["queries"]["q2"]["sql"],
            parse("SELECT 2")
        );
    }

    // ---- import: list splicing ----

    #[test]
    fn import_splices_list_items_in_place() {
        let dir = tempfile::tempdir().unwrap();
        write(
            &dir.path().join("two.yaml"),
            "- on:\n    command: a\n  reply:\n    text: A\n- on:\n    command: b\n  reply:\n    text: B\n",
        );
        let yaml = format!(
            "handlers:\n  - on: {{command: first}}\n    reply: {{text: F}}\n  - import: {}\n  - on: {{command: last}}\n    reply: {{text: L}}\n",
            dir.path().join("two.yaml").display()
        );
        let mut value = parse(&yaml);
        expand(&mut value, dir.path()).unwrap();
        let handlers = value["handlers"].as_sequence().unwrap();
        assert_eq!(handlers.len(), 4, "got: {handlers:?}");
        assert_eq!(handlers[0]["on"]["command"], parse("first"));
        assert_eq!(handlers[1]["on"]["command"], parse("a"));
        assert_eq!(handlers[2]["on"]["command"], parse("b"));
        assert_eq!(handlers[3]["on"]["command"], parse("last"));
    }

    #[test]
    fn import_single_mapping_file_is_one_list_item() {
        let dir = tempfile::tempdir().unwrap();
        write(
            &dir.path().join("one.yaml"),
            "on:\n  command: a\nreply:\n  text: A\n",
        );
        let yaml = format!(
            "handlers:\n  - import: {}\n",
            dir.path().join("one.yaml").display()
        );
        let mut value = parse(&yaml);
        expand(&mut value, dir.path()).unwrap();
        assert_eq!(value["handlers"].as_sequence().unwrap().len(), 1);
        assert_eq!(value["handlers"][0]["on"]["command"], parse("a"));
        assert_eq!(value["handlers"][0]["reply"]["text"], parse("A"));
    }

    #[test]
    fn import_accepts_multiple_files() {
        let dir = tempfile::tempdir().unwrap();
        write(&dir.path().join("a.yaml"), "x1:\n  v: 1\n");
        write(&dir.path().join("b.yaml"), "x2:\n  v: 2\n");
        let yaml = "data:\n  import: [a.yaml, b.yaml]\n";
        let mut value = parse(yaml);
        expand(&mut value, dir.path()).unwrap();
        assert_eq!(value["data"]["x1"]["v"], parse("1"));
        assert_eq!(value["data"]["x2"]["v"], parse("2"));
    }

    // ---- nesting, cycles, errors ----

    #[test]
    fn imports_nest_relatively() {
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("nested");
        std::fs::create_dir(&nested).unwrap();
        write(&nested.join("leaf.yaml"), "leaf:\n  v: 1\n");
        // ds.yaml (in dir/) imports nested/leaf.yaml relative to itself.
        write(&dir.path().join("ds.yaml"), "import: nested/leaf.yaml\n");
        let mut value = parse("data:\n  import: ds.yaml\n");
        expand(&mut value, dir.path()).unwrap();
        assert_eq!(value["data"]["leaf"]["v"], parse("1"));
    }

    #[test]
    fn import_cycle_is_detected() {
        let dir = tempfile::tempdir().unwrap();
        write(&dir.path().join("a.yaml"), "import: b.yaml\n");
        write(&dir.path().join("b.yaml"), "import: a.yaml\n");
        let mut value = parse("root:\n  import: a.yaml\n");
        let err = expand(&mut value, dir.path()).unwrap_err();
        assert!(err.to_string().contains("cycle"), "unexpected error: {err}");
        assert!(err.to_string().contains(" -> "), "cycle chain expected: {err}");
    }

    #[test]
    fn import_missing_file_names_the_path() {
        let dir = tempfile::tempdir().unwrap();
        let mut value = parse("x:\n  import: nope.yaml\n");
        let err = expand(&mut value, dir.path()).unwrap_err();
        assert!(err.to_string().contains("nope.yaml"), "unexpected error: {err}");
    }

    #[test]
    fn import_in_list_item_must_be_the_only_key() {
        let mut value = parse("handlers:\n  - import: x.yaml\n    on: {command: a}\n");
        let err = expand(&mut value, Path::new(".")).unwrap_err();
        assert!(err.to_string().contains("only key"), "unexpected error: {err}");
    }

    #[test]
    fn import_with_non_path_value_is_rejected() {
        let mut value = parse("datasources:\n  import:\n    type: exec\n");
        let err = expand(&mut value, Path::new(".")).unwrap_err();
        assert!(err.to_string().contains("file path"), "unexpected error: {err}");
    }

    #[test]
    fn same_file_imported_twice_sequentially_is_fine() {
        let dir = tempfile::tempdir().unwrap();
        let h = dir.path().join("h.yaml");
        write(&h, "on:\n  command: a\nreply:\n  text: hi\n");
        let yaml = format!(
            "handlers:\n  - import: {}\n  - import: {}\n",
            h.display(),
            h.display()
        );
        let mut value = parse(&yaml);
        expand(&mut value, dir.path()).unwrap();
        assert_eq!(value["handlers"].as_sequence().unwrap().len(), 2);
    }
}

