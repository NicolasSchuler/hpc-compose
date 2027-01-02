use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

fn repo_src_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("src")
}

fn discover_top_level_modules(src_dir: &Path) -> BTreeSet<String> {
    let mut modules = BTreeSet::new();
    let entries = fs::read_dir(src_dir).expect("read src directory");
    for entry in entries {
        let entry = entry.expect("src entry");
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if path.is_file() && name.ends_with(".rs") {
            let stem = name.trim_end_matches(".rs");
            if !matches!(stem, "lib" | "main" | "tests") && !stem.ends_with("_tests") {
                modules.insert(stem.to_string());
            }
        } else if path.is_dir() && name != "bin" && path.join("mod.rs").is_file() {
            modules.insert(name.to_string());
        }
    }
    modules
}

fn collect_production_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let mut entries = fs::read_dir(dir)
        .expect("read dir")
        .map(|e| e.expect("dir entry").path())
        .collect::<Vec<_>>();
    entries.sort();
    for path in entries {
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if path.is_dir() {
            if dir == repo_src_dir() && name == "bin" {
                continue;
            }
            if name == "tests" {
                continue;
            }
            collect_production_files(&path, out);
        } else if name.ends_with(".rs") {
            if dir == repo_src_dir() && matches!(name, "lib.rs" | "main.rs") {
                continue;
            }
            if name == "tests.rs" || name.ends_with("_tests.rs") {
                continue;
            }
            out.push(path);
        }
    }
}

fn module_of_file(src_dir: &Path, path: &Path) -> String {
    let rel = path.strip_prefix(src_dir).expect("relative to src");
    let first = rel
        .components()
        .next()
        .expect("non-empty relative path")
        .as_os_str()
        .to_string_lossy();
    first.trim_end_matches(".rs").to_string()
}

fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn skip_ascii_ws(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    i
}

fn read_ident(bytes: &[u8], start: usize) -> (&[u8], usize) {
    let mut i = start;
    while i < bytes.len() && is_ident_char(bytes[i]) {
        i += 1;
    }
    (&bytes[start..i], i)
}

fn trim_ascii_ws(bytes: &[u8]) -> &[u8] {
    let mut start = 0;
    let mut end = bytes.len();
    while start < end && bytes[start].is_ascii_whitespace() {
        start += 1;
    }
    while end > start && bytes[end - 1].is_ascii_whitespace() {
        end -= 1;
    }
    &bytes[start..end]
}

fn is_cfg_test_predicate(raw: &[u8]) -> bool {
    let trimmed = trim_ascii_ws(raw);
    if trimmed == b"test" {
        return true;
    }
    let (kw, after_kw) = read_ident(trimmed, 0);
    if kw != b"all" {
        return false;
    }
    let open = skip_ascii_ws(trimmed, after_kw);
    if trimmed.get(open) != Some(&b'(') {
        return false;
    }
    let close = skip_balanced(trimmed, open, b'(', b')');
    if close == 0 || trimmed.get(close - 1) != Some(&b')') {
        return false;
    }
    if skip_ascii_ws(trimmed, close) != trimmed.len() {
        return false;
    }
    let inner = &trimmed[open + 1..close - 1];
    let mut depth = 0_usize;
    let mut part_start = 0_usize;
    for (idx, &b) in inner.iter().enumerate() {
        match b {
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                if is_cfg_test_predicate(&inner[part_start..idx]) {
                    return true;
                }
                part_start = idx + 1;
            }
            _ => {}
        }
    }
    is_cfg_test_predicate(&inner[part_start..])
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CfgTestAttr {
    Outer(usize),
    Inner(usize),
}

fn match_cfg_test_attr(bytes: &[u8], start: usize) -> Option<CfgTestAttr> {
    if bytes.get(start) != Some(&b'#') {
        return None;
    }
    let (is_inner, body_start) =
        if bytes.get(start + 1) == Some(&b'!') && bytes.get(start + 2) == Some(&b'[') {
            (true, start + 3)
        } else if bytes.get(start + 1) == Some(&b'[') {
            (false, start + 2)
        } else {
            return None;
        };
    let mut i = skip_ascii_ws(bytes, body_start);
    let (cfg_kw, next) = read_ident(bytes, i);
    if cfg_kw != b"cfg" {
        return None;
    }
    i = skip_ascii_ws(bytes, next);
    if bytes.get(i) != Some(&b'(') {
        return None;
    }
    let close_paren = skip_balanced(bytes, i, b'(', b')');
    if close_paren == 0 || bytes.get(close_paren - 1) != Some(&b')') {
        return None;
    }
    if !is_cfg_test_predicate(&bytes[i + 1..close_paren - 1]) {
        return None;
    }
    i = skip_ascii_ws(bytes, close_paren);
    if bytes.get(i) != Some(&b']') {
        return None;
    }
    let after = i + 1;
    Some(if is_inner {
        CfgTestAttr::Inner(after)
    } else {
        CfgTestAttr::Outer(after)
    })
}

fn skip_balanced(bytes: &[u8], start: usize, open: u8, close: u8) -> usize {
    let len = bytes.len();
    let mut i = start + 1;
    let mut depth = 1_usize;
    while i < len && depth > 0 {
        if bytes[i] == open {
            depth += 1;
        } else if bytes[i] == close {
            depth -= 1;
        }
        i += 1;
    }
    i
}

fn strip_cfg_test_items(sanitized: &str) -> String {
    let bytes = sanitized.as_bytes();
    let len = bytes.len();
    let mut out = Vec::with_capacity(len);
    let mut i = 0;

    while i < len {
        let Some(matched) = match_cfg_test_attr(bytes, i) else {
            out.push(bytes[i]);
            i += 1;
            continue;
        };

        let after_attr = match matched {
            CfgTestAttr::Inner(after) => {
                // Inner `#![cfg(test)]` / `#![cfg(all(..., test, ...))]` applies
                // to the enclosing file or module block until its closing `}`.
                i = after;
                let mut brace_depth = 0_usize;
                while i < len {
                    match bytes[i] {
                        b'{' => {
                            brace_depth += 1;
                            i += 1;
                        }
                        b'}' => {
                            if brace_depth == 0 {
                                break;
                            }
                            brace_depth -= 1;
                            i += 1;
                        }
                        _ => i += 1,
                    }
                }
                out.push(b' ');
                continue;
            }
            CfgTestAttr::Outer(after) => after,
        };

        // Skip any stacked outer attributes attached to the same item.
        i = skip_ascii_ws(bytes, after_attr);
        while i + 1 < len && bytes[i] == b'#' && bytes[i + 1] == b'[' {
            i = skip_balanced(bytes, i + 1, b'[', b']');
            i = skip_ascii_ws(bytes, i);
        }

        // Determine whether this item terminates strictly at `;` (such as
        // `use`, `let`, non-fn `const`, `static`, `type`) rather than at the
        // closing `}` of an inner brace group like `use super::{a, b};`.
        let mut peek = i;
        let (first_kw, after_first) = read_ident(bytes, peek);
        if first_kw == b"pub" {
            peek = skip_ascii_ws(bytes, after_first);
            if peek < len && bytes[peek] == b'(' {
                peek = skip_balanced(bytes, peek, b'(', b')');
                peek = skip_ascii_ws(bytes, peek);
            }
        }
        let (item_kw, after_item_kw) = read_ident(bytes, peek);
        let semicolon_only = match item_kw {
            b"use" | b"let" | b"static" | b"type" => true,
            b"const" => {
                let next_pos = skip_ascii_ws(bytes, after_item_kw);
                let (next_kw, after_next) = read_ident(bytes, next_pos);
                let is_const_fn = next_kw == b"fn"
                    || (next_kw == b"unsafe"
                        && read_ident(bytes, skip_ascii_ws(bytes, after_next)).0 == b"fn");
                !is_const_fn
            }
            _ => false,
        };

        let mut paren_depth = 0_usize;
        let mut bracket_depth = 0_usize;
        let mut brace_depth = 0_usize;
        while i < len {
            match bytes[i] {
                b'(' => {
                    paren_depth += 1;
                    i += 1;
                }
                b')' => {
                    paren_depth = paren_depth.saturating_sub(1);
                    i += 1;
                }
                b'[' => {
                    bracket_depth += 1;
                    i += 1;
                }
                b']' => {
                    bracket_depth = bracket_depth.saturating_sub(1);
                    i += 1;
                }
                b'{' => {
                    brace_depth += 1;
                    i += 1;
                }
                b'}' => {
                    if brace_depth == 0 {
                        // Do not consume an enclosing block's closing brace.
                        break;
                    }
                    brace_depth -= 1;
                    i += 1;
                    if !semicolon_only && brace_depth == 0 && paren_depth == 0 && bracket_depth == 0
                    {
                        let after_ws = skip_ascii_ws(bytes, i);
                        let (next_kw, _) = read_ident(bytes, after_ws);
                        if next_kw == b"else" {
                            i = after_ws;
                            continue;
                        }
                        break;
                    }
                }
                b';' if brace_depth == 0 && paren_depth == 0 && bracket_depth == 0 => {
                    i += 1;
                    break;
                }
                _ => {
                    i += 1;
                }
            }
        }
        out.push(b' ');
    }

    String::from_utf8_lossy(&out).into_owned()
}

fn sanitize_rust_tokens(source: &str) -> String {
    let bytes = source.as_bytes();
    let len = bytes.len();
    let mut out = Vec::with_capacity(len);
    let mut i = 0;

    while i < len {
        // Skip #[diagnostic(...)] attributes cleanly.
        if bytes[i] == b'#' && bytes[i..].starts_with(b"#[diagnostic(") {
            i += "#[diagnostic(".len();
            let mut paren_depth = 1_usize;
            while i < len && paren_depth > 0 {
                match bytes[i] {
                    b'(' => paren_depth += 1,
                    b')' => paren_depth -= 1,
                    b'"' => {
                        i += 1;
                        while i < len {
                            if bytes[i] == b'\\' {
                                i = (i + 2).min(len);
                                continue;
                            }
                            if bytes[i] == b'"' {
                                break;
                            }
                            i += 1;
                        }
                    }
                    _ => {}
                }
                i += 1;
            }
            if i < len && bytes[i] == b']' {
                i += 1;
            }
            out.push(b' ');
            continue;
        }

        // Line comment.
        if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }

        // Block comment (nested).
        if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            let mut depth = 1_usize;
            while i < len && depth > 0 {
                if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && i + 1 < len && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            out.push(b' ');
            continue;
        }

        // Raw string literal: r#"..."#, br#"..."#, or cr#"..."#
        let raw_prefix =
            if matches!(bytes[i], b'r' | b'b' | b'c') && (i == 0 || !is_ident_char(bytes[i - 1])) {
                let mut j = i + 1;
                if matches!(bytes[i], b'b' | b'c') && j < len && bytes[j] == b'r' {
                    j += 1;
                }
                if bytes[i] == b'r' || j > i + 1 {
                    let mut hashes = 0_usize;
                    while j < len && bytes[j] == b'#' {
                        hashes += 1;
                        j += 1;
                    }
                    if j < len && bytes[j] == b'"' {
                        Some((j + 1, hashes))
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            };
        if let Some((start, hashes)) = raw_prefix {
            i = start;
            while i < len {
                if bytes[i] == b'"'
                    && i + hashes < len
                    && bytes[i + 1..=i + hashes].iter().all(|&b| b == b'#')
                {
                    i += 1 + hashes;
                    break;
                }
                i += 1;
            }
            out.push(b' ');
            continue;
        }

        // Normal string literal: "...", b"...", or c"..."
        if bytes[i] == b'"'
            || (matches!(bytes[i], b'b' | b'c')
                && i + 1 < len
                && bytes[i + 1] == b'"'
                && (i == 0 || !is_ident_char(bytes[i - 1])))
        {
            if matches!(bytes[i], b'b' | b'c') {
                i += 1;
            }
            i += 1;
            while i < len {
                if bytes[i] == b'\\' {
                    i = (i + 2).min(len);
                    continue;
                }
                if bytes[i] == b'"' {
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push(b' ');
            continue;
        }

        // Byte character literal: b'...'
        if bytes[i] == b'b'
            && i + 1 < len
            && bytes[i + 1] == b'\''
            && (i == 0 || !is_ident_char(bytes[i - 1]))
        {
            i += 2;
            while i < len {
                if bytes[i] == b'\\' {
                    i = (i + 2).min(len);
                    continue;
                }
                if bytes[i] == b'\'' {
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push(b' ');
            continue;
        }

        // Character literal: 'x', '\n', '\u{1234}' (preserve lifetimes like 'a / 'static).
        if bytes[i] == b'\'' && i + 1 < len {
            if bytes[i + 1] == b'\\' {
                let mut j = i + 2;
                while j < len && bytes[j] != b'\n' {
                    if bytes[j] == b'\\' {
                        j = (j + 2).min(len);
                        continue;
                    }
                    if bytes[j] == b'\'' {
                        j += 1;
                        break;
                    }
                    j += 1;
                }
                if j > i + 2 && bytes[j - 1] == b'\'' {
                    i = j;
                    out.push(b' ');
                    continue;
                }
            } else if let Some(ch) = source[i + 1..].chars().next() {
                let end = i + 1 + ch.len_utf8();
                if ch != '\n' && ch != '\'' && end < len && bytes[end] == b'\'' {
                    i = end + 1;
                    out.push(b' ');
                    continue;
                }
            }
        }

        out.push(bytes[i]);
        i += 1;
    }

    let stripped = String::from_utf8_lossy(&out);
    strip_cfg_test_items(&stripped)
}

fn extract_crate_deps(
    sanitized: &str,
    current_module: &str,
    known_modules: &BTreeSet<String>,
) -> BTreeSet<String> {
    let mut deps = BTreeSet::new();
    let bytes = sanitized.as_bytes();
    let len = bytes.len();
    let mut i = 0;

    while i < len {
        let prefix_len =
            if bytes[i..].starts_with(b"crate::") && (i == 0 || !is_ident_char(bytes[i - 1])) {
                Some("crate::".len())
            } else if bytes[i..].starts_with(b"hpc_compose::")
                && (i == 0 || !is_ident_char(bytes[i - 1]))
            {
                Some("hpc_compose::".len())
            } else {
                None
            };

        let Some(plen) = prefix_len else {
            i += 1;
            continue;
        };

        let mut pos = i + plen;
        while pos < len && bytes[pos].is_ascii_whitespace() {
            pos += 1;
        }

        if pos < len && bytes[pos] == b'{' {
            pos += 1;
            let mut depth = 1_usize;
            let start = pos;
            while pos < len && depth > 0 {
                match bytes[pos] {
                    b'{' => depth += 1,
                    b'}' => depth -= 1,
                    _ => {}
                }
                pos += 1;
            }
            let inner = &sanitized[start..pos.saturating_sub(1)];
            let mut item_depth = 0_usize;
            for raw_item in inner.split(',') {
                let item = raw_item.trim();
                let before = item_depth;
                item_depth += raw_item.matches('{').count();
                item_depth = item_depth.saturating_sub(raw_item.matches('}').count());
                if before > 0 {
                    continue;
                }
                let ident = item
                    .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                    .next()
                    .unwrap_or("");
                if !ident.is_empty() && ident != current_module && known_modules.contains(ident) {
                    deps.insert(ident.to_string());
                }
            }
            i = pos;
        } else {
            let start = pos;
            while pos < len && is_ident_char(bytes[pos]) {
                pos += 1;
            }
            let ident = &sanitized[start..pos];
            if !ident.is_empty() && ident != current_module && known_modules.contains(ident) {
                deps.insert(ident.to_string());
            }
            i = pos;
        }
    }

    deps
}

fn build_module_graph() -> (BTreeSet<String>, BTreeMap<String, BTreeSet<String>>) {
    let src_dir = repo_src_dir();
    let modules = discover_top_level_modules(&src_dir);
    let mut files = Vec::new();
    collect_production_files(&src_dir, &mut files);

    let mut graph: BTreeMap<String, BTreeSet<String>> = modules
        .iter()
        .map(|m| (m.clone(), BTreeSet::new()))
        .collect();

    for path in files {
        let current = module_of_file(&src_dir, &path);
        let source = fs::read_to_string(&path).expect("read source file");
        let sanitized = sanitize_rust_tokens(&source);
        let deps = extract_crate_deps(&sanitized, &current, &modules);
        graph.entry(current).or_default().extend(deps);
    }

    (modules, graph)
}

fn tarjan_sccs(graph: &BTreeMap<String, BTreeSet<String>>) -> Vec<Vec<String>> {
    struct State<'a> {
        graph: &'a BTreeMap<String, BTreeSet<String>>,
        index: usize,
        stack: Vec<String>,
        on_stack: BTreeSet<String>,
        indices: BTreeMap<String, usize>,
        lowlink: BTreeMap<String, usize>,
        sccs: Vec<Vec<String>>,
    }

    fn strongconnect(state: &mut State<'_>, v: &str) {
        let v_idx = state.index;
        state.indices.insert(v.to_string(), v_idx);
        state.lowlink.insert(v.to_string(), v_idx);
        state.index += 1;
        state.stack.push(v.to_string());
        state.on_stack.insert(v.to_string());

        if let Some(neighbors) = state.graph.get(v) {
            for w in neighbors {
                if !state.indices.contains_key(w.as_str()) {
                    strongconnect(state, w);
                    let w_low = state.lowlink[w.as_str()];
                    let v_low = state.lowlink[v];
                    state.lowlink.insert(v.to_string(), v_low.min(w_low));
                } else if state.on_stack.contains(w.as_str()) {
                    let w_idx = state.indices[w.as_str()];
                    let v_low = state.lowlink[v];
                    state.lowlink.insert(v.to_string(), v_low.min(w_idx));
                }
            }
        }

        if state.lowlink[v] == state.indices[v] {
            let mut comp = Vec::new();
            while let Some(w) = state.stack.pop() {
                state.on_stack.remove(&w);
                let done = w == v;
                comp.push(w);
                if done {
                    break;
                }
            }
            if comp.len() > 1 {
                comp.sort();
                state.sccs.push(comp);
            }
        }
    }

    let mut state = State {
        graph,
        index: 0,
        stack: Vec::new(),
        on_stack: BTreeSet::new(),
        indices: BTreeMap::new(),
        lowlink: BTreeMap::new(),
        sccs: Vec::new(),
    };

    for node in graph.keys() {
        if !state.indices.contains_key(node.as_str()) {
            strongconnect(&mut state, node);
        }
    }
    state.sccs.sort();
    state.sccs
}

fn assert_no_edges(graph: &BTreeMap<String, BTreeSet<String>>, source: &str, forbidden: &[&str]) {
    let empty = BTreeSet::new();
    let deps = graph.get(source).unwrap_or(&empty);
    let violations = forbidden
        .iter()
        .copied()
        .filter(|target| deps.contains(*target))
        .collect::<Vec<_>>();
    assert!(
        violations.is_empty(),
        "module `{source}` must not depend on {violations:?}; full `{source}` deps: {deps:?}"
    );
}

#[test]
fn top_level_modules_form_strict_acyclic_dag() {
    let (_modules, graph) = build_module_graph();
    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "top-level modules must form an acyclic DAG, found cycles: {sccs:?}"
    );
}

/// Top-level module layer assignments matching `ARCHITECTURE.md`.
///
/// Layer index mapping:
/// - `0`: Pure leaves, zero crate deps (`Layer 0`)
/// - `1`: Shared primitives & OS/terminal/error helpers (`Layer 0b`)
/// - `2`: Authoring core, planning & diagnostic carriers (`Layer 1`)
/// - `3`: Runtime, cluster, static-check & storage adapters (`Layer 2`)
/// - `4`: Run derivations & bounded archive reads (`Layer 3`)
/// - `5`: Presentation, interactive UI & CLI (`Layer 4`)
const LAYERS: &[(&str, u8)] = &[
    // Layer 0 (pure leaves, zero crate deps)
    ("domain", 0),
    ("findings", 0),
    // Layer 0b -> 1 (shared primitives & OS/terminal/I/O/error helpers)
    ("design_tokens", 1),
    ("dotenv", 1),
    ("exit", 1),
    ("interrupt", 1),
    ("memory", 1),
    ("path_util", 1),
    ("platform", 1),
    ("process_probe", 1),
    ("redaction", 1),
    ("secure_io", 1),
    ("shell_quote", 1),
    ("spec_error", 1),
    ("suggest", 1),
    ("terminal_state", 1),
    ("time_util", 1),
    ("tracked_paths", 1),
    ("trust", 1),
    // Layer 1 -> 2 (authoring core, planning & diagnostic carriers)
    ("diagnostics", 2),
    ("planner", 2),
    ("readiness_analysis", 2),
    ("spec", 2),
    ("submission_environment", 2),
    // Layer 2 -> 3 (runtime, cluster, static-check & storage adapters)
    ("cache", 3),
    ("cluster", 3),
    ("context", 3),
    ("job", 3),
    ("launch_environment", 3),
    ("lint", 3),
    ("lint_fix", 3),
    ("mpi_util", 3),
    ("preflight", 3),
    ("prepare", 3),
    ("readiness_util", 3),
    ("remote", 3),
    ("render", 3),
    ("runtime_control", 3),
    ("runtime_plan", 3),
    ("signing", 3),
    ("workspace", 3),
    // Layer 3 -> 4 (run derivations + bounded archive reads)
    ("insight", 4),
    // Layer 4 -> 5 (presentation, interactive UI & CLI)
    ("cli", 5),
    ("commands", 5),
    ("manpages", 5),
    ("output", 5),
    ("progress", 5),
    ("report", 5),
    ("schema", 5),
    ("term", 5),
    ("watch_ui", 5),
];

/// Explicitly tracked upward edges `(from, to, reason)`. Adding a new upward
/// edge fails CI unless it is justified here; fixing a tracked exception must
/// also remove it from this table.
const ALLOWED_EXCEPTIONS: &[(&str, &str, &str)] = &[];

#[test]
fn top_level_module_layers_are_enforced() {
    let (modules, graph) = build_module_graph();

    let mut layer_map: BTreeMap<&str, u8> = BTreeMap::new();
    for &(name, layer) in LAYERS {
        assert!(
            layer_map.insert(name, layer).is_none(),
            "duplicate module `{name}` in LAYERS"
        );
    }

    let missing_from_table: Vec<&String> = modules
        .iter()
        .filter(|m| !layer_map.contains_key(m.as_str()))
        .collect();
    assert!(
        missing_from_table.is_empty(),
        "top-level modules missing from LAYERS (update LAYERS and ARCHITECTURE.md): {missing_from_table:?}"
    );

    let stale_in_table: Vec<&&str> = layer_map
        .keys()
        .filter(|m| !modules.contains(**m))
        .collect();
    assert!(
        stale_in_table.is_empty(),
        "LAYERS lists modules that no longer exist in src/: {stale_in_table:?}"
    );

    let exceptions: BTreeMap<(&str, &str), &str> = ALLOWED_EXCEPTIONS
        .iter()
        .map(|&(from, to, reason)| ((from, to), reason))
        .collect();

    let mut upward_violations = Vec::new();
    let mut observed_exceptions = BTreeSet::new();
    for (source, deps) in &graph {
        let src_layer = layer_map[source.as_str()];
        for target in deps {
            let dst_layer = layer_map[target.as_str()];
            if dst_layer > src_layer {
                if exceptions.contains_key(&(source.as_str(), target.as_str())) {
                    observed_exceptions.insert((source.as_str(), target.as_str()));
                } else {
                    upward_violations.push(format!(
                        "{source} (layer {src_layer}) -> {target} (layer {dst_layer})"
                    ));
                }
            }
        }
    }

    assert!(
        upward_violations.is_empty(),
        "forbidden upward layer dependencies detected:\n{}",
        upward_violations.join("\n")
    );

    let stale_exceptions: Vec<_> = exceptions
        .keys()
        .filter(|edge| !observed_exceptions.contains(*edge))
        .collect();
    assert!(
        stale_exceptions.is_empty(),
        "ALLOWED_EXCEPTIONS contains resolved/non-upward edges that should be removed: {stale_exceptions:?}"
    );
}

#[test]
fn core_pipeline_layering_is_enforced() {
    let (_modules, graph) = build_module_graph();

    for leaf in ["domain", "findings"] {
        let deps = &graph[leaf];
        assert!(
            deps.is_empty(),
            "leaf module `{leaf}` must have zero top-level dependencies, found {deps:?}"
        );
    }

    assert_no_edges(
        &graph,
        "spec",
        &[
            "context",
            "cache",
            "planner",
            "runtime_plan",
            "preflight",
            "prepare",
            "render",
            "cluster",
            "job",
            "lint",
            "diagnostics",
        ],
    );
    assert_no_edges(
        &graph,
        "planner",
        &[
            "context",
            "cache",
            "runtime_plan",
            "preflight",
            "prepare",
            "render",
            "cluster",
            "job",
            "lint",
        ],
    );
    assert_no_edges(
        &graph,
        "diagnostics",
        &[
            "lint",
            "preflight",
            "cluster",
            "spec",
            "planner",
            "runtime_plan",
            "term",
            "output",
            "cli",
            "commands",
            "exit",
            "spec_error",
            "interrupt",
            "platform",
        ],
    );
    assert_no_edges(
        &graph,
        "context",
        &["lint", "planner", "runtime_plan", "cache", "preflight"],
    );
    assert_no_edges(&graph, "preflight", &["lint", "submission_environment"]);
    // `insight` holds pure derivations shared by `watch`, the report, and
    // `jobs list`, so it must stay below every presentation layer.
    assert_no_edges(
        &graph,
        "insight",
        &["watch_ui", "report", "commands", "output"],
    );
    // Layer 0b `trust` is a pure cryptographic primitive module: it may depend
    // only on Layer 0 `domain` (zero filesystem, subprocess, spec, or UI edges).
    let trust_deps = &graph["trust"];
    assert!(
        trust_deps.iter().all(|dep| dep == "domain"),
        "layer-0b `trust` may depend only on `domain`, found {trust_deps:?}"
    );
    // Layer 2 `signing` must stay below presentation/CLI/planner/job layers.
    assert_no_edges(
        &graph,
        "signing",
        &[
            "spec", "planner", "lint", "job", "insight", "watch_ui", "report", "commands",
            "output", "cli",
        ],
    );
}

fn discover_submodules(dir: &Path) -> BTreeSet<String> {
    let mut modules = BTreeSet::new();
    let entries = fs::read_dir(dir).expect("read module directory");
    for entry in entries {
        let entry = entry.expect("module entry");
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if path.is_file() && name.ends_with(".rs") {
            let stem = name.trim_end_matches(".rs");
            if !matches!(stem, "mod" | "tests") && !stem.ends_with("_tests") {
                modules.insert(stem.to_string());
            }
        } else if path.is_dir() && name != "tests" && path.join("mod.rs").is_file() {
            modules.insert(name.to_string());
        }
    }
    modules
}

fn collect_prefixed_idents(sanitized: &str, prefix: &[u8], idents: &mut Vec<String>) {
    let bytes = sanitized.as_bytes();
    let len = bytes.len();
    let mut i = 0;

    while i < len {
        if !(bytes[i..].starts_with(prefix) && (i == 0 || !is_ident_char(bytes[i - 1]))) {
            i += 1;
            continue;
        }

        let mut pos = i + prefix.len();
        while pos < len && bytes[pos].is_ascii_whitespace() {
            pos += 1;
        }

        if pos < len && bytes[pos] == b'{' {
            pos += 1;
            let mut depth = 1_usize;
            let start = pos;
            while pos < len && depth > 0 {
                match bytes[pos] {
                    b'{' => depth += 1,
                    b'}' => depth -= 1,
                    _ => {}
                }
                pos += 1;
            }
            let inner = &sanitized[start..pos.saturating_sub(1)];
            let mut item_depth = 0_usize;
            for raw_item in inner.split(',') {
                let item = raw_item.trim();
                let before = item_depth;
                item_depth += raw_item.matches('{').count();
                item_depth = item_depth.saturating_sub(raw_item.matches('}').count());
                if before > 0 {
                    continue;
                }
                let ident = item
                    .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                    .next()
                    .unwrap_or("");
                if !ident.is_empty() {
                    idents.push(ident.to_string());
                }
            }
            i = pos;
        } else {
            let start = pos;
            while pos < len && is_ident_char(bytes[pos]) {
                pos += 1;
            }
            let ident = &sanitized[start..pos];
            if !ident.is_empty() {
                idents.push(ident.to_string());
            }
            i = pos;
        }
    }
}

fn collect_direct_parent_super_idents(sanitized: &str, idents: &mut Vec<String>) {
    let bytes = sanitized.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut brace_depth = 0_usize;
    let mut mod_brace_depths: Vec<usize> = Vec::new();

    while i < len {
        if bytes[i] == b'{' {
            brace_depth += 1;
            i += 1;
            continue;
        }
        if bytes[i] == b'}' {
            if mod_brace_depths.last() == Some(&brace_depth) {
                mod_brace_depths.pop();
            }
            brace_depth = brace_depth.saturating_sub(1);
            i += 1;
            continue;
        }

        // Track inline `mod <ident> { ... }` blocks so `super::` inside them
        // resolves against the enclosing file instead of the parent facade.
        if bytes[i..].starts_with(b"mod")
            && (i == 0 || (!is_ident_char(bytes[i - 1]) && bytes[i - 1] != b'#'))
            && (i + 3 == len || !is_ident_char(bytes[i + 3]))
        {
            let after_ws = skip_ascii_ws(bytes, i + 3);
            let (mod_name, after_name) = read_ident(bytes, after_ws);
            if !mod_name.is_empty() {
                let after_name_ws = skip_ascii_ws(bytes, after_name);
                if after_name_ws < len && bytes[after_name_ws] == b'{' {
                    brace_depth += 1;
                    mod_brace_depths.push(brace_depth);
                    i = after_name_ws + 1;
                    continue;
                }
            }
        }

        if bytes[i..].starts_with(b"super::") && (i == 0 || !is_ident_char(bytes[i - 1])) {
            let mut levels = 0_usize;
            let mut pos = i;
            while bytes[pos..].starts_with(b"super::") {
                levels += 1;
                pos = skip_ascii_ws(bytes, pos + "super::".len());
            }
            let parent_levels = mod_brace_depths.len() + 1;
            if levels != parent_levels {
                // Either stays inside the current file (`levels < parent_levels`,
                // e.g. `super::` inside an inline `mod`) or climbs to a grandparent
                // or higher (`levels > parent_levels`, e.g. `super::super::`).
                i = pos;
                continue;
            }
            if pos < len && bytes[pos] == b'{' {
                pos += 1;
                let mut depth = 1_usize;
                let start = pos;
                while pos < len && depth > 0 {
                    match bytes[pos] {
                        b'{' => depth += 1,
                        b'}' => depth -= 1,
                        _ => {}
                    }
                    pos += 1;
                }
                let inner = &sanitized[start..pos.saturating_sub(1)];
                let mut item_depth = 0_usize;
                for raw_item in inner.split(',') {
                    let item = raw_item.trim();
                    let before = item_depth;
                    item_depth += raw_item.matches('{').count();
                    item_depth = item_depth.saturating_sub(raw_item.matches('}').count());
                    if before > 0 {
                        continue;
                    }
                    let ident = item
                        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                        .next()
                        .unwrap_or("");
                    if !ident.is_empty() && ident != "super" && ident != "self" {
                        idents.push(ident.to_string());
                    }
                }
                i = pos;
            } else {
                let start = pos;
                while pos < len && is_ident_char(bytes[pos]) {
                    pos += 1;
                }
                let ident = &sanitized[start..pos];
                if !ident.is_empty() && ident != "super" && ident != "self" {
                    idents.push(ident.to_string());
                }
                i = pos;
            }
            continue;
        }

        i += 1;
    }
}

struct SubmoduleGraph {
    graph: BTreeMap<String, BTreeSet<String>>,
    facade_super_refs: BTreeMap<String, Vec<String>>,
}

fn build_submodule_graph(module_name: &str) -> SubmoduleGraph {
    let module_dir = repo_src_dir().join(module_name);
    let submodules = discover_submodules(&module_dir);
    let mut files = Vec::new();
    collect_production_files(&module_dir, &mut files);

    let mut graph: BTreeMap<String, BTreeSet<String>> = submodules
        .iter()
        .map(|m| (m.clone(), BTreeSet::new()))
        .collect();
    let mut facade_super_refs: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let module_path = module_name.replace('/', "::");
    let crate_prefix = format!("crate::{module_path}::");
    let pkg_prefix = format!("hpc_compose::{module_path}::");

    for path in files {
        let rel = path
            .strip_prefix(&module_dir)
            .expect("relative to submodule dir");
        let is_direct_child_module = rel.components().count() == 1
            || (rel.components().count() == 2
                && rel.file_name().and_then(|n| n.to_str()) == Some("mod.rs"));
        let first = rel
            .components()
            .next()
            .expect("non-empty relative path")
            .as_os_str()
            .to_string_lossy();
        let current = first.trim_end_matches(".rs").to_string();
        if current == "mod" {
            continue;
        }
        let source = fs::read_to_string(&path).expect("read submodule source file");
        let sanitized = sanitize_rust_tokens(&source);

        if is_direct_child_module {
            let mut super_idents = Vec::new();
            collect_direct_parent_super_idents(&sanitized, &mut super_idents);
            for ident in super_idents {
                if ident == "super" {
                    continue;
                }
                if submodules.contains(&ident) {
                    if ident != current {
                        graph.entry(current.clone()).or_default().insert(ident);
                    }
                } else {
                    facade_super_refs
                        .entry(current.clone())
                        .or_default()
                        .push(ident);
                }
            }
        }

        let mut crate_mod_idents = Vec::new();
        collect_prefixed_idents(&sanitized, crate_prefix.as_bytes(), &mut crate_mod_idents);
        collect_prefixed_idents(&sanitized, pkg_prefix.as_bytes(), &mut crate_mod_idents);
        for ident in crate_mod_idents {
            if submodules.contains(&ident) {
                if ident != current {
                    graph.entry(current.clone()).or_default().insert(ident);
                }
            } else {
                facade_super_refs
                    .entry(current.clone())
                    .or_default()
                    .push(format!("{crate_prefix}{ident}"));
            }
        }
    }

    SubmoduleGraph {
        graph,
        facade_super_refs,
    }
}

#[test]
fn spec_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("spec");
    assert!(
        facade_super_refs.is_empty(),
        "spec submodules must import directly from sibling submodules rather than through the mod.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "spec submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    for leaf in ["validation", "interpolate", "raw_options"] {
        let deps = &graph[leaf];
        assert!(
            deps.is_empty(),
            "layer-0 spec leaf `{leaf}` must have zero sibling dependencies, found {deps:?}"
        );
    }

    for (source, deps) in &graph {
        for top in ["effective", "load"] {
            assert!(
                !deps.contains(top),
                "spec submodule `{source}` must not depend on top-level submodule `{top}`"
            );
        }
        if deps.contains("parse") {
            assert_eq!(
                source, "load",
                "only `spec::load` may depend on `spec::parse`, found `{source}`"
            );
        }
    }
}

#[test]
fn render_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("render");
    assert!(
        facade_super_refs.is_empty(),
        "render submodules must import directly from sibling submodules rather than through the render.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "render submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    for leaf in [
        "annotate",
        "artifact",
        "distributed",
        "features",
        "host_facts",
        "metrics",
        "options",
        "text",
    ] {
        let deps = &graph[leaf];
        assert!(
            deps.is_empty(),
            "layer-0 render leaf `{leaf}` must have zero sibling dependencies, found {deps:?}"
        );
    }

    for (source, deps) in &graph {
        assert!(
            !deps.contains("local"),
            "render submodule `{source}` must not depend on top-level submodule `local`"
        );
        if deps.contains("script") {
            assert_eq!(
                source, "local",
                "only `render::local` may depend on `render::script`, found `{source}`"
            );
        }
    }
}

#[test]
fn prepare_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("prepare");
    assert!(
        facade_super_refs.is_empty(),
        "prepare submodules must import directly from sibling submodules rather than through the prepare.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "prepare submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    let options_deps = &graph["options"];
    assert!(
        options_deps.is_empty(),
        "layer-0 prepare leaf `options` must have zero sibling dependencies, found {options_deps:?}"
    );

    for layer1 in ["stream", "transaction"] {
        let deps = &graph[layer1];
        assert!(
            deps.iter().all(|dep| dep == "options"),
            "layer-1 prepare module `{layer1}` may depend only on `options`, found {deps:?}"
        );
    }

    for (source, deps) in &graph {
        assert!(
            !deps.contains("backend"),
            "prepare submodule `{source}` must not depend on top-level submodule `backend`"
        );
    }
}

#[test]
fn cache_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("cache");
    assert!(
        facade_super_refs.is_empty(),
        "cache submodules must import directly from sibling submodules rather than through the mod.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "cache submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    let manifest_deps = &graph["manifest"];
    assert!(
        manifest_deps.is_empty(),
        "cache::manifest must have zero sibling dependencies, found {manifest_deps:?}"
    );
    let observation_deps = &graph["observation"];
    assert!(
        observation_deps.len() == 1 && observation_deps.contains("manifest"),
        "cache::observation must use only manifest for commitment checks, found {observation_deps:?}"
    );

    let dataset_deps = &graph["dataset"];
    assert!(
        dataset_deps.iter().all(|dep| dep == "manifest"),
        "`cache::dataset` may depend only on `manifest`, found {dataset_deps:?}"
    );

    let source_deps = &graph["source"];
    assert!(
        source_deps.iter().all(|dep| dep == "dataset"),
        "`cache::source` may depend only on `dataset`, found {source_deps:?}"
    );

    for (source, deps) in &graph {
        assert!(
            !deps.contains("prune") && !deps.contains("source"),
            "cache submodule `{source}` must not depend on top-level submodule `prune` or `source`"
        );
    }
}

#[test]
fn remote_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("remote");
    assert!(
        facade_super_refs.is_empty(),
        "remote submodules must import directly from sibling submodules rather than through the remote.rs facade: {facade_super_refs:?}"
    );
    let cycles = tarjan_sccs(&graph);
    assert!(cycles.is_empty(), "remote module cycles {cycles:?}");
    for leaf in ["ssh_opts", "probe_cache", "relay", "command"] {
        assert!(
            graph[leaf].is_empty(),
            "layer-0 remote leaf `{leaf}` must have zero sibling dependencies, found {:?}",
            graph[leaf]
        );
    }
    let transport_deps = &graph["transport"];
    assert!(
        transport_deps.iter().all(|dep| dep == "ssh_opts"),
        "layer-1 `remote::transport` may depend only on `ssh_opts`, found {transport_deps:?}"
    );
    let staging_deps = &graph["staging"];
    assert!(
        staging_deps
            .iter()
            .all(|dep| matches!(dep.as_str(), "command" | "transport")),
        "layer-2 `remote::staging` may depend only on `command` and `transport`, found {staging_deps:?}"
    );
    let install_deps = &graph["install"];
    assert!(
        install_deps
            .iter()
            .all(|dep| matches!(dep.as_str(), "command" | "probe_cache" | "transport")),
        "layer-2 `remote::install` may depend only on `command`, `probe_cache`, and `transport`, found {install_deps:?}"
    );
    for (source, deps) in &graph {
        for top in ["sync", "capture", "session"] {
            assert!(
                !deps.contains(top),
                "remote submodule `{source}` must not depend on top-level submodule `{top}`"
            );
        }
    }
}

#[test]
fn watch_worker_session_and_rendering_have_one_way_dependencies() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("watch_ui");
    assert!(
        facade_super_refs.is_empty(),
        "watch_ui submodules must import directly from sibling submodules rather than through the watch_ui.rs facade: {facade_super_refs:?}"
    );
    let cycles = tarjan_sccs(&graph);
    assert!(cycles.is_empty(), "watch UI module cycles {cycles:?}");
    assert!(
        graph["terminal"].is_empty(),
        "terminal restoration must work without renderer or worker state"
    );
    assert_no_edges(
        &graph,
        "worker",
        &["app", "frame", "input", "session", "terminal"],
    );
    assert_no_edges(&graph, "session", &["app", "frame", "terminal"]);
    assert_no_edges(&graph, "frame", &["app", "session", "terminal", "worker"]);
}

#[test]
fn command_families_never_route_through_another_family() {
    let SubmoduleGraph { graph, .. } = build_submodule_graph("commands");
    let cycles = tarjan_sccs(&graph);
    assert!(cycles.is_empty(), "command module cycles {cycles:?}");
    let families = [
        "authoring",
        "submission",
        "lifecycle",
        "access",
        "observation",
        "reports",
    ];
    for family in families {
        assert!(
            graph.contains_key(family),
            "missing command family {family}"
        );
        assert_no_edges(&graph, family, &families);
    }
}

#[test]
fn job_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("job");
    assert!(
        facade_super_refs.is_empty(),
        "job submodules must import directly from sibling submodules rather than through the mod.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "job submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    for leaf in [
        "analytics",
        "config_snapshot",
        "file_digest",
        "metadata_io",
        "metrics_probe",
        "provenance",
        "scheduler_command",
    ] {
        let deps = &graph[leaf];
        assert!(
            deps.is_empty(),
            "layer-0 job leaf `{leaf}` must have zero sibling dependencies, found {deps:?}"
        );
    }

    assert_no_edges(
        &graph,
        "record",
        &[
            "cleanup",
            "scheduler",
            "status",
            "stats",
            "watchdog",
            "verify",
        ],
    );

    let telemetry_deps = &graph["telemetry"];
    assert!(
        telemetry_deps
            .iter()
            .all(|dep| matches!(dep.as_str(), "model" | "record")),
        "`job::telemetry` may depend only on `model` and `record`, found {telemetry_deps:?}"
    );

    assert_no_edges(
        &graph,
        "sampler_protocol",
        &["scheduler", "stats", "status", "watchdog", "verify"],
    );
    assert_no_edges(
        &graph,
        "scheduler",
        &[
            "stats",
            "status",
            "telemetry",
            "sampler_protocol",
            "watchdog",
            "verify",
        ],
    );
    assert_no_edges(&graph, "watchdog", &["stats", "status", "verify"]);
    assert_no_edges(&graph, "status", &["stats", "verify"]);
    assert_no_edges(&graph, "stats", &["status", "verify"]);

    let top_level_consumers = [
        "bundle", "cleanup", "diff", "history", "logs", "stats", "trends", "verify",
    ];
    for source in graph.keys() {
        assert_no_edges(&graph, source, &top_level_consumers);
    }
}

#[test]
fn job_bundle_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("job/bundle");
    assert!(
        facade_super_refs.is_empty(),
        "job::bundle submodules must import directly from sibling submodules rather than through the mod.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "job::bundle submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    assert!(
        graph["allowlist"].is_empty(),
        "layer-0 job::bundle leaf `allowlist` must have zero sibling dependencies, found {:?}",
        graph["allowlist"]
    );

    for layer1 in ["export", "provenance", "ro_crate", "tarball"] {
        let deps = &graph[layer1];
        assert!(
            deps.iter().all(|dep| dep == "allowlist"),
            "layer-1 job::bundle module `{layer1}` may depend only on `allowlist`, found {deps:?}"
        );
    }

    let verify_deps = &graph["verify"];
    assert!(
        verify_deps
            .iter()
            .all(|dep| matches!(dep.as_str(), "allowlist" | "provenance")),
        "`job::bundle::verify` may depend only on `allowlist` and `provenance`, found {verify_deps:?}"
    );
}

#[test]
fn doctor_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("commands/doctor");
    assert!(
        facade_super_refs.is_empty(),
        "commands::doctor submodules must import directly from sibling submodules rather than through the mod.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "commands::doctor submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    for leaf in ["checks", "cluster_report", "phases"] {
        assert!(
            graph[leaf].is_empty(),
            "layer-0 commands::doctor leaf `{leaf}` must have zero sibling dependencies, found {:?}",
            graph[leaf]
        );
    }

    for layer1 in ["readiness", "smoke"] {
        let deps = &graph[layer1];
        assert!(
            deps.iter().all(|dep| dep == "checks"),
            "layer-1 commands::doctor module `{layer1}` may depend only on `checks`, found {deps:?}"
        );
    }
}

#[test]
fn planner_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("planner");
    assert!(
        facade_super_refs.is_empty(),
        "planner submodules must import directly from sibling submodules rather than through the planner.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "planner submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    let model_deps = &graph["model"];
    assert!(
        model_deps.is_empty(),
        "layer-0 planner leaf `model` must have zero sibling dependencies, found {model_deps:?}"
    );

    for layer1 in ["deps", "normalize", "placement"] {
        let deps = &graph[layer1];
        assert!(
            deps.iter().all(|dep| dep == "model"),
            "layer-1 planner module `{layer1}` may depend only on `model`, found {deps:?}"
        );
    }
}

#[test]
fn preflight_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("preflight");
    assert!(
        facade_super_refs.is_empty(),
        "preflight submodules must import directly from sibling submodules rather than through the preflight.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "preflight submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    for leaf in ["mpi", "policy", "registry", "shared_fs_probe"] {
        let deps = &graph[leaf];
        assert!(
            deps.is_empty(),
            "layer-0 preflight leaf `{leaf}` must have zero sibling dependencies, found {deps:?}"
        );
    }

    let options_deps = &graph["options"];
    assert!(
        options_deps.iter().all(|dep| dep == "shared_fs_probe"),
        "`preflight::options` may depend only on `shared_fs_probe`, found {options_deps:?}"
    );

    let tools_deps = &graph["tools"];
    assert!(
        tools_deps.iter().all(|dep| dep == "options"),
        "`preflight::tools` may depend only on `options`, found {tools_deps:?}"
    );

    let storage_deps = &graph["storage"];
    assert!(
        storage_deps
            .iter()
            .all(|dep| matches!(dep.as_str(), "options" | "shared_fs_probe" | "tools")),
        "`preflight::storage` may depend only on `options`, `shared_fs_probe`, and `tools`, found {storage_deps:?}"
    );
}

#[test]
fn cluster_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("cluster");
    assert!(
        facade_super_refs.is_empty(),
        "cluster submodules must import directly from sibling submodules rather than through the mod.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "cluster submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    let model_deps = &graph["model"];
    assert!(
        model_deps.is_empty(),
        "layer-0 cluster leaf `model` must have zero sibling dependencies, found {model_deps:?}"
    );

    for layer1 in ["compat", "diff", "io", "probe"] {
        let deps = &graph[layer1];
        assert!(
            deps.iter().all(|dep| dep == "model"),
            "layer-1 cluster module `{layer1}` may depend only on `model`, found {deps:?}"
        );
    }
}

#[test]
fn signing_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("signing");
    assert!(
        facade_super_refs.is_empty(),
        "signing submodules must import directly from sibling submodules rather than through the mod.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "signing submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    let backend_deps = &graph["backend"];
    assert!(
        backend_deps.is_empty(),
        "layer-0 signing leaf `backend` must have zero sibling dependencies, found {backend_deps:?}"
    );

    for layer1 in ["ssh_sig", "cosign", "apptainer", "store"] {
        let deps = &graph[layer1];
        assert!(
            deps.iter().all(|dep| dep == "backend"),
            "layer-1 signing module `{layer1}` may depend only on `backend`, found {deps:?}"
        );
    }
}

#[test]
fn runtime_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("commands/runtime");
    assert!(
        facade_super_refs.is_empty(),
        "commands::runtime submodules must import directly from sibling submodules rather than through the mod.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "commands::runtime submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    for leaf in [
        "common",
        "notebook_promote",
        "prompt",
        "resources",
        "secrets",
        "tmux",
    ] {
        let deps = &graph[leaf];
        assert!(
            deps.is_empty(),
            "layer-0 commands::runtime leaf `{leaf}` must have zero sibling dependencies, found {deps:?}"
        );
    }

    let pipeline_deps = &graph["pipeline"];
    assert!(
        pipeline_deps.iter().all(|dep| dep == "common"),
        "`commands::runtime::pipeline` may depend only on `common`, found {pipeline_deps:?}"
    );

    let submission_deps = &graph["submission"];
    assert!(
        submission_deps
            .iter()
            .all(|dep| matches!(dep.as_str(), "common" | "pipeline")),
        "`commands::runtime::submission` may depend only on `common` and `pipeline`, found {submission_deps:?}"
    );

    assert_no_edges(
        &graph,
        "remote",
        &[
            "artifacts",
            "cancel",
            "clean",
            "diff",
            "jobs",
            "logs_events",
            "restart",
            "stats",
            "status",
        ],
    );
}

#[test]
fn insight_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("insight");
    assert!(
        facade_super_refs.is_empty(),
        "insight submodules must import directly from sibling submodules rather than through the mod.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "insight submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    for leaf in ["files", "patterns", "service_graph"] {
        let deps = &graph[leaf];
        assert!(
            deps.is_empty(),
            "layer-0 insight leaf `{leaf}` must have zero sibling dependencies, found {deps:?}"
        );
    }

    let run_telemetry_deps = &graph["run_telemetry"];
    assert!(
        run_telemetry_deps.iter().all(|dep| dep == "patterns"),
        "`insight::run_telemetry` may depend only on `patterns`, found {run_telemetry_deps:?}"
    );
}

#[test]
fn cli_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph { graph, .. } = build_submodule_graph("cli");
    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "cli submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    let help_deps = &graph["help"];
    assert!(
        help_deps.is_empty(),
        "layer-0 cli leaf `help` must have zero sibling dependencies, found {help_deps:?}"
    );

    let commands_deps = &graph["commands"];
    assert!(
        commands_deps.iter().all(|dep| dep == "help"),
        "`cli::commands` may depend only on `help`, found {commands_deps:?}"
    );
}

#[test]
fn output_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("output");
    assert!(
        facade_super_refs.is_empty(),
        "output submodules must import directly from sibling submodules rather than through the mod.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "output submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    for leaf in [
        "common",
        "diagnostics",
        "doctor",
        "json",
        "layout",
        "logs",
        "remote",
        "spec",
        "workspace",
    ] {
        let deps = &graph[leaf];
        assert!(
            deps.is_empty(),
            "layer-0 output leaf `{leaf}` must have zero sibling dependencies, found {deps:?}"
        );
    }

    for layer1 in ["hints", "table"] {
        let deps = &graph[layer1];
        assert!(
            deps.iter().all(|dep| dep == "layout"),
            "layer-1 output helper `{layer1}` may depend only on `layout`, found {deps:?}"
        );
    }

    let runtime_deps = &graph["runtime"];
    assert!(
        runtime_deps.iter().all(|dep| dep == "json"),
        "`output::runtime` may depend only on `json`, found {runtime_deps:?}"
    );

    for (source, deps) in &graph {
        assert!(
            !deps.contains("contract"),
            "output submodule `{source}` must not depend on top-level schema contract `contract`"
        );
    }
}

#[test]
fn report_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("report");
    assert!(
        facade_super_refs.is_empty(),
        "report submodules must import directly from sibling submodules rather than through the mod.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "report submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    for leaf in ["series", "xml"] {
        let deps = &graph[leaf];
        assert!(
            deps.is_empty(),
            "layer-0 report leaf `{leaf}` must have zero sibling dependencies, found {deps:?}"
        );
    }

    for layer1 in ["comparison", "receipt"] {
        let deps = &graph[layer1];
        assert!(
            deps.iter()
                .all(|dep| matches!(dep.as_str(), "series" | "xml")),
            "layer-1 report module `{layer1}` may depend only on `series` and `xml`, found {deps:?}"
        );
    }

    for layer2 in ["badge", "svg"] {
        let deps = &graph[layer2];
        assert!(
            deps.iter()
                .all(|dep| matches!(dep.as_str(), "series" | "comparison" | "xml")),
            "layer-2 report module `{layer2}` may depend only on `series`, `comparison`, and `xml`, found {deps:?}"
        );
    }

    for (source, deps) in &graph {
        for top in ["badge", "html", "receipt"] {
            assert!(
                !deps.contains(top),
                "report submodule `{source}` must not depend on top-level renderer `{top}`"
            );
        }
    }
}

#[test]
fn redaction_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("redaction");
    assert!(
        facade_super_refs.is_empty(),
        "redaction submodules must import directly from sibling submodules rather than through the mod.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "redaction submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    for leaf in ["hostlist", "secrets"] {
        let deps = &graph[leaf];
        assert!(
            deps.is_empty(),
            "layer-0 redaction leaf `{leaf}` must have zero sibling dependencies, found {deps:?}"
        );
    }

    let patterns_deps = &graph["patterns"];
    assert!(
        patterns_deps.iter().all(|dep| dep == "secrets"),
        "layer-1 `redaction::patterns` may depend only on `secrets`, found {patterns_deps:?}"
    );

    let publish_deps = &graph["publish"];
    assert!(
        publish_deps
            .iter()
            .all(|dep| matches!(dep.as_str(), "hostlist" | "patterns" | "secrets")),
        "layer-2 `redaction::publish` may depend only on `hostlist`, `patterns`, and `secrets`, found {publish_deps:?}"
    );
}

#[test]
fn context_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("context");
    assert!(
        facade_super_refs.is_empty(),
        "context submodules must import directly from sibling submodules rather than through the mod.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "context submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    let binaries_deps = &graph["binaries"];
    assert!(
        binaries_deps.is_empty(),
        "layer-0 context leaf `binaries` must have zero sibling dependencies, found {binaries_deps:?}"
    );

    let settings_deps = &graph["settings"];
    assert!(
        settings_deps.iter().all(|dep| dep == "binaries"),
        "layer-1 `context::settings` may depend only on `binaries`, found {settings_deps:?}"
    );

    let resolve_deps = &graph["resolve"];
    assert!(
        resolve_deps
            .iter()
            .all(|dep| matches!(dep.as_str(), "binaries" | "settings")),
        "layer-2 `context::resolve` may depend only on `binaries` and `settings`, found {resolve_deps:?}"
    );
}

#[test]
fn lint_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("lint");
    assert!(
        facade_super_refs.is_empty(),
        "lint submodules must import directly from sibling submodules rather than through the mod.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "lint submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    for check in [
        "dependencies",
        "hostname",
        "observability",
        "resource_checks",
        "script_limits",
        "secrets",
        "storage_paths",
    ] {
        let deps = &graph[check];
        assert!(
            deps.is_empty(),
            "lint check submodule `{check}` must have zero sibling dependencies, found {deps:?}"
        );
    }

    let SubmoduleGraph {
        graph: rc_graph,
        facade_super_refs: rc_facade_refs,
    } = build_submodule_graph("lint/resource_checks");
    assert!(
        rc_facade_refs.is_empty(),
        "lint::resource_checks submodules must import directly from sibling submodules rather than through the mod.rs facade: {rc_facade_refs:?}"
    );
    let rc_sccs = tarjan_sccs(&rc_graph);
    assert!(
        rc_sccs.is_empty(),
        "lint::resource_checks submodules must form an acyclic DAG, found cycles: {rc_sccs:?}"
    );
    assert!(
        rc_graph["limitations"].is_empty(),
        "layer-0 `lint::resource_checks::limitations` must have zero sibling dependencies, found {:?}",
        rc_graph["limitations"]
    );
    assert!(
        rc_graph["estimates"].iter().all(|dep| dep == "limitations"),
        "layer-1 `lint::resource_checks::estimates` may depend only on `limitations`, found {:?}",
        rc_graph["estimates"]
    );
    for check in ["conflicts", "openmp"] {
        assert!(
            rc_graph[check]
                .iter()
                .all(|dep| matches!(dep.as_str(), "estimates" | "limitations")),
            "layer-2 `lint::resource_checks::{check}` may depend only on `estimates` and `limitations`, found {:?}",
            rc_graph[check]
        );
    }
}

#[test]
fn lint_fix_submodules_form_strict_acyclic_dag() {
    let SubmoduleGraph {
        graph,
        facade_super_refs,
    } = build_submodule_graph("lint_fix");
    assert!(
        facade_super_refs.is_empty(),
        "lint_fix submodules must import directly from sibling submodules rather than through the mod.rs facade: {facade_super_refs:?}"
    );

    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "lint_fix submodules must form an acyclic DAG, found cycles: {sccs:?}"
    );

    let yaml_scan_deps = &graph["yaml_scan"];
    assert!(
        yaml_scan_deps.is_empty(),
        "layer-0 lint_fix leaf `yaml_scan` must have zero sibling dependencies, found {yaml_scan_deps:?}"
    );

    for rewriter in ["complete_on", "depends_on", "migrate"] {
        let deps = &graph[rewriter];
        assert!(
            deps.iter().all(|dep| dep == "yaml_scan"),
            "layer-1 `lint_fix::{rewriter}` may depend only on `yaml_scan`, found {deps:?}"
        );
    }
}

#[test]
fn scanner_excludes_suffix_test_files_and_cfg_test_items() {
    let report_dir = repo_src_dir().join("report");
    let report_submodules = discover_submodules(&report_dir);
    assert!(
        !report_submodules.contains("reads_tests"),
        "expected *_tests.rs to be excluded from discovered submodules: {report_submodules:?}"
    );
    let mut prod_files = Vec::new();
    collect_production_files(&report_dir, &mut prod_files);
    assert!(
        prod_files
            .iter()
            .all(|path| !path.ends_with("reads_tests.rs")),
        "expected *_tests.rs to be excluded from production files: {prod_files:?}"
    );

    let source = r#"
#[cfg(test)]
use super::tests;
use super::sibling::ok;
use super::super::grandparent::ignored;
use super::super::super::great_grandparent::ignored_too;

#[cfg(test)]
pub(crate) mod middle_test_helper {
    use super::facade_leak_in_test;
}

mod inline_prod {
    use super::local_item;
    use super::super::inline_parent_ref;
    fn brace_chars() -> (char, u8) {
        ('{', b'}')
    }
}

fn after_inline() {
    let _ = super::direct_facade_item();
}

#[cfg(all(test, unix))]
fn unix_test_only_helper() {
    let _ = super::unix_test_only_leak();
}

#[cfg(all(unix, test))]
use super::compound_test_use_leak;

#[cfg(all(not(test), unix))]
fn prod_unix_helper() {
    let _ = super::prod_unix_item();
}

mod inner_cfg_test_block {
    #![cfg(test)]
    use super::super::inner_test_block_leak;
}

#[cfg(test)]
mod restoration_tests {
    use super::restore_terminal;
}
"#;
    let sanitized = sanitize_rust_tokens(source);
    let mut idents = Vec::new();
    collect_direct_parent_super_idents(&sanitized, &mut idents);
    assert_eq!(
        idents,
        vec![
            "sibling".to_string(),
            "inline_parent_ref".to_string(),
            "direct_facade_item".to_string(),
            "prod_unix_item".to_string(),
        ],
        "sanitized:\n{sanitized}"
    );

    let whole_file_test = r#"
#![cfg(all(unix, test))]
use crate::output::should_be_stripped;
"#;
    let sanitized_file = sanitize_rust_tokens(whole_file_test);
    assert!(
        sanitized_file.trim().is_empty(),
        "top-level `#![cfg(all(unix, test))]` must strip the file, got: {sanitized_file:?}"
    );
}
