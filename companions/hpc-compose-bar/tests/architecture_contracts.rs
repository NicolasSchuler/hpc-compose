//! Structural architecture contracts enforcing a strict acyclic module DAG
//! and explicit layering across `companions/hpc-compose-bar/src/`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

fn crate_src_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("src")
}

fn discover_modules(src_dir: &Path) -> BTreeSet<String> {
    let mut modules = BTreeSet::new();
    let entries = fs::read_dir(src_dir).expect("read src directory");
    for entry in entries {
        let path = entry.expect("src entry").path();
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

fn collect_production_files(dir: &Path, root: &Path, out: &mut Vec<PathBuf>) {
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
            if (dir == root && name == "bin") || name == "tests" {
                continue;
            }
            collect_production_files(&path, root, out);
        } else if name.ends_with(".rs") {
            if (dir == root && matches!(name, "lib.rs" | "main.rs"))
                || name == "tests.rs"
                || name.ends_with("_tests.rs")
            {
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

fn match_cfg_test_attr(bytes: &[u8], start: usize) -> Option<usize> {
    if bytes.get(start) != Some(&b'#') || bytes.get(start + 1) != Some(&b'[') {
        return None;
    }
    let mut i = skip_ascii_ws(bytes, start + 2);
    let (cfg_kw, next) = read_ident(bytes, i);
    if cfg_kw != b"cfg" {
        return None;
    }
    i = skip_ascii_ws(bytes, next);
    if bytes.get(i) != Some(&b'(') {
        return None;
    }
    i = skip_ascii_ws(bytes, i + 1);
    let (test_kw, next) = read_ident(bytes, i);
    if test_kw != b"test" {
        return None;
    }
    i = skip_ascii_ws(bytes, next);
    if bytes.get(i) != Some(&b')') {
        return None;
    }
    i = skip_ascii_ws(bytes, i + 1);
    if bytes.get(i) != Some(&b']') {
        return None;
    }
    Some(i + 1)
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
        let Some(after_attr) = match_cfg_test_attr(bytes, i) else {
            out.push(bytes[i]);
            i += 1;
            continue;
        };

        i = skip_ascii_ws(bytes, after_attr);
        while i + 1 < len && bytes[i] == b'#' && bytes[i + 1] == b'[' {
            i = skip_balanced(bytes, i + 1, b'[', b']');
            i = skip_ascii_ws(bytes, i);
        }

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
                _ => i += 1,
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

        // Raw string literal: r#"..."#, br#"..."#, or cr#"..."#.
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

        // Normal string literal: "...", b"...", or c"...".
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

        // Byte character literal: b'...'.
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
            } else if bytes[i..].starts_with(b"hpc_compose_bar::")
                && (i == 0 || !is_ident_char(bytes[i - 1]))
            {
                Some("hpc_compose_bar::".len())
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
    let src_dir = crate_src_dir();
    let modules = discover_modules(&src_dir);
    let mut files = Vec::new();
    collect_production_files(&src_dir, &src_dir, &mut files);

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

/// Explicit layer order for every production module under `src/`.
/// Edges may only point strictly downward (`layer(from) > layer(to)`).
const LAYERS: &[(&str, u8)] = &[
    // Layer 0: pure leaves with zero crate-internal dependencies.
    ("fs_lock", 0),
    ("keys", 0),
    ("sanitize", 0),
    ("tokens", 0),
    // Layer 1: leaf helpers over Layer 0 primitives.
    ("process", 1),
    ("shell", 1),
    // Layer 2: core configuration, snapshot model, and command hand-off.
    ("config", 2),
    ("launcher", 2),
    ("snapshot", 2),
    // Layer 3: fetch guard polling and icon rendering.
    ("fetch_guard", 3),
    ("icons", 3),
    // Layer 4: notifications and text status renderers.
    ("notify", 4),
    ("render_text", 4),
    // Layer 5: CLI command transactions and tray menu model.
    ("commands", 5),
    ("tray_menu", 5),
    // Layer 6: Linux tray backend.
    ("tray_linux", 6),
];

#[test]
fn modules_form_strict_acyclic_dag() {
    let (_modules, graph) = build_module_graph();
    let sccs = tarjan_sccs(&graph);
    assert!(
        sccs.is_empty(),
        "hpc-compose-bar modules must form a strict acyclic DAG, found cycles: {sccs:?}\nfull graph: {graph:#?}"
    );
}

#[test]
fn modules_respect_explicit_layer_table() {
    let (modules, graph) = build_module_graph();
    let layer_map: BTreeMap<&str, u8> = LAYERS.iter().copied().collect();

    let missing: Vec<&String> = modules
        .iter()
        .filter(|m| !layer_map.contains_key(m.as_str()))
        .collect();
    assert!(
        missing.is_empty(),
        "discovered src modules missing from LAYERS table: {missing:?}"
    );

    let extra: Vec<&&str> = layer_map
        .keys()
        .filter(|m| !modules.contains(**m))
        .collect();
    assert!(
        extra.is_empty(),
        "stale entries in LAYERS table with no matching src module: {extra:?}"
    );

    let mut violations = Vec::new();
    for (from, targets) in &graph {
        let from_layer = layer_map[from.as_str()];
        for to in targets {
            let to_layer = layer_map[to.as_str()];
            if from_layer <= to_layer {
                violations.push(format!("{from} (L{from_layer}) -> {to} (L{to_layer})"));
            }
        }
    }
    assert!(
        violations.is_empty(),
        "upward or same-layer module dependency violations:\n  {}\nfull graph: {graph:#?}",
        violations.join("\n  ")
    );
}

#[test]
fn leaf_modules_have_no_crate_dependencies() {
    let (_modules, graph) = build_module_graph();
    for leaf in ["fs_lock", "keys", "sanitize", "tokens"] {
        let deps = graph.get(leaf).expect("leaf module present");
        assert!(
            deps.is_empty(),
            "Layer 0 leaf module `{leaf}` must have zero crate-internal dependencies, found: {deps:?}"
        );
    }
}
