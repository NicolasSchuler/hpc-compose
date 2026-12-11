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
            if !matches!(stem, "lib" | "main") {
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
            if name == "tests.rs" {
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

fn truncate_inline_tests(source: &str) -> String {
    let lines = source.lines().collect::<Vec<_>>();
    let mut cutoff = lines.len();
    for (idx, line) in lines.iter().enumerate() {
        if line.trim() == "#[cfg(test)]" {
            let next = lines[idx + 1..]
                .iter()
                .map(|l| l.trim())
                .find(|l| !l.is_empty());
            if next.is_some_and(|l| l.starts_with("mod test") || l.starts_with("pub mod test")) {
                cutoff = idx;
                break;
            }
        }
    }
    lines[..cutoff].join("\n")
}

fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn sanitize_rust_tokens(source: &str) -> String {
    let prod = truncate_inline_tests(source);
    let bytes = prod.as_bytes();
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
                                i += 2;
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

        // Raw string literal: r#"..."# or br#"..."#
        let raw_prefix =
            if (bytes[i] == b'r' || bytes[i] == b'b') && (i == 0 || !is_ident_char(bytes[i - 1])) {
                let mut j = i + 1;
                if bytes[i] == b'b' && j < len && bytes[j] == b'r' {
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

        // Normal string literal: "..." or b"..."
        if bytes[i] == b'"'
            || (bytes[i] == b'b'
                && i + 1 < len
                && bytes[i + 1] == b'"'
                && (i == 0 || !is_ident_char(bytes[i - 1])))
        {
            if bytes[i] == b'b' {
                i += 1;
            }
            i += 1;
            while i < len {
                if bytes[i] == b'\\' {
                    i += 2;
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

        out.push(bytes[i]);
        i += 1;
    }

    String::from_utf8_lossy(&out).into_owned()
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
            if !matches!(stem, "mod" | "tests") {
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
    let crate_prefix = format!("crate::{module_name}::");
    let pkg_prefix = format!("hpc_compose::{module_name}::");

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
            collect_prefixed_idents(&sanitized, b"super::", &mut super_idents);
            for ident in super_idents {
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

    for leaf in ["manifest", "observation"] {
        let deps = &graph[leaf];
        assert!(
            deps.is_empty(),
            "layer-0 cache leaf `{leaf}` must have zero sibling dependencies, found {deps:?}"
        );
    }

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
        "bundle", "cleanup", "diff", "history", "logs", "stats", "verify",
    ];
    for source in graph.keys() {
        assert_no_edges(&graph, source, &top_level_consumers);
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
