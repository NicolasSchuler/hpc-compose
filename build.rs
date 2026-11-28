//! Best-effort build metadata so `up --remote` can warn when it would delegate
//! an *unreleased* local build to a login node running the published release of
//! the same version (the version-collision trap: both print `--version` X.Y.Z,
//! but the remote lacks the local tree's unreleased spec fields/flags).
//!
//! Emitted as compile-time env vars consumed via `option_env!`:
//!   - `HPC_COMPOSE_BUILD_DIRTY` = "1" when the tracked working tree has
//!     uncommitted changes at build time, else "0".
//!   - `HPC_COMPOSE_BUILD_REV`   = short git rev, or "" when git is unavailable.
//!   - `docs_search_index.rs` in `OUT_DIR`, generated from `docs/src/*.md`.
//!
//! Everything is best-effort: a release built from a source tarball with no
//! `.git` simply reports clean (`"0"`/`""`), so released users never see the
//! warning. Explicit `rerun-if-changed` directives scope rebuilds to `src/`,
//! `Cargo.toml`, `docs/src/` (plus any `{{#include ...}}` targets), and git
//! index/HEAD metadata so editing integration tests, scripts, or examples does
//! not invalidate `libhpc_compose`.

use std::{
    collections::BTreeSet,
    env, fs,
    path::{Component, Path, PathBuf},
    process::Command,
};

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn emit_git_rerun_hints() {
    let Some(git_dir_raw) = git(&["rev-parse", "--git-dir"]) else {
        return;
    };
    let git_dir = PathBuf::from(&git_dir_raw);
    let head = git_dir.join("HEAD");
    if head.exists() {
        println!("cargo:rerun-if-changed={}", head.display());
    }
    let index = git_dir.join("index");
    if index.exists() {
        println!("cargo:rerun-if-changed={}", index.display());
    }
    if let Some(common_raw) = git(&["rev-parse", "--git-common-dir"]) {
        let common_dir = PathBuf::from(common_raw);
        let packed_refs = common_dir.join("packed-refs");
        if packed_refs.exists() {
            println!("cargo:rerun-if-changed={}", packed_refs.display());
        }
        if let Ok(head_contents) = fs::read_to_string(&head)
            && let Some(ref_rel) = head_contents.trim().strip_prefix("ref: ")
        {
            let loose_ref = common_dir.join(ref_rel.trim());
            if loose_ref.exists() {
                println!("cargo:rerun-if-changed={}", loose_ref.display());
            }
        }
    }
}

fn main() {
    println!("cargo:rerun-if-changed=Cargo.toml");
    println!("cargo:rerun-if-changed=src");
    println!("cargo:rerun-if-changed=docs/src");
    emit_git_rerun_hints();

    let rev = git(&["rev-parse", "--short", "HEAD"]).unwrap_or_default();
    // `--untracked-files=no`: only tracked modifications/staged changes count as
    // "unreleased", so a stray scratch file does not trip the warning.
    let dirty = git(&["status", "--porcelain", "--untracked-files=no"])
        .map(|s| !s.is_empty())
        .unwrap_or(false);

    println!("cargo:rustc-env=HPC_COMPOSE_BUILD_REV={rev}");
    println!(
        "cargo:rustc-env=HPC_COMPOSE_BUILD_DIRTY={}",
        if dirty { "1" } else { "0" }
    );

    let out_dir = PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR is set by Cargo"));
    let mut tracked_doc_files = BTreeSet::new();
    let index = build_docs_search_index(Path::new("docs/src"), &mut tracked_doc_files)
        .unwrap_or_else(|err| panic!("failed to build docs search index: {err}"));
    for path in tracked_doc_files {
        println!("cargo:rerun-if-changed={}", path.display());
    }
    let index_path = out_dir.join("docs_search_index.rs");
    if fs::read_to_string(&index_path).ok().as_deref() != Some(index.as_str()) {
        fs::write(&index_path, index).expect("write generated docs search index");
    }
}

#[derive(Debug)]
struct DocSource {
    relative_path: String,
    title_hint: Option<String>,
    body: String,
}

#[derive(Debug)]
struct DocSection {
    heading: String,
    anchor: Option<String>,
    body: String,
}

fn build_docs_search_index(
    docs_dir: &Path,
    tracked_files: &mut BTreeSet<PathBuf>,
) -> Result<String, String> {
    let summary_path = docs_dir.join("SUMMARY.md");
    tracked_files.insert(summary_path.clone());
    let summary = fs::read_to_string(&summary_path)
        .map_err(|err| format!("read docs/src/SUMMARY.md: {err}"))?;
    let summary_links = summary_links(&summary);

    let mut seen = BTreeSet::new();
    let mut docs = Vec::new();

    for (relative_path, title_hint) in summary_links {
        if !seen.insert(relative_path.clone()) {
            continue;
        }
        let path = docs_dir.join(&relative_path);
        if path.is_file() {
            docs.push(read_doc_source(
                &path,
                relative_path,
                Some(title_hint),
                tracked_files,
            )?);
        }
    }

    let mut remaining = Vec::new();
    for entry in fs::read_dir(docs_dir).map_err(|err| format!("read docs/src: {err}"))? {
        let entry = entry.map_err(|err| format!("read docs/src entry: {err}"))?;
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("md") {
            continue;
        }
        let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if file_name == "SUMMARY.md" || seen.contains(file_name) {
            continue;
        }
        remaining.push(file_name.to_string());
    }
    remaining.sort();

    for relative_path in remaining {
        seen.insert(relative_path.clone());
        docs.push(read_doc_source(
            &docs_dir.join(&relative_path),
            relative_path,
            None,
            tracked_files,
        )?);
    }

    let mut output = String::new();
    output.push_str("// @generated by build.rs; do not edit by hand.\n");
    output.push_str("const EMBEDDED_DOCS: &[EmbeddedDoc] = &[\n");
    for doc in docs {
        let title = extract_title(&doc.body)
            .or(doc.title_hint)
            .unwrap_or_else(|| title_from_path(&doc.relative_path));
        let sections = extract_sections(&doc.body, &title);
        output.push_str("    EmbeddedDoc {\n");
        output.push_str("        path: ");
        output.push_str(&rust_string_literal(&doc.relative_path));
        output.push_str(",\n        title: ");
        output.push_str(&rust_string_literal(&title));
        output.push_str(",\n        sections: &[\n");
        for section in sections {
            output.push_str("            EmbeddedSection { heading: ");
            output.push_str(&rust_string_literal(&section.heading));
            output.push_str(", anchor: ");
            match &section.anchor {
                Some(anchor) => {
                    output.push_str("Some(");
                    output.push_str(&rust_string_literal(anchor));
                    output.push(')');
                }
                None => output.push_str("None"),
            }
            output.push_str(", body: ");
            output.push_str(&rust_string_literal(&section.body));
            output.push_str(" },\n");
        }
        output.push_str("        ],\n    },\n");
    }
    output.push_str("];\n");
    Ok(output)
}

fn read_doc_source(
    path: &Path,
    relative_path: String,
    title_hint: Option<String>,
    tracked_files: &mut BTreeSet<PathBuf>,
) -> Result<DocSource, String> {
    let repo_root = PathBuf::from(
        env::var_os("CARGO_MANIFEST_DIR")
            .ok_or_else(|| "CARGO_MANIFEST_DIR is not set".to_string())?,
    )
    .canonicalize()
    .map_err(|err| format!("resolve repository root: {err}"))?;
    let body = expand_includes(path, &repo_root, &mut Vec::new(), tracked_files)?;
    Ok(DocSource {
        relative_path,
        title_hint,
        body,
    })
}

fn expand_includes(
    path: &Path,
    repo_root: &Path,
    stack: &mut Vec<PathBuf>,
    tracked_files: &mut BTreeSet<PathBuf>,
) -> Result<String, String> {
    let canonical = path
        .canonicalize()
        .map_err(|err| format!("resolve included docs path {}: {err}", path.display()))?;
    if !canonical.starts_with(repo_root) {
        return Err(format!(
            "included docs path escapes repository root: {}",
            canonical.display()
        ));
    }
    if stack.contains(&canonical) {
        return Err(format!(
            "recursive mdBook include detected: {}",
            canonical.display()
        ));
    }
    tracked_files.insert(canonical.clone());

    let source = fs::read_to_string(&canonical)
        .map_err(|err| format!("read {}: {err}", canonical.display()))?;
    stack.push(canonical.clone());
    let mut expanded = String::new();
    for line in source.lines() {
        if let Some(include) = include_path(line) {
            let include_path = canonical
                .parent()
                .ok_or_else(|| format!("included file has no parent: {}", canonical.display()))?
                .join(include);
            let included = expand_includes(&include_path, repo_root, stack, tracked_files)?;
            expanded.push_str(&included);
            if !included.ends_with('\n') {
                expanded.push('\n');
            }
        } else {
            expanded.push_str(line);
            expanded.push('\n');
        }
    }
    stack.pop();
    Ok(expanded)
}

fn include_path(line: &str) -> Option<&str> {
    let trimmed = line.trim();
    let path = trimmed
        .strip_prefix("{{#include ")?
        .strip_suffix("}}")?
        .trim();
    if path.is_empty() || path.chars().any(char::is_whitespace) {
        None
    } else {
        Some(path)
    }
}

fn summary_links(summary: &str) -> Vec<(String, String)> {
    let mut links = Vec::new();
    for line in summary.lines() {
        let line = line.trim_start();
        let Some(label_start) = line.find('[') else {
            continue;
        };
        let Some(label_end) = line[label_start + 1..].find(']') else {
            continue;
        };
        let label_end = label_start + 1 + label_end;
        let label = line[label_start + 1..label_end].trim();
        let rest = &line[label_end + 1..];
        let Some(path_start) = rest.find('(') else {
            continue;
        };
        let Some(path_end) = rest[path_start + 1..].find(')') else {
            continue;
        };
        let raw_path = rest[path_start + 1..path_start + 1 + path_end]
            .split('#')
            .next()
            .unwrap_or("")
            .trim();
        if label.is_empty() {
            continue;
        }
        if let Some(path) = safe_markdown_path(raw_path) {
            links.push((path, label.to_string()));
        }
    }
    links
}

fn safe_markdown_path(raw_path: &str) -> Option<String> {
    let path = Path::new(raw_path);
    if path.extension().and_then(|ext| ext.to_str()) != Some("md") {
        return None;
    }
    if path.components().any(|component| {
        matches!(
            component,
            Component::ParentDir | Component::RootDir | Component::Prefix(_)
        )
    }) {
        return None;
    }
    Some(raw_path.replace('\\', "/"))
}

fn extract_title(markdown: &str) -> Option<String> {
    markdown
        .lines()
        .find_map(markdown_heading)
        .and_then(|(level, heading, _anchor)| if level == 1 { Some(heading) } else { None })
}

fn extract_sections(markdown: &str, fallback_heading: &str) -> Vec<DocSection> {
    let mut sections = Vec::new();
    let mut current_heading = fallback_heading.to_string();
    let mut current_anchor = None;
    let mut current_body = String::new();
    let mut fence = None;

    for line in markdown.lines() {
        let trimmed = line.trim_start();
        let line_fence = if trimmed.starts_with("```") {
            Some('`')
        } else if trimmed.starts_with("~~~") {
            Some('~')
        } else {
            None
        };
        if let Some(marker) = line_fence {
            if fence == Some(marker) {
                fence = None;
            } else if fence.is_none() {
                fence = Some(marker);
            }
            current_body.push_str(line);
            current_body.push('\n');
        } else if fence.is_none()
            && let Some((_level, heading, anchor)) = markdown_heading(line)
        {
            push_section(
                &mut sections,
                &current_heading,
                current_anchor.take(),
                &mut current_body,
            );
            current_heading = heading;
            current_anchor = anchor;
        } else {
            current_body.push_str(line);
            current_body.push('\n');
        }
    }
    push_section(
        &mut sections,
        &current_heading,
        current_anchor,
        &mut current_body,
    );

    if sections.is_empty() {
        sections.push(DocSection {
            heading: fallback_heading.to_string(),
            anchor: None,
            body: markdown.to_string(),
        });
    }

    sections
}

fn push_section(
    sections: &mut Vec<DocSection>,
    heading: &str,
    anchor: Option<String>,
    body: &mut String,
) {
    if sections.is_empty() && body.trim().is_empty() {
        body.clear();
        return;
    }
    if body.trim().is_empty() {
        body.clear();
        return;
    }
    sections.push(DocSection {
        heading: heading.to_string(),
        anchor,
        body: std::mem::take(body),
    });
}

fn markdown_heading(line: &str) -> Option<(usize, String, Option<String>)> {
    let trimmed = line.trim_start();
    let level = trimmed.chars().take_while(|ch| *ch == '#').count();
    if level == 0 || level > 6 {
        return None;
    }
    if !trimmed
        .as_bytes()
        .get(level)
        .is_some_and(u8::is_ascii_whitespace)
    {
        return None;
    }
    let heading = trimmed[level..]
        .trim()
        .trim_end_matches('#')
        .trim()
        .to_string();
    let (heading, anchor) = split_explicit_anchor(heading);
    if heading.is_empty() {
        None
    } else {
        Some((level, heading, anchor))
    }
}

fn split_explicit_anchor(heading: String) -> (String, Option<String>) {
    let Some(without_brace) = heading.strip_suffix('}') else {
        return (heading, None);
    };
    let Some(marker) = without_brace.rfind(" {#") else {
        return (heading, None);
    };
    let anchor = &without_brace[marker + 3..];
    if anchor.is_empty()
        || anchor
            .chars()
            .any(|ch| ch.is_whitespace() || matches!(ch, '{' | '}'))
    {
        return (heading, None);
    }
    (
        heading[..marker].trim().to_string(),
        Some(anchor.to_string()),
    )
}

fn title_from_path(path: &str) -> String {
    let stem = path
        .rsplit('/')
        .next()
        .unwrap_or(path)
        .strip_suffix(".md")
        .unwrap_or(path);
    stem.split(['-', '_'])
        .filter(|part| !part.is_empty())
        .map(|part| {
            let mut chars = part.chars();
            match chars.next() {
                Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
                None => String::new(),
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn rust_string_literal(value: &str) -> String {
    format!("{value:?}")
}
