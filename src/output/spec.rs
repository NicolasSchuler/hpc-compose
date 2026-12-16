use std::path::PathBuf;

use hpc_compose::context::{ResolvedValue, ValueSource};
use hpc_compose::lint::{AnalysisLimitation, LintFinding};
use hpc_compose::lint_fix::{AppliedFix, MigratedFileSummary};
use hpc_compose::term::StyleContext;
use serde::Serialize;

pub(crate) use super::{
    InterpolationVarsOutput, RenderOutput, build_validate_output, print_interpolation_vars,
    print_plan_inspect, print_plan_inspect_tree, print_plan_inspect_verbose_with_profile,
    print_prepare_summary, print_report_stdout,
};

/// Lines of unchanged context around each change in [`unified_diff`].
const DIFF_CONTEXT_LINES: usize = 3;

/// Renders the proposed lint rewrite as a standard unified diff that `git
/// apply` (and `patch -p1`) accept from the directory `file_label` is
/// relative to: `--- a/<file>` / `+++ b/<file>` headers (Git C-quoted when
/// the path has spaces, quotes, backslashes, or control characters), then
/// `@@ -start,len +start,len @@` hunks with three lines of context. Removed
/// lines are red, added lines green, and hunk headers cyan when `style`
/// enables color. Returns an empty string when nothing changed.
pub(crate) fn unified_diff(
    original: &str,
    updated: &str,
    file_label: &str,
    style: &StyleContext,
) -> String {
    let a: Vec<&str> = original.split_inclusive('\n').collect();
    let b: Vec<&str> = updated.split_inclusive('\n').collect();
    let ops = diff_ops(&a, &b);
    let hunks = group_hunks(&ops);
    if hunks.is_empty() {
        return String::new();
    }
    let mut out = String::new();
    out.push_str(&style.heading(&format!("--- {}", git_diff_header_path("a/", file_label))));
    out.push('\n');
    out.push_str(&style.heading(&format!("+++ {}", git_diff_header_path("b/", file_label))));
    out.push('\n');
    for range in hunks {
        let hunk = &ops[range];
        let old_start = hunk[0].old_line;
        let new_start = hunk[0].new_line;
        let old_len = hunk.iter().filter(|op| op.tag != DiffTag::Insert).count();
        let new_len = hunk.iter().filter(|op| op.tag != DiffTag::Delete).count();
        // An empty side names the line before the hunk, per the format.
        let header = format!(
            "@@ -{},{old_len} +{},{new_len} @@",
            if old_len == 0 {
                old_start - 1
            } else {
                old_start
            },
            if new_len == 0 {
                new_start - 1
            } else {
                new_start
            },
        );
        out.push_str(&style.info(&header));
        out.push('\n');
        for op in hunk {
            let (prefix, paint): (char, fn(&StyleContext, &str) -> String) = match op.tag {
                DiffTag::Equal => (' ', |_, text| text.to_string()),
                DiffTag::Delete => ('-', StyleContext::danger),
                DiffTag::Insert => ('+', StyleContext::success),
            };
            let text = op.line.strip_suffix('\n').unwrap_or(op.line);
            out.push_str(&paint(style, &format!("{prefix}{text}")));
            out.push('\n');
            if !op.line.ends_with('\n') {
                out.push_str("\\ No newline at end of file\n");
            }
        }
    }
    out
}

/// `prefix` + `path` as Git writes it in a `---`/`+++` header: verbatim, or
/// C-quoted (`"a/my dir/x.yaml"`, with `\"`, `\\`, `\t`, `\n`, and octal
/// escapes) when the path contains a space, a double quote, a backslash, or a
/// control character, so `git apply` reads the whole name back unchanged.
fn git_diff_header_path(prefix: &str, path: &str) -> String {
    let full = format!("{prefix}{path}");
    if !full
        .chars()
        .any(|ch| matches!(ch, ' ' | '"' | '\\') || ch.is_control())
    {
        return full;
    }
    let mut quoted = String::with_capacity(full.len() + 2);
    quoted.push('"');
    for ch in full.chars() {
        match ch {
            '"' => quoted.push_str("\\\""),
            '\\' => quoted.push_str("\\\\"),
            '\t' => quoted.push_str("\\t"),
            '\n' => quoted.push_str("\\n"),
            ch if ch.is_control() => {
                let mut buffer = [0_u8; 4];
                for byte in ch.encode_utf8(&mut buffer).bytes() {
                    quoted.push_str(&format!("\\{byte:03o}"));
                }
            }
            ch => quoted.push(ch),
        }
    }
    quoted.push('"');
    quoted
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DiffTag {
    Equal,
    Delete,
    Insert,
}

/// One diff operation with the 1-based line numbers it starts at in the
/// original (`old_line`) and updated (`new_line`) text.
struct DiffOp<'a> {
    tag: DiffTag,
    line: &'a str,
    old_line: usize,
    new_line: usize,
}

/// Groups changed operations into hunk ranges, each padded with up to
/// [`DIFF_CONTEXT_LINES`] of context; changes closer than twice that share a
/// hunk.
fn group_hunks(ops: &[DiffOp<'_>]) -> Vec<std::ops::Range<usize>> {
    let mut hunks: Vec<std::ops::Range<usize>> = Vec::new();
    for (index, op) in ops.iter().enumerate() {
        if op.tag == DiffTag::Equal {
            continue;
        }
        let start = index.saturating_sub(DIFF_CONTEXT_LINES);
        let end = (index + 1 + DIFF_CONTEXT_LINES).min(ops.len());
        match hunks.last_mut() {
            Some(last) if start <= last.end => last.end = last.end.max(end),
            _ => hunks.push(start..end),
        }
    }
    hunks
}

fn diff_ops<'a>(a: &[&'a str], b: &[&'a str]) -> Vec<DiffOp<'a>> {
    let lcs = lcs_table(a, b);
    let mut i = a.len();
    let mut j = b.len();
    let mut tags = Vec::new();
    while i > 0 || j > 0 {
        if i > 0 && j > 0 && a[i - 1] == b[j - 1] {
            tags.push((DiffTag::Equal, a[i - 1]));
            i -= 1;
            j -= 1;
        } else if j > 0 && (i == 0 || lcs[i][j - 1] >= lcs[i - 1][j]) {
            tags.push((DiffTag::Insert, b[j - 1]));
            j -= 1;
        } else {
            tags.push((DiffTag::Delete, a[i - 1]));
            i -= 1;
        }
    }
    tags.reverse();
    let (mut old_line, mut new_line) = (1, 1);
    tags.into_iter()
        .map(|(tag, line)| {
            let op = DiffOp {
                tag,
                line,
                old_line,
                new_line,
            };
            if tag != DiffTag::Insert {
                old_line += 1;
            }
            if tag != DiffTag::Delete {
                new_line += 1;
            }
            op
        })
        .collect()
}

fn lcs_table(a: &[&str], b: &[&str]) -> Vec<Vec<usize>> {
    let mut dp = vec![vec![0_usize; b.len() + 1]; a.len() + 1];
    for i in 1..=a.len() {
        for j in 1..=b.len() {
            dp[i][j] = if a[i - 1] == b[j - 1] {
                dp[i - 1][j - 1] + 1
            } else {
                dp[i - 1][j].max(dp[i][j - 1])
            };
        }
    }
    dp
}

/// Output-contract version of [`LintOutput`].
pub(crate) const LINT_SCHEMA_VERSION: u32 = 1;

/// `lint --format json`.
#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct LintOutput {
    pub(crate) schema_version: u32,
    pub(crate) passed: bool,
    pub(crate) compose_file: PathBuf,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) compose_files: Vec<PathBuf>,
    pub(crate) warning_count: usize,
    pub(crate) error_count: usize,
    pub(crate) fixable_count: usize,
    pub(crate) findings: Vec<LintFinding>,
    pub(crate) limitations: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) limitation_details: Vec<AnalysisLimitation>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) applied_fixes: Vec<AppliedFix>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) migrated_files: Vec<MigratedFileSummary>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct PlanOutput {
    pub(crate) schema_version: u32,
    pub(crate) valid: bool,
    pub(crate) compose_file: PathBuf,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) compose_files: Vec<PathBuf>,
    pub(crate) runtime_plan: hpc_compose::runtime_plan::RuntimePlan,
    pub(crate) cluster_warnings: Vec<String>,
    pub(crate) explanations: Vec<PlanHint>,
    pub(crate) script: Option<String>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct PlanHint {
    pub(crate) level: &'static str,
    pub(crate) message: String,
}

/// `explain --format json` output: the provenance entries selected by the
/// query (or the full map when no query is given).
#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct ExplainOutput {
    pub(crate) schema_version: u32,
    pub(crate) compose_file: PathBuf,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) compose_files: Vec<PathBuf>,
    pub(crate) entries: Vec<ExplainEntry>,
}

/// One provenance span: a spec field and the preview-script line range it
/// produced.
#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct ExplainEntry {
    /// Spec path that produced the lines, e.g. `x-slurm.mem` or
    /// `services.app.readiness.tcp`.
    pub(crate) source: String,
    /// Winning compose file that defined or overrode `source` when multi-file
    /// overlays (`-f base.yaml -f site.yaml`) are active.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) source_file: Option<PathBuf>,
    /// Feature-block section name for banner-level entries, e.g.
    /// `artifact helpers`.
    pub(crate) section: Option<String>,
    /// First script line of the span (1-based, inclusive).
    pub(crate) start_line: usize,
    /// Last script line of the span (1-based, inclusive).
    pub(crate) end_line: usize,
    /// The matching script lines, secret-redacted. Empty in full-map mode,
    /// which reports line ranges without echoing contents.
    pub(crate) lines: Vec<String>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct ContextRuntimePaths {
    pub(crate) compose_dir: PathBuf,
    pub(crate) current_submit_dir: PathBuf,
    pub(crate) default_script_path: PathBuf,
    pub(crate) runtime_job_root_pattern: String,
    pub(crate) cache_dir: Option<ResolvedValue<PathBuf>>,
    /// Resolved enroot prepare-time temporary scratch directory
    /// (`ENROOT_TEMP_PATH`).
    pub(crate) enroot_temp_dir: ResolvedValue<PathBuf>,
    pub(crate) resume_dir: Option<ResolvedValue<PathBuf>>,
    pub(crate) artifact_export_dir: Option<ResolvedValue<String>>,
    pub(crate) metadata_root: ResolvedValue<PathBuf>,
    pub(crate) jobs_dir: ResolvedValue<PathBuf>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct ContextOutput {
    pub(crate) schema_version: u32,
    pub(crate) cwd: PathBuf,
    pub(crate) settings_path: Option<PathBuf>,
    pub(crate) settings_base_dir: Option<PathBuf>,
    pub(crate) selected_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) login_host: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) remote_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) ssh_opts: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) cluster_profile: Option<PathBuf>,
    pub(crate) compose_file: ResolvedValue<PathBuf>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) compose_files: Vec<PathBuf>,
    pub(crate) binaries: hpc_compose::context::ResolvedBinaries,
    pub(crate) interpolation_vars: std::collections::BTreeMap<String, String>,
    pub(crate) interpolation_var_sources: std::collections::BTreeMap<String, ValueSource>,
    pub(crate) compose_load_error: Option<String>,
    pub(crate) runtime_paths: ContextRuntimePaths,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plain_diff(original: &str, updated: &str) -> String {
        unified_diff(original, updated, "compose.yaml", &StyleContext::plain())
    }

    #[test]
    fn unified_diff_emits_headers_hunks_and_context_lines() {
        assert_eq!(
            plain_diff("a\nb\nc\n", "a\nx\nc\n"),
            "--- a/compose.yaml\n+++ b/compose.yaml\n@@ -1,3 +1,3 @@\n a\n-b\n+x\n c\n"
        );
    }

    #[test]
    fn unified_diff_is_empty_for_unchanged_input() {
        assert_eq!(plain_diff("a\nb\n", "a\nb\n"), "");
    }

    #[test]
    fn unified_diff_limits_context_and_splits_distant_changes() {
        let original = (1..=20).map(|n| format!("line{n}\n")).collect::<String>();
        let updated = original
            .replace("line2\n", "two\n")
            .replace("line18\n", "eighteen\n");
        assert_eq!(
            plain_diff(&original, &updated),
            concat!(
                "--- a/compose.yaml\n+++ b/compose.yaml\n",
                "@@ -1,5 +1,5 @@\n line1\n-line2\n+two\n line3\n line4\n line5\n",
                "@@ -15,6 +15,6 @@\n line15\n line16\n line17\n-line18\n+eighteen\n line19\n line20\n",
            )
        );
        // Changes within twice the context window share one hunk.
        let near = original
            .replace("line2\n", "two\n")
            .replace("line7\n", "seven\n");
        let diff = plain_diff(&original, &near);
        assert_eq!(diff.matches("@@ -").count(), 1, "{diff}");
        assert!(diff.contains("@@ -1,10 +1,10 @@\n"), "{diff}");
    }

    #[test]
    fn unified_diff_marks_missing_trailing_newlines_and_pure_insertions() {
        assert_eq!(
            plain_diff("a\nold", "a\nnew"),
            "--- a/compose.yaml\n+++ b/compose.yaml\n@@ -1,2 +1,2 @@\n a\n-old\n\\ No newline at end of file\n+new\n\\ No newline at end of file\n"
        );
        assert_eq!(
            plain_diff("", "a\n"),
            "--- a/compose.yaml\n+++ b/compose.yaml\n@@ -0,0 +1,1 @@\n+a\n"
        );
    }

    #[test]
    fn unified_diff_colors_removed_added_and_hunk_lines() {
        let colored = unified_diff(
            "a\nb\n",
            "a\nc\n",
            "compose.yaml",
            &StyleContext::for_test(true, false),
        );
        assert!(
            colored.contains("\u{1b}[36m@@ -1,2 +1,2 @@\u{1b}[39m\n"),
            "{colored:?}"
        );
        assert!(colored.contains("\n a\n"), "{colored:?}");
        assert!(colored.contains("\u{1b}[31m-b\u{1b}[39m\n"), "{colored:?}");
        assert!(colored.contains("\u{1b}[32m+c\u{1b}[39m\n"), "{colored:?}");
    }

    #[test]
    fn diff_header_paths_use_git_prefixes_and_c_quoting() {
        assert_eq!(
            git_diff_header_path("a/", "specs/compose.yaml"),
            "a/specs/compose.yaml"
        );
        assert_eq!(
            git_diff_header_path("b/", "my specs/compose.yaml"),
            "\"b/my specs/compose.yaml\""
        );
        assert_eq!(
            git_diff_header_path("a/", "say \"hi\"\\x.yaml"),
            "\"a/say \\\"hi\\\"\\\\x.yaml\""
        );
        assert_eq!(
            git_diff_header_path("a/", "tab\there\u{1}.yaml"),
            "\"a/tab\\there\\001.yaml\""
        );
        let diff = unified_diff("a\n", "b\n", "specs/compose.yaml", &StyleContext::plain());
        assert!(
            diff.starts_with("--- a/specs/compose.yaml\n+++ b/specs/compose.yaml\n@@"),
            "{diff}"
        );
        assert!(!diff.contains("after lint --fix"), "{diff}");
    }

    /// Writes `original` at `relative`, then checks and applies the rendered
    /// diff with `git apply` from the directory the label is relative to.
    fn assert_git_apply_round_trips(relative: &str, original: &str, updated: &str) {
        let git_available = std::process::Command::new("git")
            .arg("--version")
            .output()
            .is_ok_and(|output| output.status.success());
        if !git_available {
            return;
        }
        let tmp = tempfile::tempdir().expect("tmpdir");
        let target = tmp.path().join(relative);
        std::fs::create_dir_all(target.parent().expect("parent")).expect("mkdir");
        std::fs::write(&target, original).expect("write original");
        let patch = tmp.path().join("fix.diff");
        std::fs::write(
            &patch,
            unified_diff(original, updated, relative, &StyleContext::plain()),
        )
        .expect("write patch");
        for check in [true, false] {
            let mut command = std::process::Command::new("git");
            command.arg("apply");
            if check {
                command.arg("--check");
            }
            let output = command
                .arg(&patch)
                .current_dir(tmp.path())
                .env("GIT_CEILING_DIRECTORIES", tmp.path())
                .output()
                .expect("run git apply");
            assert!(
                output.status.success(),
                "git apply{} rejected the diff for {relative:?}: {}",
                if check { " --check" } else { "" },
                String::from_utf8_lossy(&output.stderr)
            );
        }
        assert_eq!(
            std::fs::read_to_string(&target).expect("read patched"),
            updated,
            "{relative:?}"
        );
    }

    #[test]
    fn unified_diff_applies_cleanly_with_git_apply() {
        let original = (1..=12)
            .map(|n| format!("key{n}: value{n}\n"))
            .collect::<String>()
            + "tail: no newline";
        let updated = original
            .replace("key2: value2\n", "key2: fixed\n")
            .replace("key11: value11\n", "")
            .replace("tail: no newline", "tail: fixed\n");
        for relative in [
            "compose.yaml",
            "specs/compose.yaml",
            "my specs/compose file.yaml",
        ] {
            assert_git_apply_round_trips(relative, &original, &updated);
        }
    }
}
