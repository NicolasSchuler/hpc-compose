"""Unit tests for scripts/check_coverage.py (TST-01)."""

from __future__ import annotations

import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import check_coverage  # noqa: E402


class TestCfgTestRangeDetection(unittest.TestCase):
    def test_predicate_classification_handles_all_any_not(self) -> None:
        self.assertTrue(check_coverage.is_cfg_test_predicate("test"))
        self.assertTrue(check_coverage.is_cfg_test_predicate("all(test, unix)"))
        self.assertTrue(check_coverage.is_cfg_test_predicate("all(unix, not(windows), test)"))
        self.assertTrue(check_coverage.is_cfg_test_predicate("any(test, all(test, unix))"))
        self.assertFalse(check_coverage.is_cfg_test_predicate("not(test)"))
        self.assertFalse(check_coverage.is_cfg_test_predicate("all(unix, not(test))"))
        self.assertFalse(check_coverage.is_cfg_test_predicate('any(test, feature = "fuzzing")'))
        self.assertFalse(check_coverage.is_cfg_test_predicate("unix"))

    def test_excludes_inline_mod_helpers_and_imports_without_swallowing_prod_code(self) -> None:
        source = """\
#[cfg(test)]
use std::collections::BTreeMap;

#[cfg(not(test))]
pub fn prod_only() -> &'static str {
    "hello"
}

pub fn prod_with_tricky_tokens<'a>(ch: char) -> bool {
    let raw = r#"#[cfg(test)] mod fake { }"#;
    let brace = '{';
    /* nested /* #[cfg(test)] mod fake2 { } */ comment */
    ch == brace && !raw.is_empty()
}

#[cfg(test)]
pub(crate) fn test_helper() -> [u8; 2] {
    [1, 2]
}

pub fn still_prod() -> usize {
    42
}

#[cfg(test)]
mod external_tests;

pub fn also_prod() -> usize {
    7
}

#[cfg(all(test, unix))]
#[allow(dead_code)]
mod tests {
    use super::*;

    #[test]
    fn sample() {
        let s = "unbalanced { brace in string";
        let c = '}';
        assert_eq!(prod_with_tricky_tokens('{'), true);
        assert!(!s.is_empty() && c == '}');
    }
}
"""
        ranges = check_coverage.find_cfg_test_ranges(source)
        # Lines 1-2: #[cfg(test)] use ...;
        # Lines 16-19: #[cfg(test)] pub(crate) fn test_helper ... { ... }
        # Lines 25-26: #[cfg(test)] mod external_tests;
        # Lines 32-44: #[cfg(all(test, unix))] #[allow(...)] mod tests { ... }
        self.assertEqual(ranges, [(1, 2), (16, 19), (25, 26), (32, 44)])

    def test_handles_all_real_src_files_without_swallowing_tail(self) -> None:
        # Sanity check against real repository files with complex Rust syntax.
        lib_rs = (REPO_ROOT / "src/lib.rs").read_text(encoding="utf-8")
        lib_ranges = check_coverage.find_cfg_test_ranges(lib_rs)
        # src/lib.rs has `pub(crate) mod test_support` near the end, while line 1..120 is prod.
        self.assertTrue(lib_ranges, "expected #[cfg(test)] mod test_support in src/lib.rs")
        self.assertTrue(all(start > 100 for start, _ in lib_ranges), lib_ranges)

        job_mod = (REPO_ROOT / "src/job/mod.rs").read_text(encoding="utf-8")
        job_ranges = check_coverage.find_cfg_test_ranges(job_mod)
        # `#[cfg(test)] use ...;` lines must not swallow `pub mod repository`.
        repo_line = next(
            idx for idx, line in enumerate(job_mod.splitlines(), 1) if "pub mod repository" in line
        )
        self.assertFalse(
            any(start <= repo_line <= end for start, end in job_ranges),
            f"pub mod repository (line {repo_line}) wrongly excluded: {job_ranges}",
        )

    def test_handles_const_fn_vs_const_item(self) -> None:
        source = """\
#[cfg(test)]
pub(crate) const fn helper() -> usize {
    1
}

pub const fn prod_after_const_fn() -> usize {
    2
}

#[cfg(test)]
pub const unsafe extern "C" fn unsafe_helper() -> usize {
    3
}

pub fn prod_after_unsafe_const_fn() -> usize {
    4
}

#[cfg(test)]
const TEST_CONFIG: Config = Config {
    a: 1,
    b: 2,
};

pub fn prod_after_const_item() -> usize {
    5
}
"""
        ranges = check_coverage.find_cfg_test_ranges(source)
        self.assertEqual(ranges, [(1, 4), (10, 13), (19, 23)])

    def test_handles_enum_variants_struct_fields_and_match_arms(self) -> None:
        source = """\
enum Mode {
    #[cfg(test)]
    TestUnit,
    ProdA,
    #[cfg(test)]
    TestTuple(u32, String),
    #[cfg(test)]
    TestStruct { x: u32, y: u32 },
    #[cfg(test)]
    LastWithoutComma
}

struct State {
    #[cfg(test)]
    pub(crate) hits: BTreeMap<String, usize>,
    active: bool,
    #[cfg(test)]
    tail_without_comma: usize
}

fn classify(m: Mode) -> usize {
    match m {
        #[cfg(test)]
        Mode::TestUnit => 0,
        #[cfg(test)]
        Mode::TestStruct { x, y } => {
            (x + y) as usize
        }
        Mode::ProdA => 1,
        #[cfg(test)]
        Mode::LastWithoutComma => 2
    }
}
"""
        ranges = check_coverage.find_cfg_test_ranges(source)
        self.assertEqual(
            ranges,
            [(2, 3), (5, 10), (14, 15), (17, 18), (23, 28), (30, 31)],
        )

    def test_handles_inner_cfg_test_attributes_in_block_and_file_scope(self) -> None:
        in_block = """\
mod tests {
    #![cfg(test)]
    fn helper() {
        let _ = 1;
    }
}

pub fn prod_after_inner_mod() -> usize {
    9
}
"""
        self.assertEqual(check_coverage.find_cfg_test_ranges(in_block), [(2, 6)])

        whole_file = """\
//! Test-only file.
#![cfg(test)]

fn helper() {}
fn another() {}
"""
        self.assertEqual(check_coverage.find_cfg_test_ranges(whole_file), [(2, 5)])

    def test_preserves_production_items_in_term_and_replay_sources(self) -> None:
        term_rs = (REPO_ROOT / "src/term.rs").read_text(encoding="utf-8")
        term_ranges = check_coverage.find_cfg_test_ranges(term_rs)
        for needle in (
            "pub(crate) enum SchedulerTone",
            "pub(crate) fn classify_scheduler_state",
            "pub(crate) const fn color(&self)",
        ):
            line_no = next(
                idx for idx, line in enumerate(term_rs.splitlines(), 1) if needle in line
            )
            self.assertFalse(
                any(start <= line_no <= end for start, end in term_ranges),
                f"src/term.rs `{needle}` (line {line_no}) wrongly excluded: {term_ranges}",
            )

        replay_rs = (REPO_ROOT / "src/watch_ui/replay.rs").read_text(encoding="utf-8")
        replay_ranges = check_coverage.find_cfg_test_ranges(replay_rs)
        for needle in (
            "pub(super) struct ArchiveReplayState",
            "pub(super) fn materialize(",
        ):
            line_no = next(
                idx for idx, line in enumerate(replay_rs.splitlines(), 1) if needle in line
            )
            self.assertFalse(
                any(start <= line_no <= end for start, end in replay_ranges),
                f"src/watch_ui/replay.rs `{needle}` (line {line_no}) wrongly excluded: {replay_ranges}",
            )

    def test_standalone_test_file_detection_matches_underscore_tests_suffix(self) -> None:
        self.assertTrue(check_coverage._is_standalone_test_file("src/report/reads_tests.rs"))
        self.assertTrue(check_coverage._is_standalone_test_file("src/job/tests.rs"))
        self.assertTrue(check_coverage._is_standalone_test_file("tests/cli_jobs.rs"))
        self.assertFalse(
            check_coverage._is_standalone_test_file("src/commands/runtime/smoke_test.rs")
        )
        self.assertFalse(check_coverage._is_standalone_test_file("src/report/mod.rs"))

    def test_handles_escaped_char_literals_before_cfg_test_mod(self) -> None:
        source = """\
pub fn normalize(path: &str) -> String {
    let slash = path.replace('\\\\', "/");
    let quote = slash.replace('\\'', "");
    let byte_slash = b'\\\\';
    let byte_quote = b'\\'';
    let _ = (byte_slash, byte_quote);
    quote
}

#[cfg(test)]
mod tests {
    #[test]
    fn works() {
        assert_eq!(super::normalize("a\\\\b'c"), "a/bc");
    }
}
"""
        self.assertEqual(check_coverage.find_cfg_test_ranges(source), [(10, 16)])

        series_rs = (REPO_ROOT / "src/report/series.rs").read_text(encoding="utf-8")
        series_ranges = check_coverage.find_cfg_test_ranges(series_rs)
        mod_tests_line = next(
            idx
            for idx, line in enumerate(series_rs.splitlines(), 1)
            if line.strip() == "mod tests {"
        )
        cfg_test_line = mod_tests_line - 1
        total_lines = len(series_rs.splitlines())
        self.assertTrue(
            any(start <= cfg_test_line and end == total_lines for start, end in series_ranges),
            f"src/report/series.rs #[cfg(test)] mod tests at line {cfg_test_line}..={total_lines} not covered: {series_ranges}",
        )


class TestFilterLcov(unittest.TestCase):
    def test_filters_inline_tests_and_standalone_test_files_and_enforces_floors(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src_dir = root / "src" / "planner"
            src_dir.mkdir(parents=True)
            prod_file = src_dir / "mod.rs"
            prod_file.write_text(
                "\n".join(
                    [
                        "pub fn covered_fn(x: i32) -> i32 {",  # 1
                        "    if x > 0 {",  # 2
                        "        x + 1",  # 3
                        "    } else {",  # 4
                        "        0",  # 5 (uncovered)
                        "    }",  # 6
                        "}",  # 7
                        "#[cfg(test)]",  # 8
                        "mod tests {",  # 9
                        "    #[test]",  # 10
                        "    fn t() {",  # 11
                        "        assert_eq!(super::covered_fn(1), 2);",  # 12
                        "    }",  # 13
                        "}",  # 14
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            standalone_test = src_dir / "tests.rs"
            standalone_test.write_text("fn only_test() {}\n", encoding="utf-8")

            lcov = f"""\
TN:
SF:{prod_file}
FN:1,crate::planner::covered_fn
FN:11,crate::planner::tests::t
FNDA:1,crate::planner::covered_fn
FNDA:1,crate::planner::tests::t
FNF:2
FNH:2
DA:1,1
DA:2,1
DA:3,1
DA:5,0
DA:11,1
DA:12,1
DA:13,1
BRDA:2,0,0,1
BRDA:2,0,1,0
BRDA:12,0,0,1
BRF:3
BRH:2
LF:7
LH:6
end_of_record
SF:{standalone_test}
FN:1,crate::planner::tests::only_test
FNDA:1,crate::planner::tests::only_test
DA:1,1
LF:1
LH:1
end_of_record
"""
            lcov_path = root / "lcov.info"
            lcov_path.write_text(lcov, encoding="utf-8")
            filtered_path = root / "filtered.lcov"

            report = check_coverage.filter_lcov(lcov, repo_root=root)
            # Production: 3/4 lines (75%), 1/1 functions (100%), 1/2 branches (50%)
            # Raw before inline filter: 6/7 lines (85.71%)
            self.assertEqual((report.lines.covered, report.lines.total), (3, 4))
            self.assertEqual((report.raw_lines.covered, report.raw_lines.total), (6, 7))
            self.assertEqual((report.functions.covered, report.functions.total), (1, 1))
            self.assertEqual((report.branches.covered, report.branches.total), (1, 2))
            self.assertEqual(report.excluded_test_lines, 3)
            self.assertEqual(report.excluded_test_functions, 1)
            self.assertEqual(report.excluded_test_branches, 1)
            self.assertEqual(report.excluded_test_files, 1)
            self.assertIn("planner", report.by_module)
            self.assertNotIn("crate::planner::tests::t", report.filtered_lcov)
            self.assertIn("LF:4\nLH:3", report.filtered_lcov)

            # CLI passes at 75% line floor and fails at 80% line floor (even though raw was 85.7%!).
            buf = io.StringIO()
            with patch("sys.stdout", buf):
                rc_pass = check_coverage.main(
                    [
                        str(lcov_path),
                        "--repo-root",
                        str(root),
                        "--fail-under-lines",
                        "75",
                        "--write-filtered",
                        str(filtered_path),
                        "--json",
                    ]
                )
            self.assertEqual(rc_pass, 0)
            payload = json.loads(buf.getvalue())
            self.assertEqual(payload["production"]["lines"]["percent"], 75.0)
            self.assertTrue(filtered_path.is_file())
            self.assertIn("LF:4\nLH:3", filtered_path.read_text(encoding="utf-8"))

            err_buf = io.StringIO()
            with patch("sys.stdout", io.StringIO()), patch("sys.stderr", err_buf):
                rc_fail = check_coverage.main(
                    [
                        str(lcov_path),
                        "--repo-root",
                        str(root),
                        "--fail-under-lines",
                        "80",
                    ]
                )
            self.assertEqual(rc_fail, 1)
            self.assertIn("75.00% < floor 80.00%", err_buf.getvalue())

    def test_handles_commas_in_demangled_fn_and_fnda_names_and_underscore_tests(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src_dir = root / "src" / "report"
            src_dir.mkdir(parents=True)
            prod_file = src_dir / "mod.rs"
            prod_file.write_text(
                "\n".join(
                    [
                        "pub fn fmt_prod() {",  # 1
                        "    let _ = 1;",  # 2
                        "}",  # 3
                        "#[cfg(test)]",  # 4
                        "mod tests {",  # 5
                        "    fn fmt_test() {",  # 6
                        "        let _ = 2;",  # 7
                        "    }",  # 8
                        "}",  # 9
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            reads_tests = src_dir / "reads_tests.rs"
            reads_tests.write_text("fn reads_test() {}\n", encoding="utf-8")

            lcov = f"""\
TN:
SF:{prod_file}
FN:1,<Foo<A, B> as core::fmt::Display>::fmt
FN:6,<Bar<C, D> as core::fmt::Display>::fmt
FNDA:3,<Foo<A, B> as core::fmt::Display>::fmt
FNDA:1,<Bar<C, D> as core::fmt::Display>::fmt
DA:1,3
DA:2,3
DA:6,1
DA:7,1
end_of_record
SF:{reads_tests}
FN:1,crate::report::reads_tests::reads_test
FNDA:1,crate::report::reads_tests::reads_test
DA:1,1
end_of_record
"""
            report = check_coverage.filter_lcov(lcov, repo_root=root)
            self.assertEqual((report.functions.covered, report.functions.total), (1, 1))
            self.assertEqual(report.excluded_test_functions, 1)
            self.assertEqual(report.excluded_test_files, 1)
            self.assertIn("<Foo<A, B> as core::fmt::Display>::fmt", report.filtered_lcov)
            self.assertNotIn("<Bar<C, D> as core::fmt::Display>::fmt", report.filtered_lcov)

    def test_empty_or_unmatched_lcov_exits_nonzero_instead_of_reporting_100_percent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            empty_lcov = root / "empty.info"
            empty_lcov.write_text("", encoding="utf-8")

            err_buf = io.StringIO()
            out_buf = io.StringIO()
            with patch("sys.stdout", out_buf), patch("sys.stderr", err_buf):
                rc = check_coverage.main([str(empty_lcov), "--repo-root", str(root)])
            self.assertEqual(rc, 1)
            self.assertEqual(out_buf.getvalue(), "")
            self.assertIn("no matching LCOV records found", err_buf.getvalue())

            no_da_lcov = root / "no_da.info"
            (root / "src").mkdir()
            (root / "src/empty.rs").write_text("// empty\n", encoding="utf-8")
            no_da_lcov.write_text(
                f"SF:{root / 'src/empty.rs'}\nend_of_record\n", encoding="utf-8"
            )
            err_buf2 = io.StringIO()
            out_buf2 = io.StringIO()
            with patch("sys.stdout", out_buf2), patch("sys.stderr", err_buf2):
                rc2 = check_coverage.main([str(no_da_lcov), "--repo-root", str(root)])
            self.assertEqual(rc2, 1)
            self.assertEqual(out_buf2.getvalue(), "")
            self.assertIn("no instrumented production lines or functions found", err_buf2.getvalue())

    def test_enforces_function_floor_on_production_functions_and_writes_filtered_lcov(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src_dir = root / "src" / "domain_mod"
            src_dir.mkdir(parents=True)
            prod_file = src_dir / "mod.rs"
            prod_file.write_text(
                "\n".join(
                    [
                        "pub fn covered() -> i32 { 1 }",  # 1
                        "pub fn uncovered() -> i32 { 2 }",  # 2
                        "#[cfg(test)]",  # 3
                        "mod tests {",  # 4
                        "    fn t1() {}",  # 5
                        "    fn t2() {}",  # 6
                        "}",  # 7
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            # Raw functions: 3/4 (75%), but production functions: 1/2 (50%).
            lcov = f"""\
TN:
SF:{prod_file}
FN:1,crate::domain_mod::covered
FN:2,crate::domain_mod::uncovered
FN:5,crate::domain_mod::tests::t1
FN:6,crate::domain_mod::tests::t2
FNDA:1,crate::domain_mod::covered
FNDA:0,crate::domain_mod::uncovered
FNDA:1,crate::domain_mod::tests::t1
FNDA:1,crate::domain_mod::tests::t2
DA:1,1
DA:2,0
DA:5,1
DA:6,1
end_of_record
"""
            lcov_path = root / "lcov.info"
            lcov_path.write_text(lcov, encoding="utf-8")
            filtered_path = root / "out" / "lcov.prod.info"

            err_buf = io.StringIO()
            with patch("sys.stdout", io.StringIO()), patch("sys.stderr", err_buf):
                rc_fail = check_coverage.main(
                    [
                        str(lcov_path),
                        "--repo-root",
                        str(root),
                        "--fail-under-functions",
                        "60",
                        "--write-filtered",
                        str(filtered_path),
                    ]
                )
            self.assertEqual(rc_fail, 1)
            self.assertIn("production function coverage 50.00% < floor 60.00%", err_buf.getvalue())
            self.assertTrue(filtered_path.is_file())
            filtered_text = filtered_path.read_text(encoding="utf-8")
            self.assertIn("FNF:2\nFNH:1", filtered_text)
            self.assertNotIn("tests::t1", filtered_text)

            with patch("sys.stdout", io.StringIO()), patch("sys.stderr", io.StringIO()):
                rc_pass = check_coverage.main(
                    [
                        str(lcov_path),
                        "--repo-root",
                        str(root),
                        "--fail-under-functions",
                        "50",
                    ]
                )
            self.assertEqual(rc_pass, 0)

    def test_fail_under_branches_fails_loudly_when_lcov_has_no_brda_records(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src_dir = root / "src"
            src_dir.mkdir(parents=True)
            prod_file = src_dir / "lib.rs"
            prod_file.write_text("pub fn ok() -> i32 { 1 }\n", encoding="utf-8")

            lcov_no_brda = f"""\
TN:
SF:{prod_file}
FN:1,crate::ok
FNDA:1,crate::ok
DA:1,1
end_of_record
"""
            lcov_path = root / "lcov.info"
            lcov_path.write_text(lcov_no_brda, encoding="utf-8")

            err_buf = io.StringIO()
            with patch("sys.stdout", io.StringIO()), patch("sys.stderr", err_buf):
                rc = check_coverage.main(
                    [
                        str(lcov_path),
                        "--repo-root",
                        str(root),
                        "--fail-under-branches",
                        "80",
                    ]
                )
            self.assertEqual(rc, 1)
            self.assertIn("no BRDA branch records", err_buf.getvalue())

            # With BRDA records present, threshold enforcement works normally.
            lcov_with_brda = lcov_no_brda.replace(
                "end_of_record", "BRDA:1,0,0,1\nBRDA:1,0,1,0\nend_of_record"
            )
            lcov_path.write_text(lcov_with_brda, encoding="utf-8")
            err_buf2 = io.StringIO()
            with patch("sys.stdout", io.StringIO()), patch("sys.stderr", err_buf2):
                rc_low = check_coverage.main(
                    [
                        str(lcov_path),
                        "--repo-root",
                        str(root),
                        "--fail-under-branches",
                        "60",
                    ]
                )
            self.assertEqual(rc_low, 1)
            self.assertIn("production branch coverage 50.00% < floor 60.00%", err_buf2.getvalue())

            with patch("sys.stdout", io.StringIO()), patch("sys.stderr", io.StringIO()):
                rc_ok = check_coverage.main(
                    [
                        str(lcov_path),
                        "--repo-root",
                        str(root),
                        "--fail-under-branches",
                        "50",
                    ]
                )
            self.assertEqual(rc_ok, 0)

    def test_deduplicates_crate_hash_and_generic_instantiations_by_source_line(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src_dir = root / "src" / "cache"
            src_dir.mkdir(parents=True)
            prod_file = src_dir / "mod.rs"
            prod_file.write_text(
                "\n".join(
                    [
                        "pub fn helper<T>(x: T) -> T { x }",  # 1
                        "pub fn unused() -> i32 { 0 }",  # 2
                        "#[cfg(test)]",  # 3
                        "mod tests {",  # 4
                        "    fn t() { let _ = super::helper(1); }",  # 5
                        "}",  # 6
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            # Line 1 has 3 LLVM instantiations (unit-test crate hash covered,
            # integration-test crate hash uncovered, and another generic copy covered).
            # Line 2 has 2 uncovered instantiations.
            # Deduplicated source functions: 1/2 (50%), raw instantiations: 2/5 (40%).
            lcov = f"""\
TN:
SF:{prod_file}
FN:1,_RNvNtCsAAAA_11hpc_compose5cache6helper
FN:1,_RNvNtCsBBBB_11hpc_compose5cache6helper
FN:1,_RINvNtCsAAAA_11hpc_compose5cache6helperuE
FN:2,_RNvNtCsAAAA_11hpc_compose5cache6unused
FN:2,_RNvNtCsBBBB_11hpc_compose5cache6unused
FN:5,_RNvNtNtCsAAAA_11hpc_compose5cache5tests1t
FNDA:2,_RNvNtCsAAAA_11hpc_compose5cache6helper
FNDA:0,_RNvNtCsBBBB_11hpc_compose5cache6helper
FNDA:3,_RINvNtCsAAAA_11hpc_compose5cache6helperuE
FNDA:0,_RNvNtCsAAAA_11hpc_compose5cache6unused
FNDA:0,_RNvNtCsBBBB_11hpc_compose5cache6unused
FNDA:1,_RNvNtNtCsAAAA_11hpc_compose5cache5tests1t
DA:1,5
DA:2,0
DA:5,1
end_of_record
"""
            lcov_path = root / "lcov.info"
            lcov_path.write_text(lcov, encoding="utf-8")

            report = check_coverage.filter_lcov(lcov, repo_root=root)
            self.assertEqual((report.functions.covered, report.functions.total), (1, 2))
            self.assertEqual((report.instantiations.covered, report.instantiations.total), (2, 5))
            self.assertIn("FNF:5\nFNH:2", report.filtered_lcov)

            out_buf = io.StringIO()
            with patch("sys.stdout", out_buf):
                rc_pass = check_coverage.main(
                    [
                        str(lcov_path),
                        "--repo-root",
                        str(root),
                        "--fail-under-functions",
                        "50",
                        "--json",
                    ]
                )
            self.assertEqual(rc_pass, 0)
            payload = json.loads(out_buf.getvalue())
            self.assertEqual(payload["production"]["functions"]["percent"], 50.0)
            self.assertEqual(payload["production"]["instantiations"]["percent"], 40.0)

            err_buf = io.StringIO()
            with patch("sys.stdout", io.StringIO()), patch("sys.stderr", err_buf):
                rc_fail = check_coverage.main(
                    [
                        str(lcov_path),
                        "--repo-root",
                        str(root),
                        "--fail-under-functions",
                        "55",
                    ]
                )
            self.assertEqual(rc_fail, 1)
            self.assertIn("production function coverage 50.00% < floor 55.00%", err_buf.getvalue())


if __name__ == "__main__":
    unittest.main()
