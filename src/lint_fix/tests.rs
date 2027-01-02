use std::fs;

use super::complete_on::rewrite_slurm_complete_on;
use super::depends_on::rewrite_depends_on_condition;
use super::migrate::{
    MigrationOutcome, backup_path_for_v1_migration, resolve_relative_extends,
    try_surgical_v1_migration, upgrade_sh_lc_commands_to_script,
};
use super::yaml_scan::{
    count_non_header_comments_and_anchors, quote_sexagesimal_time_lines, strip_trailing_comment,
};
use super::*;
use crate::spec::contains_interpolation_reference;

fn fix(text: &str, service: &str, dependency: &str, condition: &str) -> String {
    rewrite_depends_on_condition(text, service, dependency, condition)
        .expect("rewrite")
        .expect("changed")
        .new_text
}

#[test]
fn block_list_form_converts_to_explicit_mapping() {
    let input =
        "services:\n  app:\n    image: redis:7\n    depends_on:\n      - redis\n      - cache\n";
    let out = fix(input, "app", "redis", "service_started");
    assert!(out.contains("redis:\n        condition: service_started"));
    assert!(out.contains("cache:\n        condition: service_started"));
    // The list form is gone.
    assert!(!out.contains("- redis"));
    assert!(!out.contains("- cache"));
}

#[test]
fn inline_list_form_converts_to_block_mapping_and_preserves_trailing_comment() {
    let input =
        "services:\n  app:\n    image: redis:7\n    depends_on: [redis, cache]   # wait for deps\n";
    let out = fix(input, "app", "redis", "service_started");
    assert_eq!(
        out,
        "services:\n  app:\n    image: redis:7\n    depends_on:   # wait for deps\n      redis:\n        condition: service_started\n      cache:\n        condition: service_started\n"
    );
}

#[test]
fn block_list_and_inline_entry_preserve_trailing_comments() {
    let list_input =
        "services:\n  app:\n    depends_on:\n      - redis  # wait for redis\n      - cache\n";
    let list_out = fix(list_input, "app", "redis", "service_started");
    assert_eq!(
        list_out,
        "services:\n  app:\n    depends_on:\n      redis:  # wait for redis\n        condition: service_started\n      cache:\n        condition: service_started\n"
    );

    let map_input = "services:\n  app:\n    depends_on:\n      redis: {}  # empty mapping\n";
    let map_out = fix(map_input, "app", "redis", "service_started");
    assert_eq!(
        map_out,
        "services:\n  app:\n    depends_on:\n      redis:  # empty mapping\n        condition: service_started\n"
    );
}

#[test]
fn complete_on_rewrite_inserts_into_existing_or_new_slurm_block() {
    let with_slurm = "slurm:\n  time: \"00:10:00\"\n\nservices:\n  server:\n    image: redis:7\n  client:\n    image: python:3.11\n";
    let out = rewrite_slurm_complete_on(with_slurm, "client")
        .expect("rewrite")
        .expect("changed")
        .new_text;
    assert_eq!(
        out,
        "slurm:\n  time: \"00:10:00\"\n  complete_on: client\n\nservices:\n  server:\n    image: redis:7\n  client:\n    image: python:3.11\n"
    );
    assert!(
        rewrite_slurm_complete_on(&out, "client")
            .expect("idempotent")
            .is_none()
    );

    let without_slurm =
        "services:\n  server:\n    image: redis:7\n  client:\n    image: python:3.11\n";
    let out_new = rewrite_slurm_complete_on(without_slurm, "client")
        .expect("rewrite")
        .expect("changed")
        .new_text;
    assert!(out_new.ends_with("slurm:\n  complete_on: client\n"));
}

#[test]
fn ast_migration_quotes_sexagesimal_times_and_warns_on_lost_comments_and_anchors() {
    let v1 = r#"# Header stays
version: "1"
x-slurm:
  time: "00:15:00"
  # GPU settings comment
  after_job: "12345"
services:
  base: &defaults
    image: python:3.11-slim
    command: ["python", "-V"]
  worker:
    image: python:3.11-slim # inline comment
    script: |
      # comment inside script stays and is not counted as lost YAML comment
      echo ok
"#;
    let outcome = migrate_v1_yaml_text_detailed(v1).expect("migrate");
    assert!(outcome.changed);
    assert!(outcome.lost_comments_or_anchors);
    assert!(
        outcome.text.contains("time: \"00:15:00\""),
        "HH:MM:SS time must remain quoted:\n{}",
        outcome.text
    );
    assert!(
        outcome
            .notes
            .iter()
            .any(|note| note.contains("2 comments and 1 anchor outside the file header")),
        "expected comment+anchor loss note, got: {:?}",
        outcome.notes
    );
}

#[test]
fn block_mapping_without_condition_inserts_condition() {
    let input = "services:\n  app:\n    image: redis:7\n    depends_on:\n      redis: {}\n      cache:\n        condition: service_healthy\n";
    let out = fix(input, "app", "redis", "service_started");
    assert!(out.contains("redis:\n        condition: service_started"));
    // cache is left untouched.
    assert!(out.contains("cache:\n        condition: service_healthy"));
}

#[test]
fn already_explicit_edge_is_noop() {
    let input = "services:\n  app:\n    image: redis:7\n    depends_on:\n      redis:\n        condition: service_started\n";
    let outcome =
        rewrite_depends_on_condition(input, "app", "redis", "service_started").expect("ok");
    assert!(outcome.is_none());
}

#[test]
fn comments_outside_block_are_preserved_byte_for_byte() {
    let input = "# top comment\nservices:\n  # leading comment\n  app: # inline svc\n    image: redis:7\n    depends_on:\n      - redis\n  redis:\n    image: redis:7\n# trailing\n";
    let out = fix(input, "app", "redis", "service_started");
    assert!(out.contains("# top comment"));
    assert!(out.contains("# leading comment"));
    assert!(out.contains("# inline svc"));
    assert!(out.contains("# trailing"));
    assert!(out.contains("  redis:\n    image: redis:7"));
}

#[test]
fn preserves_steps_alias() {
    let input = "steps:\n  app:\n    depends_on:\n      - redis\n";
    let out = fix(input, "app", "redis", "service_started");
    assert!(out.contains("redis:\n        condition: service_started"));
}

#[test]
fn missing_service_bails() {
    let input = "services:\n  app:\n    depends_on:\n      - redis\n";
    let err = rewrite_depends_on_condition(input, "missing", "redis", "service_started")
        .expect_err("should fail");
    assert!(
        err.to_string()
            .contains("could not locate service 'missing'")
    );
}

#[test]
fn missing_depends_on_bails() {
    let input = "services:\n  app:\n    image: redis:7\n";
    let err = rewrite_depends_on_condition(input, "app", "redis", "service_started")
        .expect_err("should fail");
    assert!(err.to_string().contains("no depends_on block"));
}

#[test]
fn apply_fixes_dedups_overlapping_edges() {
    let input = "services:\n  app:\n    depends_on:\n      - redis\n      - cache\n";
    let fixes = vec![
        SuggestedFix::DependsOnCondition {
            service: "app".into(),
            dependency: "redis".into(),
            condition: "service_started".into(),
        },
        SuggestedFix::DependsOnCondition {
            service: "app".into(),
            dependency: "cache".into(),
            condition: "service_started".into(),
        },
    ];
    let (text, applied) = apply_fixes(input, &fixes).expect("apply");
    // The list->map conversion makes every edge explicit in a single edit,
    // so the second fix is an idempotent no-op.
    assert!(text.contains("redis:\n        condition: service_started"));
    assert!(text.contains("cache:\n        condition: service_started"));
    assert_eq!(applied.len(), 1);
}

#[test]
fn idempotent_on_second_run() {
    let input = "services:\n  app:\n    depends_on:\n      - redis\n";
    let once = fix(input, "app", "redis", "service_started");
    let outcome =
        rewrite_depends_on_condition(&once, "app", "redis", "service_started").expect("ok");
    assert!(outcome.is_none(), "second run must be a no-op");
}

#[test]
fn strip_trailing_comment_handles_quotes() {
    assert_eq!(strip_trailing_comment("[a, b]  # note"), "[a, b]");
    assert_eq!(strip_trailing_comment("[a, b]"), "[a, b]");
    assert_eq!(strip_trailing_comment("value # not yaml"), "value");
}

#[test]
fn inline_mapping_entry_with_condition_is_already_explicit_noop() {
    let input = "services:\n  app:\n    depends_on:\n      redis: {condition: service_started}\n";
    let outcome =
        rewrite_depends_on_condition(input, "app", "redis", "service_started").expect("ok");
    assert!(
        outcome.is_none(),
        "inline flow mapping with explicit condition must be treated as already fixed"
    );
}

#[test]
fn restrict_fixes_to_leaf_source_handles_100_service_chain_rapidly() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let path = tmp.path().join("compose.yaml");
    let mut yaml =
        String::from("runtime:\n  backend: host\nservices:\n  s0:\n    command: [\"true\"]\n");
    for i in 1..100 {
        yaml.push_str(&format!(
            "  s{i}:\n    command: [\"true\"]\n    depends_on:\n      - s{}\n",
            i - 1
        ));
    }
    fs::write(&path, &yaml).expect("write 100-service spec");

    let vars = BTreeMap::new();
    let spec = ComposeSpec::load_with_interpolation_vars_from_str(&path, &yaml, &vars)
        .expect("load 100-service spec");
    let plan = crate::planner::build_plan(&path, spec).expect("plan");
    let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);
    let mut analysis = crate::lint::analyze_plan_with_raw_spec(&plan, &runtime_plan, None, None);

    let hpc006_count = analysis
        .findings
        .iter()
        .filter(|f| f.code == RULE_HPC006.code)
        .count();
    assert_eq!(hpc006_count, 99);

    let started = std::time::Instant::now();
    restrict_fixes_to_leaf_source(&path, &yaml, &plan, &vars, &mut analysis.findings)
        .expect("restrict fixes");
    let elapsed = started.elapsed();

    let still_fixable = analysis
        .findings
        .iter()
        .filter(|f| f.code == RULE_HPC006.code && f.fix.is_some())
        .count();
    assert_eq!(
        still_fixable, 99,
        "all 99 chain edges should remain fixable"
    );
    assert!(
        elapsed < std::time::Duration::from_millis(200),
        "100-service chain batch fixability check took {elapsed:?} (expected < 200ms)"
    );
}

#[test]
fn restrict_fixes_bisects_single_unsafe_edge_while_keeping_safe_ones() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let leaf_path = tmp.path().join("compose.yaml");
    let leaf_yaml = r#"
runtime:
  backend: host
services:
  dep_a:
    command: ["true"]
  safe_one:
    command: ["true"]
    depends_on:
      - dep_a
  unsafe_svc:
    command: ["true"]
    depends_on:
      - dep_a
  safe_two:
    command: ["true"]
    depends_on:
      - dep_a
"#;
    fs::write(&leaf_path, leaf_yaml).expect("write leaf");

    let vars = BTreeMap::new();
    let spec = ComposeSpec::load_with_interpolation_vars_from_str(&leaf_path, leaf_yaml, &vars)
        .expect("load leaf");
    let plan = crate::planner::build_plan(&leaf_path, spec).expect("plan");
    let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);
    let mut analysis = crate::lint::analyze_plan_with_raw_spec(&plan, &runtime_plan, None, None);

    // Give `unsafe_svc` a candidate fix that would alter its resolved
    // condition so combined batch validation fails and bisection must
    // isolate `unsafe_svc` while keeping `safe_one` and `safe_two` fixable.
    if let Some(SuggestedFix::DependsOnCondition { condition, .. }) = analysis
        .findings
        .iter_mut()
        .find(|f| f.code == RULE_HPC006.code && f.service.as_deref() == Some("unsafe_svc"))
        .and_then(|f| f.fix.as_mut())
    {
        *condition = "service_completed_successfully".to_string();
    } else {
        panic!("missing HPC006 finding for unsafe_svc");
    }

    restrict_fixes_to_leaf_source(&leaf_path, leaf_yaml, &plan, &vars, &mut analysis.findings)
        .expect("restrict");

    for safe_name in ["safe_one", "safe_two"] {
        let safe = analysis
            .findings
            .iter()
            .find(|f| f.code == RULE_HPC006.code && f.service.as_deref() == Some(safe_name))
            .unwrap_or_else(|| panic!("{safe_name} finding"));
        assert!(
            safe.fix.is_some(),
            "{safe_name} must stay fixable after bisect"
        );
    }

    let unsafe_edge = analysis
        .findings
        .iter()
        .find(|f| f.code == RULE_HPC006.code && f.service.as_deref() == Some("unsafe_svc"))
        .expect("unsafe_svc finding");
    assert!(
        unsafe_edge.fix.is_none(),
        "unsafe_svc must be isolated and downgraded by bisect"
    );
    assert!(
        unsafe_edge
            .recommendation
            .as_deref()
            .is_some_and(|rec| rec.contains("after resolving extends")),
        "expected unsafe rewrite recommendation, got {:?}",
        unsafe_edge.recommendation
    );
}

#[test]
fn list_rewrite_preserves_inner_and_trailing_comments_and_blank_lines() {
    let input = concat!(
        "services:\n",
        "  app:\n",
        "    image: python:3.11\n",
        "    depends_on:\n",
        "      # wait for primary store\n",
        "      - redis  # inline redis note\n",
        "      # wait for cache too\n",
        "      - cache\n",
        "\n",
        "  # comment before the next service\n",
        "  redis:\n",
        "    image: redis:7\n",
    );
    let out = fix(input, "app", "redis", "service_started");
    let expected = concat!(
        "services:\n",
        "  app:\n",
        "    image: python:3.11\n",
        "    depends_on:\n",
        "      # wait for primary store\n",
        "      redis:  # inline redis note\n",
        "        condition: service_started\n",
        "      # wait for cache too\n",
        "      cache:\n",
        "        condition: service_started\n",
        "\n",
        "  # comment before the next service\n",
        "  redis:\n",
        "    image: redis:7\n",
    );
    assert_eq!(out, expected);

    // Trailing comment at EOF after a list-form depends_on must survive too.
    let eof_comment = concat!(
        "services:\n",
        "  app:\n",
        "    depends_on:\n",
        "      - redis\n",
        "\n",
        "# eof comment\n",
    );
    let eof_out = fix(eof_comment, "app", "redis", "service_started");
    assert!(
        eof_out.ends_with("        condition: service_started\n\n# eof comment\n"),
        "trailing blank/comment at EOF lost:\n{eof_out}"
    );
}

#[test]
fn block_mapping_rewrite_at_eof_without_trailing_newline_produces_valid_yaml() {
    let input = "services:\n  app:\n    depends_on:\n      redis:";
    let out = fix(input, "app", "redis", "service_started");
    assert_eq!(
        out,
        "services:\n  app:\n    depends_on:\n      redis:\n        condition: service_started\n"
    );
    let parsed: serde_norway::Value =
        serde_norway::from_str(&out).expect("rewritten EOF YAML must parse cleanly");
    assert_eq!(
        parsed["services"]["app"]["depends_on"]["redis"]["condition"].as_str(),
        Some("service_started")
    );
}

#[test]
fn ast_migration_formats_all_v1_integer_duration_fields_to_human_strings() {
    let v1 = r#"version: "1"
x-slurm:
  time: "01:00:00"
  after_job: "12345"
  teardown_grace_seconds: 90
  signal:
    name: USR1
    at_seconds: 120
  metrics:
    enabled: true
    interval_seconds: 30
  watchdog:
    enabled: true
    grace_period_seconds: 3600
    gpu:
      window_seconds: 180
    cpu:
      window_seconds: 45
  artifacts:
    digest_timeout_seconds: 300
  phases:
    - name: warmup
      enter: "app:started"
      min_seconds: 60
      expect_seconds: 7200
      warn_after_seconds: 15
      watchdog:
        gpu:
          window_seconds: 90
        cpu:
          window_seconds: 0
services:
  app:
    image: python:3.12
    readiness:
      type: sleep
      timeout_seconds: 45
      duration: 10
    assert:
      max_duration_seconds: 600
    x-slurm:
      failure_policy:
        mode: restart_on_failure
        backoff_seconds: 15
        window_seconds: 600
"#;
    let outcome = migrate_v1_yaml_text_detailed(v1).expect("migrate v1 durations");
    assert!(outcome.changed);
    let parsed: serde_norway::Value =
        serde_norway::from_str(&outcome.text).expect("migrated yaml parses");
    assert_eq!(parsed["slurm"]["teardown_grace"].as_str(), Some("90s"));
    assert_eq!(parsed["slurm"]["signal"]["at"].as_str(), Some("2m"));
    assert_eq!(parsed["slurm"]["metrics"]["interval"].as_str(), Some("30s"));
    assert_eq!(
        parsed["slurm"]["watchdog"]["grace_period"].as_str(),
        Some("1h")
    );
    assert_eq!(
        parsed["slurm"]["watchdog"]["gpu"]["window"].as_str(),
        Some("3m")
    );
    assert_eq!(
        parsed["slurm"]["watchdog"]["cpu"]["window"].as_str(),
        Some("45s")
    );
    assert_eq!(
        parsed["slurm"]["artifacts"]["digest_timeout"].as_str(),
        Some("5m")
    );
    let phase = &parsed["slurm"]["phases"][0];
    assert_eq!(phase["min"].as_str(), Some("1m"));
    assert_eq!(phase["expect"].as_str(), Some("2h"));
    assert_eq!(phase["warn_after"].as_str(), Some("15s"));
    assert_eq!(phase["watchdog"]["gpu"]["window"].as_str(), Some("90s"));
    assert_eq!(phase["watchdog"]["cpu"]["window"].as_u64(), Some(0));

    let app = &parsed["services"]["app"];
    assert_eq!(app["readiness"]["timeout"].as_str(), Some("45s"));
    assert_eq!(app["readiness"]["duration"].as_str(), Some("10s"));
    assert_eq!(app["assert"]["max_duration"].as_str(), Some("10m"));
    assert_eq!(
        app["slurm"]["failure_policy"]["backoff"].as_str(),
        Some("15s")
    );
    assert_eq!(
        app["slurm"]["failure_policy"]["window"].as_str(),
        Some("10m")
    );
}

#[test]
fn restrict_fixes_to_leaf_source_handles_multi_edge_inherited_and_flow_unsupported_sources() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let base_path = tmp.path().join("base.yaml");
    fs::write(
        &base_path,
        r#"runtime:
  backend: host
services:
  dep_a:
    command: ["true"]
  dep_b:
    command: ["true"]
  inherited_svc:
    command: ["true"]
    depends_on:
      - dep_a
"#,
    )
    .expect("write base");

    let leaf_path = tmp.path().join("compose.yaml");
    let leaf_yaml = r#"extends: base.yaml
services:
  multi:
    command: ["true"]
    depends_on:
      - dep_a
      - dep_b
  flow_svc: {command: ["true"], depends_on: [dep_a]}
"#;
    fs::write(&leaf_path, leaf_yaml).expect("write leaf");

    let vars = BTreeMap::new();
    let spec = ComposeSpec::load_with_interpolation_vars_from_str(&leaf_path, leaf_yaml, &vars)
        .expect("load leaf");
    let plan = crate::planner::build_plan(&leaf_path, spec).expect("plan");
    let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);
    let mut analysis = crate::lint::analyze_plan_with_raw_spec(&plan, &runtime_plan, None, None);

    restrict_fixes_to_leaf_source(&leaf_path, leaf_yaml, &plan, &vars, &mut analysis.findings)
        .expect("restrict");

    // Multi-edge service keeps both findings fixable (second edge hits `Ok(None) if service_changed`).
    let multi_fixable = analysis
        .findings
        .iter()
        .filter(|f| {
            f.code == RULE_HPC006.code && f.service.as_deref() == Some("multi") && f.fix.is_some()
        })
        .count();
    assert_eq!(multi_fixable, 2);

    // Inherited edge is downgraded with Inherited recommendation.
    let inherited = analysis
        .findings
        .iter()
        .find(|f| f.code == RULE_HPC006.code && f.service.as_deref() == Some("inherited_svc"))
        .expect("inherited finding");
    assert!(inherited.fix.is_none());
    assert!(
        inherited
            .recommendation
            .as_deref()
            .is_some_and(|r| r.contains("extends source")),
        "{:?}",
        inherited.recommendation
    );

    // Flow-style service cannot be located line-by-line -> downgraded as UnsupportedSource.
    let flow = analysis
        .findings
        .iter()
        .find(|f| f.code == RULE_HPC006.code && f.service.as_deref() == Some("flow_svc"))
        .expect("flow finding");
    assert!(flow.fix.is_none());
    assert!(
        flow.recommendation
            .as_deref()
            .is_some_and(|r| r.contains("cannot safely rewrite this depends_on source shape")),
        "{:?}",
        flow.recommendation
    );
}

#[test]
fn collect_migration_files_resolves_top_service_mapping_absolute_and_cyclic_extends() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let sub = tmp.path().join("sub");
    fs::create_dir_all(&sub).expect("mkdir sub");

    let abs_shared = sub.join("abs-shared.yaml");
    let helper = tmp.path().join("helper.yaml");
    let base = tmp.path().join("base.yaml");
    let leaf = tmp.path().join("leaf.yaml");

    // Create a cycle: base -> leaf -> base, plus service string file, mapping {file, service}, and absolute path.
    fs::write(&abs_shared, "services:\n  tpl:\n    image: alpine:3.20\n").expect("write abs");
    fs::write(
        &helper,
        format!(
            "steps:\n  worker:\n    extends:\n      file: {}\n      service: tpl\n",
            abs_shared.display()
        ),
    )
    .expect("write helper");
    fs::write(
            &base,
            "extends: leaf.yaml\nservices:\n  svc:\n    extends: helper.yaml\n  local_ref:\n    extends: svc\n",
        )
        .expect("write base");
    fs::write(
        &leaf,
        "extends: base.yaml\nservices:\n  app:\n    image: alpine:3.20\n",
    )
    .expect("write leaf");

    let collected = collect_migration_files(std::slice::from_ref(&leaf)).expect("collect");
    assert_eq!(collected.len(), 4, "collected: {collected:?}");
    // Dependencies come before their dependents; cycle terminates cleanly.
    assert_eq!(collected.last(), Some(&leaf));
    assert!(collected.contains(&abs_shared));
    assert!(collected.contains(&helper));
    assert!(collected.contains(&base));

    // resolve_relative_extends handles both absolute and relative paths.
    assert_eq!(
        resolve_relative_extends(&leaf, abs_shared.to_str().unwrap()),
        abs_shared
    );
    assert_eq!(
        resolve_relative_extends(&leaf, "helper.yaml"),
        tmp.path().join("helper.yaml")
    );
}

#[test]
fn rewrite_slurm_complete_on_covers_empty_map_comment_flow_error_eof_and_empty_input() {
    // Inline `slurm: {}` with trailing comment expands cleanly.
    let empty_map = "slurm: {}  # placeholder\nservices:\n  driver:\n    image: alpine:3.20\n";
    let out_empty = rewrite_slurm_complete_on(empty_map, "driver")
        .expect("ok")
        .expect("changed")
        .new_text;
    assert_eq!(
        out_empty,
        "slurm:  # placeholder\n  complete_on: driver\nservices:\n  driver:\n    image: alpine:3.20\n"
    );

    // Inline flow mapping with entries refuses unsafe insertion.
    let flow = "slurm: {time: \"00:10:00\"}\nservices:\n  driver:\n    image: alpine:3.20\n";
    let err_flow = rewrite_slurm_complete_on(flow, "driver").expect_err("flow refused");
    assert!(err_flow.to_string().contains("inline flow slurm mapping"));

    // Missing `slurm:` without trailing newline appends newline + block.
    let no_nl = "services:\n  driver:\n    image: alpine:3.20";
    let out_no_nl = rewrite_slurm_complete_on(no_nl, "driver")
        .expect("ok")
        .expect("changed")
        .new_text;
    assert_eq!(
        out_no_nl,
        "services:\n  driver:\n    image: alpine:3.20\nslurm:\n  complete_on: driver\n"
    );

    // Existing `slurm:` block at EOF without trailing newline inserts newline before key.
    let slurm_eof = "services:\n  driver:\n    image: alpine:3.20\nslurm:\n  time: \"00:05:00\"";
    let out_eof = rewrite_slurm_complete_on(slurm_eof, "driver")
        .expect("ok")
        .expect("changed")
        .new_text;
    assert_eq!(
        out_eof,
        "services:\n  driver:\n    image: alpine:3.20\nslurm:\n  time: \"00:05:00\"\n  complete_on: driver\n"
    );

    // Empty source errors cleanly.
    let err_empty = rewrite_slurm_complete_on("", "driver").expect_err("empty source");
    assert!(err_empty.to_string().contains("compose source is empty"));
}

#[test]
fn plan_leaf_fixes_uses_suggested_fix_complete_on_and_clears_unrewritable_flow_slurm() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let vars = BTreeMap::new();

    // Block-style slurm: keeps SuggestedFix::CompleteOn and applies cleanly.
    let block_path = tmp.path().join("block.yaml");
    let block_yaml = r#"slurm:
  time: "00:10:00"
services:
  server:
    image: python:3.11-slim
    command: python -m http.server 8000
    readiness:
      type: tcp
      port: 8000
  client:
    image: python:3.11-slim
    depends_on:
      server:
        condition: service_healthy
    command: python -c "print('done')"
"#;
    fs::write(&block_path, block_yaml).expect("write block");
    let spec = ComposeSpec::load_with_interpolation_vars_from_str(&block_path, block_yaml, &vars)
        .expect("load block");
    let plan = crate::planner::build_plan(&block_path, spec).expect("plan");
    let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);
    let mut analysis = crate::lint::analyze_plan_with_raw_spec(&plan, &runtime_plan, None, None);

    let (actions, indices) = plan_leaf_fixes(
        &block_path,
        block_yaml,
        &plan,
        &runtime_plan,
        &vars,
        &mut analysis.findings,
    )
    .expect("plan block fixes");
    assert_eq!(
        actions,
        vec![SuggestedFix::CompleteOn {
            service: "client".to_string(),
        }]
    );
    assert_eq!(indices.len(), 1);
    let hpc020 = analysis
        .findings
        .iter()
        .find(|f| f.code == RULE_HPC020.code)
        .expect("HPC020");
    assert_eq!(
        hpc020.fix,
        Some(SuggestedFix::CompleteOn {
            service: "client".to_string(),
        })
    );
    let (rewritten, applied) = apply_fix_actions(block_yaml, &actions).expect("apply");
    assert!(rewritten.contains("  complete_on: client\n"));
    assert_eq!(applied.len(), 1);
    assert_eq!(applied[0].code, RULE_HPC020.code);

    // Inline flow `slurm: { ... }` cannot be rewritten safely -> fix cleared and recommendation updated.
    let flow_path = tmp.path().join("flow.yaml");
    let flow_yaml = r#"slurm: {time: "00:10:00"}
services:
  server:
    image: python:3.11-slim
    command: python -m http.server 8000
    readiness:
      type: tcp
      port: 8000
  client:
    image: python:3.11-slim
    depends_on:
      server:
        condition: service_healthy
    command: python -c "print('done')"
"#;
    fs::write(&flow_path, flow_yaml).expect("write flow");
    let flow_spec =
        ComposeSpec::load_with_interpolation_vars_from_str(&flow_path, flow_yaml, &vars)
            .expect("load flow");
    let flow_plan = crate::planner::build_plan(&flow_path, flow_spec).expect("plan flow");
    let flow_runtime = crate::runtime_plan::build_runtime_plan(&flow_plan);
    let mut flow_analysis =
        crate::lint::analyze_plan_with_raw_spec(&flow_plan, &flow_runtime, None, None);

    let (flow_actions, flow_indices) = plan_leaf_fixes(
        &flow_path,
        flow_yaml,
        &flow_plan,
        &flow_runtime,
        &vars,
        &mut flow_analysis.findings,
    )
    .expect("plan flow fixes");
    assert!(flow_actions.is_empty());
    assert!(flow_indices.is_empty());
    let flow_hpc020 = flow_analysis
        .findings
        .iter()
        .find(|f| f.code == RULE_HPC020.code)
        .expect("flow HPC020");
    assert_eq!(flow_hpc020.fix, None);
    assert!(
        flow_hpc020.recommendation.as_deref().is_some_and(|r| !r
            .contains("can write this for you")
            && r.contains("cannot safely rewrite")),
        "{:?}",
        flow_hpc020.recommendation
    );
}

#[test]
fn surgical_v1_migration_handles_notify_email_version_launcher_x_runtime_and_fallbacks() {
    let surgical_v1 = r#"# keep header
version: "1"
x-slurm:
  teardown_grace_seconds: 30
  notify:
    email:
      # mail comment
      to: ops@hpc.example
steps:
  app:
    image: python:3.12
    x-runtime:
      # prep comment
      prepare:
        commands:
          - pip install torch
    x-slurm:
      mpi:
        type: pmix
        launcher: srun
"#;
    let out = try_surgical_v1_migration(surgical_v1).expect("surgical succeeded");
    assert!(!out.contains("version:"));
    assert!(!out.contains("launcher:"));
    assert!(!out.contains("x-runtime:"));
    assert!(!out.contains("x-slurm:"));
    assert!(!out.contains("steps:"));
    assert!(!out.contains("email:"));
    assert!(out.contains("services:"));
    assert!(out.contains("teardown_grace: 30"));
    assert!(out.contains("    to: ops@hpc.example"));
    assert!(out.contains("    prepare:"));
    assert!(out.contains("# mail comment"));
    assert!(out.contains("# prep comment"));

    // Also drop single-quoted/unquoted version: 1 and quoted launcher: "srun" / 'srun', plus x-enroot: prepare.
    let variants = "version: 1\nservices:\n  app:\n    x-enroot:\n      prepare:\n        commands: [\"true\"]\n    x-slurm:\n      mpi:\n        type: pmix\n        launcher: 'srun'\n";
    let out_v = try_surgical_v1_migration(variants).expect("surgical variants");
    assert!(!out_v.contains("version:"));
    assert!(!out_v.contains("launcher:"));
    assert!(!out_v.contains("x-enroot:"));
    assert!(out_v.contains("    prepare:"));

    // Sibling key under x-runtime: or non-prepare first key falls back to None.
    let sibling = "services:\n  app:\n    x-runtime:\n      prepare:\n        commands: [\"true\"]\n      other: 1\n";
    assert!(try_surgical_v1_migration(sibling).is_none());
    let non_prepare = "services:\n  app:\n    x-enroot:\n      extra: 1\n";
    assert!(try_surgical_v1_migration(non_prepare).is_none());

    // Structural legacy constructs fall back to AST (None).
    for fallback_snippet in [
        "x-env:\n  modules: [cuda]\nservices:\n  app:\n    image: alpine\n",
        "services:\n  app:\n    image: alpine\n    healthcheck:\n      test: [\"CMD\", \"true\"]\n",
        "x-slurm:\n  after_job: \"10\"\nservices:\n  app:\n    image: alpine\n",
        "x-slurm:\n  dependency: singleton\nservices:\n  app:\n    image: alpine\n",
        "x-slurm:\n  dependency: \"singleton\"\nservices:\n  app:\n    image: alpine\n",
        "x-slurm:\n  dependency: 'singleton'\nservices:\n  app:\n    image: alpine\n",
    ] {
        assert!(
            try_surgical_v1_migration(fallback_snippet).is_none(),
            "expected fallback for:\n{fallback_snippet}"
        );
    }

    // Clean v2 document reports changed = false.
    let clean_v2 = "services:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n";
    let unchanged = migrate_v1_yaml_text_detailed(clean_v2).expect("v2 noop");
    assert!(!unchanged.changed);
    assert!(!unchanged.lost_comments_or_anchors);
}

#[test]
fn surgical_v1_migration_renames_sleep_readiness_seconds_while_preserving_comments_and_other_contexts()
 {
    let v1 = r#"# keep header
version: "1"
steps:
  server_a:
    image: python:3.12
    environment:
      seconds: "keep-env-key"
    script: |
      # literal inside block scalar must not be rewritten
      timeout_seconds: 99
      seconds: 5
    readiness:
      type: sleep
      # keep sleep comment
      seconds: 10  # inline wait note
      timeout_seconds: 30
  server_b:
    image: python:3.12
    readiness:
      # seconds before type still matches sibling guard
      seconds: 20
      type: "sleep"
"#;
    let outcome = migrate_v1_yaml_text_detailed(v1).expect("migrate sleep readiness");
    assert!(outcome.changed);
    assert!(
        !outcome.lost_comments_or_anchors,
        "expected surgical comment-preserving migration, notes: {:?}\n{}",
        outcome.notes, outcome.text
    );
    assert!(outcome.text.contains("# keep sleep comment"));
    assert!(outcome.text.contains("duration: 10  # inline wait note"));
    assert!(outcome.text.contains("timeout: 30"));
    assert!(
        outcome
            .text
            .contains("# seconds before type still matches sibling guard")
    );
    assert!(outcome.text.contains("duration: 20"));
    // Unrelated env key and block scalar payload stay untouched.
    assert!(outcome.text.contains("      seconds: \"keep-env-key\""));
    assert!(outcome.text.contains("      timeout_seconds: 99"));
    assert!(outcome.text.contains("      seconds: 5"));

    // Multi-line quoted continuation lines starting with tabs or multi-byte
    // Unicode whitespace before a duration-like token must never panic or
    // corrupt the line.
    let multiline_quoted = concat!(
        "version: \"1\"\n",
        "x-slurm:\n",
        "  teardown_grace_seconds: 30\n",
        "services:\n",
        "  app:\n",
        "    image: alpine:3.20\n",
        "    environment:\n",
        "      NOTE: \"line one\n",
        "      \t\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}at_seconds: 5\"\n",
    );
    let quoted_outcome =
        migrate_v1_yaml_text_detailed(multiline_quoted).expect("multiline quoted migration");
    assert!(quoted_outcome.changed);
    assert!(quoted_outcome.text.contains("teardown_grace: 30"));
    assert!(
        quoted_outcome
            .text
            .contains("\t\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}at_seconds: 5\"")
    );
}

#[test]
fn count_non_header_comments_and_anchors_ignores_quotes_and_block_scalars() {
    let body = r#"
# full-line comment 1
services:
  base: &defaults
    image: "python:3.12 # not a comment &not_anchor \"escaped\""
    working_dir: '/tmp/it''s # not a comment &not_anchor'
    script: |
      # inside block scalar
      echo &not_anchor
  worker:
    <<: *defaults
    command: ["true"] # inline comment 2
    env: &env_anchor {A: "1"}
"#;
    assert_eq!(count_non_header_comments_and_anchors(body), (2, 2));

    // Anchors-only and comment-only singular messages during AST fallback.
    let anchors_only = "x-slurm:\n  after_job: \"42\"\nservices:\n  a: &a\n    image: alpine:3.20\n  b:\n    <<: *a\n";
    let out_a = migrate_v1_yaml_text_detailed(anchors_only).expect("migrate anchors");
    assert!(out_a.lost_comments_or_anchors);
    assert!(
        out_a
            .notes
            .iter()
            .any(|n| n.contains("1 anchor outside the file header")),
        "{:?}",
        out_a.notes
    );

    let comment_only =
        "x-slurm:\n  after_job: \"42\"\n  # one note\nservices:\n  a:\n    image: alpine:3.20\n";
    let out_c = migrate_v1_yaml_text_detailed(comment_only).expect("migrate comment");
    assert!(out_c.lost_comments_or_anchors);
    assert!(
        out_c
            .notes
            .iter()
            .any(|n| n.contains("1 comment outside the file header")),
        "{:?}",
        out_c.notes
    );
}

#[test]
fn single_dollar_detection_and_sh_lc_command_to_script_upgrade() {
    assert!(contains_interpolation_reference("echo $FOO"));
    assert!(contains_interpolation_reference("echo ${BAR:-1}"));
    assert!(contains_interpolation_reference("echo $_UNDERSCORE"));
    assert!(contains_interpolation_reference("$$ESCAPED then $REAL"));
    assert!(!contains_interpolation_reference("echo $$FOO $${BAR}"));
    assert!(!contains_interpolation_reference("echo $1 $$ plain"));

    let yaml = r#"services:
  upgraded:
    image: alpine:3.20
    command: ["/bin/sh", "-lc", "echo $$HOME\necho done"]
  kept_submit_var:
    image: alpine:3.20
    command: ["/bin/sh", "-lc", "echo $SUBMIT_VAR\necho done"]
  kept_single_line:
    image: alpine:3.20
    command: ["/bin/sh", "-lc", "echo plain"]
  kept_with_entrypoint:
    image: alpine:3.20
    entrypoint: ["/bin/sh"]
    command: ["/bin/sh", "-lc", "echo $$HOME\necho done"]
"#;
    let mut doc: serde_norway::Value = serde_norway::from_str(yaml).expect("parse");
    let mut notes = Vec::new();
    assert!(upgrade_sh_lc_commands_to_script(&mut doc, &mut notes));
    assert_eq!(
        doc["services"]["upgraded"]["script"].as_str(),
        Some("echo $HOME\necho done")
    );
    assert!(doc["services"]["upgraded"].get("command").is_none());
    assert!(doc["services"]["kept_submit_var"].get("script").is_none());
    assert!(doc["services"]["kept_single_line"].get("script").is_none());
    assert!(
        doc["services"]["kept_with_entrypoint"]
            .get("script")
            .is_none()
    );
    assert!(
        notes
            .iter()
            .any(|n| n.contains("kept_submit_var") && n.contains("submit-host")),
        "{notes:?}"
    );
}

#[test]
fn quote_sexagesimal_time_lines_quotes_unquoted_times_and_skips_block_scalars() {
    let input = concat!(
        "slurm:\n",
        "  time: 01:30:00  # walltime\r\n",
        "  already_dq:\n",
        "    time: \"00:10:00\"\n",
        "  already_sq:\n",
        "    time: '00:10:00'\n",
        "  days:\n",
        "    time: 1-02:30:00\n",
        "services:\n",
        "  app:\n",
        "    script: |-\n",
        "      time: 05:00:00\n",
        "    other:\n",
        "      time: 12:34",
    );
    let out = quote_sexagesimal_time_lines(input);
    assert!(
        out.contains("  time: \"01:30:00\"  # walltime\r\n"),
        "{out}"
    );
    assert!(out.contains("    time: \"00:10:00\"\n"), "{out}");
    assert!(out.contains("    time: '00:10:00'\n"), "{out}");
    assert!(out.contains("    time: \"1-02:30:00\"\n"), "{out}");
    // Inside block scalar must remain unquoted.
    assert!(out.contains("      time: 05:00:00\n"), "{out}");
    // EOF without trailing newline still quoted cleanly.
    assert!(out.ends_with("      time: \"12:34\""), "{out}");
}

#[cfg(unix)]
#[test]
fn apply_migration_writes_checks_unchanged_preserves_mode_and_rolls_back_on_failure() {
    use std::os::unix::fs::PermissionsExt;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let first = tmpdir.path().join("first.yaml");
    let second = tmpdir.path().join("second.yaml");
    let orig_first = "version: \"1\"\nx-slurm:\n  # comment\n  time: \"00:10:00\"\n";
    let orig_second = "version: \"1\"\nx-slurm:\n  # comment 2\n  time: \"00:15:00\"\n";
    fs::write(&first, orig_first).expect("write first");
    fs::write(&second, orig_second).expect("write second");
    fs::set_permissions(&first, fs::Permissions::from_mode(0o600)).expect("chmod first");

    // 1. Mid-flight disk change aborts before modifying any file.
    let planned_stale = vec![PlannedMigrationWrite {
        path: first.clone(),
        original: "stale-bytes".to_string(),
        outcome: MigrationOutcome {
            text: "version: \"2\"\n".to_string(),
            changed: true,
            lost_comments_or_anchors: false,
            notes: Vec::new(),
        },
    }];
    let err = apply_migration_writes(&planned_stale)
        .expect_err("changed file on disk must abort migration");
    assert!(err.to_string().contains("changed on disk"), "{err:#}");
    assert_eq!(fs::read_to_string(&first).unwrap(), orig_first);

    // 2. Pre-existing `.v1.bak` on second file refuses to clobber and rolls
    //    back first file + removes first file's newly created `.v1.bak`.
    let second_bak = backup_path_for_v1_migration(&second);
    fs::write(&second_bak, "precious-existing-backup").expect("write existing bak");
    let planned_pair = vec![
        PlannedMigrationWrite {
            path: first.clone(),
            original: orig_first.to_string(),
            outcome: MigrationOutcome {
                text: "version: \"2\"\nslurm:\n  time: \"00:10:00\"\n".to_string(),
                changed: true,
                lost_comments_or_anchors: true,
                notes: Vec::new(),
            },
        },
        PlannedMigrationWrite {
            path: second.clone(),
            original: orig_second.to_string(),
            outcome: MigrationOutcome {
                text: "version: \"2\"\nslurm:\n  time: \"00:15:00\"\n".to_string(),
                changed: true,
                lost_comments_or_anchors: true,
                notes: Vec::new(),
            },
        },
    ];
    let err = apply_migration_writes(&planned_pair)
        .expect_err("pre-existing .v1.bak must not be overwritten");
    assert!(
        err.to_string()
            .contains("refusing to overwrite existing v1 backup"),
        "{err:#}"
    );
    assert_eq!(
        fs::read_to_string(&first).unwrap(),
        orig_first,
        "first file must be rolled back to original contents"
    );
    assert!(
        !backup_path_for_v1_migration(&first).exists(),
        "newly created backup for rolled-back first file must be removed"
    );
    assert_eq!(
        fs::read_to_string(&second_bak).unwrap(),
        "precious-existing-backup",
        "pre-existing .v1.bak must stay untouched"
    );

    // 3. Removing conflicting backup lets migration succeed and keeps 0600 on `.v1.bak`.
    fs::remove_file(&second_bak).expect("remove existing bak");
    let backups = apply_migration_writes(&planned_pair).expect("migration succeeds");
    let first_bak = backups[0].as_ref().expect("first backup path");
    let bak_mode = fs::metadata(first_bak)
        .expect("bak meta")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(
        bak_mode, 0o600,
        "backup of 0600 compose file must keep 0600 mode"
    );
}

#[test]
fn apply_migration_writes_skips_unchanged_files_and_handles_lossless_writes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let unchanged = tmpdir.path().join("v2.yaml");
    let lossless = tmpdir.path().join("v1.yaml");
    fs::write(&unchanged, "version: \"2\"\n").expect("write v2");
    fs::write(&lossless, "version: \"1\"\n").expect("write v1");

    let planned = vec![
        PlannedMigrationWrite {
            path: unchanged.clone(),
            original: "version: \"2\"\n".to_string(),
            outcome: MigrationOutcome {
                text: "version: \"2\"\n".to_string(),
                changed: false,
                lost_comments_or_anchors: false,
                notes: Vec::new(),
            },
        },
        PlannedMigrationWrite {
            path: lossless.clone(),
            original: "version: \"1\"\n".to_string(),
            outcome: MigrationOutcome {
                text: "version: \"2\"\n".to_string(),
                changed: true,
                lost_comments_or_anchors: false,
                notes: Vec::new(),
            },
        },
    ];

    let backups = apply_migration_writes(&planned).expect("lossless migration");
    assert_eq!(backups, vec![None, None]);
    assert!(!backup_path_for_v1_migration(&lossless).exists());
    assert_eq!(fs::read_to_string(&lossless).unwrap(), "version: \"2\"\n");
}

#[test]
fn verify_migrated_sbatch_equivalence_accepts_identical_and_rejects_drift() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    let cache = tmpdir.path().join("cache");
    let vars = BTreeMap::new();
    let profiles = BTreeMap::new();
    let ctx = MigrationEquivalenceContext {
        cache_dir: &cache,
        interpolation_vars: &vars,
        resource_profiles: &profiles,
    };

    let original_v1 = r#"version: "1"
name: demo
x-slurm:
  time: "00:10:00"
services:
  app:
    image: alpine:3.20
    command: [echo, hello]
"#;
    let outcome = migrate_v1_yaml_text_detailed(original_v1).expect("migrate");
    assert!(outcome.changed);
    verify_migrated_sbatch_equivalence(&compose, original_v1, &outcome.text, &ctx)
        .expect("identical rendered sbatch must pass");

    let drifted_v2 = outcome.text.replace("00:10:00", "00:20:00");
    let err = verify_migrated_sbatch_equivalence(&compose, original_v1, &drifted_v2, &ctx)
        .expect_err("drifted rendered sbatch must be rejected");
    assert!(
        err.to_string().contains("rendered .sbatch script changed"),
        "{err:#}"
    );

    // Overlay fragments without services are skipped cleanly.
    let overlay = "x-slurm:\n  time: \"00:10:00\"\n";
    verify_migrated_sbatch_equivalence(&compose, overlay, "slurm:\n  time: \"00:20:00\"\n", &ctx)
        .expect("partial overlay skips equivalence check");
}

#[test]
fn collect_migration_files_follows_extends_dedups_cycles_and_errors_on_missing() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let (base, svc_ext, step_ext, top) = (
        tmp.path().join("base.yaml"),
        tmp.path().join("svc.yaml"),
        tmp.path().join("step.yaml"),
        tmp.path().join("compose.yaml"),
    );
    fs::write(
        &base,
        "extends: compose.yaml\nservices:\n  b:\n    image: alpine\n",
    )
    .expect("write base");
    fs::write(&svc_ext, "services:\n  s:\n    image: alpine\n").expect("write svc");
    fs::write(&step_ext, "steps:\n  st:\n    image: alpine\n").expect("write step");
    fs::write(
        &top,
        "extends: base.yaml\nservices:\n  a:\n    extends: svc.yaml\n  b:\n    extends: { file: step.yaml, service: st }\n  c:\n    extends: nonexistent.yaml\n",
    )
    .expect("write top");
    let collected = collect_migration_files(std::slice::from_ref(&top)).expect("collect");
    assert_eq!(collected.len(), 4);
    assert!(collected.ends_with(&[top]));
    let err = collect_migration_files(&[tmp.path().join("missing.yaml")]).unwrap_err();
    assert!(err.to_string().contains("failed to read compose file"));
}

#[test]
fn migrate_writes_equivalence_ast_notes_and_surgical_edge_cases() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let (cache, vars, profiles) = (tmp.path().join("cache"), BTreeMap::new(), BTreeMap::new());
    let ctx = MigrationEquivalenceContext {
        cache_dir: &cache,
        interpolation_vars: &vars,
        resource_profiles: &profiles,
    };

    // Missing changed file on disk triggers re-read error.
    let vanished = PlannedMigrationWrite {
        path: tmp.path().join("vanished.yaml"),
        original: "version: \"1\"\n".to_string(),
        outcome: MigrationOutcome {
            text: "version: \"2\"\n".to_string(),
            changed: true,
            lost_comments_or_anchors: false,
            notes: Vec::new(),
        },
    };
    let reread_err = apply_migration_writes(&[vanished]).unwrap_err();
    assert!(reread_err.to_string().contains("failed to re-read"));

    // Equivalence gate skips non-mapping YAML, extends files, and specs with unset vars;
    // rejects invalid migrated v2 YAML.
    let p = tmp.path().join("c.yaml");
    for (pre, post) in [
        ("- seq\n", "- seq\n"),
        (
            "services:\n  a:\n    extends: base.yaml\n    image: alpine\n",
            "bad",
        ),
        (
            "services:\n  a:\n    image: ${REQUIRED_UNSET_VAR:?missing}\n",
            "bad",
        ),
    ] {
        verify_migrated_sbatch_equivalence(&p, pre, post, &ctx).expect("skip check");
    }
    let invalid_err = verify_migrated_sbatch_equivalence(
        &p,
        "services:\n  a:\n    image: alpine:3.20\n",
        "services:\n  a:\n    bogus_field: 1\n",
        &ctx,
    )
    .unwrap_err();
    assert!(
        invalid_err
            .to_string()
            .contains("failed validation/rendering")
    );

    // AST fallback notes cover anchor-only (0 comments) and 0/h/m/s duration formatting.
    let anchor_only = "version: \"1\"\nx-slurm:\n  after_job: \"1\"\n  teardown_grace_seconds: 3600\n  metrics:\n    interval_seconds: 120\n  watchdog:\n    grace_period_seconds: 45\nservices:\n  base: &a\n    image: alpine\n    readiness:\n      type: sleep\n      seconds: 0\n  null_svc: null\n";
    let res = migrate_v1_yaml_text_detailed(anchor_only).expect("anchor only");
    assert!(res.lost_comments_or_anchors);
    assert!(res.notes.iter().any(|n| n.contains("1 anchor outside")));
    assert!(res.text.contains("1h") && res.text.contains("2m") && res.text.contains("45s"));

    // Surgical migration handles blank/comment lines in notify.email & x-runtime,
    // quoted mapping keys, block scalars, and falls back when x-runtime has sibling keys.
    let surgical_src = "version: '1'\nx-slurm:\n  notify:\n    email:\n      # keep\n\n      to: ops@example.edu\nservices:\n  app:\n    image: alpine\n    script: |\n      version: \"1\"\n      x-slurm:\n    x-runtime:\n      # prep\n\n      prepare:\n        commands: [echo ok]\n    \"readiness\":\n      type: sleep\n      seconds: 5\n    x-slurm:\n      mpi:\n        type: pmix\n        launcher: 'srun'\n";
    let surgical = try_surgical_v1_migration(surgical_src).expect("surgical");
    assert!(!surgical.contains("x-runtime:") && surgical.contains("duration: 5"));
    assert!(surgical.contains("version: \"1\""));
    for fallback in [
        "services:\n  a:\n    x-runtime:\n      prepare: {}\n      extra: 1\n",
        "services:\n  a:\n    x-runtime:\n      other: 1\n",
    ] {
        assert!(try_surgical_v1_migration(fallback).is_none());
    }
}

#[test]
fn depends_on_helpers_cover_indexing_fixability_slice_and_error_paths() {
    use super::depends_on::{
        SourceFixability, index_services, locate_depends_on_indexed, rewrite_depends_on_slice,
        source_fixability,
    };

    assert!(index_services(&["name: demo\n"]).is_empty());
    assert!(index_services(&["services:\n"]).is_empty());
    let lines: Vec<&str> =
        "services:\n  # c\n  \"api\":\n    image: a\n  'db':\n    depends_on:\n      - api\nslurm:\n  nodes: 1\n"
            .split_inclusive('\n')
            .collect();
    let idx = index_services(&lines);
    assert!(idx.contains_key("api") && idx.contains_key("db"));
    assert!(locate_depends_on_indexed(&lines, &idx, "missing").is_err());
    assert!(locate_depends_on_indexed(&lines, &idx, "api").is_err());
    assert!(locate_depends_on_indexed(&lines, &idx, "db").is_ok());

    assert!(rewrite_depends_on_slice("", 4, "db", "service_started").is_err());
    let over_block = rewrite_depends_on_slice(
        "    depends_on: !override\n      - \"db\"\n",
        4,
        "db",
        "service_healthy",
    )
    .expect("override block")
    .expect("changed");
    assert!(over_block.contains("condition: service_healthy"));
    let over_inline = rewrite_depends_on_slice(
        "    depends_on: !override [db]\n",
        4,
        "db",
        "service_healthy",
    )
    .expect("override inline")
    .expect("changed");
    assert!(over_inline.contains("depends_on: !override\n"));

    for (yaml, dep, is_local) in [
        ("- a\n", "b", false),
        ("services:\n  a:\n    depends_on: !reset\n", "b", false),
        (
            "services:\n  a:\n    depends_on: !override [db]\n",
            "db",
            true,
        ),
        (
            "services:\n  a:\n    depends_on: !override [db]\n",
            "other",
            false,
        ),
    ] {
        let doc: serde_norway::Value = serde_norway::from_str(yaml).expect("parse yaml");
        let res = source_fixability(&doc, "a", dep).expect("fixability");
        assert_eq!(matches!(res, SourceFixability::Local), is_local);
    }

    for bad in [
        "",
        "name: x\n",
        "services:\n  app:\n    depends_on:\n",
        "services:\n  app:\n    depends_on:\n      other:\n        condition: service_started\n",
    ] {
        assert!(rewrite_depends_on_condition(bad, "app", "db", "service_started").is_err());
    }
    for explicit in [
        "services:\n  app:\n    depends_on: {db: {condition: service_healthy}}\n",
        "services:\n  app:\n    depends_on:\n      db: {condition: service_healthy}\n",
    ] {
        assert!(
            rewrite_depends_on_condition(explicit, "app", "db", "service_healthy")
                .expect("explicit check")
                .is_none()
        );
    }
    let eof_out = rewrite_depends_on_condition(
        "services:\n  app:\n    depends_on:\n      db:",
        "app",
        "db",
        "service_started",
    )
    .expect("eof rewrite")
    .expect("changed")
    .new_text;
    assert!(eof_out.contains("db:\n        condition: service_started\n"));
}
