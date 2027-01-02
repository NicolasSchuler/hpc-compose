use std::collections::BTreeMap;
use std::fs;

use miette::Diagnostic;

use super::write_spec;
use crate::spec::*;

#[test]
fn serde_spec_errors_cover_spans_aliases_types_variants_and_missing_fields() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let vars = BTreeMap::new();

    // 1. Sequence index span + inline `- key: value` span + null/unit value + quoted key.
    let seq_inline_yaml = concat!(
        "slurm:\n",
        "  phases:\n",
        "    - name: ok\n",
        "      enter: marker\n",
        "    - name: null\n",
        "      enter: marker\n",
        "services:\n",
        "  app:\n",
        "    image: alpine:3.20\n",
    );
    let p1 = write_spec(tmpdir.path(), seq_inline_yaml);
    let err1 = ComposeSpec::load_with_interpolation_vars(&p1, &vars).expect_err("null phase name");
    let spec1 = err1.downcast_ref::<SpecError>().expect("SpecError");
    assert!(format!("{err1:#}").contains("null/empty value"), "{err1:#}");
    assert!(spec1.labels().is_some());

    let seq_scalar_yaml = concat!(
        "slurm:\n",
        "  phases:\n",
        "    - name: ok\n",
        "      enter: marker\n",
        "    - 123\n",
        "services:\n",
        "  app:\n",
        "    image: alpine:3.20\n",
    );
    let p_seq = write_spec(tmpdir.path(), seq_scalar_yaml);
    let err_seq = ComposeSpec::load_with_interpolation_vars(&p_seq, &vars).expect_err("seq scalar");
    assert!(err_seq.downcast_ref::<SpecError>().is_some());

    // Inline mapping key on sequence dash leading to deeper error (`- watchdog:\n        enabled: "bad"`).
    let seq_nested_yaml = concat!(
        "slurm:\n",
        "  phases:\n",
        "    - watchdog:\n",
        "        gpu:\n",
        "          min_util: \"bad\"\n",
        "      name: train\n",
        "      enter: marker\n",
        "services:\n",
        "  app:\n",
        "    image: alpine:3.20\n",
    );
    let p_nested = write_spec(tmpdir.path(), seq_nested_yaml);
    let err_nested =
        ComposeSpec::load_with_interpolation_vars(&p_nested, &vars).expect_err("nested seq error");
    assert!(err_nested.downcast_ref::<SpecError>().is_some());

    // 2. translate_serde_type_error across unsigned (type + negative value), signed, bool, string,
    //    sequence, map, and integer_example_for_field branches + friendly_serde_got (int, bool, float).
    let type_error_cases: &[(&str, &str)] = &[
        (
            "slurm:\n  \"nodes\": -1\nservices:\n  app:\n    image: alpine:3.20\n",
            "non-negative whole number, e.g. nodes: 2, got integer -1",
        ),
        (
            "slurm:\n  gpus: \"two\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "gpus: 2",
        ),
        (
            "slurm:\n  ntasks: 1.5\nservices:\n  app:\n    image: alpine:3.20\n",
            "ntasks: 4, got decimal number 1.5",
        ),
        (
            "slurm:\n  cpus_per_task: true\nservices:\n  app:\n    image: alpine:3.20\n",
            "cpus_per_task: 4, got boolean true",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    readiness:\n      type: tcp\n      port: \"abc\"\n",
            "expected a whole number",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    readiness:\n      type: http\n      url: \"http://127.0.0.1:8080\"\n      status_code: \"ok\"\n",
            "expected a whole number",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    assert:\n      exit_code: \"zero\"\n",
            "exit_code: 0",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      failure_policy:\n        mode: restart_on_failure\n        max_restarts: \"three\"\n",
            "max_restarts: 3",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      placement:\n        node_percent: \"half\"\n",
            "node_percent: 50",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      parallelism:\n        tensor: \"two\"\n",
            "tensor: 2",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      placement:\n        node_count: 1\n        start_index: \"first\"\n",
            "start_index: 1",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    read_only: \"yes\"\n",
            "expected true or false",
        ),
        (
            "slurm:\n  partition: 123\nservices:\n  app:\n    image: alpine:3.20\n",
            "expected a string, got integer 123",
        ),
        (
            "slurm:\n  setup: \"echo hi\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "expected a YAML list",
        ),
        (
            "slurm:\n  env: [1, 2]\nservices:\n  app:\n    image: alpine:3.20\n",
            "expected a mapping",
        ),
    ];
    for (yaml, needle) in type_error_cases {
        let p = write_spec(tmpdir.path(), yaml);
        let err = ComposeSpec::load_with_interpolation_vars(&p, &vars)
            .expect_err(&format!("expected type error for:\n{yaml}"));
        let msg = format!("{err:#}");
        assert!(msg.contains(needle), "expected '{needle}' in:\n{msg}");
    }

    // 3. suggest_spec_key aliases, prefix match, <=10 vs >10 candidates help text.
    let alias_cases: &[(&str, &str)] = &[
        (
            "slurm:\n  walltime: \"01:00:00\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "time",
        ),
        (
            "slurm:\n  memory: 16G\nservices:\n  app:\n    image: alpine:3.20\n",
            "mem",
        ),
        (
            "slurm:\n  queue: gpu\nservices:\n  app:\n    image: alpine:3.20\n",
            "requeue",
        ),
        (
            "slurm:\n  cpus: 4\nservices:\n  app:\n    image: alpine:3.20\n",
            "gpus",
        ),
        (
            "slurm:\n  gpu: 1\nservices:\n  app:\n    image: alpine:3.20\n",
            "gpus",
        ),
        (
            "slurm:\n  tasks: 2\nservices:\n  app:\n    image: alpine:3.20\n",
            "ntasks",
        ),
        (
            "slurm:\n  tasks_per_node: 2\nservices:\n  app:\n    image: alpine:3.20\n",
            "ntasks_per_node",
        ),
        (
            "slurm:\n  name: demo\nservices:\n  app:\n    image: alpine:3.20\n",
            "time",
        ),
        (
            "slurm:\n  reserv: res1\nservices:\n  app:\n    image: alpine:3.20\n",
            "reservation",
        ),
        (
            "slurm:\n  timelimit: \"00:10:00\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "time",
        ),
        (
            "slurm:\n  time_limit: \"00:10:00\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "time",
        ),
        (
            "slurm:\n  wall_time: \"00:10:00\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "time",
        ),
        (
            "slurm:\n  ram: 16G\nservices:\n  app:\n    image: alpine:3.20\n",
            "mem",
        ),
        (
            "slurm:\n  artif: {}\nservices:\n  app:\n    image: alpine:3.20\n",
            "artifacts",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    readiness:\n      type: tcp\n      port: 80\n      timeout_seconds: 5\n",
            "timeout",
        ),
        (
            "slurm:\n  metrics:\n    interval_seconds: 5\nservices:\n  app:\n    image: alpine:3.20\n",
            "interval",
        ),
    ];
    for (yaml, expected_suggestion) in alias_cases {
        let p = write_spec(tmpdir.path(), yaml);
        let err = ComposeSpec::load_with_interpolation_vars(&p, &vars)
            .expect_err(&format!("expected unknown key error for:\n{yaml}"));
        let spec_err = err.downcast_ref::<SpecError>().expect("SpecError");
        let help = spec_err.help().map(|h| h.to_string()).unwrap_or_default();
        assert!(
            help.contains(&format!("Did you mean \"{expected_suggestion}\"?")),
            "expected suggestion '{expected_suggestion}' in help '{help}' for:\n{yaml}"
        );
    }

    // Small candidate set (runtime has <=10 keys) lists valid keys; large set points to schema.
    let small_unknown = write_spec(
        tmpdir.path(),
        "runtime:\n  zzz_unknown_key: 1\nservices:\n  app:\n    image: alpine:3.20\n",
    );
    let err_small =
        ComposeSpec::load_with_interpolation_vars(&small_unknown, &vars).expect_err("unknown");
    let help_small = err_small
        .downcast_ref::<SpecError>()
        .and_then(|e| e.help().map(|h| h.to_string()))
        .unwrap_or_default();
    assert!(help_small.contains("Valid keys here:"), "{help_small}");

    let large_unknown = write_spec(
        tmpdir.path(),
        "slurm:\n  zzz_totally_unknown: 1\nservices:\n  app:\n    image: alpine:3.20\n",
    );
    let err_large =
        ComposeSpec::load_with_interpolation_vars(&large_unknown, &vars).expect_err("unknown");
    let help_large = err_large
        .downcast_ref::<SpecError>()
        .and_then(|e| e.help().map(|h| h.to_string()))
        .unwrap_or_default();
    assert!(help_large.contains("hpc-compose schema"), "{help_large}");

    // 4. Unknown variants: docker special-case, close typo, and completely unknown.
    for (variant, expected_help) in [
        (
            "docker",
            "Docker daemon does not run on shared HPC clusters",
        ),
        ("pyxs", "Did you mean \"pyxis\"?"),
        ("zzzzzz", "Expected one of:"),
    ] {
        let p = write_spec(
            tmpdir.path(),
            &format!("runtime:\n  backend: {variant}\nservices:\n  app:\n    image: alpine:3.20\n"),
        );
        let err = ComposeSpec::load_with_interpolation_vars(&p, &vars).expect_err("bad variant");
        let help = err
            .downcast_ref::<SpecError>()
            .and_then(|e| e.help().map(|h| h.to_string()))
            .unwrap_or_default();
        assert!(help.contains(expected_help), "{variant}: {help}");
    }

    // 5. Missing required field (nested and root).
    let missing_nested = write_spec(
        tmpdir.path(),
        "slurm:\n  phases:\n    - enter: marker\nservices:\n  app:\n    image: alpine:3.20\n",
    );
    let err_mn = ComposeSpec::load_with_interpolation_vars(&missing_nested, &vars)
        .expect_err("missing name");
    let help_mn = err_mn
        .downcast_ref::<SpecError>()
        .and_then(|e| e.help().map(|h| h.to_string()))
        .unwrap_or_default();
    assert!(
        help_mn.contains("Add the required `name:` field under `slurm.phases[0]`"),
        "{help_mn}"
    );

    let missing_root = write_spec(tmpdir.path(), "slurm:\n  nodes: 1\n");
    let err_mr =
        ComposeSpec::load_with_interpolation_vars(&missing_root, &vars).expect_err("missing svcs");
    let help_mr = err_mr
        .downcast_ref::<SpecError>()
        .and_then(|e| e.help().map(|h| h.to_string()))
        .unwrap_or_default();
    assert!(help_mr.contains("top-level `services:`"), "{help_mr}");

    // 6. Generic fallback serde error (not unknown field/variant/type/missing).
    let bad_dur = write_spec(
        tmpdir.path(),
        "slurm:\n  teardown_grace: \"not-a-duration\"\nservices:\n  app:\n    image: alpine:3.20\n",
    );
    let err_dur =
        ComposeSpec::load_with_interpolation_vars(&bad_dur, &vars).expect_err("bad duration");
    let help_dur = err_dur
        .downcast_ref::<SpecError>()
        .and_then(|e| e.help().map(|h| h.to_string()))
        .unwrap_or_default();
    assert!(
        help_dur.contains("Check the value at `slurm.teardown_grace`"),
        "{help_dur}"
    );
}

#[test]
fn shorthand_desugaring_covers_top_level_service_readiness_placement_signal_and_dependency() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let vars = BTreeMap::new();

    let rich_shorthand = concat!(
        "version: 2\n",
        "runtime:\n",
        "  verify: blessed_base\n",
        "modules: [cuda/12.4]\n",
        "slurm:\n",
        "  complete_on: app\n",
        "  resume: /shared/ckpt\n",
        "  notify: ops@hpc.example\n",
        "  burst_buffer: \"#BB create_persistent name=ds\"\n",
        "  metrics: 15\n",
        "  watchdog: warn\n",
        "  signal: B:USR1@120\n",
        "  dependency: 99999\n",
        "  artifacts:\n",
        "    export_dir: ./artifacts\n",
        "    bundles:\n",
        "      logs:\n",
        "        - out/*.log\n",
        "  phases:\n",
        "    - name: init\n",
        "      enter: marker\n",
        "      exit: app:marker\n",
        "    - name: serve\n",
        "      enter: db:ready\n",
        "      exit: app:log:DONE\n",
        "    - name: teardown\n",
        "      enter: app:started\n",
        "      exit: app:exited\n",
        "services:\n",
        "  db:\n",
        "    image: /shared/images/db.sqsh\n",
        "    readiness: 5432\n",
        "    prepare: \"echo build-db\"\n",
        "    slurm:\n",
        "      placement: 0\n",
        "      mpi: pmix\n",
        "      scratch: true\n",
        "      failure_policy: abort\n",
        "  app:\n",
        "    image: /shared/images/app.sqsh\n",
        "    readiness: tcp://127.0.0.1:8080\n",
        "    prepare:\n",
        "      - echo step1\n",
        "      - echo step2\n",
        "    depends_on:\n",
        "      db: healthy\n",
        "    slurm:\n",
        "      placement: share:db\n",
        "      failure_policy: restart:2\n",
        "  worker_a:\n",
        "    image: /shared/images/worker.sqsh\n",
        "    readiness: sleep:5\n",
        "    depends_on:\n",
        "      db: started\n",
        "    slurm:\n",
        "      placement: count:1\n",
        "      failure_policy: restart\n",
        "  worker_b:\n",
        "    image: /shared/images/worker.sqsh\n",
        "    readiness: log:READY\n",
        "    depends_on:\n",
        "      db: completed_successfully\n",
        "    slurm:\n",
        "      placement: 50%\n",
        "      failure_policy: ignore\n",
        "  worker_c:\n",
        "    image: /shared/images/worker.sqsh\n",
        "    readiness: 127.0.0.1:9000\n",
        "    slurm:\n",
        "      placement: nodes:0\n",
        "      failure_policy: fail_job\n",
    );
    let p = write_spec(tmpdir.path(), rich_shorthand);
    let spec = ComposeSpec::load_with_interpolation_vars(&p, &vars).expect("load rich shorthand");
    assert_eq!(spec.version.as_deref(), Some("2"));
    assert_eq!(
        spec.runtime.verify.as_ref().map(|v| v.policy),
        Some(crate::trust::ContainerTrustPolicy::BlessedBase)
    );
    assert_eq!(spec.modules.load, vec!["cuda/12.4"]);
    assert_eq!(spec.slurm.complete_on_services(), vec!["app"]);
    assert_eq!(spec.slurm.resume_dir(), Some("/shared/ckpt"));
    assert_eq!(
        spec.slurm.notify.as_ref().map(|n| n.to.as_str()),
        Some("ops@hpc.example")
    );
    assert_eq!(
        spec.slurm.burst_buffer.as_ref().map(|b| b.directives.len()),
        Some(1)
    );
    assert_eq!(
        spec.slurm
            .metrics
            .as_ref()
            .and_then(|m| m.interval.map(|d| d.as_seconds())),
        Some(15)
    );
    assert_eq!(
        spec.slurm.watchdog.as_ref().map(|w| w.action),
        Some(Some(WatchdogAction::Warn))
    );
    assert_eq!(
        spec.slurm
            .signal
            .as_ref()
            .map(|s| (s.at.as_seconds(), s.shell)),
        Some((120, SignalShellTarget::Batch))
    );
    assert_eq!(
        spec.slurm.dependency.as_ref().and_then(|d| d.id.as_deref()),
        Some("99999")
    );
    assert_eq!(
        spec.slurm
            .artifacts
            .as_ref()
            .and_then(|a| a.bundles.get("logs"))
            .map(|b| b.paths.as_slice()),
        Some(&["out/*.log".to_string()][..])
    );
    assert_eq!(spec.slurm.phases.len(), 3);
    assert!(matches!(
        spec.services["db"].readiness,
        Some(ReadinessSpec::Tcp { port: 5432, .. })
    ));
    assert!(matches!(
        spec.services["app"].readiness,
        Some(ReadinessSpec::Tcp { port: 8080, .. })
    ));
    assert!(matches!(
        spec.services["worker_a"].readiness,
        Some(ReadinessSpec::Sleep { .. })
    ));
    assert!(matches!(
        spec.services["worker_b"].readiness,
        Some(ReadinessSpec::Log { .. })
    ));
    assert!(matches!(
        spec.services["worker_c"].readiness,
        Some(ReadinessSpec::Tcp { port: 9000, .. })
    ));

    // Additional valid shorthands: burst_buffer sequence, metrics bool, watchdog bool,
    // dependency string + singleton, sleep duration string, placement node: and bare range.
    let extra_ok = concat!(
        "slurm:\n",
        "  burst_buffer: [\"#BB stage_in\", \"#BB stage_out\"]\n",
        "  metrics: true\n",
        "  watchdog: true\n",
        "  dependency: \"afterany:555+singleton\"\n",
        "services:\n",
        "  app:\n",
        "    image: alpine:3.20\n",
        "    readiness: sleep:2m\n",
        "    slurm:\n",
        "      placement: \"0\"\n",
    );
    let p_extra = write_spec(tmpdir.path(), extra_ok);
    let spec_extra =
        ComposeSpec::load_with_interpolation_vars(&p_extra, &vars).expect("load extra shorthand");
    assert_eq!(
        spec_extra
            .slurm
            .burst_buffer
            .as_ref()
            .map(|b| b.directives.len()),
        Some(2)
    );
    assert!(
        spec_extra
            .slurm
            .dependency
            .as_ref()
            .is_some_and(|d| d.singleton)
    );

    // Invalid shorthand errors across modules, signal, dependency, phase trigger, readiness, placement, failure_policy.
    let bad_shorthands: &[(&str, &str)] = &[
        (
            "modules: [123]\nservices:\n  app:\n    image: alpine:3.20\n",
            "modules[0] must be a string",
        ),
        (
            "slurm:\n  signal: USR1\nservices:\n  app:\n    image: alpine:3.20\n",
            "must use '[B:]<SIGNAL>@<DURATION>'",
        ),
        (
            "slurm:\n  signal: \"@90s\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "must specify both signal name and lead time",
        ),
        (
            "slurm:\n  dependency: \"\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "must not be empty",
        ),
        (
            "slurm:\n  dependency: \"123+\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "empty '+' clause",
        ),
        (
            "slurm:\n  dependency: \"123+456\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "multiple job ids",
        ),
        (
            "slurm:\n  phases:\n    - name: p\n      enter: bogus\nservices:\n  app:\n    image: alpine:3.20\n",
            "must be 'marker'",
        ),
        (
            "slurm:\n  phases:\n    - name: p\n      enter: app:unknown_evt\nservices:\n  app:\n    image: alpine:3.20\n",
            "unrecognized trigger",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    readiness: 70000\n",
            "between 1 and 65535",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    readiness: tcp://localhost\n",
            "must include a port",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    readiness: tcp://localhost:nope\n",
            "invalid TCP port",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    readiness: tcp:nope\n",
            "invalid TCP port",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    readiness: bogus\n",
            "is not recognized",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      placement: -1\n",
            "non-negative node index",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      placement: count:abc\n",
            "positive integer",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      placement: half%\n",
            "integer percentage",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      failure_policy: restart:abc\n",
            "positive integer after 'restart:'",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    slurm:\n      failure_policy: bogus\n",
            "is not recognized",
        ),
    ];
    for (yaml, needle) in bad_shorthands {
        let p = write_spec(tmpdir.path(), yaml);
        let err = ComposeSpec::load_with_interpolation_vars(&p, &vars)
            .expect_err(&format!("expected error for:\n{yaml}"));
        let msg = format!("{err:#}");
        assert!(msg.contains(needle), "expected '{needle}' in:\n{msg}");
    }
}

#[test]
fn overlays_tags_extends_and_merge_rules_cover_error_and_edge_cases() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let vars = BTreeMap::new();

    // 1. Sequence-level !reset and !override tags, volume target replacement,
    //    placement variant switching, and mixed list/map env + depends_on merging.
    let base = tmpdir.path().join("base.yaml");
    fs::write(
        &base,
        concat!(
            "slurm:\n",
            "  setup: [\"echo a\"]\n",
            "services:\n",
            "  db:\n",
            "    image: redis:7\n",
            "  cache:\n",
            "    image: redis:7\n",
            "  app:\n",
            "    image: alpine:3.20\n",
            "    volumes: [\"/a:/data\", \"/b:/logs\"]\n",
            "    environment:\n",
            "      - A=1\n",
            "      - B=2\n",
            "    depends_on:\n",
            "      - db\n",
            "    slurm:\n",
            "      placement:\n",
            "        node_count: 1\n",
            "        start_index: 0\n",
            "        exclude: \"1\"\n",
        ),
    )
    .expect("base");
    let overlay = tmpdir.path().join("overlay.yaml");
    fs::write(
        &overlay,
        concat!(
            "slurm:\n",
            "  setup: [!reset \"dropped\", !override \"echo a\", \"echo b\"]\n",
            "services:\n",
            "  app:\n",
            "    volumes: [\"/new_a:/data\"]\n",
            "    environment:\n",
            "      B: \"22\"\n",
            "      C: \"3\"\n",
            "    depends_on:\n",
            "      cache:\n",
            "        condition: service_started\n",
            "    slurm:\n",
            "      placement:\n",
            "        share_with: db\n",
        ),
    )
    .expect("overlay");
    let (merged, _prov) =
        ComposeSpec::load_many_with_provenance(&[base.clone(), overlay.clone()], &vars)
            .expect("merge overlays");
    assert_eq!(merged.slurm.setup, vec!["echo a", "echo b"]);
    let app = &merged.services["app"];
    assert_eq!(app.volumes, vec!["/new_a:/data", "/b:/logs"]);
    assert_eq!(
        app.slurm
            .placement
            .as_ref()
            .and_then(|p| p.share_with.as_deref()),
        Some("db")
    );
    assert!(
        app.slurm
            .placement
            .as_ref()
            .and_then(|p| p.node_count)
            .is_none()
    );
    assert!(
        app.slurm
            .placement
            .as_ref()
            .and_then(|p| p.start_index)
            .is_none()
    );
    assert!(
        app.slurm
            .placement
            .as_ref()
            .is_none_or(|p| p.exclude.is_none())
    );
    let dep_names: Vec<String> = app
        .depends_on
        .entries()
        .expect("deps")
        .into_iter()
        .map(|d| d.name)
        .collect();
    assert!(dep_names.contains(&"db".to_string()) && dep_names.contains(&"cache".to_string()));

    // 2. Root !reset produces empty mapping (fails missing `services`), non-map base replaced by map overlay,
    //    and non-map child overlay fails validation.
    let reset_root = tmpdir.path().join("reset-root.yaml");
    fs::write(&reset_root, "!reset\n").expect("reset root");
    let err_rr = ComposeSpec::load_many_with_provenance(&[base.clone(), reset_root], &vars)
        .expect_err("root reset clears services");
    assert!(format!("{err_rr:#}").contains("services"), "{err_rr:#}");

    let scalar_base = tmpdir.path().join("scalar-base.yaml");
    fs::write(&scalar_base, "null\n").expect("scalar base");
    let (from_scalar, _) =
        ComposeSpec::load_many_with_provenance(&[scalar_base, base.clone()], &vars)
            .expect("map overlay replaces non-map base");
    assert!(from_scalar.services.contains_key("app"));

    let scalar_child = tmpdir.path().join("scalar-child.yaml");
    fs::write(&scalar_child, "\"not-a-mapping\"\n").expect("scalar child");
    assert!(ComposeSpec::load_many_with_provenance(&[base.clone(), scalar_child], &vars).is_err());

    // Unsupported root YAML tag mentions `<root>`.
    let bad_tag = tmpdir.path().join("bad-tag.yaml");
    fs::write(
        &bad_tag,
        "!bogus\nservices:\n  app:\n    image: alpine:3.20\n",
    )
    .expect("bad tag");
    let err_tag = ComposeSpec::load_with_interpolation_vars(&bad_tag, &vars).expect_err("bad tag");
    assert!(format!("{err_tag:#}").contains("<root>"), "{err_tag:#}");

    // Non-string entry in environment list during overlay merge fails.
    let bad_env_list = tmpdir.path().join("bad-env-list.yaml");
    fs::write(
        &bad_env_list,
        "services:\n  app:\n    environment:\n      - 123\n",
    )
    .expect("bad env list");
    let err_el = ComposeSpec::load_many_with_provenance(&[base, bad_env_list], &vars)
        .expect_err("non-string env entry");
    assert!(
        format!("{err_el:#}").contains("KEY=VALUE strings"),
        "{err_el:#}"
    );

    // 3. parse_service_extends error cases + root extends errors + cycles + external missing service.
    let no_services_ext = tmpdir.path().join("no-svcs.yaml");
    fs::write(&no_services_ext, "slurm:\n  nodes: 1\n").expect("no svcs");
    let ext_only_other = tmpdir.path().join("other-svc.yaml");
    fs::write(
        &ext_only_other,
        "services:\n  other:\n    image: alpine:3.20\n",
    )
    .expect("other");

    let extends_error_cases: &[(&str, &str)] = &[
        (
            "extends: 123\nservices:\n  app:\n    image: alpine:3.20\n",
            "root extends must be a file path string",
        ),
        (
            "services:\n  app:\n    extends: 123\n",
            "extends must be a string or mapping",
        ),
        (
            "services:\n  app:\n    extends:\n      1: foo\n",
            "non-string key",
        ),
        (
            "services:\n  app:\n    extends:\n      file: 123\n      service: a\n",
            "extends.file must be a string",
        ),
        (
            "services:\n  app:\n    extends:\n      service: 123\n",
            "extends.service must be a string",
        ),
        (
            "services:\n  app:\n    extends:\n      service: a\n      bogus: b\n",
            "unsupported key 'bogus'",
        ),
        (
            "services:\n  app:\n    extends:\n      file: base.yaml\n",
            "must include a service",
        ),
        (
            "services:\n  a:\n    extends: b\n  b:\n    extends: a\n",
            "service extends cycle detected",
        ),
        (
            "services:\n  app:\n    extends: no-svcs.yaml\n",
            "does not define services",
        ),
        (
            "services:\n  app:\n    extends:\n      file: other-svc.yaml\n      service: missing\n",
            "was not found",
        ),
    ];
    for (yaml, needle) in extends_error_cases {
        let p = write_spec(tmpdir.path(), yaml);
        let err = ComposeSpec::load_with_interpolation_vars(&p, &vars)
            .expect_err(&format!("expected extends error for:\n{yaml}"));
        let msg = format!("{err:#}");
        assert!(msg.contains(needle), "expected '{needle}' in:\n{msg}");
    }

    // File-level extends cycle.
    let cyc_a = tmpdir.path().join("cyc-a.yaml");
    let cyc_b = tmpdir.path().join("cyc-b.yaml");
    fs::write(
        &cyc_a,
        "extends: cyc-b.yaml\nservices:\n  a:\n    image: alpine\n",
    )
    .expect("cyc_a");
    fs::write(
        &cyc_b,
        "extends: cyc-a.yaml\nservices:\n  b:\n    image: alpine\n",
    )
    .expect("cyc_b");
    let err_cyc = ComposeSpec::load_with_interpolation_vars(&cyc_a, &vars).expect_err("file cycle");
    assert!(
        format!("{err_cyc:#}").contains("extends cycle detected"),
        "{err_cyc:#}"
    );
}

#[test]
fn compose_validation_covers_verify_isolation_host_backend_deps_phases_extract_and_secrets() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let vars = BTreeMap::new();

    // 1. RuntimeVerifyConfig::validate & RuntimeIsolationConfig::disables_any_default unit checks.
    assert!(!RuntimeIsolationConfig::default().disables_any_default());
    assert!(
        !RuntimeIsolationConfig {
            mount_home: Some(true),
            remap_root: Some(true),
        }
        .disables_any_default()
    );
    assert!(
        RuntimeIsolationConfig {
            mount_home: Some(false),
            remap_root: None,
        }
        .disables_any_default()
    );
    assert!(
        RuntimeIsolationConfig {
            mount_home: None,
            remap_root: Some(false),
        }
        .disables_any_default()
    );

    let half_oidc = RuntimeVerifyConfig {
        cert_identity: Some("ci@hpc.example".into()),
        cert_oidc_issuer: None,
        ..RuntimeVerifyConfig::default()
    };
    assert!(
        half_oidc
            .validate()
            .expect_err("half oidc")
            .to_string()
            .contains("cert_identity` and `cert_oidc_issuer")
    );
    let cosign_no_auth = RuntimeVerifyConfig {
        policy: crate::trust::ContainerTrustPolicy::BlessedBase,
        method: RuntimeVerifyMethod::Cosign,
        ..RuntimeVerifyConfig::default()
    };
    assert!(
        cosign_no_auth
            .validate()
            .expect_err("cosign needs auth")
            .to_string()
            .contains("method=cosign requires")
    );
    assert!(
        RuntimeVerifyConfig {
            policy: crate::trust::ContainerTrustPolicy::Off,
            method: RuntimeVerifyMethod::Cosign,
            ..RuntimeVerifyConfig::default()
        }
        .validate()
        .is_ok()
    );

    // 2. Host backend rejects active verify, isolation disabling defaults, and service read_only.
    let validation_error_cases: &[(&str, &str)] = &[
        (
            "runtime:\n  backend: host\n  verify: blessed_base\nservices:\n  app:\n    command: [\"true\"]\n",
            "runtime.verify is not supported with runtime.backend: host",
        ),
        (
            "runtime:\n  backend: host\n  isolation:\n    mount_home: false\nservices:\n  app:\n    command: [\"true\"]\n",
            "runtime.isolation is not supported with runtime.backend: host",
        ),
        (
            "runtime:\n  backend: host\nservices:\n  app:\n    command: [\"true\"]\n    read_only: true\n",
            "sets read_only: true, which is not supported with runtime.backend: host",
        ),
        (
            "runtime:\n  verify: blessed_base\nservices:\n  app:\n    image: dockerd://local-app:latest\n",
            "local daemon scheme disallowed",
        ),
        (
            "runtime:\n  verify: blessed_base\nservices:\n  app:\n    image: podman://local-app:latest\n",
            "local daemon scheme disallowed",
        ),
        (
            "runtime:\n  verify: blessed_base\nservices:\n  app:\n    image: docker://python:3.12\n",
            "must be pinned with an immutable @sha256:",
        ),
        // Self-only depends_on (only 1 service defined) gives self-dependency help text.
        (
            "services:\n  solo:\n    image: alpine:3.20\n    depends_on: [ghost]\n",
            "cannot depend on itself",
        ),
        // slurm.phases bad service name and `on: healthy` without readiness.
        (
            "slurm:\n  phases:\n    - name: p\n      enter: ghost:started\nservices:\n  app:\n    image: alpine:3.20\n",
            "slurm.phases[0].enter.service",
        ),
        (
            "slurm:\n  phases:\n    - name: p\n      enter: app:healthy\nservices:\n  app:\n    image: alpine:3.20\n",
            "has no readiness probe configured",
        ),
        // slurm.extract bad service name.
        (
            "slurm:\n  extract:\n    - name: loss\n      service: ghost\n      pattern: \"loss=([0-9.]+)\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "slurm.extract[0].service",
        ),
        // Secrets with both or neither source.
        (
            "secrets:\n  API_KEY:\n    file: a\n    env: B\nservices:\n  app:\n    image: alpine:3.20\n",
            "not both",
        ),
        (
            "secrets:\n  API_KEY: {}\nservices:\n  app:\n    image: alpine:3.20\n",
            "either 'file' or 'env'",
        ),
    ];
    for (yaml, needle) in validation_error_cases {
        let p = write_spec(tmpdir.path(), yaml);
        let err = ComposeSpec::load_with_interpolation_vars(&p, &vars)
            .expect_err(&format!("expected validation error for:\n{yaml}"));
        let msg = format!("{err:#}");
        let help = err
            .downcast_ref::<SpecError>()
            .and_then(|e| e.help().map(|h| h.to_string()))
            .unwrap_or_default();
        assert!(
            msg.contains(needle) || help.contains(needle),
            "expected '{needle}' in msg:\n{msg}\nhelp:\n{help}"
        );
    }

    // 3. Enforcing verify ALLOWS local .sqsh and .sif artifacts as well as @sha256-pinned remote images.
    let enforcing_ok = concat!(
        "runtime:\n",
        "  verify: blessed_base\n",
        "services:\n",
        "  sqsh_svc:\n",
        "    image: images/base.sqsh\n",
        "  sif_svc:\n",
        "    image: images/base.sif\n",
        "  pinned_svc:\n",
        "    image: docker://ghcr.io#org/app@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\n",
    );
    let p_ok = write_spec(tmpdir.path(), enforcing_ok);
    ComposeSpec::load_with_interpolation_vars(&p_ok, &vars)
        .expect("strict verify should allow .sqsh, .sif, and @sha256-pinned remote images");
}

#[test]
fn validation_helpers_cover_duration_array_path_time_phase_and_regex_error_branches() {
    use crate::spec::validation::*;

    // SpecDuration From<u64> and From<SpecDuration> conversions.
    let dur: SpecDuration = 42u64.into();
    let secs: u64 = dur.into();
    assert_eq!(secs, 42);

    // parse_spec_duration whitespace and u64 overflow branches.
    assert!(parse_spec_duration("10 s").is_err());
    assert!(parse_spec_duration("213503982334602d").is_err());
    assert!(parse_spec_duration("18446744073709551615s1s").is_err());

    // validate_slurm_array_spec error branches.
    for bad in ["0-5%2%3", "%2", "0-10:2:3", "0-5-10", "5:2", "abc"] {
        assert!(
            validate_slurm_array_spec(Some(bad), "slurm.array").is_err(),
            "expected array error for '{bad}'"
        );
    }

    // validate_shell_hook_script null byte rejection.
    assert!(validate_shell_hook_script("echo \0", "slurm.prologue").is_err());

    // parse_duration_seconds empty, numeric, and invalid.
    assert!(parse_duration_seconds("").is_err());
    assert_eq!(parse_duration_seconds("42").expect("raw seconds"), 42);
    assert!(parse_duration_seconds("not-a-number").is_err());

    // validate_artifact_path & validate_resume_path edge cases.
    assert!(validate_artifact_path("   ").is_err());
    assert!(validate_artifact_path("/hpc-compose/job/a\nb").is_err());
    validate_artifact_path("./out.bin").expect("relative artifact with CurDir normalizes");
    validate_resume_path("/scratch/./ckpt").expect("resume path with CurDir normalizes");

    // validate_service_name empty and invalid characters.
    assert!(validate_service_name("").is_err());
    assert!(validate_service_name("-bad-name").is_err());

    // validate_mount_syntax empty container path.
    assert!(validate_mount_syntax("/host:", "services.app.volumes[0]").is_err());

    // parse_slurm_time_limit empty and unsupported formats.
    assert!(parse_slurm_time_limit("").is_err());
    assert!(parse_slurm_time_limit("1-2:3:4:5").is_err());
    assert!(parse_slurm_time_limit("1:2:3:4").is_err());

    // gres_gpu_count unparseable count returns None.
    assert_eq!(gres_gpu_count("gpu:a100:0"), None);

    // validate_phase_identifier error branches.
    assert!(validate_phase_identifier("", "slurm.phases[0].name").is_err());
    assert!(validate_phase_identifier(" lead ", "slurm.phases[0].name").is_err());
    assert!(validate_phase_identifier(&"a".repeat(65), "slurm.phases[0].name").is_err());
    assert!(validate_phase_identifier("-bad", "slurm.phases[0].name").is_err());

    // validate_portable_phase_ere and reject_non_portable_escape branches.
    for bad in [
        "",
        "a\0b",
        "a\nb",
        "trailing\\",
        "[unclosed",
        r"\w+",
        r"\s+",
        r"\t",
        r"\z",
    ] {
        assert!(
            validate_portable_phase_ere(bad, "slurm.phases[0].enter.pattern").is_err(),
            "expected portable ERE error for '{bad}'"
        );
    }
}

#[test]
fn validate_root_covers_version_variants_v1_hints_compose_migration_hints_and_env_errors() {
    use crate::spec::validation::validate_root;

    // Numeric version 2 is accepted; numeric version 9 and docker-compose 2.4 / 3.8 and tagged values are rejected.
    let v2_num: serde_norway::Value =
        serde_norway::from_str("version: 2\nservices:\n  app:\n    image: alpine:3.20\n")
            .expect("yaml");
    validate_root(&v2_num).expect("numeric version 2 allowed");

    for (yaml, needle) in [
        (
            "version: 9\nservices:\n  app:\n    image: alpine:3.20\n",
            "version: \"2\"",
        ),
        (
            "version: \"2.4\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "Docker Compose",
        ),
        (
            "version: \"3.8\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "Docker Compose",
        ),
        (
            "version: !custom \"2\"\nservices:\n  app:\n    image: alpine:3.20\n",
            "tagged value",
        ),
        (
            "x-slurm:\n  partition: gpu\nservices:\n  app:\n    image: alpine:3.20\n",
            "`x-slurm` was renamed to `slurm`",
        ),
        (
            "bogus_top_key: 1\nservices:\n  app:\n    image: alpine:3.20\n",
            "spec reference",
        ),
        (
            "services:\n  app:\n    image: alpine:3.20\n    x-runtime: {}\n",
            "`x-runtime.prepare` was flattened",
        ),
    ] {
        let val: serde_norway::Value = serde_norway::from_str(yaml).expect("parse yaml");
        let err = validate_root(&val).expect_err(&format!("expected error for:\n{yaml}"));
        let msg = format!("{err:#}");
        let help = err
            .downcast_ref::<SpecError>()
            .and_then(|e| e.help().map(|h| h.to_string()))
            .unwrap_or_default();
        assert!(
            msg.contains(needle) || help.contains(needle),
            "expected '{needle}' in msg={msg:?} help={help:?}"
        );
    }

    // Exercise every Compose migration hint under services.<name>.
    let compose_keys = [
        ("links: [db]", "links are not needed"),
        ("container_name: foo", "container and host names"),
        ("mem_limit: 4g", "memory is requested from Slurm"),
        ("cpus: 2", "CPUs are requested from Slurm"),
        ("shm_size: 1g", "shared memory (/dev/shm)"),
        ("ulimits: {}", "resource limits come from Slurm"),
        ("devices: []", "devices are not mapped individually"),
        ("user: \"1000\"", "containers run as your cluster user"),
        ("privileged: true", "privileges and Linux capabilities"),
        ("profiles: [dev]", "Compose profiles are not supported"),
        ("secrets: [api]", "service-level secrets are not supported"),
        ("configs: [cfg]", "configs are not supported"),
        ("logging: {}", "logging drivers are not supported"),
        ("labels: {}", "labels have no effect on Slurm jobs"),
        ("tty: true", "batch services have no interactive terminal"),
    ];
    for (snippet, needle) in compose_keys {
        let yaml = format!("services:\n  app:\n    image: alpine:3.20\n    {snippet}\n");
        let val: serde_norway::Value = serde_norway::from_str(&yaml).expect("parse yaml");
        let err =
            validate_root(&val).expect_err(&format!("expected unsupported key for {snippet}"));
        let help = err
            .downcast_ref::<SpecError>()
            .and_then(|e| e.help().map(|h| h.to_string()))
            .unwrap_or_default();
        assert!(
            help.contains(needle),
            "expected '{needle}' in help for {snippet}, got:\n{help}"
        );
    }

    // Top-level environment with non-string mapping key hits explain_authoring_type_error.
    let bad_env_err = ComposeSpec::load_with_interpolation_vars_from_str(
        Path::new("compose.yaml"),
        "environment:\n  123: value\nservices:\n  app:\n    image: alpine:3.20\n",
        &BTreeMap::new(),
    )
    .expect_err("non-string environment key should explain error");
    assert!(bad_env_err.to_string().contains("environment"));
}
