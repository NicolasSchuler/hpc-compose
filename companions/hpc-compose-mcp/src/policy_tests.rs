use super::*;

#[test]
fn policy_compiler_verifies_automatic_read_only_and_rejects_forbidden_flags() {
    verify_embedded_policy_tiers().expect("embedded policy tiers valid");
    assert!(verify_compiled_argv(&["status".into(), "--format".into(), "json".into()]).is_ok());
    assert!(verify_compiled_argv(&["jobs".into(), "list".into()]).is_ok());
    assert!(
        verify_compiled_argv(&[
            "jobs".into(),
            "list".into(),
            "--archive-root".into(),
            "/tmp/archive".into(),
            "--format".into(),
            "json".into(),
        ])
        .is_ok()
    );
    assert!(
        verify_compiled_argv(&[
            "jobs".into(),
            "list".into(),
            "--archive-root=/tmp/archive".into(),
            "--format".into(),
            "json".into(),
        ])
        .is_ok()
    );
    let doctor_argv: Vec<String> = vec![
        "doctor".into(),
        "phases".into(),
        "-f".into(),
        "c.yaml".into(),
    ];
    assert!(verify_compiled_argv(&doctor_argv).is_ok());

    // Empty argv and disallowed subcommands / sibling verbs.
    assert!(verify_compiled_argv(&[]).is_err());
    assert!(verify_compiled_argv(&["jobs".into()]).is_err());
    assert!(verify_compiled_argv(&["jobs".into(), "export".into()]).is_err());
    assert!(verify_compiled_argv(&["doctor".into()]).is_err());
    assert!(verify_compiled_argv(&["doctor".into(), "cluster-report".into()]).is_err());
    assert!(verify_compiled_argv(&["doctor".into(), "fabric-smoke".into()]).is_err());
    assert!(verify_compiled_argv(&["cancel".into(), "--yes".into()]).is_err());
    assert!(verify_compiled_argv(&["up".into()]).is_err());

    // Compiled-out long flags and short-flag clusters.
    assert!(verify_compiled_argv(&["status".into(), "--show-values".into()]).is_err());
    assert!(verify_compiled_argv(&["stats".into(), "--html".into(), "x.html".into()]).is_err());
    assert!(verify_compiled_argv(&["stats".into(), "--open".into()]).is_err());
    assert!(verify_compiled_argv(&["diff".into(), "--open".into()]).is_err());
    assert!(
        verify_compiled_argv(&["stats".into(), "--receipt-svg".into(), "card.svg".into()]).is_err()
    );
    assert!(verify_compiled_argv(&["stats".into(), "--badge=badge.svg".into()]).is_err());
    assert!(
        verify_compiled_argv(&["jobs".into(), "list".into(), "--all-profiles".into()]).is_err()
    );
    assert!(verify_compiled_argv(&["status".into(), "--submit".into()]).is_err());
    assert!(verify_compiled_argv(&["status".into(), "--out=foo".into()]).is_err());
    assert!(verify_compiled_argv(&["status".into(), "--for-spec-diff".into()]).is_err());
    assert!(verify_compiled_argv(&["diff".into(), "--for-spec-diff".into()]).is_err());
    assert!(verify_compiled_argv(&["status".into(), "-vv".into()]).is_err());
    assert!(verify_compiled_argv(&["status".into(), "-qv".into()]).is_err());
    assert!(verify_compiled_argv(&["status".into(), "-fy".into()]).is_err());
}

#[test]
fn every_non_read_only_policy_override_on_wrapped_commands_is_rejected() {
    let doc: JsonValue = serde_json::from_str(AGENT_POLICY_JSON).expect("parse policy JSON");
    let commands = doc["commands"].as_array().expect("commands array");

    // Every tool CLI mapping is backed by the single build-compiled allowlist.
    for &tool in ALLOWED_TOOLS {
        if let Some(path) = mapped_cli_path_for_tool(tool) {
            assert!(
                MAPPED_CLI_PATHS.contains(&path),
                "tool '{tool}' mapped to '{path}' absent from MAPPED_CLI_PATHS"
            );
        }
    }

    // Global overrides that escalate tier or add non-read-only effects are rejected
    // on every wrapped command, while pure effect-removing overrides (like --offline) stay valid.
    for override_entry in doc["global_overrides"]
        .as_array()
        .expect("global_overrides")
    {
        let flag = override_entry["flag"].as_str().expect("global flag");
        let tier = override_entry
            .get("authorization_tier")
            .and_then(JsonValue::as_str);
        let add_effects: Vec<&str> = override_entry["add_effects"]
            .as_array()
            .map(|items| items.iter().filter_map(JsonValue::as_str).collect())
            .unwrap_or_default();
        let restricted = tier.is_some_and(|t| t != "automatic-read-only")
            || add_effects.iter().any(|e| !is_read_only_base_effect(e));

        for &path in MAPPED_CLI_PATHS {
            let mut argv: Vec<String> = path.split_whitespace().map(str::to_string).collect();
            argv.push(flag.to_string());
            if restricted {
                assert!(
                    verify_compiled_argv(&argv).is_err(),
                    "expected global override '{flag}' to be rejected on '{path}'"
                );
            } else {
                assert!(
                    verify_compiled_argv(&argv).is_ok(),
                    "expected safe global override '{flag}' to be accepted on '{path}'"
                );
            }
        }
    }

    // Command overrides on wrapped commands: every override escalating above
    // automatic-read-only or adding mutation, polling, sensitive, or non-`--remote`
    // network effects must be rejected by `verify_compiled_argv`.
    let mut rejected_override_flags = Vec::new();
    for &path in MAPPED_CLI_PATHS {
        let entry = commands
            .iter()
            .find(|c| c["path"].as_str() == Some(path))
            .unwrap_or_else(|| panic!("missing wrapped command '{path}' in policy JSON"));
        let Some(overrides) = entry.get("overrides").and_then(JsonValue::as_array) else {
            continue;
        };
        for override_entry in overrides {
            let flags: Vec<&str> = override_entry["flags"]
                .as_array()
                .expect("override flags")
                .iter()
                .map(|f| f.as_str().expect("flag string"))
                .collect();
            let tier = override_entry
                .get("authorization_tier")
                .and_then(JsonValue::as_str);
            let add_effects: Vec<&str> = override_entry["add_effects"]
                .as_array()
                .map(|items| items.iter().filter_map(JsonValue::as_str).collect())
                .unwrap_or_default();

            let safe_single_remote = flags == ["--remote"]
                && tier.is_none_or(|t| t == "automatic-read-only")
                && add_effects
                    .iter()
                    .all(|e| is_read_only_base_effect(e) || *e == "network-or-ssh");
            let pure_read_only = tier.is_none_or(|t| t == "automatic-read-only")
                && add_effects.iter().all(|e| is_read_only_base_effect(e));

            let mut argv: Vec<String> = path.split_whitespace().map(str::to_string).collect();
            if safe_single_remote {
                argv.push("--remote=login01".to_string());
                assert!(
                    verify_compiled_argv(&argv).is_ok(),
                    "expected fail-closed --remote override to be allowed on '{path}'"
                );
            } else if pure_read_only {
                argv.extend(flags.iter().map(|f| (*f).to_string()));
                assert!(
                    verify_compiled_argv(&argv).is_ok(),
                    "expected read-only override {flags:?} to be allowed on '{path}'"
                );
            } else {
                argv.extend(flags.iter().map(|f| (*f).to_string()));
                assert!(
                    verify_compiled_argv(&argv).is_err(),
                    "expected non-read-only override {flags:?} on '{path}' to be rejected"
                );
                let mut eq_argv: Vec<String> =
                    path.split_whitespace().map(str::to_string).collect();
                eq_argv.extend(flags.iter().map(|f| format!("{f}=out")));
                assert!(
                    verify_compiled_argv(&eq_argv).is_err(),
                    "expected equals-form override {flags:?} on '{path}' to be rejected"
                );
                rejected_override_flags.extend(flags);
            }
        }
    }

    for expected in [
        "--html",
        "--svg",
        "--open",
        "--receipt-svg",
        "--badge",
        "--all-profiles",
    ] {
        assert!(
            rejected_override_flags.contains(&expected),
            "expected policy override '{expected}' to be exercised and rejected"
        );
        assert!(
            COMPILED_OUT_FLAGS.contains(&expected),
            "expected '{expected}' in COMPILED_OUT_FLAGS"
        );
    }
}

#[test]
fn validate_ident_and_remote_host_reject_injection_and_accept_valid_forms() {
    assert!(validate_ident("service", "trainer").is_ok());
    assert!(validate_ident("service", "api-worker_1.0").is_ok());
    for bad in ["", "-v", "--help", ".", "..", ".hidden", "a/b", "a b"] {
        assert!(
            validate_ident("service", bad).is_err(),
            "expected validate_ident to reject {bad:?}"
        );
    }

    for ok in [
        "login01",
        "login-01.cluster.edu",
        "alice@login01",
        "u.name@cluster-1.hpc.edu",
        "[2001:db8::1]",
        "alice@[2001:db8::1]",
        "alice@[fe80::1%en0]",
    ] {
        assert!(
            validate_remote_host(ok).is_ok(),
            "expected validate_remote_host to accept {ok:?}"
        );
    }

    for bad in [
        "",
        "-oProxyCommand=id",
        "user@-oProxyCommand=id",
        "host name",
        "host\nline",
        "host;id",
        "host$(id)",
        "host`id`",
        "host|cat",
        "host/path",
        "host:2222",
        "@host",
        "user@",
        "a@b@c",
        "[]",
        "[localhost]",
        "[::1;id]",
    ] {
        assert!(
            validate_remote_host(bad).is_err(),
            "expected validate_remote_host to reject {bad:?}"
        );
    }
}

#[test]
fn ssh_opts_use_portable_false_and_prepend_ahead_of_existing_opts() {
    assert!(FAIL_CLOSED_MUX_SSH_OPTS.contains("ProxyCommand=false"));
    assert!(!FAIL_CLOSED_MUX_SSH_OPTS.contains("/usr/bin/false"));
    assert_eq!(merged_fail_closed_ssh_opts(None), FAIL_CLOSED_MUX_SSH_OPTS);
    assert_eq!(
        merged_fail_closed_ssh_opts(Some("   ")),
        FAIL_CLOSED_MUX_SSH_OPTS
    );
    let merged = merged_fail_closed_ssh_opts(Some("-p 2222 -i ~/.ssh/id_ed25519"));
    assert!(merged.starts_with(FAIL_CLOSED_MUX_SSH_OPTS));
    assert!(merged.ends_with("-p 2222 -i ~/.ssh/id_ed25519"));
}

#[test]
fn count_actuator_tools_detects_zero_for_allowed_and_flags_mutators() {
    assert_eq!(
        count_actuator_tools(ALLOWED_TOOLS, AGENT_POLICY_JSON).unwrap(),
        0
    );
    assert_eq!(
        count_actuator_tools(&["status", "cancel", "up", "down"], AGENT_POLICY_JSON).unwrap(),
        3
    );
}

#[test]
fn validate_window_enforces_format_and_strict_start_before_end() {
    assert_eq!(validate_window("100..200").unwrap(), "100..200");
    assert_eq!(validate_window("0..1").unwrap(), "0..1");
    for bad in [
        "5..1",
        "10..10",
        "abc..def",
        "10..",
        "..20",
        "10..20..30",
        "",
    ] {
        let err = validate_window(bad).unwrap_err().to_string();
        assert!(!err.is_empty(), "{bad}");
    }
    let reversed = validate_window("5..1").unwrap_err().to_string();
    assert!(reversed.contains("strictly less than"), "{reversed}");
}
