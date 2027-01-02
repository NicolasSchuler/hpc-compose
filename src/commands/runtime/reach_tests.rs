
use super::{
    ReachForward, ReachMode, ReachOptions, ReachOutput, ReadinessUrlParts,
    compute_node_unknown_message, readiness_loopback_host, render_ssh_config_block,
    run_reach_forward, sanitize_ssh_config_alias, split_readiness_url,
    validate_ssh_config_host_token, with_local_port,
};

#[test]
fn compute_node_unknown_message_never_suggests_a_placeholder_command() {
    let rerun = "hpc-compose reach -f 'c.yaml' api --job-id 42";
    assert_eq!(
        compute_node_unknown_message("42", "PENDING", false, rerun),
        "job 42 is not running yet (state: PENDING); waiting for node assignment, re-run `hpc-compose reach -f 'c.yaml' api --job-id 42` once it is RUNNING"
    );
    assert_eq!(
        compute_node_unknown_message("42", "RUNNING", false, rerun),
        "job 42 is running but its compute node is not reported yet (state: RUNNING); re-run `hpc-compose reach -f 'c.yaml' api --job-id 42` in a moment"
    );
    assert_eq!(
        compute_node_unknown_message("42", "COMPLETED", true, rerun),
        "job 42 is no longer running (state: COMPLETED); there is no compute node to reach"
    );
    for state in ["PENDING", "RUNNING", "unknown"] {
        assert!(!compute_node_unknown_message("42", state, false, rerun).contains('<'));
    }
}

#[test]
fn local_port_rewrites_the_url_authority_to_loopback() {
    let cases = [
        (
            "http://127.0.0.1:8000/health",
            18000,
            "http://127.0.0.1:18000/health",
        ),
        ("http://127.0.0.1:8000", 8000, "http://127.0.0.1:8000"),
        (
            "http://localhost/v1:8000",
            9000,
            "http://127.0.0.1:9000/v1:8000",
        ),
        // A compute-node host never reaches the laptop-facing URL, and a
        // query or fragment right after the port stays intact.
        (
            "http://worker:18000/health?ready=1",
            18000,
            "http://127.0.0.1:18000/health?ready=1",
        ),
        (
            "http://worker:18000?ready=1",
            19000,
            "http://127.0.0.1:19000?ready=1",
        ),
        (
            "https://gpu042:8443#/dashboard",
            9443,
            "https://127.0.0.1:9443#/dashboard",
        ),
        ("https://gpu042", 8443, "https://127.0.0.1:8443"),
        (
            "http://10.1.2.3:8000/v1/models?x=1#top",
            8000,
            "http://127.0.0.1:8000/v1/models?x=1#top",
        ),
        (
            "http://[2001:db8::7]:8080/metrics",
            18080,
            "http://127.0.0.1:18080/metrics",
        ),
        (
            "http://user:pass@node07:8000/p",
            8000,
            "http://127.0.0.1:8000/p",
        ),
        ("not a url", 9000, "not a url"),
    ];
    for (url, local_port, expected) in cases {
        assert_eq!(with_local_port(url, local_port), expected, "{url}");
    }
}

#[test]
fn readiness_url_split_reads_the_remote_port_before_query_or_fragment() {
    let port = |url: &str| split_readiness_url(url).and_then(|parts| parts.port);
    assert_eq!(port("http://worker:18000?ready=1"), Some(18000));
    assert_eq!(port("http://worker:18000#ready"), Some(18000));
    assert_eq!(port("http://worker:18000/health"), Some(18000));
    assert_eq!(port("http://[::1]:8082/health"), Some(8082));
    assert_eq!(port("http://user:pass@node:7000"), Some(7000));
    // No explicit (or a malformed) port leaves the scheme default to the
    // readiness endpoint.
    assert_eq!(port("http://worker/health"), None);
    assert_eq!(port("http://[2001:db8::7]/"), None);
    assert_eq!(port("https://node.invalid:nope/health"), None);
    assert_eq!(port("http://[::1]trailing:8083/health"), None);
    assert_eq!(split_readiness_url("not a url"), None);
    assert_eq!(
        split_readiness_url("http://worker:18000?ready=1"),
        Some(ReadinessUrlParts {
            scheme: "http",
            port: Some(18000),
            suffix: "?ready=1",
        })
    );
}

#[test]
fn reach_output_preserves_exact_pretty_json_bytes() {
    let output = ReachOutput {
        schema_version: 1,
        service: "api".to_string(),
        job_id: "42".to_string(),
        compute_node: None,
        login_host: None,
        local_port: 8000,
        remote_port: 8000,
        url: "http://127.0.0.1:8000".to_string(),
        ssh_command: "ssh -L fixture".to_string(),
        loopback_host: None,
        loopback_warning: None,
    };

    let actual = crate::output::to_pretty_json(&output).expect("serialize reach fixture");
    let expected = r#"{
  "schema_version": 1,
  "service": "api",
  "job_id": "42",
  "local_port": 8000,
  "remote_port": 8000,
  "url": "http://127.0.0.1:8000",
  "ssh_command": "ssh -L fixture"
}"#;
    assert_eq!(actual, expected);
    assert!(!actual.ends_with('\n'));

    let with_ipv6 = ReachOutput {
        loopback_host: Some("::1".to_string()),
        ..output
    };
    let encoded = crate::output::to_pretty_json(&with_ipv6).expect("serialize ipv6 reach");
    let decoded: ReachOutput = serde_json::from_str(&encoded).expect("round-trip reach json");
    assert_eq!(decoded.loopback_host.as_deref(), Some("::1"));
}

#[test]
fn render_ssh_config_block_emits_copy_pasteable_openssh_host_stanza() {
    let block = render_ssh_config_block(
        "hpc-vllm-4815162",
        "alice@login.cluster.edu",
        "gpu-node-07",
        18000,
        8000,
        None,
    );
    let expected = "\
Host hpc-vllm-4815162
    HostName gpu-node-07
    User alice
    ProxyJump alice@login.cluster.edu
    LocalForward 127.0.0.1:18000 127.0.0.1:8000
    ServerAliveInterval 60
    ServerAliveCountMax 3";
    assert_eq!(block, expected);

    // Bare login host without `user@` emits no User line.
    let bare = render_ssh_config_block("api", "login01", "gpu01", 8080, 8080, None);
    assert!(
        !bare.contains("\n    User "),
        "bare login host must not emit User directive:\n{bare}"
    );

    // Compute node already carrying a user does not get a second User line.
    let compute_with_user =
        render_ssh_config_block("api", "alice@login01", "bob@gpu01", 8080, 8080, None);
    assert!(
        !compute_with_user.contains("\n    User "),
        "compute node with explicit user must not emit User directive:\n{compute_with_user}"
    );

    // IPv6 loopback gets bracketed cleanly for OpenSSH LocalForward.
    let ipv6 = render_ssh_config_block("api", "login01", "gpu01", 8080, 8080, Some("::1"));
    assert!(
        ipv6.contains("LocalForward 127.0.0.1:8080 [::1]:8080"),
        "{ipv6}"
    );
}

#[test]
fn render_ssh_config_block_sanitizes_control_chars_whitespace_and_injection() {
    assert_eq!(
        sanitize_ssh_config_alias("--evil * \nProxyCommand id"),
        "evil----ProxyCommand-id"
    );
    assert_eq!(sanitize_ssh_config_alias("   ...---   "), "hpc-service");

    let block = render_ssh_config_block(
        "api\nHost *\nProxyCommand sh",
        "login01\nLocalCommand evil",
        "gpu01\r\nForwardAgent yes",
        8000,
        8000,
        Some("127.0.0.1\nUser root"),
    );
    // Exactly 6 lines — no injected OpenSSH directives are possible.
    let lines: Vec<&str> = block.lines().collect();
    assert_eq!(lines.len(), 6, "{block}");
    assert!(lines[0].starts_with("Host "));
    assert!(lines[1].starts_with("    HostName "));
    assert!(lines[2].starts_with("    ProxyJump "));
    assert!(lines[3].starts_with("    LocalForward 127.0.0.1:8000 "));
    assert_eq!(lines[4], "    ServerAliveInterval 60");
    assert_eq!(lines[5], "    ServerAliveCountMax 3");

    assert!(validate_ssh_config_host_token("login host", "alice@login.hpc:22").is_ok());
    for bad in [
        "",
        "login01\nProxyCommand id",
        "login 01",
        "-oProxyCommand=id",
        "gpu01#comment",
        "gpu*",
    ] {
        assert!(
            validate_ssh_config_host_token("host", bad).is_err(),
            "unsafe host token {bad:?} must be rejected"
        );
    }
}

#[test]
fn reach_mode_flags_reject_open_with_ssh_config_and_ssh_config_with_json() {
    use crate::cli::OutputFormat;

    let err = ReachMode::from_cli_flags(true, true, None).expect_err("open + ssh-config");
    assert!(err.to_string().contains("--ssh-config"), "{err}");
    let err = ReachMode::from_cli_flags(false, true, Some(OutputFormat::Json))
        .expect_err("ssh-config + json");
    assert!(err.to_string().contains("--format json"), "{err}");
    let err =
        ReachMode::from_cli_flags(true, false, Some(OutputFormat::Json)).expect_err("open + json");
    assert!(err.to_string().contains("--format json"), "{err}");
    assert_eq!(
        ReachMode::from_cli_flags(false, true, Some(OutputFormat::Text)).unwrap(),
        ReachMode::SshConfig
    );
    assert_eq!(
        ReachMode::from_cli_flags(true, false, Some(OutputFormat::Text)).unwrap(),
        ReachMode::Open
    );
    assert_eq!(
        ReachMode::from_cli_flags(false, false, Some(OutputFormat::Json)).unwrap(),
        ReachMode::Json
    );
    assert_eq!(
        ReachMode::from_cli_flags(false, false, Some(OutputFormat::Text)).unwrap(),
        ReachMode::Text
    );
}

#[test]
fn readiness_loopback_host_detects_loopback_targets_across_tcp_http_sleep_and_log() {
    use crate::spec::{ReadinessSpec, SpecDuration};

    let tcp_default = ReadinessSpec::Tcp {
        port: 8000,
        host: None,
        timeout: None,
    };
    assert_eq!(
        readiness_loopback_host(&tcp_default).as_deref(),
        Some("127.0.0.1")
    );

    let tcp_localhost = ReadinessSpec::Tcp {
        port: 8000,
        host: Some("LOCALHOST.".to_string()),
        timeout: None,
    };
    assert_eq!(
        readiness_loopback_host(&tcp_localhost).as_deref(),
        Some("localhost")
    );

    let tcp_ipv6_loopback = ReadinessSpec::Tcp {
        port: 8000,
        host: Some("::1".to_string()),
        timeout: None,
    };
    assert_eq!(
        readiness_loopback_host(&tcp_ipv6_loopback).as_deref(),
        Some("::1")
    );

    let tcp_wildcard = ReadinessSpec::Tcp {
        port: 8000,
        host: Some("0.0.0.0".to_string()),
        timeout: None,
    };
    assert_eq!(readiness_loopback_host(&tcp_wildcard), None);

    let http_ipv6 = ReadinessSpec::Http {
        url: "http://user:pw@[::1]:8080/health?ok=1".to_string(),
        status_code: 200,
        timeout: None,
    };
    assert_eq!(readiness_loopback_host(&http_ipv6).as_deref(), Some("::1"));

    let http_ipv4 = ReadinessSpec::Http {
        url: "http://127.0.0.2:8080/health".to_string(),
        status_code: 200,
        timeout: None,
    };
    assert_eq!(
        readiness_loopback_host(&http_ipv4).as_deref(),
        Some("127.0.0.2")
    );

    let http_remote = ReadinessSpec::Http {
        url: "http://gpu04.cluster:8080/health".to_string(),
        status_code: 200,
        timeout: None,
    };
    assert_eq!(readiness_loopback_host(&http_remote), None);

    let http_malformed = ReadinessSpec::Http {
        url: "not-a-url".to_string(),
        status_code: 200,
        timeout: None,
    };
    assert_eq!(readiness_loopback_host(&http_malformed), None);

    let sleep = ReadinessSpec::Sleep {
        duration: SpecDuration(2),
    };
    assert_eq!(readiness_loopback_host(&sleep), None);

    let log = ReadinessSpec::Log {
        pattern: "ready".to_string(),
        timeout: None,
    };
    assert_eq!(readiness_loopback_host(&log), None);
}

#[cfg(unix)]
#[test]
fn run_reach_forward_invokes_ssh_and_propagates_exit_code() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let args_log = tmp.path().join("ssh.args");
    let ssh_ok = tmp.path().join("fake-ssh-ok");
    crate::platform::write_test_script(
        &ssh_ok,
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nexit 0\n",
            args_log.display()
        ),
    );

    run_reach_forward(
        &ssh_ok.display().to_string(),
        ReachForward {
            local_port: 18080,
            remote_port: 8080,
            compute: "gpu07",
            login: "alice@login.cluster",
            url: "http://127.0.0.1:18080",
            extra_ssh_opts: &["-p".to_string(), "2222".to_string()],
        },
    )
    .expect("fake ssh ok");
    let recorded = std::fs::read_to_string(&args_log).expect("read ssh args");
    assert!(recorded.contains("-N\n"), "{recorded}");
    assert!(recorded.contains("-p\n2222\n"), "{recorded}");
    assert!(
        recorded.contains("-L\n18080:gpu07:8080\n--\nalice@login.cluster\n"),
        "reach forward must separate options from login with `--`: {recorded}"
    );

    // Option-like login values stay strictly after `--`.
    run_reach_forward(
        &ssh_ok.display().to_string(),
        ReachForward {
            local_port: 18080,
            remote_port: 8080,
            compute: "gpu07",
            login: "-oProxyCommand=evil",
            url: "http://127.0.0.1:18080",
            extra_ssh_opts: &[],
        },
    )
    .expect("fake ssh ok with option-like login");
    let dashed = std::fs::read_to_string(&args_log).expect("read dashed ssh args");
    assert!(
        dashed.contains("-L\n18080:gpu07:8080\n--\n-oProxyCommand=evil\n"),
        "option-like login must appear after `--`: {dashed}"
    );

    let ssh_fail = tmp.path().join("fake-ssh-fail");
    crate::platform::write_test_script(&ssh_fail, "#!/bin/sh\nexit 255\n");
    let err = run_reach_forward(
        &ssh_fail.display().to_string(),
        ReachForward {
            local_port: 18080,
            remote_port: 8080,
            compute: "gpu07",
            login: "alice@login.cluster",
            url: "http://127.0.0.1:18080",
            extra_ssh_opts: &[],
        },
    )
    .expect_err("nonzero ssh should fail");
    assert_eq!(
        err.downcast_ref::<crate::exit::ExitCodeError>()
            .map(|e| e.0),
        Some(255)
    );
}

#[test]
fn ssh_config_sanitization_fallbacks_and_invalid_login_users() {
    // Blank / stripped tokens fall back to safe placeholders.
    let block = render_ssh_config_block("api", "   !!!  ", "  ### ", 8000, 8000, Some("   "));
    assert!(block.contains("    HostName compute-node\n"), "{block}");
    assert!(block.contains("    ProxyJump login-node\n"), "{block}");
    assert!(
        block.contains("    LocalForward 127.0.0.1:8000 127.0.0.1:8000\n"),
        "{block}"
    );

    // Malformed user@ prefixes (empty user, empty host, leading dash, unsafe char) emit no User line.
    for login in ["@login01", "alice@", "a:b@login01"] {
        let rendered = render_ssh_config_block("api", login, "gpu01", 8080, 8080, None);
        assert!(
            !rendered.contains("\n    User "),
            "invalid login '{login}' must not emit User directive:\n{rendered}"
        );
    }
}

#[cfg(unix)]
#[test]
fn run_reach_forward_reports_missing_binary_and_signal_termination() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let missing = tmp.path().join("no-such-ssh");
    let err_missing = run_reach_forward(
        &missing.display().to_string(),
        ReachForward {
            local_port: 18080,
            remote_port: 8080,
            compute: "gpu07",
            login: "alice@login.cluster",
            url: "http://127.0.0.1:18080",
            extra_ssh_opts: &[],
        },
    )
    .expect_err("missing ssh must fail");
    assert!(
        err_missing.to_string().contains("failed to execute 'ssh'"),
        "{err_missing:#}"
    );

    let ssh_sig = tmp.path().join("fake-ssh-sig");
    crate::platform::write_test_script(&ssh_sig, "#!/bin/sh\nkill -TERM $$\n");
    let err_sig = run_reach_forward(
        &ssh_sig.display().to_string(),
        ReachForward {
            local_port: 18080,
            remote_port: 8080,
            compute: "gpu07",
            login: "alice@login.cluster",
            url: "http://127.0.0.1:18080",
            extra_ssh_opts: &[],
        },
    )
    .expect_err("signaled ssh must fail");
    assert!(
        err_sig.to_string().contains("ssh exited abnormally"),
        "{err_sig:#}"
    );
}

#[cfg(unix)]
#[test]
fn reach_with_options_covers_service_lookup_pending_and_running_modes() {
    let test_root =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
    std::fs::create_dir_all(&test_root).expect("test root");
    let tmp = tempfile::Builder::new()
        .prefix("reach-unit-")
        .tempdir_in(&test_root)
        .expect("tmpdir");

    let compose = tmp.path().join("compose.yaml");
    std::fs::write(
        &compose,
        format!(
            concat!(
                "name: reach-unit\n",
                "runtime:\n  backend: host\n",
                "slurm:\n",
                "  cache_dir: {}\n",
                "services:\n",
                "  api:\n",
                "    command: [sleep, \"5\"]\n",
                "    readiness:\n",
                "      type: http\n",
                "      url: http://127.0.0.1:8080/health\n",
                "  worker:\n",
                "    command: [sleep, \"5\"]\n",
                "  tcp_svc:\n",
                "    command: [sleep, \"5\"]\n",
                "    readiness:\n",
                "      type: tcp\n",
                "      host: 0.0.0.0\n",
                "      port: 9000\n",
            ),
            tmp.path().join("cache").display()
        ),
    )
    .expect("write compose");

    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let record = hpc_compose::job::repository::build_submission_record(
        &compose,
        tmp.path(),
        &tmp.path().join("hpc-compose.sbatch"),
        &plan,
        "6001",
    )
    .expect("record");
    hpc_compose::job::repository::write_submission_record(&record).expect("write record");

    let fake_squeue = tmp.path().join("fake-squeue");
    let fake_sacct = tmp.path().join("fake-sacct");
    let fake_ssh = tmp.path().join("fake-ssh");
    let squeue_state = tmp.path().join("squeue-state");
    std::fs::write(&squeue_state, "PENDING\n").expect("write pending");
    crate::platform::write_test_script(
        &fake_squeue,
        &format!("#!/bin/sh\ncat '{}'\n", squeue_state.display()),
    );
    crate::platform::write_test_script(&fake_sacct, "#!/bin/sh\nexit 0\n");
    crate::platform::write_test_script(&fake_ssh, "#!/bin/sh\nexit 0\n");

    let mut context = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        compose_file_override: Some(compose.clone()),
        ..Default::default()
    })
    .expect("context");
    context.login_host = Some("alice@login.cluster".to_string());
    context.binaries.squeue.value = fake_squeue.display().to_string();
    context.binaries.sacct.value = fake_sacct.display().to_string();
    context.binaries.ssh.value = fake_ssh.display().to_string();

    // 1. Unknown service suggests nearest match and lists available services.
    let err_unknown = super::reach_with_options(
        context.clone(),
        ReachOptions {
            service: "apii".to_string(),
            job_id: Some("6001".to_string()),
            ports: super::ReachPorts::default(),
            mode: ReachMode::Text,
            quiet: false,
        },
    )
    .expect_err("unknown service must fail");
    assert!(
        err_unknown.to_string().contains("did you mean 'api'")
            && err_unknown
                .to_string()
                .contains("available: api, tcp_svc, worker"),
        "{err_unknown:#}"
    );

    // 2. Service with no readiness port and no --port errors clearly.
    let err_no_port = super::reach_with_options(
        context.clone(),
        ReachOptions {
            service: "worker".to_string(),
            job_id: Some("6001".to_string()),
            ports: super::ReachPorts::default(),
            mode: ReachMode::Text,
            quiet: false,
        },
    )
    .expect_err("service without port must fail");
    assert!(
        err_no_port
            .to_string()
            .contains("has no TCP or HTTP readiness port"),
        "{err_no_port:#}"
    );

    // 3. Pending job (no compute node yet): text succeeds with hint, --open and --ssh-config bail.
    super::reach_with_options(
        context.clone(),
        ReachOptions {
            service: "api".to_string(),
            job_id: Some("6001".to_string()),
            ports: super::ReachPorts {
                remote: Some(8080),
                local: Some(18080),
            },
            mode: ReachMode::Text,
            quiet: false,
        },
    )
    .expect("pending text succeeds");
    assert!(
        super::reach_with_options(
            context.clone(),
            ReachOptions {
                service: "api".to_string(),
                job_id: Some("6001".to_string()),
                ports: super::ReachPorts {
                    remote: Some(8080),
                    local: Some(18080),
                },
                mode: ReachMode::Open,
                quiet: false,
            },
        )
        .is_err()
    );
    assert!(
        super::reach_with_options(
            context.clone(),
            ReachOptions {
                service: "api".to_string(),
                job_id: Some("6001".to_string()),
                ports: super::ReachPorts::default(),
                mode: ReachMode::SshConfig,
                quiet: false,
            },
        )
        .is_err()
    );

    // 4. Running job with nodelist in state.json -> Text, JSON, --ssh-config, and --open all succeed.
    std::fs::write(&squeue_state, "RUNNING\n").expect("write running");
    let job_root = hpc_compose::job::repository::runtime_job_root_for_record(&record);
    std::fs::create_dir_all(&job_root).expect("mkdir job_root");
    std::fs::write(
            job_root.join("state.json"),
            r#"{"schema_version":1,"job_id":"6001","job_status":"RUNNING","services":[{"service_name":"api","nodelist":"gpu-07,gpu-08"}]}"#,
        )
        .expect("write state.json");

    super::reach_with_options(
        context.clone(),
        ReachOptions {
            service: "api".to_string(),
            job_id: Some("6001".to_string()),
            ports: super::ReachPorts::default(),
            mode: ReachMode::Text,
            quiet: false,
        },
    )
    .expect("running text");
    super::reach_with_options(
        context.clone(),
        ReachOptions {
            service: "api".to_string(),
            job_id: Some("6001".to_string()),
            ports: super::ReachPorts::default(),
            mode: ReachMode::Json,
            quiet: false,
        },
    )
    .expect("running json");
    super::reach_with_options(
        context.clone(),
        ReachOptions {
            service: "api".to_string(),
            job_id: Some("6001".to_string()),
            ports: super::ReachPorts::default(),
            mode: ReachMode::SshConfig,
            quiet: false,
        },
    )
    .expect("running ssh-config");
    super::reach_with_options(
        context,
        ReachOptions {
            service: "api".to_string(),
            job_id: Some("6001".to_string()),
            ports: super::ReachPorts::default(),
            mode: ReachMode::Open,
            quiet: false,
        },
    )
    .expect("running open");

    // 5. TCP readiness service without loopback warning -> Text + --open cleanly omit loopback warning.
    std::fs::write(
            job_root.join("state.json"),
            r#"{"schema_version":1,"job_id":"6001","job_status":"RUNNING","services":[{"service_name":"tcp_svc","nodelist":"gpu-09"}]}"#,
        )
        .expect("write tcp state");
    let mut ctx_tcp = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        compose_file_override: Some(compose),
        ..Default::default()
    })
    .expect("tcp context");
    ctx_tcp.login_host = Some("alice@login.cluster".to_string());
    ctx_tcp.binaries.squeue.value = fake_squeue.display().to_string();
    ctx_tcp.binaries.sacct.value = fake_sacct.display().to_string();
    ctx_tcp.binaries.ssh.value = fake_ssh.display().to_string();
    super::reach_with_options(
        ctx_tcp.clone(),
        ReachOptions {
            service: "tcp_svc".to_string(),
            job_id: Some("6001".to_string()),
            ports: super::ReachPorts::default(),
            mode: ReachMode::Text,
            quiet: false,
        },
    )
    .expect("tcp text");
    super::reach_with_options(
        ctx_tcp.clone(),
        ReachOptions {
            service: "tcp_svc".to_string(),
            job_id: Some("6001".to_string()),
            ports: super::ReachPorts::default(),
            mode: ReachMode::Open,
            quiet: false,
        },
    )
    .expect("tcp open");

    // 6. Non-existent job id surfaces tracked_job_hint error.
    let err_missing_job = super::reach_with_options(
        ctx_tcp,
        ReachOptions {
            service: "tcp_svc".to_string(),
            job_id: Some("999999".to_string()),
            ports: super::ReachPorts::default(),
            mode: ReachMode::Text,
            quiet: false,
        },
    )
    .expect_err("unknown job id must fail");
    assert!(
        err_missing_job.to_string().contains("999999"),
        "{err_missing_job:#}"
    );
}
