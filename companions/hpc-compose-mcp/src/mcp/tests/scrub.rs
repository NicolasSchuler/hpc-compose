use crate::mcp::scrub::{
    is_plain_numeric_value, sanitize_cli_error_text, scrub_sensitive_log_text,
};

#[test]
fn secret_scrubber_handles_colon_kv_json_dicts_and_auth_schemes() {
    let colon = scrub_sensitive_log_text("password: hunter2");
    assert_eq!(colon, "password: <redacted>");

    let json_line =
        scrub_sensitive_log_text(r#"{"api_key": "supersecret", "password": "hunter2"}"#);
    assert!(!json_line.contains("supersecret"), "{json_line}");
    assert!(!json_line.contains("hunter2"), "{json_line}");
    assert!(!json_line.contains("=<redacted>"), "{json_line}");

    let compact_json =
        scrub_sensitive_log_text(r#"{"api_key":"supersecret","token":"tok_abc12345"}"#);
    assert!(!compact_json.contains("supersecret"), "{compact_json}");
    assert!(!compact_json.contains("tok_abc12345"), "{compact_json}");

    let py_dict = scrub_sensitive_log_text("{'api_key': 'supersecret', 'password': 'hunter2'}");
    assert!(!py_dict.contains("supersecret"), "{py_dict}");
    assert!(!py_dict.contains("hunter2"), "{py_dict}");

    for (raw, scheme, leaked) in [
        ("Authorization: Basic dXNlcjpwYXNz", "Basic", "dXNlcjpwYXNz"),
        (
            "Authorization: Digest deadbeef1234",
            "Digest",
            "deadbeef1234",
        ),
        (
            "Authorization: Token my_secret_tok",
            "Token",
            "my_secret_tok",
        ),
        (
            "Proxy-Authorization: Basic dXNlcjpwYXNz",
            "Basic",
            "dXNlcjpwYXNz",
        ),
    ] {
        let scrubbed = scrub_sensitive_log_text(raw);
        assert!(
            scrubbed.contains(&format!("{scheme} <redacted>")),
            "{scrubbed}"
        );
        assert!(!scrubbed.contains(leaked), "{scrubbed}");
    }

    for (raw, leaked) in [
        ("postgres://admin:s3cr3t@db.internal:5432/app", "s3cr3t"),
        ("redis://:redis_pw@cache.local:6379/0", "redis_pw"),
        ("mysql://root:hunter2@127.0.0.1/db", "hunter2"),
        ("mongodb+srv://u:mongo_pw@cluster0.example/db", "mongo_pw"),
        ("amqp://guest:rabbit_pw@broker:5672/", "rabbit_pw"),
    ] {
        let scrubbed = scrub_sensitive_log_text(raw);
        assert!(scrubbed.contains(":<redacted>@"), "{scrubbed}");
        assert!(!scrubbed.contains(leaked), "{scrubbed}");
    }

    for (raw, leaked) in [
        ("--bearer-token abcdef123456", "abcdef123456"),
        ("--bearer_token=abcdef123456", "abcdef123456"),
        ("'--ServerApp.token' 'deadbeef123456'", "deadbeef123456"),
        (r#"--password="say \"hi\" topsecret""#, "topsecret"),
        ("api_key = my_spaced_secret", "my_spaced_secret"),
        (
            "HF_TOKEN = \"unterminated_at_16kib_secret",
            "unterminated_at_16kib_secret",
        ),
        (
            "password: 'unterminated_single_secret",
            "unterminated_single_secret",
        ),
        ("accessToken=tok_camel_secret", "tok_camel_secret"),
        ("apiKey: key_camel_secret", "key_camel_secret"),
        (
            r#"{"clientSecret": "cli_camel_secret"}"#,
            "cli_camel_secret",
        ),
        ("x-api-key: hyp_api_secret", "hyp_api_secret"),
        ("auth-token = hyp_auth_secret", "hyp_auth_secret"),
        ("token_value=non_numeric_secret", "non_numeric_secret"),
    ] {
        let scrubbed = scrub_sensitive_log_text(raw);
        assert!(scrubbed.contains("<redacted>"), "{raw} -> {scrubbed}");
        assert!(!scrubbed.contains(leaked), "{raw} -> {scrubbed}");
    }

    for clean in [
        "step=2 loss=1.5 tokens_per_s=4100",
        "token throughput 4100",
        "Basic sanity check passed",
        "token_accuracy=0.93 token_count=4096",
        r#"{"token_count": 4096, "eval_token_accuracy": 0.93}"#,
        "author: Alice",
    ] {
        assert_eq!(
            scrub_sensitive_log_text(clean),
            clean,
            "false positive on {clean:?}"
        );
    }

    assert!(!is_plain_numeric_value("\"42\""));
    assert!(!is_plain_numeric_value("'42'"));
    assert!(!is_plain_numeric_value(","));
    assert!(is_plain_numeric_value("42,"));

    let err_clean = sanitize_cli_error_text(
        "failed at C:\\Users\\alice\\secret.yaml and /home/alice/proj\tHF_TOKEN=hf_123456789012345678901234",
    );
    assert!(!err_clean.contains("alice"));
    assert!(!err_clean.contains("hf_1234567890"));
    assert!(err_clean.contains("<path>"));
}
