use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use regex::Regex;
use serde::Serialize;

use super::hostlist::expand_slurm_hostlist_part;
use super::patterns::{SENSITIVE_CLI_FLAG_STEMS, credential_regexes, replace_all_counting};
use super::secrets::{
    is_sensitive, redact_json_value, redact_secret_substrings,
    replace_secret_substrings_with_sorted,
};
use super::*;

#[test]
fn name_heuristic_flags_common_sensitive_names() {
    assert!(is_sensitive_name("API_KEY"));
    assert!(is_sensitive_name("db_password"));
    assert!(is_sensitive_name("MY_TOKEN"));
    assert!(!is_sensitive_name("PATH"));
    assert!(!is_sensitive_name("home_dir"));
}

#[test]
fn secret_source_overrides_benign_name() {
    assert!(is_sensitive("workspace", ValueOrigin::DeclaredSecret));
    assert!(!is_sensitive("workspace", ValueOrigin::Standard));
}

#[test]
fn public_image_ref_accepts_registry_refs_and_rejects_local_or_private_paths() {
    assert!(is_public_image_ref("nvcr.io/nvidia/pytorch:24.01"));
    assert!(is_public_image_ref(&format!(
        "docker://ghcr.io/org/app@sha256:{}",
        "a".repeat(64)
    )));
    assert!(!is_public_image_ref(&format!(
        "docker://ghcr.io/org/app@sha256:{}",
        "a".repeat(63)
    )));
    assert!(!is_public_image_ref("oras://registry/img:v1"));
    assert!(!is_public_image_ref("docker://foo/bar/../baz"));
    assert!(!is_public_image_ref("docker:///abs/path"));
    assert!(!is_public_image_ref("/opt/images/train.sqsh"));
    assert!(!is_public_image_ref("registry.io/img.sif"));
    assert!(!is_public_image_ref("alpine image:latest"));
    assert_eq!(
        redacted_image_placeholder("trainer"),
        "<redacted-image:trainer>"
    );
}

#[test]
fn redact_env_map_uses_name_and_value_match() {
    let mut map = BTreeMap::new();
    map.insert("API_KEY".to_string(), "hunter2".to_string());
    map.insert("MODEL".to_string(), "llama".to_string());
    map.insert("NOTEBOOK".to_string(), "super-secret-value".to_string());
    let mut secret_values = BTreeSet::new();
    secret_values.insert("super-secret-value".to_string());

    let redacted = redact_env_map(&map, &secret_values, false);
    assert_eq!(redacted["API_KEY"], "<redacted>");
    assert_eq!(redacted["MODEL"], "llama");
    assert_eq!(
        redacted["NOTEBOOK"], "<redacted>",
        "value matching a secret must redact regardless of key name"
    );
}

#[test]
fn short_secret_values_are_not_substring_redacted() {
    let mut secret_values = BTreeSet::new();
    secret_values.insert("ab".to_string());
    secret_values.insert("supersecret".to_string());
    // A short secret value would over-redact unrelated text (the "ab" in
    // "cab"), so it is left alone...
    assert_eq!(
        redact_secret_substrings("the cab is here", &secret_values),
        "the cab is here"
    );
    // ...while a sufficiently long secret value is still scrubbed.
    assert_eq!(
        redact_secret_substrings("token=supersecret", &secret_values),
        "token=<redacted>"
    );
}

#[test]
fn only_credential_length_values_of_credential_named_variables_are_hidden_by_value() {
    let vars: BTreeMap<String, String> = [
        // A login node's session variables match the name heuristic but
        // hold everyday words and numbers.
        ("XDG_SESSION_ID", "3"),
        ("XDG_SESSION_TYPE", "tty"),
        ("XDG_SESSION_CLASS", "user"),
        ("CLAUDE_CODE_SESSION_ATTENDED", "1"),
        ("AUTH_MODE", "  basic  "),
        // Credentials are long.
        ("HF_TOKEN", "hf_aBcDeFgHiJkLmNoPqRsTuVwXyZ012345"),
        ("DB_PASSWORD", "s3cret-pw"),
        // Not credential-named: never collected, however long.
        ("MODEL_PATH", "/hkfs/work/models/llama-3-70b"),
        ("EMPTY_TOKEN", "   "),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();

    let collected = name_matched_secret_values(&vars);
    assert_eq!(
        collected,
        BTreeSet::from([
            "hf_aBcDeFgHiJkLmNoPqRsTuVwXyZ012345".to_string(),
            "s3cret-pw".to_string(),
        ])
    );
    // The boundary: eight characters are a credential, seven are not.
    let at = BTreeMap::from([("API_TOKEN".to_string(), "12345678".to_string())]);
    let below = BTreeMap::from([("API_TOKEN".to_string(), "1234567".to_string())]);
    assert_eq!(name_matched_secret_values(&at).len(), 1);
    assert!(name_matched_secret_values(&below).is_empty());
}

#[test]
fn short_secret_values_are_redacted_when_the_entire_value_matches() {
    let mut secret_values = BTreeSet::new();
    secret_values.insert("123".to_string());

    assert_eq!(
        redact_freeform_string("123", &secret_values, false),
        "<redacted>"
    );
    assert_eq!(
        redact_freeform_string("pin=123", &secret_values, false),
        "pin=123",
        "short secrets should not be blind substring-replaced"
    );

    let value = serde_json::json!({
        "services": {
            "app": {
                "command": ["unlock", "123"],
                "note": "abc123"
            }
        }
    });

    let redacted = redacted_json_value(&value, &secret_values, false).expect("redact json");
    assert_eq!(
        redacted["services"]["app"]["command"][1],
        serde_json::Value::String("<redacted>".to_string())
    );
    assert_eq!(
        redacted["services"]["app"]["note"],
        serde_json::Value::String("abc123".to_string())
    );
}

#[test]
fn show_values_disables_redaction() {
    let mut map = BTreeMap::new();
    map.insert("API_KEY".to_string(), "hunter2".to_string());
    let redacted = redact_env_map(&map, &BTreeSet::new(), true);
    assert_eq!(redacted["API_KEY"], "hunter2");
}

#[test]
fn redacted_json_value_replaces_secret_substrings_outside_env() {
    let mut secret_values = BTreeSet::new();
    secret_values.insert("hf-secret-value-123".to_string());
    let value = serde_json::json!({
        "services": {
            "app": {
                "command": ["curl", "Authorization: Bearer hf-secret-value-123"]
            }
        }
    });

    let redacted = redacted_json_value(&value, &secret_values, false).expect("redact json");
    let text = serde_json::to_string(&redacted).expect("json");
    assert!(text.contains("Authorization: Bearer <redacted>"));
    assert!(!text.contains("hf-secret-value-123"));
}

#[test]
fn redacted_yaml_value_redacts_env_pairs_by_name() {
    #[derive(Serialize)]
    struct RuntimeLike {
        environment: Vec<(String, String)>,
    }

    let value = RuntimeLike {
        environment: vec![
            ("API_TOKEN".to_string(), "token-value".to_string()),
            ("MODEL".to_string(), "llama".to_string()),
        ],
    };
    let redacted = redacted_yaml_value(&value, &BTreeSet::new(), false).expect("redact yaml value");

    let text = serde_norway::to_string(&redacted).expect("yaml");
    assert!(text.contains("<redacted>"));
    assert!(!text.contains("token-value"));
    assert!(text.contains("llama"));
}

#[test]
fn publish_redactor_pseudonymizes_hostlists_gpus_and_scrubs_credentials_deterministically() {
    let mut r = PublishRedactor::new();
    assert_eq!(
        r.pseudonymize_nodelist("hkn[0101-0102,0105]"),
        "node-01,node-02,node-03"
    );
    assert_eq!(r.pseudonymize_hostname("hkn0102"), "node-02");
    assert_eq!(r.pseudonymize_gpu_uuid("GPU-1111-aaaa"), "gpu-01");
    assert_eq!(r.pseudonymize_gpu_uuid("MIG-2222-bbbb"), "mig-01");
    assert_eq!(r.pseudonymize_gpu_uuid("GPU-1111-aaaa"), "gpu-01");

    let raw = concat!(
        "#SBATCH --account=hk-project-secret\n",
        "#SBATCH --partition=accelerated-h100\n",
        "#SBATCH --qos=super-qos\n",
        "#SBATCH --mail-user=alice@example.edu\n",
        "export HF_TOKEN=hf_1234567890abcdefghij123456\n",
        "curl -H 'Authorization: Bearer secret-bearer-token-999' http://hkn0101:8000\n",
        "cd /pfs/work7/workspace/scratch/ab1234-study/run\n",
    );
    let (scrubbed, hits) = r.scrub_text(raw, &BTreeSet::new());
    assert!(hits > 0);
    assert!(
        scrubbed.contains("#SBATCH --account=account-01"),
        "{scrubbed}"
    );
    assert!(
        scrubbed.contains("#SBATCH --partition=partition-01"),
        "{scrubbed}"
    );
    assert!(scrubbed.contains("#SBATCH --qos=qos-01"), "{scrubbed}");
    assert!(
        scrubbed.contains("#SBATCH --mail-user=<redacted>"),
        "{scrubbed}"
    );
    assert!(scrubbed.contains("node-01:8000"), "{scrubbed}");
    for forbidden in [
        "hk-project-secret",
        "accelerated-h100",
        "super-qos",
        "alice@example.edu",
        "hf_1234567890abcdefghij123456",
        "secret-bearer-token-999",
        "hkn0101",
        "ab1234-study",
    ] {
        assert!(
            !scrubbed.contains(forbidden),
            "scrubbed text leaked '{forbidden}': {scrubbed}"
        );
    }
    let summary = r.summary();
    assert_eq!(summary.hostnames_pseudonymized, 3);
    assert_eq!(summary.gpu_uuids_pseudonymized, 2);
    assert_eq!(summary.identifiers_pseudonymized.get("account"), Some(&1));
    let summary_json = serde_json::to_string(&summary).expect("serialize summary");
    assert!(!summary_json.contains("hkn0101"));
    assert!(!summary_json.contains("hk-project-secret"));
}

#[test]
fn publish_redactor_scrubs_cli_tokens_quoted_secrets_hpc_paths_and_avoids_subword_or_collision_corruption()
 {
    let mut r = PublishRedactor::new();
    r.pseudonymize_identifier(RedactKind::User, "batch");
    // First real node is literally named "node-01", second is "hkn02".
    let p_first = r.pseudonymize_hostname("node-01");
    let p_second = r.pseudonymize_hostname("hkn02");
    assert_ne!(p_first, p_second, "pseudonyms must never collide");
    assert_ne!(
        p_first, "node-01",
        "pseudonym must not collide with raw hostname"
    );

    let raw = concat!(
        "#SBATCH --reservation=maint-res-42\n",
        "#SBATCH --chdir=/lustre/project/ab1234/run\n",
        "#SBATCH --nodelist=hkn02\n",
        "jupyter lab --ServerApp.token=super-jupyter-tok --password 'my secret pass'\n",
        "export SESSION_COOKIE=cookie-val-999\n",
        "export MINIO_ACCESS_KEY=minio-key-888\n",
        "db_password=\"pass with spaces\"\n",
        "echo sbatch batch-worker batch /hkfs/work/workspace/scratch/u1234/data\n",
    );
    let (scrubbed, hits) = r.scrub_text(raw, &BTreeSet::new());
    assert!(hits > 0);
    for forbidden in [
        "maint-res-42",
        "ab1234",
        "hkn02",
        "super-jupyter-tok",
        "my secret pass",
        "cookie-val-999",
        "minio-key-888",
        "pass with spaces",
        "u1234",
    ] {
        assert!(
            !scrubbed.contains(forbidden),
            "leaked '{forbidden}' in:\n{scrubbed}"
        );
    }
    // Single-pass token boundary replacement must preserve `sbatch` and `batch-worker`
    // while still pseudonymizing standalone `batch`.
    assert!(
        scrubbed.contains("echo sbatch batch-worker user-01 "),
        "{scrubbed}"
    );
}

#[test]
fn aliases_skip_every_reserved_raw_name_so_scrubbing_an_alias_never_remaps_it() {
    // A sealed bundle exported again: its raw names are earlier aliases.
    let mut r = PublishRedactor::new();
    for raw in ["node-01", "node-02", "gpu-01", "gpu-02", "account-01"] {
        r.reserve_raw_name(raw);
    }
    let hosts = [
        r.pseudonymize_hostname("node-01"),
        r.pseudonymize_hostname("node-02"),
    ];
    let gpus = [
        r.pseudonymize_gpu_uuid("gpu-01"),
        r.pseudonymize_gpu_uuid("gpu-02"),
    ];
    let account = r.pseudonymize_identifier(RedactKind::Account, "account-01");
    assert_eq!(hosts, ["node-03".to_string(), "node-04".to_string()]);
    assert_eq!(gpus, ["gpu-03".to_string(), "gpu-04".to_string()]);
    assert_eq!(account, "account-02");
    // No alias equals any raw name, so the free-text scrub leaves every
    // alias alone while it still maps the raw names in free text.
    for alias in hosts.iter().chain(&gpus).chain([&account]) {
        assert_eq!(r.scrub_text(alias, &BTreeSet::new()).0, *alias);
    }
    assert_eq!(
        r.scrub_text("node-01 node-02 gpu-02", &BTreeSet::new()).0,
        "node-03 node-04 gpu-04"
    );
    assert_eq!(
        r.summary().identifiers_pseudonymized.get("account"),
        Some(&1)
    );
}

#[test]
fn gpu_aliases_never_equal_a_hostname_that_looks_like_a_gpu_alias() {
    // GPU nodes named `gpu-01`/`gpu-02` must not share text with the GPU
    // UUID aliases, or scrubbing a GPU row would turn a device into a host.
    let mut r = PublishRedactor::new();
    for raw in ["gpu-01", "gpu-02", "GPU-aaaa-1111", "GPU-bbbb-2222"] {
        r.reserve_raw_name(raw);
    }
    let uuid = r.pseudonymize_gpu_uuid("GPU-aaaa-1111");
    let host = r.pseudonymize_hostname("gpu-01");
    assert_eq!(uuid, "gpu-03");
    assert_eq!(host, "node-01");
    assert_eq!(r.scrub_text(&uuid, &BTreeSet::new()).0, uuid);
}

#[test]
fn sbatch_values_rewritten_in_one_scrub_are_not_rewritten_again() {
    // `cn05` gets alias `node-01` before a later directive names a real host
    // called `node-01`; the first directive must keep its alias.
    let mut r = PublishRedactor::new();
    let (scrubbed, _) = r.scrub_text(
        "#SBATCH --nodelist=cn05\n#SBATCH --exclude=node-01\nssh node-01\n",
        &BTreeSet::new(),
    );
    assert_eq!(
        scrubbed,
        "#SBATCH --nodelist=node-01\n#SBATCH --exclude=node-02\nssh node-02\n"
    );
}

#[test]
fn publish_redactor_redacts_short_exact_secrets_and_never_corrupts_placeholder() {
    let mut r = PublishRedactor::new();
    let secrets = BTreeSet::from([
        "123".to_string(),
        "supersecret".to_string(),
        "redacted".to_string(),
        "acted".to_string(),
        REDACTED_PLACEHOLDER.to_string(),
    ]);

    // Exact 1..3 char secret matches on whole strings.
    assert_eq!(r.scrub_text("123", &secrets), ("<redacted>".to_string(), 1));
    assert_eq!(
        r.scrub_text("pin=123", &secrets),
        ("pin=123".to_string(), 0),
        "short secrets must not blindly substring-redact freeform text"
    );
    // Single-pass replacement never turns `<redacted>` into `<<redacted>>`
    // even when `"redacted"` or `"acted"` is in `known_secrets`.
    let (scrubbed, hits) = r.scrub_text("a=supersecret b=redacted c=<redacted>", &secrets);
    assert_eq!(scrubbed, "a=<redacted> b=<redacted> c=<redacted>");
    assert_eq!(hits, 2);

    // Idempotent on already-redacted output.
    let (again, again_hits) = r.scrub_text(&scrubbed, &secrets);
    assert_eq!(again, scrubbed);
    assert_eq!(again_hits, 0);
}

#[test]
fn redact_value_and_env_map_scrub_embedded_secrets_in_ordinary_vars() {
    let secret_values = BTreeSet::from(["db-pass-9876".to_string(), "pin".to_string()]);
    let dsn = "postgres://u:db-pass-9876@db/prod";

    assert_eq!(
        redact_value(
            "DATABASE_URL",
            dsn,
            ValueOrigin::Standard,
            &secret_values,
            false
        ),
        "postgres://u:<redacted>@db/prod"
    );
    assert_eq!(
        redact_value(
            "DATABASE_URL",
            dsn,
            ValueOrigin::Standard,
            &secret_values,
            true
        ),
        dsn
    );
    // Short secrets still redact on exact match without over-redacting substrings.
    assert_eq!(
        redact_value("CODE", "pin", ValueOrigin::Standard, &secret_values, false),
        "<redacted>"
    );
    assert_eq!(
        redact_value(
            "NOTE",
            "spinner",
            ValueOrigin::Standard,
            &secret_values,
            false
        ),
        "spinner"
    );

    let map = BTreeMap::from([
        ("DATABASE_URL".to_string(), dsn.to_string()),
        ("MODEL".to_string(), "llama".to_string()),
    ]);
    let redacted_map = redact_env_map(&map, &secret_values, false);
    assert_eq!(
        redacted_map["DATABASE_URL"],
        "postgres://u:<redacted>@db/prod"
    );
    assert_eq!(redacted_map["MODEL"], "llama");
}

#[test]
fn publish_redactor_scrubs_escaped_quoted_env_assignments_and_quoted_cli_flags() {
    let mut r = PublishRedactor::new();
    let raw = concat!(
        "export DB_PASSWORD='p'\\''ass-frag' OTHER='keep'\n",
        "export API_SECRET='a'\"'\"'b-secret' TAIL='ok'\n",
        "DB_PASSWORD=\"foo\\\"bar-frag\" NEXT=\"ok\"\n",
        "env 'DB_PASSWORD=p'\\''ass-env2' \"AUTH_TOKEN=hdr\\\"val-env2\"\n",
        "tool --api-key=\"secret123\" --access-key='secret456'\n",
        "tool --api-key=\"foo\\\"bar-cli\" --access-key='p'\\''ass-cli'\n",
        "tool '--api-key=quoted secret'\\''s tail-cli'\n",
        "tool --bearer-token=bearer-eq-1 --bearer_token \"bearer sp\\\"2\" --bearer-token='bearer'\\''3'\n",
    );
    let (scrubbed, hits) = r.scrub_text(raw, &BTreeSet::new());
    assert!(hits > 0);
    for forbidden in [
        "ass-frag",
        "b-secret",
        "foo",
        "bar-frag",
        "ass-env2",
        "hdr",
        "val-env2",
        "secret123",
        "secret456",
        "bar-cli",
        "ass-cli",
        "quoted secret",
        "tail-cli",
        "bearer-eq-1",
        "bearer sp",
        "bearer'\\''3",
    ] {
        assert!(
            !scrubbed.contains(forbidden),
            "leaked '{forbidden}' in:\n{scrubbed}"
        );
    }
    assert!(scrubbed.contains("OTHER='keep'"), "{scrubbed}");
    assert!(scrubbed.contains("TAIL='ok'"), "{scrubbed}");
    assert!(scrubbed.contains("NEXT=\"ok\""), "{scrubbed}");
    assert!(
        scrubbed.contains("env 'DB_PASSWORD=<redacted>' \"AUTH_TOKEN=<redacted>\""),
        "{scrubbed}"
    );
    assert!(
        scrubbed.contains("tool --api-key=<redacted> --access-key=<redacted>"),
        "{scrubbed}"
    );
    assert!(
        scrubbed.contains("tool '--api-key=<redacted>'"),
        "{scrubbed}"
    );
    assert!(
        scrubbed.contains(
            "tool --bearer-token=<redacted> --bearer_token <redacted> --bearer-token=<redacted>"
        ),
        "{scrubbed}"
    );
}

#[test]
fn publish_redactor_fast_paths_numeric_and_rfc3339_while_redacting_matching_secrets_and_invalidating_caches()
 {
    let mut r = PublishRedactor::new();
    r.pseudonymize_hostname("hkn0101");
    r.register_sensitive_path_root(Path::new("/scratch/alice/project"));

    let empty = BTreeSet::new();
    assert_eq!(r.scrub_text("85.42", &empty), ("85.42".to_string(), 0));
    assert_eq!(
        r.scrub_text("2026-12-10T01:50:18Z", &empty),
        ("2026-12-10T01:50:18Z".to_string(), 0)
    );
    assert_eq!(
        r.scrub_text("2026-12-10T01:50:18.123+00:00", &empty),
        ("2026-12-10T01:50:18.123+00:00".to_string(), 0)
    );

    // Numeric secrets (exact or substring) must still be redacted.
    let numeric_secrets = BTreeSet::from(["42".to_string(), "123456".to_string()]);
    assert_eq!(
        r.scrub_text("42", &numeric_secrets),
        ("<redacted>".to_string(), 1)
    );
    assert_eq!(
        r.scrub_text("9912345600", &numeric_secrets),
        ("99<redacted>00".to_string(), 1)
    );

    // Registering new roots and hostnames after earlier scrubs invalidates cached tables.
    r.pseudonymize_hostname("hkn0202");
    r.register_sensitive_path_root(Path::new("/scratch/alice/project/sub"));
    let (scrubbed, hits) = r.scrub_text("host=hkn0202 dir=/scratch/alice/project/sub/out", &empty);
    assert_eq!(hits, 2);
    assert_eq!(scrubbed, "host=node-02 dir=<redacted-path>/out");
}

#[test]
fn name_matched_secret_values_registers_trimmed_and_multiline_secret_lines() {
    let pem = "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcw\nshort\n-----END PRIVATE KEY-----\n";
    let vars = BTreeMap::from([
        (
            "API_TOKEN".to_string(),
            "  trimmed-secret-value\n".to_string(),
        ),
        ("SSH_PRIVATE_KEY".to_string(), pem.to_string()),
    ]);

    let secrets = name_matched_secret_values(&vars);
    assert!(secrets.contains("  trimmed-secret-value\n"));
    assert!(secrets.contains("trimmed-secret-value"));
    assert!(secrets.contains("MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcw"));
    assert!(
        !secrets.contains("short"),
        "short lines under threshold must not be registered"
    );

    let scrubbed = redact_freeform_string(
        "leaked trimmed-secret-value and MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcw",
        &secrets,
        false,
    );
    assert_eq!(scrubbed, "leaked <redacted> and <redacted>");
}

#[test]
fn url_credential_scrubbing_handles_empty_username_urls() {
    let mut r = PublishRedactor::new();
    let (scrubbed, hits) = r.scrub_text(
        "connect redis://:s3cret@cache:6379 and postgres://user:pw@db:5432/app",
        &BTreeSet::new(),
    );
    assert_eq!(hits, 2);
    assert_eq!(
        scrubbed,
        "connect redis://:<redacted>@cache:6379 and postgres://user:<redacted>@db:5432/app"
    );
}

#[test]
fn expand_slurm_hostlist_handles_multiple_bracket_groups_and_caps_huge_ranges() {
    assert_eq!(
        expand_slurm_hostlist("rack[1-2]node[1-4]"),
        vec![
            "rack1node1",
            "rack1node2",
            "rack1node3",
            "rack1node4",
            "rack2node1",
            "rack2node2",
            "rack2node3",
            "rack2node4",
        ]
    );
    assert_eq!(
        expand_slurm_hostlist("rack[1-2]node[01-02],solo"),
        vec![
            "rack1node01",
            "rack1node02",
            "rack2node01",
            "rack2node02",
            "solo"
        ]
    );
    // Huge Cartesian range must not OOM; it falls back cleanly to the raw token.
    let huge = expand_slurm_hostlist("rack[1-1000]node[1-1000]");
    assert_eq!(huge, vec!["rack[1-1000]node[1-1000]"]);
}

#[test]
fn overlapping_secret_substrings_merge_without_leaving_unredacted_tail() {
    let secrets = BTreeSet::from(["abcdef".to_string(), "cdefgh12345".to_string()]);
    let scrubbed = redact_freeform_string("prefix-abcdefgh12345-suffix", &secrets, false);
    assert_eq!(scrubbed, "prefix-<redacted>-suffix");
    assert!(!scrubbed.contains("gh12345"));
}

#[test]
fn structured_json_and_yaml_redaction_scrubs_sensitive_scalars_and_sequence_items() {
    let mut json_val = serde_json::json!({
        "password": 12345678,
        "auth_enabled": true,
        "tokens": ["abc", 999999, false],
        "services": {
            "auth": {
                "image": "my-auth:1.0",
                "cpus": 4
            }
        }
    });
    redact_json_value(&mut json_val, &BTreeSet::new(), false);
    assert_eq!(json_val["password"], "<redacted>");
    assert_eq!(json_val["auth_enabled"], "<redacted>");
    assert_eq!(
        json_val["tokens"],
        serde_json::json!(["<redacted>", "<redacted>", "<redacted>"])
    );
    // Mapping children keep their own keys so a service named `auth` is not wiped out.
    assert_eq!(json_val["services"]["auth"]["image"], "my-auth:1.0");
    assert_eq!(json_val["services"]["auth"]["cpus"], 4);

    let mut yaml_val: serde_norway::Value = serde_norway::from_str(
        "password: 12345678\nauth_enabled: true\ntokens:\n  - abc\n  - 999999\nservices:\n  auth:\n    image: my-auth:1.0\n",
    )
    .expect("parse yaml");
    redact_yaml_value(&mut yaml_val, &BTreeSet::new(), false);
    assert_eq!(yaml_val["password"].as_str(), Some("<redacted>"));
    assert_eq!(yaml_val["auth_enabled"].as_str(), Some("<redacted>"));
    assert_eq!(yaml_val["tokens"][0].as_str(), Some("<redacted>"));
    assert_eq!(yaml_val["tokens"][1].as_str(), Some("<redacted>"));
    assert_eq!(
        yaml_val["services"]["auth"]["image"].as_str(),
        Some("my-auth:1.0")
    );
}

#[test]
fn json_yaml_env_pairs_tagged_yaml_and_show_values_edge_cases() {
    let secrets = BTreeSet::from(["mysecret123".to_string()]);
    assert_eq!(
        redact_freeform_string("mysecret123", &secrets, true),
        "mysecret123"
    );

    let mut unchanged_json = serde_json::json!({ "password": "visible" });
    redact_json_value(&mut unchanged_json, &secrets, true);
    assert_eq!(unchanged_json["password"], "visible");

    let mut env_json = serde_json::json!({
        "environment": [
            "not-a-pair",
            [123, "non-string-key"],
            ["API_TOKEN", 987654],
            ["PLAIN", null]
        ]
    });
    redact_json_value(&mut env_json, &secrets, false);
    assert_eq!(env_json["environment"][2][1], "<redacted>");
    assert!(env_json["environment"][3][1].is_null());

    let mut env_yaml: serde_norway::Value = serde_norway::from_str(
        "environment:\n  - not-a-pair\n  - [123, non-string-key]\n  - [API_TOKEN, 987654]\n  - [PLAIN, null]\ntagged_secret: !custom mysecret123\n",
    )
    .expect("parse yaml");
    redact_yaml_value(&mut env_yaml, &secrets, false);
    assert_eq!(env_yaml["environment"][2][1].as_str(), Some("<redacted>"));
    assert!(env_yaml["environment"][3][1].is_null());
    if let serde_norway::Value::Tagged(tagged) = &env_yaml["tagged_secret"] {
        assert_eq!(tagged.value.as_str(), Some("<redacted>"));
    } else {
        panic!("expected tagged yaml value");
    }

    // Protected `<redacted-path>` placeholders, unrelated `<tags>`, and empty secret entries.
    let replaced = replace_secret_substrings_with_sorted(
        "path=<redacted-path> <tag> secretval",
        &["", "path", "secretval"],
    )
    .expect("substring replacement");
    assert_eq!(replaced.0, "<redacted>=<redacted-path> <tag> <redacted>");
}

#[test]
fn redactor_empty_inputs_hostlist_edge_cases_and_inline_cli_flags() {
    let mut redactor = PublishRedactor::new();
    redactor.register_sensitive_path_root(Path::new("relative/dir"));
    redactor.register_sensitive_path_root(Path::new("/a"));
    redactor.register_sensitive_path_root(Path::new("/tmp"));
    redactor.reserve_raw_nodelist("   ");
    assert_eq!(redactor.pseudonymize_hostname("   "), "");
    assert_eq!(redactor.pseudonymize_nodelist("   "), "");
    assert_eq!(redactor.pseudonymize_nodelist(","), "node-01");
    assert_eq!(redactor.pseudonymize_gpu_uuid("   "), "");
    assert_eq!(
        redactor.pseudonymize_identifier(RedactKind::User, "   "),
        ""
    );

    // Hostlist expansion edge cases (caps, unclosed/nested brackets, empty segments, suffix overflow).
    let mut out = Vec::new();
    assert!(!expand_slurm_hostlist_part("node01", 0, &mut out));
    assert!(!expand_slurm_hostlist_part("node[01", 0, &mut out));
    assert!(expand_slurm_hostlist_part("node[01", 4, &mut out));
    assert_eq!(out, vec!["node[01"]);

    out.clear();
    assert!(!expand_slurm_hostlist_part("node[[01]]", 0, &mut out));
    assert!(expand_slurm_hostlist_part("node[[01]]", 4, &mut out));
    assert_eq!(out, vec!["node[[01]]"]);

    out.clear();
    assert!(expand_slurm_hostlist_part("node[,01]", 4, &mut out));
    assert_eq!(out, vec!["node01"]);

    out.clear();
    assert!(!expand_slurm_hostlist_part("node[01-10]", 3, &mut out));
    assert!(!expand_slurm_hostlist_part("node[a,b,c]", 2, &mut out));

    out.clear();
    assert!(!expand_slurm_hostlist_part("node[]", 0, &mut out));
    assert!(expand_slurm_hostlist_part("node[]", 4, &mut out));
    assert_eq!(out, vec!["node[]"]);

    out.clear();
    assert!(!expand_slurm_hostlist_part("node[1][1-5]", 2, &mut out));

    // Inline `--flag=value` extraction with quotes, short-value skip, and redacted placeholder skip.
    let extracted = extract_command_secret_values(&[
        "--api-key='my-super-secret'".to_string(),
        "--token=abc".to_string(),
        "--password=<redacted>".to_string(),
        "--plain=ignored-value".to_string(),
    ]);
    assert_eq!(extracted, vec!["my-super-secret".to_string()]);
}

#[test]
fn sensitive_cli_flags_and_env_needles_stay_in_parity_with_scrubbing_regexes() {
    let empty = BTreeSet::new();
    for parts in SENSITIVE_CLI_FLAG_STEMS {
        let forms: Vec<String> = if parts.len() == 1 {
            vec![parts[0].to_string()]
        } else {
            vec![parts.join("-"), parts.join("_"), parts.join("")]
        };
        for form in forms {
            for flag in [
                format!("--{form}"),
                format!("--ServerApp.{form}"),
                format!("--{}", form.to_ascii_uppercase()),
            ] {
                assert!(
                    is_sensitive_cli_flag(&flag),
                    "expected is_sensitive_cli_flag to accept {flag}"
                );
                let secret = "super-secret-value-123";
                assert_eq!(
                    extract_command_secret_values(&[flag.clone(), secret.to_string()]),
                    vec![secret.to_string()],
                    "space-separated extraction failed for {flag}"
                );
                assert_eq!(
                    extract_command_secret_values(&[format!("{flag}={secret}")]),
                    vec![secret.to_string()],
                    "equals-separated extraction failed for {flag}"
                );

                let mut redactor = PublishRedactor::new();
                let (space_scrubbed, space_hits) =
                    redactor.scrub_text(&format!("cmd {flag} {secret}"), &empty);
                assert!(
                    space_hits > 0
                        && !space_scrubbed.contains(secret)
                        && space_scrubbed.contains("<redacted>"),
                    "regex scrubbing missed space-separated {flag}: {space_scrubbed}"
                );
                let (eq_scrubbed, eq_hits) =
                    redactor.scrub_text(&format!("cmd {flag}={secret}"), &empty);
                assert!(
                    eq_hits > 0
                        && !eq_scrubbed.contains(secret)
                        && eq_scrubbed.contains("<redacted>"),
                    "regex scrubbing missed equals-separated {flag}: {eq_scrubbed}"
                );
            }
        }
    }

    for non_sensitive in [
        "-token",
        "--api--key",
        "--api-_key",
        "--token-count",
        "--model-name",
        "--plain-flag",
    ] {
        assert!(
            !is_sensitive_cli_flag(non_sensitive),
            "unexpectedly flagged {non_sensitive}"
        );
        let value = "harmless-arg-value";
        let mut redactor = PublishRedactor::new();
        let (scrubbed, hits) = redactor.scrub_text(&format!("cmd {non_sensitive} {value}"), &empty);
        assert!(
            hits == 0 && scrubbed.contains(value),
            "cli flag scrubbing over-redacted {non_sensitive}: {scrubbed}"
        );
        let eq_sample = format!("cmd {non_sensitive}={value}");
        assert!(
            credential_regexes()
                .iter()
                .filter(|rule| rule.name == "cli_credential_flag_scrubbing")
                .all(|rule| !rule.regex.is_match(&eq_sample)),
            "cli_credential_flag_scrubbing over-matched {eq_sample}"
        );
    }

    // Every needle exported from `domain::SENSITIVE_NAME_NEEDLES` must be
    // scrubbed in env assignments by `PublishRedactor`.
    for needle in crate::domain::SENSITIVE_NAME_NEEDLES {
        let secret = "literal-secret-payload-999";
        let mut redactor = PublishRedactor::new();
        let (scrubbed, hits) = redactor.scrub_text(&format!("MY_{needle}={secret}"), &empty);
        assert!(
            hits > 0 && !scrubbed.contains(secret) && scrubbed.contains("<redacted>"),
            "env scrubbing missed needle {needle}: {scrubbed}"
        );
    }
}

#[test]
fn replace_all_counting_performs_single_pass_expansion_and_counts_matches() {
    let re = Regex::new(r"(key=)(\w+)").expect("test regex");
    assert_eq!(replace_all_counting(&re, "no matches here", "$1<x>"), None);
    assert_eq!(
        replace_all_counting(&re, "key=alpha and key=beta", "${1}<redacted>"),
        Some(("key=<redacted> and key=<redacted>".to_string(), 2))
    );

    let literal_re = Regex::new(r"\bSECRET\b").expect("literal regex");
    assert_eq!(
        replace_all_counting(&literal_re, "SECRET once, SECRET twice", "<redacted>"),
        Some(("<redacted> once, <redacted> twice".to_string(), 2))
    );
}
