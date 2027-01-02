use std::ffi::OsString;
use std::path::Path;

use ssh_key::{LineEnding, PrivateKey, private::Ed25519Keypair};

use super::*;

#[cfg(unix)]
fn write_executable_script(path: &Path, body: &str) {
    crate::platform::write_test_script(path, body);
}

fn write_dummy_key(path: &Path, contents: &str) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create key dir");
    }
    fs::write(path, contents).expect("write key");
}

fn write_real_ed25519_keypair(
    dir: &Path,
    name: &str,
    seed: [u8; 32],
) -> (PathBuf, PathBuf, String) {
    let kp = Ed25519Keypair::from_seed(&seed);
    let priv_key = PrivateKey::new(kp.into(), "tester@cluster.example").expect("private key");
    let priv_path = dir.join(name);
    let pub_path = dir.join(format!("{name}.pub"));
    let pub_line = priv_key.public_key().to_openssh().expect("openssh pub");
    fs::write(
        &priv_path,
        priv_key.to_openssh(LineEnding::LF).expect("openssh priv"),
    )
    .expect("write priv");
    fs::write(&pub_path, format!("{pub_line}\n")).expect("write pub");
    (priv_path, pub_path, pub_line)
}

#[cfg(unix)]
#[test]
fn signing_key_discovery_follows_documented_precedence_and_agent_fallthrough() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let home = tmp.path().join("home");
    let bin_dir = tmp.path().join("bin");
    let cwd = tmp.path().join("repo");
    fs::create_dir_all(&home).expect("home");
    fs::create_dir_all(&bin_dir).expect("bin");
    fs::create_dir_all(&cwd).expect("cwd");

    let flag_key = tmp.path().join("flag_key");
    let env_key = tmp.path().join("env_key");
    let settings_key = tmp.path().join("settings_key");
    let git_key = home.join(".ssh/git_signing_key");
    let default_key = home.join(".ssh/id_ed25519");
    for key in [&flag_key, &env_key, &settings_key, &git_key, &default_key] {
        write_dummy_key(key, "dummy-key\n");
    }

    let git_mode_file = tmp.path().join("git_mode");
    let agent_keys_file = tmp.path().join("agent_keys");

    // Fake `git` supporting `gpg.format` and `user.signingkey` controlled by `git_mode_file`.
    write_executable_script(
        &bin_dir.join("git"),
        &format!(
            r#"#!/bin/sh
mode="$(cat '{}' 2>/dev/null || echo off)"
if [ "$3" = "config" ] && [ "$4" = "gpg.format" ]; then
  case "$mode" in
file|inline) echo "ssh"; exit 0 ;;
openpgp) echo "openpgp"; exit 0 ;;
*) exit 1 ;;
  esac
fi
if [ "$3" = "config" ] && [ "$4" = "user.signingkey" ]; then
  case "$mode" in
file) echo "~/.ssh/git_signing_key"; exit 0 ;;
inline) echo "key::ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIGitInlineKey tester@git"; exit 0 ;;
*) exit 1 ;;
  esac
fi
exit 1
"#,
            git_mode_file.display()
        ),
    );

    // Fake `ssh-add -L` controlled by `agent_keys_file`.
    write_executable_script(
        &bin_dir.join("ssh-add"),
        &format!(
            r#"#!/bin/sh
if [ "$1" = "-L" ] && [ -f '{}' ]; then
  cat '{}'
  exit 0
fi
exit 1
"#,
            agent_keys_file.display(),
            agent_keys_file.display()
        ),
    );

    let orig_path = env::var_os("PATH").unwrap_or_default();
    let mut combined_path = OsString::from(bin_dir.as_os_str());
    combined_path.push(":");
    combined_path.push(&orig_path);

    let make_env = |signing_key_env: Option<String>| DiscoveryEnv {
        signing_key_env,
        home: Some(home.clone()),
        path_override: Some(combined_path.as_os_str()),
    };

    // Seed all lower-priority layers simultaneously.
    fs::write(&git_mode_file, "file").expect("git mode");
    fs::write(
        &agent_keys_file,
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAgentSingleKey tester@agent\n",
    )
    .expect("agent single");

    // 1. Explicit `--sign-key` beats env, settings, git, agent, and default.
    let with_env = make_env(Some(env_key.to_string_lossy().into_owned()));
    assert_eq!(
        discover_signing_key_in_env(
            Some(&flag_key),
            Some(settings_key.to_str().unwrap()),
            &cwd,
            &with_env,
        )
        .expect("flag precedence"),
        SigningKeySource::KeyPath(flag_key.clone())
    );

    // 2. `HPC_COMPOSE_SIGNING_KEY` beats settings, git, agent, and default.
    assert_eq!(
        discover_signing_key_in_env(None, Some(settings_key.to_str().unwrap()), &cwd, &with_env,)
            .expect("env precedence"),
        SigningKeySource::KeyPath(env_key.clone())
    );

    // 3. `HPC_COMPOSE_SIGNING_KEY=auto` falls through to settings `trust.signing_key`.
    let auto_env = make_env(Some("auto".to_string()));
    assert_eq!(
        discover_signing_key_in_env(None, Some(settings_key.to_str().unwrap()), &cwd, &auto_env,)
            .expect("settings precedence"),
        SigningKeySource::KeyPath(settings_key.clone())
    );

    // 4. Settings `"auto"` (or None) falls through to `git config` (`gpg.format = ssh` + tilde expansion).
    let no_env = make_env(None);
    assert_eq!(
        discover_signing_key_in_env(None, Some("auto"), &cwd, &no_env)
            .expect("git file key precedence"),
        SigningKeySource::KeyPath(git_key.clone())
    );

    // 4b. `git config user.signingkey` with `key::` inline public key returns AgentPublicKey.
    fs::write(&git_mode_file, "inline").expect("git inline mode");
    assert_eq!(
        discover_signing_key_in_env(None, None, &cwd, &no_env).expect("git inline key"),
        SigningKeySource::AgentPublicKey(
            "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIGitInlineKey tester@git".to_string()
        )
    );

    // 5. Non-ssh `gpg.format` ignores git and falls through to single unambiguous ssh-agent key.
    fs::write(&git_mode_file, "openpgp").expect("git openpgp mode");
    assert_eq!(
        discover_signing_key_in_env(None, None, &cwd, &no_env).expect("single agent key"),
        SigningKeySource::AgentPublicKey(
            "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAgentSingleKey tester@agent".to_string()
        )
    );

    // 6. Ambiguous ssh-agent (2 keys) MUST fall through to `~/.ssh/id_ed25519`.
    fs::write(
        &agent_keys_file,
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAgentKeyOne one@agent\nssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAgentKeyTwo two@agent\n",
    )
    .expect("agent ambiguous");
    assert_eq!(
        discover_signing_key_in_env(None, None, &cwd, &no_env)
            .expect("ambiguous agent falls through"),
        SigningKeySource::KeyPath(default_key.clone())
    );

    // 7. Empty ssh-agent and missing `~/.ssh/id_ed25519` returns a clear error.
    fs::write(&agent_keys_file, "# comment only\n\n").expect("empty agent");
    fs::remove_file(&default_key).expect("remove default key");
    let err = discover_signing_key_in_env(None, None, &cwd, &no_env).expect_err("no key");
    assert!(
        err.to_string().contains("no SSH signing key found"),
        "unexpected error: {err}"
    );

    // 8. Live `discover_signing_key` entrypoint honors explicit flag without mutating PATH/HOME.
    assert_eq!(
        discover_signing_key(Some(&flag_key), None, &cwd).expect("live flag"),
        SigningKeySource::KeyPath(flag_key)
    );
}

#[cfg(unix)]
#[test]
fn sign_file_with_ssh_keygen_invokes_binary_with_expected_flags_and_parses_sshsig() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (priv_path, pub_path, pub_line) =
        write_real_ed25519_keypair(tmp.path(), "id_ed25519", [7u8; 32]);
    let subject = tmp.path().join("artifact.tar.gz");
    fs::write(&subject, b"payload bytes for ssh-keygen fallback test").expect("write subject");

    // Pre-generate a real valid SSHSIG PEM using pure-Rust signing so the
    // fake `ssh-keygen` script writes a genuine parseable signature file.
    let reference = sign_file(
        SignatureNamespace::TarballV1,
        &subject,
        &SigningKeySource::KeyPath(priv_path),
        "unused",
    )
    .expect("generate reference sshsig");
    let fixture_sig = tmp.path().join("fixture.sshsig");
    fs::write(&fixture_sig, &reference.pem).expect("write fixture sig");

    let argv_log = tmp.path().join("ssh_keygen_argv.log");
    let fake_ssh_keygen = tmp.path().join("fake-ssh-keygen");
    write_executable_script(
        &fake_ssh_keygen,
        &format!(
            r#"#!/bin/sh
set -eu
printf 'ASKPASS=%s\nARGS=%s\n' "${{SSH_ASKPASS_REQUIRE:-}}" "$*" >> '{}'
last=""
for arg in "$@"; do
  last="$arg"
done
cp '{}' "${{last}}.sig"
"#,
            argv_log.display(),
            fixture_sig.display()
        ),
    );

    // 1. Agent public-key signing passes `-U`, writes temp `agent.pub`, and parses PEM.
    let agent_signed = sign_file(
        SignatureNamespace::TarballV1,
        &subject,
        &SigningKeySource::AgentPublicKey(pub_line),
        fake_ssh_keygen.to_str().unwrap(),
    )
    .expect("agent ssh-keygen sign");
    assert_eq!(agent_signed.key_fingerprint, reference.key_fingerprint);
    assert_eq!(agent_signed.short_key_id, reference.short_key_id);
    assert_eq!(agent_signed.namespace, SignatureNamespace::TarballV1);

    // 2. `.pub` file KeyPath delegates via ssh-keygen `-U` (pure-Rust skips `.pub`).
    let pub_signed = sign_file(
        SignatureNamespace::TarballV1,
        &subject,
        &SigningKeySource::KeyPath(pub_path.clone()),
        fake_ssh_keygen.to_str().unwrap(),
    )
    .expect("pub file ssh-keygen sign");
    assert_eq!(pub_signed.key_fingerprint, reference.key_fingerprint);

    // 3. Encrypted private key header triggers `sign_file_with_ssh_keygen` WITHOUT `-U`.
    let fake_encrypted_key = tmp.path().join("encrypted_key");
    fs::write(
        &fake_encrypted_key,
        "-----BEGIN OPENSSH PRIVATE KEY-----\nnot-an-unencrypted-key\n-----END OPENSSH PRIVATE KEY-----\n",
    )
    .expect("write fake encrypted key");
    let enc_signed = sign_file(
        SignatureNamespace::TarballV1,
        &subject,
        &SigningKeySource::KeyPath(fake_encrypted_key),
        fake_ssh_keygen.to_str().unwrap(),
    )
    .expect("encrypted key ssh-keygen sign");
    assert_eq!(enc_signed.key_fingerprint, reference.key_fingerprint);

    let log = fs::read_to_string(&argv_log).expect("read argv log");
    let arg_lines: Vec<&str> = log.lines().collect();
    assert_eq!(
        arg_lines.len(),
        6,
        "expected 3 invocations (ASKPASS + ARGS each):\n{log}"
    );
    assert_eq!(arg_lines[0], "ASKPASS=never");
    assert!(
        arg_lines[1].contains("-Y sign -n hpc-compose:tarball:v1 -f ")
            && arg_lines[1].contains("agent.pub -U "),
        "agent invocation missing -U or namespace: {}",
        arg_lines[1]
    );
    assert_eq!(arg_lines[2], "ASKPASS=never");
    assert!(
        arg_lines[3].contains("-U "),
        ".pub key path must pass -U: {}",
        arg_lines[3]
    );
    assert_eq!(arg_lines[4], "ASKPASS=never");
    assert!(
        !arg_lines[5].contains(" -U "),
        "encrypted private key path must not pass -U: {}",
        arg_lines[5]
    );

    // 4. Non-zero `ssh-keygen` failure surfaces stderr and actionable remediation.
    let failing_keygen = tmp.path().join("failing-ssh-keygen");
    write_executable_script(
        &failing_keygen,
        "#!/bin/sh\necho 'agent refused operation' >&2\nexit 2\n",
    );
    let err = sign_file(
        SignatureNamespace::TarballV1,
        &subject,
        &SigningKeySource::KeyPath(pub_path),
        failing_keygen.to_str().unwrap(),
    )
    .expect_err("failing ssh-keygen must error");
    assert!(
        err.to_string().contains("agent refused operation")
            && err.to_string().contains("ssh-keygen -Y sign failed"),
        "unexpected failure message: {err}"
    );
}

#[test]
fn expand_tilde_ignores_empty_or_relative_home_and_pem_detector_matches_all_private_headers() {
    let tilde = Path::new("~/.ssh/id_ed25519");
    assert_eq!(expand_tilde_path(tilde, None), tilde);
    assert_eq!(expand_tilde_path(tilde, Some(Path::new(""))), tilde);
    assert_eq!(
        expand_tilde_path(tilde, Some(Path::new("relative/home"))),
        tilde
    );
    assert_eq!(
        expand_tilde_path(tilde, Some(Path::new("/home/alice"))),
        PathBuf::from("/home/alice/.ssh/id_ed25519")
    );

    for pem in [
        "-----BEGIN OPENSSH PRIVATE KEY-----\n...",
        "-----BEGIN PRIVATE KEY-----\n...",
        "-----BEGIN ENCRYPTED PRIVATE KEY-----\n...",
        "-----BEGIN RSA PRIVATE KEY-----\n...",
        "-----BEGIN EC PRIVATE KEY-----\n...",
    ] {
        assert!(
            is_pem_private_key(pem),
            "expected PEM private key detection for: {pem}"
        );
    }
    for not_private in [
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITest user@host",
        "-----BEGIN PUBLIC KEY-----\n...",
    ] {
        assert!(
            !is_pem_private_key(not_private),
            "public key must not be classified as private PEM: {not_private}"
        );
    }
}

#[cfg(unix)]
#[test]
fn git_signing_key_supports_relative_and_bare_pubkeys_and_errors_on_missing_or_symlink() {
    use std::os::unix::fs::symlink;

    let tmp = tempfile::tempdir().expect("tempdir");
    let home = tmp.path().join("home");
    let bin_dir = tmp.path().join("bin");
    let cwd = tmp.path().join("repo");
    fs::create_dir_all(&home).expect("home");
    fs::create_dir_all(&bin_dir).expect("bin");
    fs::create_dir_all(&cwd).expect("cwd");

    // Plant both an ssh-agent key and a default `~/.ssh/id_ed25519` to prove
    // an invalid configured git `user.signingkey` fails loudly instead of
    // silently falling through.
    let default_key = home.join(".ssh/id_ed25519");
    write_dummy_key(&default_key, "default-key\n");

    let rel_key = cwd.join("keys/repo_signing_key");
    write_dummy_key(&rel_key, "repo-key\n");

    let symlink_target = tmp.path().join("outside_key");
    write_dummy_key(&symlink_target, "outside\n");
    let symlink_key = cwd.join("keys/symlink_key");
    symlink(&symlink_target, &symlink_key).expect("symlink key");

    let git_key_file = tmp.path().join("git_key_value");
    write_executable_script(
        &bin_dir.join("git"),
        &format!(
            r#"#!/bin/sh
if [ "$3" = "config" ] && [ "$4" = "gpg.format" ]; then
  echo "ssh"
  exit 0
fi
if [ "$3" = "config" ] && [ "$4" = "user.signingkey" ]; then
  cat '{}'
  exit 0
fi
exit 1
"#,
            git_key_file.display()
        ),
    );
    write_executable_script(
        &bin_dir.join("ssh-add"),
        "#!/bin/sh\necho 'ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIFallbackAgent fallback@agent'\n",
    );

    let orig_path = env::var_os("PATH").unwrap_or_default();
    let mut combined_path = OsString::from(bin_dir.as_os_str());
    combined_path.push(":");
    combined_path.push(&orig_path);
    let disc_env = DiscoveryEnv {
        signing_key_env: None,
        home: Some(home),
        path_override: Some(combined_path.as_os_str()),
    };

    // 1. Relative `user.signingkey` resolves against `cwd`.
    fs::write(&git_key_file, "keys/repo_signing_key\n").expect("write rel");
    assert_eq!(
        discover_signing_key_in_env(None, None, &cwd, &disc_env).expect("relative git key"),
        SigningKeySource::KeyPath(rel_key)
    );

    // 2. Bare OpenSSH public keys are accepted as AgentPublicKey.
    for bare in [
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIBareEd25519 user@git",
        "sk-ssh-ed25519@openssh.com AAAAGnNrLXNzaC1lZDI1NTE5AAAAIBareSk user@git",
        "ssh-rsa AAAAB3NzaC1yc2EAAAADAQABAAABgQC user@git",
        "ecdsa-sha2-nistp256 AAAAE2VjZHNhLXNoYTItbmlzdHAyNTY= user@git",
    ] {
        fs::write(&git_key_file, format!("{bare}\n")).expect("write bare");
        assert_eq!(
            discover_signing_key_in_env(None, None, &cwd, &disc_env).expect("bare pubkey"),
            SigningKeySource::AgentPublicKey(bare.to_string())
        );
    }

    // 3. Missing configured git key returns an explicit error (no silent fallthrough).
    fs::write(&git_key_file, "keys/does_not_exist\n").expect("write missing");
    let missing_err =
        discover_signing_key_in_env(None, None, &cwd, &disc_env).expect_err("missing git key");
    assert!(
        missing_err
            .to_string()
            .contains("git config user.signingkey"),
        "unexpected missing error: {missing_err}"
    );

    // 4. Symlink configured git key is rejected (no silent fallthrough).
    fs::write(&git_key_file, "keys/symlink_key\n").expect("write symlink");
    let symlink_err =
        discover_signing_key_in_env(None, None, &cwd, &disc_env).expect_err("symlink git key");
    assert!(
        symlink_err.to_string().contains("refusing to read symlink"),
        "unexpected symlink error: {symlink_err}"
    );
}

#[cfg(unix)]
#[test]
fn rsa_and_ec_pem_private_keys_do_not_pass_agent_flag_to_ssh_keygen() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (priv_path, _, _) = write_real_ed25519_keypair(tmp.path(), "id_ed25519", [9u8; 32]);
    let subject = tmp.path().join("payload.bin");
    fs::write(&subject, b"pem-private-key-test").expect("write subject");
    let reference = sign_file(
        SignatureNamespace::TarballV1,
        &subject,
        &SigningKeySource::KeyPath(priv_path),
        "unused",
    )
    .expect("reference sig");
    let fixture_sig = tmp.path().join("fixture.sshsig");
    fs::write(&fixture_sig, &reference.pem).expect("write fixture sig");

    let argv_log = tmp.path().join("argv.log");
    let fake_keygen = tmp.path().join("fake-ssh-keygen");
    write_executable_script(
        &fake_keygen,
        &format!(
            r#"#!/bin/sh
set -eu
printf '%s\n' "$*" >> '{}'
last=""
for arg in "$@"; do
  last="$arg"
done
cp '{}' "${{last}}.sig"
"#,
            argv_log.display(),
            fixture_sig.display()
        ),
    );

    for (name, header) in [
        (
            "rsa_key",
            "-----BEGIN RSA PRIVATE KEY-----\nabc\n-----END RSA PRIVATE KEY-----\n",
        ),
        (
            "ec_key",
            "-----BEGIN EC PRIVATE KEY-----\nabc\n-----END EC PRIVATE KEY-----\n",
        ),
        (
            "enc_pkcs8_key",
            "-----BEGIN ENCRYPTED PRIVATE KEY-----\nabc\n-----END ENCRYPTED PRIVATE KEY-----\n",
        ),
    ] {
        let key_path = tmp.path().join(name);
        fs::write(&key_path, header).expect("write pem key");
        sign_file(
            SignatureNamespace::TarballV1,
            &subject,
            &SigningKeySource::KeyPath(key_path),
            fake_keygen.to_str().unwrap(),
        )
        .unwrap_or_else(|err| panic!("{name} sign failed: {err}"));
    }

    let log = fs::read_to_string(&argv_log).expect("read log");
    let lines: Vec<&str> = log.lines().collect();
    assert_eq!(lines.len(), 3, "expected 3 invocations:\n{log}");
    for line in lines {
        assert!(
            !line.contains(" -U "),
            "PEM private key must not pass -U to ssh-keygen: {line}"
        );
    }
}

#[test]
fn looks_like_bare_openssh_pubkey_rejects_empty_single_token_and_unknown_algo() {
    assert!(!looks_like_bare_openssh_pubkey(""));
    assert!(!looks_like_bare_openssh_pubkey("ssh-ed25519"));
    assert!(!looks_like_bare_openssh_pubkey("unknown-algo AAAABBBB"));
    assert!(looks_like_bare_openssh_pubkey(
        "sk-ecdsa-sha2-nistp256@openssh.com AAAABBBB user@host"
    ));
}

#[cfg(unix)]
#[test]
fn signing_key_discovery_errors_on_empty_git_key_prefix_missing_home_and_symlink_default() {
    use std::os::unix::fs::symlink;

    let tmp = tempfile::tempdir().expect("tempdir");
    let bin_dir = tmp.path().join("bin");
    let cwd = tmp.path().join("repo");
    fs::create_dir_all(&bin_dir).expect("bin");
    fs::create_dir_all(&cwd).expect("cwd");

    let git_key_file = tmp.path().join("git_key_val");
    let git_exit_file = tmp.path().join("git_exit");
    write_executable_script(
        &bin_dir.join("git"),
        &format!(
            r#"#!/bin/sh
if [ "$3" = "config" ] && [ "$4" = "gpg.format" ]; then
  echo "ssh"
  exit 0
fi
if [ "$3" = "config" ] && [ "$4" = "user.signingkey" ]; then
  if [ -f '{ex}' ]; then exit 1; fi
  cat '{kf}'
  exit 0
fi
exit 1
"#,
            ex = git_exit_file.display(),
            kf = git_key_file.display()
        ),
    );
    let orig_path = env::var_os("PATH").unwrap_or_default();
    let mut path_with_git = OsString::from(bin_dir.as_os_str());
    path_with_git.push(":");
    path_with_git.push(&orig_path);

    // 1. Empty `key::   ` fails explicitly.
    fs::write(&git_key_file, "key::   \n").expect("write empty key::");
    let env_no_home = DiscoveryEnv {
        signing_key_env: None,
        home: None,
        path_override: Some(path_with_git.as_os_str()),
    };
    let err = discover_signing_key_in_env(None, None, &cwd, &env_no_home)
        .expect_err("empty key:: must fail");
    assert!(
        err.to_string().contains("empty 'key::' public key"),
        "{err}"
    );

    // 2. Tilde path in git `user.signingkey` without valid absolute HOME fails explicitly.
    fs::write(&git_key_file, "~/.ssh/git_key\n").expect("write tilde key");
    let err = discover_signing_key_in_env(None, None, &cwd, &env_no_home)
        .expect_err("tilde without HOME must fail");
    assert!(
        err.to_string()
            .contains("requires an absolute HOME directory"),
        "{err}"
    );

    // 3. Empty git `user.signingkey` or non-zero git exit falls through to default key,
    //    and a symlink at `~/.ssh/id_ed25519` is rejected explicitly.
    let home = tmp.path().join("home");
    fs::create_dir_all(home.join(".ssh")).expect("mkdir .ssh");
    let outside = tmp.path().join("outside_ed25519");
    write_dummy_key(&outside, "secret\n");
    symlink(&outside, home.join(".ssh/id_ed25519")).expect("symlink default");

    let env_with_home = DiscoveryEnv {
        signing_key_env: None,
        home: Some(home),
        path_override: Some(bin_dir.as_os_str()),
    };
    fs::write(&git_key_file, "   \n").expect("write blank git key");
    let sym_err = discover_signing_key_in_env(None, None, &cwd, &env_with_home)
        .expect_err("symlink default key must be rejected");
    assert!(
        sym_err.to_string().contains("refusing to read symlink"),
        "{sym_err}"
    );

    // Non-zero exit on `user.signingkey` also falls through cleanly (here hitting symlink error).
    fs::write(&git_exit_file, "1").expect("fail 2nd git call");
    assert!(discover_signing_key_in_env(None, None, &cwd, &env_with_home).is_err());

    // Missing `git` and `ssh-add` on PATH with no default key falls through to clear not-found error.
    let empty_bin = tmp.path().join("empty-bin");
    fs::create_dir_all(&empty_bin).expect("empty bin");
    let empty_env = DiscoveryEnv {
        signing_key_env: None,
        home: None,
        path_override: Some(empty_bin.as_os_str()),
    };
    let not_found =
        discover_signing_key_in_env(None, None, &cwd, &empty_env).expect_err("no tools or keys");
    assert!(not_found.to_string().contains("no SSH signing key found"));
}

#[cfg(unix)]
#[test]
fn sign_bytes_ssh_keygen_errors_and_verify_container_file_sshsig_roundtrip_and_tamper() {
    use super::super::backend::load_trust_anchor;

    let tmp = tempfile::tempdir().expect("tempdir");
    let (priv_path, pub_path, pub_line) =
        write_real_ed25519_keypair(tmp.path(), "id_ed25519", [21u8; 32]);
    let (_, other_pub_path, _) =
        write_real_ed25519_keypair(tmp.path(), "other_ed25519", [22u8; 32]);

    // 1. `sign_bytes` exercises ssh-keygen fallback path via fake ssh-keygen.
    let image = tmp.path().join("model.sqsh");
    fs::write(&image, b"squashfs-fixture-payload-bytes").expect("write image");
    let container_sig = sign_file(
        SignatureNamespace::ContainerV1,
        &image,
        &SigningKeySource::KeyPath(priv_path.clone()),
        "unused",
    )
    .expect("pure-rust sign container");
    let sig_path = tmp.path().join("model.sqsh.sshsig");
    fs::write(&sig_path, &container_sig.pem).expect("write sig");

    let fake_ok = tmp.path().join("fake-keygen-ok");
    write_executable_script(
        &fake_ok,
        &format!(
            "#!/bin/sh\nlast=\"\"\nfor a in \"$@\"; do last=\"$a\"; done\ncp '{}' \"${{last}}.sig\"\n",
            sig_path.display()
        ),
    );
    let via_bytes = sign_bytes(
        SignatureNamespace::ContainerV1,
        b"squashfs-fixture-payload-bytes",
        &SigningKeySource::AgentPublicKey(pub_line),
        fake_ok.to_str().expect("utf8 path"),
    )
    .expect("sign_bytes fallback");
    assert_eq!(via_bytes.key_fingerprint, container_sig.key_fingerprint);

    // 2. `ssh-keygen` failure modes: missing binary, empty stderr exit, and malformed output PEM.
    let missing_err = sign_file(
        SignatureNamespace::ContainerV1,
        &image,
        &SigningKeySource::KeyPath(pub_path.clone()),
        tmp.path()
            .join("no-such-keygen")
            .to_str()
            .expect("utf8 path"),
    )
    .expect_err("missing ssh-keygen must fail");
    assert!(
        missing_err
            .to_string()
            .contains("ssh-keygen signing failed")
    );

    let silent_fail = tmp.path().join("silent-fail-keygen");
    write_executable_script(&silent_fail, "#!/bin/sh\nexit 1\n");
    let silent_err = sign_file(
        SignatureNamespace::ContainerV1,
        &image,
        &SigningKeySource::KeyPath(pub_path.clone()),
        silent_fail.to_str().expect("utf8 path"),
    )
    .expect_err("silent failure must report no stderr output");
    assert!(silent_err.to_string().contains("no stderr output"));

    let bad_pem_keygen = tmp.path().join("bad-pem-keygen");
    write_executable_script(
        &bad_pem_keygen,
        "#!/bin/sh\nlast=\"\"\nfor a in \"$@\"; do last=\"$a\"; done\nprintf 'not-a-pem\\n' > \"${last}.sig\"\n",
    );
    assert!(
        sign_file(
            SignatureNamespace::ContainerV1,
            &image,
            &SigningKeySource::KeyPath(pub_path.clone()),
            bad_pem_keygen.to_str().expect("utf8 path"),
        )
        .is_err()
    );

    // 3. `verify_container_file_sshsig`: valid receipt, tampered payload, wrong key, wrong namespace.
    let anchor = load_trust_anchor(
        Some(pub_path.to_str().expect("utf8 path")),
        None,
        &[SignatureNamespace::ContainerV1],
    )
    .expect("load anchor")
    .expect("anchor");
    let receipt =
        verify_container_file_sshsig(&image, &sig_path, &anchor).expect("verify container sig");
    assert!(receipt.offline);
    assert_eq!(receipt.verified_artifact_size_bytes, 30);
    assert_eq!(receipt.key_fingerprint, container_sig.key_fingerprint);

    let other_anchor = load_trust_anchor(
        Some(other_pub_path.to_str().expect("utf8 path")),
        None,
        &[SignatureNamespace::ContainerV1],
    )
    .expect("other anchor")
    .expect("anchor");
    let wrong_key_err = verify_container_file_sshsig(&image, &sig_path, &other_anchor)
        .expect_err("untrusted key must fail");
    assert!(
        wrong_key_err
            .to_string()
            .contains("container signature verification failed"),
        "{wrong_key_err}"
    );

    let tarball_sig = sign_file(
        SignatureNamespace::TarballV1,
        &image,
        &SigningKeySource::KeyPath(priv_path),
        "unused",
    )
    .expect("tarball sig");
    let wrong_ns_path = tmp.path().join("wrong-ns.sshsig");
    fs::write(&wrong_ns_path, &tarball_sig.pem).expect("write wrong ns");
    assert!(verify_container_file_sshsig(&image, &wrong_ns_path, &anchor).is_err());

    fs::write(&image, b"tampered-squashfs-payload-byte").expect("tamper image");
    assert!(verify_container_file_sshsig(&image, &sig_path, &anchor).is_err());
}
