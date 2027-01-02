//! Pure stable identity keys for jobs, cluster sessions, and tracked projects
//! shared across `config`, `snapshot`, `fetch_guard`, `notify`, and the macOS app.

/// Both fields are part of job identity. A literal separator (forbidden
/// in either validated component) keeps new keys distinct from old keys
/// that omitted the remote host whenever a profile was present.
#[must_use]
pub fn job_cluster_key(profile: Option<&str>, remote: Option<&str>) -> String {
    format!(
        "{}|{}",
        profile.unwrap_or_default(),
        remote.unwrap_or_default()
    )
}

/// Stable job-card key shared by Rust and Swift: `profile|remote/job_id`.
#[must_use]
pub fn job_card_key_for(profile: Option<&str>, remote: Option<&str>, job_id: &str) -> String {
    format!("{}/{job_id}", job_cluster_key(profile, remote))
}

/// Key of a job without a remote host.
#[must_use]
pub fn job_card_key(profile: Option<&str>, job_id: &str) -> String {
    job_card_key_for(profile, None, job_id)
}

/// Key of a cluster session: `profile|login_host`, the same value as
/// `ClusterSessionSnapshot.id` and `SessionTransition.sessionKey` in the
/// macOS app.
#[must_use]
pub fn session_key(profile: &str, login_host: &str) -> String {
    format!("{profile}|{login_host}")
}

/// Identity of a tracked project: its root, configured Compose file, settings
/// profile, and remote host, joined by U+001F (which no validated profile or
/// host contains). Two entries of `projects.toml` with the same alias are
/// still two projects; the alias is a display name only.
#[must_use]
pub fn project_identity_key(
    project_root: &str,
    compose_file: Option<&str>,
    profile: Option<&str>,
    remote: Option<&str>,
) -> String {
    format!(
        "{project_root}\u{1f}{}\u{1f}{}\u{1f}{}",
        compose_file.unwrap_or_default(),
        profile.unwrap_or_default(),
        remote.unwrap_or_default()
    )
}
