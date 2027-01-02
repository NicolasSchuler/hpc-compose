//! Text/panel host renderers (`tmux`, SwiftBar, Waybar) sharing one visual
//! grammar, figure-space anti-jitter counts, and per-host escaping of remote
//! text (SwiftBar `|` and line-leading `-`, tmux `#`, Waybar Pango `< > &`).

use serde_json::json;

use crate::config::GlanceMode;
use crate::icons::pet_state_text_twin;
use crate::sanitize::{
    contains_bidi_control, escape_pango_markup, escape_swiftbar_line_start, escape_swiftbar_text,
    is_bidi_control, middle_ellipsis, sanitize_remote_text, validate_job_id, validate_remote_host,
    validate_safe_ident,
};
use crate::snapshot::{
    BarSnapshot, ClusterSessionSnapshot, Freshness, JobCardSnapshot, MonitoringState,
    ProjectPollState, VisualAttention, derive_pet_state, effective_freshness,
    effective_item_freshness, format_insight_window, leading_insight,
};
use crate::tokens::design_tokens;

fn fmt_count(n: usize, fig_space: &str) -> String {
    if n >= 10 {
        "9+".to_string()
    } else {
        format!("{n}{fig_space}")
    }
}

/// Jobs most in need of attention first (failures, then degraded, running,
/// healthy, completed, acknowledged), keeping snapshot order among equals,
/// so a list cut to its first few entries never hides a failure.
#[must_use]
pub fn jobs_by_priority(snapshot: &BarSnapshot) -> Vec<&JobCardSnapshot> {
    let mut jobs: Vec<&JobCardSnapshot> = snapshot.jobs.iter().collect();
    jobs.sort_by_key(|job| std::cmp::Reverse(job.attention.urgency_rank()));
    jobs
}

/// `45s`, `12m`, `3h`, `2d`.
#[must_use]
pub fn format_age(seconds: u64) -> String {
    match seconds {
        0..60 => format!("{seconds}s"),
        60..3_600 => format!("{}m", seconds / 60),
        3_600..86_400 => format!("{}h", seconds / 3_600),
        _ => format!("{}d", seconds / 86_400),
    }
}

/// How old the data behind a non-live fleet is: since the oldest
/// observation among jobs not observed by the last poll, else since the last
/// successful poll (or the snapshot itself).
fn fleet_data_age(snapshot: &BarSnapshot, now_unix: u64) -> u64 {
    let oldest_job = snapshot
        .jobs
        .iter()
        .filter(|j| j.freshness.is_hollow())
        .filter_map(|j| j.observed_at_unix)
        .min();
    let since = oldest_job.unwrap_or_else(|| {
        snapshot
            .last_success_unix
            .unwrap_or(snapshot.generated_at_unix)
            .min(snapshot.generated_at_unix)
    });
    now_unix.saturating_sub(since)
}

/// Short word after the compact glance that keeps a non-live state readable
/// without hollowing the status glyphs: ` 5m old`, ` offline`, ` waiting`
/// (no poll yet), ` no projects`, ` example` (`poll --demo` data). Empty
/// while live and when a sign-in glyph already says why.
#[must_use]
pub fn glance_suffix(snapshot: &BarSnapshot, now_unix: u64) -> String {
    if snapshot.demo {
        return " example".to_string();
    }
    match snapshot.monitoring_state {
        Some(MonitoringState::FirstSync) => return " waiting".to_string(),
        Some(MonitoringState::NoProjects) => return " no projects".to_string(),
        _ => {}
    }
    match effective_freshness(snapshot, now_unix) {
        Freshness::Live | Freshness::AuthRequired => String::new(),
        Freshness::Stale => format!(" {} old", format_age(fleet_data_age(snapshot, now_unix))),
        Freshness::Offline => " offline".to_string(),
    }
}

/// ` · stale 5m`, ` · offline 2h`, ` · sign-in needed`: why a job's line
/// shows old data. Empty for a live job.
fn job_freshness_suffix(job: &JobCardSnapshot, now_unix: u64) -> String {
    let age = job
        .observed_at_unix
        .map(|at| format!(" {}", format_age(now_unix.saturating_sub(at))))
        .unwrap_or_default();
    match job.freshness {
        Freshness::Live => String::new(),
        Freshness::Stale => format!(" · stale{age}"),
        Freshness::Offline => format!(" · offline{age}"),
        Freshness::AuthRequired => format!(" · sign-in needed{age}"),
    }
}

/// Read-only hand-off viewers allowed as a job's one-click primary action
/// (matching Swift's `jobActions`). A tampered or future snapshot can never
/// promote a mutating action (`restart`, `cancel-*`, `rerun`, `down`, `shell`)
/// into a one-click entry.
pub(crate) const READ_ONLY_PRIMARY_ACTIONS: [&str; 4] = ["debug", "status", "watch", "logs"];

/// The action a one-click entry runs: the first read-only viewer listed in the
/// card's `actions`, or for a snapshot without one, Debug for a failed finished
/// job, Status for another finished job, and Watch otherwise.
#[must_use]
pub(crate) fn primary_action(job: &JobCardSnapshot) -> &'static str {
    if let Some(action) = job.actions.iter().find_map(|a| {
        READ_ONLY_PRIMARY_ACTIONS
            .iter()
            .copied()
            .find(|&allowed| allowed == a)
    }) {
        return action;
    }
    if job.ended_in_failure() {
        "debug"
    } else if job.terminal {
        "status"
    } else {
        "watch"
    }
}

/// `Debug`, `Watch`, `Status`: the label of a hand-off action.
#[must_use]
pub fn action_label(action: &str) -> String {
    match action {
        "cancel-graceful" => "Request graceful stop".to_string(),
        "cancel-queued" => "Withdraw queued job".to_string(),
        "remote-login" => "Sign in".to_string(),
        other => {
            let mut chars = other.chars();
            chars.next().map_or_else(String::new, |first| {
                first.to_uppercase().chain(chars).collect::<String>()
            })
        }
    }
}

/// `gpu (u@login.example)`, `u@login.example`: a session's name and host.
fn session_label(session: &ClusterSessionSnapshot) -> String {
    let profile = sanitize_remote_text(&session.profile);
    let host = sanitize_remote_text(&session.login_host);
    if profile == host {
        host
    } else {
        format!("{profile} ({host})")
    }
}

/// Up to `limit` lines naming projects that are not live
/// (`! vllm-eval: cannot reach hpc-compose · last success 5m ago`).
fn project_problem_lines(snapshot: &BarSnapshot, now_unix: u64, limit: usize) -> Vec<String> {
    let problems: Vec<_> = snapshot
        .projects
        .iter()
        .filter(|p| p.state != ProjectPollState::Live)
        .collect();
    let mut lines: Vec<String> = problems
        .iter()
        .take(limit)
        .map(|p| {
            let what = match p.state {
                ProjectPollState::Live => "live",
                ProjectPollState::Paused => "paused · refresh manually to see new jobs",
                ProjectPollState::AuthRequired => "sign-in needed",
                ProjectPollState::Unreachable => "cannot reach hpc-compose",
                ProjectPollState::Unreadable => "unreadable job records",
                ProjectPollState::Misconfigured => "invalid projects.toml entry",
            };
            let last = p.last_success_unix.map_or_else(
                || " · never polled".to_string(),
                |at| {
                    format!(
                        " · last success {} ago",
                        format_age(now_unix.saturating_sub(at))
                    )
                },
            );
            let duplicate = if p.duplicate_alias {
                " · alias used twice"
            } else {
                ""
            };
            format!(
                "! {}: {what}{last}{duplicate}",
                sanitize_remote_text(&p.alias)
            )
        })
        .collect();
    if problems.len() > limit {
        lines.push(format!(
            "+{} more project(s) not live",
            problems.len() - limit
        ));
    }
    lines
}

/// Monitoring summary string accounting for dead-poller staleness: never claims
/// `"all projects updating"` (`MonitoringState::Active`) once effective
/// freshness is no longer live.
#[must_use]
pub(crate) fn monitoring_summary(snapshot: &BarSnapshot, fresh: Freshness) -> &'static str {
    match (snapshot.monitoring_state, fresh) {
        (Some(MonitoringState::Active), Freshness::Stale) => "updates delayed",
        (Some(MonitoringState::Active), Freshness::Offline) => "offline",
        (Some(MonitoringState::Active), Freshness::AuthRequired) => "sign-in needed",
        (Some(state), _) => state.summary(),
        (None, f) => f.as_str(),
    }
}

/// What a freshness means to a reader: `sign-in needed`, not `auth_required`.
pub(crate) fn freshness_label(fresh: Freshness) -> &'static str {
    match fresh {
        Freshness::AuthRequired => "sign-in needed",
        other => other.as_str(),
    }
}

/// `1 job`, `3 jobs`.
pub(crate) fn count_noun(count: usize, noun: &str) -> String {
    let plural = if count == 1 { "" } else { "s" };
    format!("{count} {noun}{plural}")
}

/// One line on what monitoring can say as a whole, with the age of the last
/// successful poll when it is not current.
fn monitoring_line(snapshot: &BarSnapshot, now_unix: u64) -> String {
    if snapshot.demo {
        return "Example data (poll --demo) · run `hpc-compose-bar poll` to return to your jobs"
            .to_string();
    }
    let fresh = effective_freshness(snapshot, now_unix);
    let state = monitoring_summary(snapshot, fresh).to_string();
    let stale = fresh != Freshness::Live;
    match snapshot.last_success_unix {
        Some(at) if stale => format!(
            "{state} · last successful poll {} ago",
            format_age(now_unix.saturating_sub(at))
        ),
        _ => state,
    }
}

fn glyph_for(attention: VisualAttention, hollow: bool, ascii: bool) -> String {
    let g = &design_tokens().glyphs;
    let pick = |pair: &crate::tokens::GlyphPair| -> String {
        if ascii {
            if hollow {
                pair.hollow_ascii
                    .clone()
                    .unwrap_or_else(|| pair.ascii.clone())
            } else {
                pair.ascii.clone()
            }
        } else if hollow {
            pair.hollow.clone().unwrap_or_else(|| pair.unicode.clone())
        } else {
            pair.unicode.clone()
        }
    };
    match attention {
        VisualAttention::ActionRequired => pick(&g.action_required),
        VisualAttention::Degraded => pick(&g.degraded),
        VisualAttention::Progressing => pick(&g.progressing),
        VisualAttention::Healthy => pick(&g.healthy),
        VisualAttention::Completed => pick(&g.completed),
        VisualAttention::None => {
            if ascii {
                "-".to_string()
            } else {
                "·".to_string()
            }
        }
    }
}

/// Characters kept of a finding's headline in a submenu or tooltip line.
const INSIGHT_HEADLINE_MAX_CHARS: usize = 60;

/// `insight: dips to 45% about every 6m (last 15 min)`: the job's leading
/// pattern finding as one line of neutral text for its submenu or tooltip
/// (never for the always-visible bar text). The caller escapes it for its
/// host. `None` for a finished job and for a job without findings.
fn insight_line(job: &JobCardSnapshot, ascii: bool) -> Option<String> {
    let finding = leading_insight(job)?;
    let headline = middle_ellipsis(finding.headline(), INSIGHT_HEADLINE_MAX_CHARS, ascii);
    let window = job
        .telemetry
        .as_ref()
        .and_then(|t| t.pattern_window_seconds)
        .map(|seconds| format!(" (last {})", format_insight_window(seconds)))
        .unwrap_or_default();
    Some(format!("insight: {headline}{window}"))
}

fn auth_glyph(ascii: bool) -> String {
    let g = &design_tokens().glyphs.auth_required;
    if ascii {
        g.ascii.clone()
    } else {
        g.unicode.clone()
    }
}

/// Renders the compact glance summary string shared by tmux, SwiftBar header, and Waybar.
#[must_use]
pub fn render_glance_text(
    snapshot: &BarSnapshot,
    now_unix: u64,
    mode: GlanceMode,
    pet: bool,
    ascii: bool,
) -> String {
    let fresh = effective_freshness(snapshot, now_unix);
    // Status shapes stay solid whatever the freshness, so healthy and
    // running stay distinct as data ages; `glance_suffix` says how old.
    let hollow = false;
    let fig = if ascii {
        " "
    } else {
        design_tokens().typography.figure_space.as_str()
    };
    let effective_mode = if pet && mode == GlanceMode::Icon {
        GlanceMode::Worst
    } else {
        mode
    };
    let pet_prefix = if pet {
        let pet_state = derive_pet_state(snapshot, now_unix);
        format!("{} ", pet_state_text_twin(pet_state, fresh, ascii))
    } else {
        String::new()
    };

    let mut body = match effective_mode {
        GlanceMode::Icon => {
            let mut s = glyph_for(snapshot.worst_attention, hollow, ascii);
            if fresh == Freshness::AuthRequired {
                s.push_str(&auth_glyph(ascii));
            }
            s
        }
        GlanceMode::Worst => {
            let (att, count) = if snapshot.counts.action_required > 0 {
                (
                    VisualAttention::ActionRequired,
                    snapshot.counts.action_required,
                )
            } else if snapshot.counts.degraded > 0 {
                (VisualAttention::Degraded, snapshot.counts.degraded)
            } else if snapshot.counts.progressing > 0 {
                (VisualAttention::Progressing, snapshot.counts.progressing)
            } else if snapshot.counts.healthy > 0 {
                (VisualAttention::Healthy, snapshot.counts.healthy)
            } else if snapshot.counts.completed_unseen > 0 {
                (VisualAttention::Completed, snapshot.counts.completed_unseen)
            } else {
                (VisualAttention::None, 0)
            };
            let mut s = if count == 0 {
                glyph_for(VisualAttention::None, hollow, ascii)
            } else {
                format!("{}{}", glyph_for(att, hollow, ascii), fmt_count(count, fig))
            };
            if fresh == Freshness::AuthRequired {
                s.push_str(&auth_glyph(ascii));
            }
            s
        }
        GlanceMode::Counts => {
            let mut parts = Vec::new();
            let pairs = [
                (
                    VisualAttention::ActionRequired,
                    snapshot.counts.action_required,
                ),
                (VisualAttention::Degraded, snapshot.counts.degraded),
                (VisualAttention::Progressing, snapshot.counts.progressing),
                (VisualAttention::Healthy, snapshot.counts.healthy),
                (VisualAttention::Completed, snapshot.counts.completed_unseen),
            ];
            for (att, n) in pairs {
                if n > 0 {
                    parts.push(format!(
                        "{}{}",
                        glyph_for(att, hollow, ascii),
                        fmt_count(n, fig)
                    ));
                }
            }
            if snapshot.counts.auth_required_clusters > 0 {
                parts.push(format!(
                    "{}{}",
                    auth_glyph(ascii),
                    fmt_count(snapshot.counts.auth_required_clusters, fig)
                ));
            }
            if parts.is_empty() {
                glyph_for(VisualAttention::None, hollow, ascii)
            } else {
                parts.join("")
            }
        }
    };
    if !pet_prefix.is_empty() {
        body = format!("{pet_prefix}{body}");
    }
    body.push_str(&glance_suffix(snapshot, now_unix));
    body
}

/// Display and styling options for [`render_tmux`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RenderOptions {
    /// Status-line density preset (`icon`, `worst`, or `counts`).
    pub mode: GlanceMode,
    /// Emit tmux foreground color directives (`#[fg=...]`).
    pub styled: bool,
    /// Use the light-theme color palette when `styled` is set.
    pub light_theme: bool,
    /// Prefix the status line with Batch the lynx's five-character face.
    pub pet: bool,
    /// Use plain ASCII status glyphs instead of Unicode symbols.
    pub ascii: bool,
}

/// Renders a single-line `tmux` status string (never emits a trailing newline
/// diagnostic; uses `#[fg=default]` rather than `#[default]` when styled).
/// It carries only glyphs and counts, never remote text; remote text bound
/// for tmux must go through [`crate::sanitize::escape_tmux_text`].
#[must_use]
pub fn render_tmux(snapshot: &BarSnapshot, now_unix: u64, options: RenderOptions) -> String {
    let RenderOptions {
        mode,
        styled,
        light_theme,
        pet,
        ascii,
    } = options;
    if !styled {
        return render_glance_text(snapshot, now_unix, mode, pet, ascii);
    }
    let pal = if light_theme {
        &design_tokens().palettes.light
    } else {
        &design_tokens().palettes.dark
    };
    let fresh = effective_freshness(snapshot, now_unix);
    // Old data dims the colours but keeps the solid status shapes; the
    // suffix says how old (see `glance_suffix`).
    let hollow = fresh.is_hollow();
    let fig = if ascii {
        " "
    } else {
        design_tokens().typography.figure_space.as_str()
    };
    let pet_prefix = if pet {
        let pet_state = derive_pet_state(snapshot, now_unix);
        format!("{} ", pet_state_text_twin(pet_state, fresh, ascii))
    } else {
        String::new()
    };
    let suffix = glance_suffix(snapshot, now_unix);
    let suffix = if suffix.is_empty() {
        suffix
    } else {
        format!("#[fg={}]{suffix}#[fg=default]", pal.neutrals.text_muted)
    };
    let mut parts = Vec::new();
    let groups = [
        (
            VisualAttention::ActionRequired,
            snapshot.counts.action_required,
            if light_theme {
                pal.attention.action_required.label.as_str()
            } else {
                pal.attention.action_required.fill.as_str()
            },
        ),
        (
            VisualAttention::Degraded,
            snapshot.counts.degraded,
            if light_theme {
                pal.attention.degraded.label.as_str()
            } else {
                pal.attention.degraded.fill.as_str()
            },
        ),
        (
            VisualAttention::Progressing,
            snapshot.counts.progressing,
            pal.neutrals.text_primary.as_str(),
        ),
        (
            VisualAttention::Healthy,
            snapshot.counts.healthy,
            pal.attention.healthy.fill.as_str(),
        ),
        (
            VisualAttention::Completed,
            snapshot.counts.completed_unseen,
            pal.neutrals.text_secondary.as_str(),
        ),
    ];
    let effective_mode = if pet && mode == GlanceMode::Icon {
        GlanceMode::Worst
    } else {
        mode
    };
    if effective_mode == GlanceMode::Icon {
        let hex = if hollow {
            pal.neutrals.text_muted.as_str()
        } else {
            groups
                .iter()
                .find(|(a, _, _)| *a == snapshot.worst_attention)
                .map(|(_, _, h)| *h)
                .unwrap_or(pal.neutrals.text_secondary.as_str())
        };
        let g = glyph_for(snapshot.worst_attention, false, ascii);
        parts.push(format!("#[fg={hex}]{g}#[fg=default]"));
        if fresh == Freshness::AuthRequired {
            let ag = auth_glyph(ascii);
            let ahex = pal.freshness.auth_required.glyph_fill.as_str();
            parts.push(format!("#[fg={ahex}]{ag}#[fg=default]"));
        }
        return format!("{pet_prefix}{}{suffix}", parts.join(""));
    }
    for (att, n, live_hex) in groups {
        if n > 0 {
            let hex = if hollow {
                pal.neutrals.text_muted.as_str()
            } else {
                live_hex
            };
            let g = glyph_for(att, false, ascii);
            parts.push(format!("#[fg={hex}]{g}#[fg=default]{}", fmt_count(n, fig)));
            if effective_mode == GlanceMode::Worst {
                break;
            }
        }
    }
    if snapshot.counts.auth_required_clusters > 0 {
        let g = auth_glyph(ascii);
        let hex = pal.freshness.auth_required.glyph_fill.as_str();
        parts.push(format!(
            "#[fg={hex}]{g}#[fg=default]{}",
            fmt_count(snapshot.counts.auth_required_clusters, fig)
        ));
    }
    let body = if parts.is_empty() {
        glyph_for(VisualAttention::None, false, ascii)
    } else {
        parts.join("")
    };
    format!("{pet_prefix}{body}{suffix}")
}

/// Quotes a SwiftBar parameter value (such as `bash="..."` or a path with
/// spaces) while preserving exact spaces (including consecutive spaces),
/// stripping control and bidirectional control characters, and escaping
/// `|` / `\` / `"`.
fn swiftbar_quote_param(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for ch in value.chars() {
        if ch.is_control() || is_bidi_control(ch) {
            continue;
        }
        match ch {
            '|' => out.push('¦'),
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Formats `bash="..." param1=... param2=...` with strictly contiguous 1-based
/// parameter indices and a quoted `bash` executable path.
fn swiftbar_command_params(self_bin: &str, args: &[&str]) -> String {
    let mut parts = Vec::with_capacity(args.len() + 1);
    parts.push(format!("bash={}", swiftbar_quote_param(self_bin)));
    for (idx, arg) in args.iter().enumerate() {
        let val = if !arg.is_empty()
            && arg
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_./=:@+".contains(&b))
        {
            (*arg).to_string()
        } else {
            swiftbar_quote_param(arg)
        };
        parts.push(format!("param{}={val}", idx + 1));
    }
    parts.join(" ")
}

fn safe_swiftbar_project_root(root: &str) -> Option<&str> {
    if root.trim().is_empty()
        || contains_bidi_control(root)
        || root.chars().any(|c| c.is_control() || c == '|')
    {
        None
    } else {
        Some(root)
    }
}

/// How many jobs a menu or tooltip lists before `+N more`.
const LISTED_JOBS: usize = 6;
/// How many non-auth sessions a menu or tooltip lists; every session that
/// needs a sign-in is always listed.
const LISTED_LIVE_SESSIONS: usize = 3;

/// Arguments of `hpc-compose-bar open`/`copy` for `action` on `job`, or
/// `None` when a field fails validation (then no command is offered).
fn job_handoff_args<'a>(
    subcmd: &'a str,
    job: &'a JobCardSnapshot,
    action: &'a str,
) -> Option<Vec<&'a str>> {
    let valid = READ_ONLY_PRIMARY_ACTIONS.contains(&action)
        && validate_job_id(&job.job_id).is_ok()
        && job
            .profile
            .as_deref()
            .is_none_or(|p| validate_safe_ident("profile", p).is_ok())
        && job
            .remote
            .as_deref()
            .is_none_or(|r| validate_remote_host(r).is_ok());
    if !valid {
        return None;
    }
    let mut args = vec![subcmd];
    if let Some(p) = job.profile.as_deref() {
        args.push("--profile");
        args.push(p);
    }
    if let Some(r) = job.remote.as_deref() {
        args.push("--remote");
        args.push(r);
    }
    if let Some(root) = safe_swiftbar_project_root(&job.project_root) {
        args.push("--project-root");
        args.push(root);
    }
    args.push("--job");
    args.push(&job.job_id);
    args.push("--action");
    args.push(action);
    Some(args)
}

/// Arguments of `hpc-compose-bar open --action remote-login` for `session`,
/// run in the project directory so a project-defined profile resolves.
fn sign_in_args(session: &ClusterSessionSnapshot) -> Option<Vec<&str>> {
    let settings_prof = session
        .effective_settings_profile()
        .filter(|p| validate_safe_ident("profile", p).is_ok());
    let valid_host = validate_remote_host(&session.login_host).is_ok();
    if settings_prof.is_none() && !valid_host {
        return None;
    }
    let mut args = vec!["open"];
    if let Some(p) = settings_prof {
        args.push("--profile");
        args.push(p);
    }
    if valid_host {
        args.push("--remote");
        args.push(&session.login_host);
    }
    if let Some(root) = session
        .project_root
        .as_deref()
        .and_then(safe_swiftbar_project_root)
    {
        args.push("--project-root");
        args.push(root);
    }
    args.push("--action");
    args.push("remote-login");
    Some(args)
}

/// What a needed sign-in leaves running, stated without promising delivery.
fn sign_in_consequence(session: &ClusterSessionSnapshot) -> &'static str {
    if session.notify_email_configured {
        "alerts paused until sign-in · Slurm mail configured (delivery not checked)"
    } else {
        "alerts paused until sign-in"
    }
}

/// Renders a SwiftBar text-only plugin menu (zero `sfconfig`/`image` keys,
/// `Menlo-Regular` default font, no `color=` on header line, `terminal=false`
/// delegating to `hpc-compose-bar open`). Remote text in a line title is
/// escaped with [`escape_swiftbar_text`] so it can never add parameters, and
/// with [`escape_swiftbar_line_start`] where it starts a line, so it can
/// never change the menu structure. Jobs are listed most urgent first, each
/// line naming its action; the jobs beyond the first few sit in a `+N more`
/// submenu. Every cluster that needs a sign-in gets its own entry. Example
/// data (`poll --demo`) offers no command.
#[must_use]
pub fn render_swiftbar(
    snapshot: &BarSnapshot,
    now_unix: u64,
    mode: GlanceMode,
    pet: bool,
    ascii: bool,
    self_bin: &str,
) -> String {
    let mut lines = Vec::new();
    let title = render_glance_text(snapshot, now_unix, mode, pet, ascii);
    lines.push(format!(
        "{title} | font=Menlo-Regular size=12 trim=false emojize=false symbolize=false ansi=false"
    ));
    lines.push("---".to_string());
    let fresh = effective_freshness(snapshot, now_unix);
    lines.push(format!(
        "{} | size=11",
        escape_swiftbar_text(&monitoring_line(snapshot, now_unix))
    ));
    lines.push(format!(
        "{} · {} on {} | size=11",
        freshness_label(fresh),
        count_noun(snapshot.jobs.len(), "job"),
        count_noun(snapshot.sessions.len(), "cluster")
    ));
    for line in project_problem_lines(snapshot, now_unix, 3) {
        lines.push(format!("{} | size=11", escape_swiftbar_text(&line)));
    }
    lines.push("---".to_string());

    let jobs = jobs_by_priority(snapshot);
    let job_line = |job: &JobCardSnapshot, prefix: &str, lines: &mut Vec<String>| {
        let g = glyph_for(job.attention, false, ascii);
        let name = escape_swiftbar_text(&middle_ellipsis(&job.display_name, 24, ascii));
        let id = escape_swiftbar_text(&sanitize_remote_text(&job.job_id));
        let cluster = escape_swiftbar_text(&sanitize_remote_text(&job.cluster_label()));
        let age = job_freshness_suffix(job, now_unix);
        let action = primary_action(job);
        let safe_action_label = escape_swiftbar_text(&sanitize_remote_text(&action_label(action)));
        let open_args = job_handoff_args("open", job, action).filter(|_| !snapshot.demo);
        let label = if open_args.is_some() {
            format!("{safe_action_label}: ")
        } else {
            String::new()
        };
        let style = "font=Menlo-Regular size=12 emojize=false symbolize=false ansi=false";
        match open_args {
            Some(args) => {
                let open_params = swiftbar_command_params(self_bin, &args);
                lines.push(format!(
                    "{prefix}{g} {label}{id} {name} · {cluster}{age} | {style} {open_params} terminal=false"
                ));
            }
            None => lines.push(format!(
                "{prefix}{g} {id} {name} · {cluster}{age} | {style}"
            )),
        }
        let sub = format!("{prefix}--");
        // The headline follows the `--` submenu prefix directly, so its own
        // leading hyphens would change the nesting or make a separator.
        let headline = escape_swiftbar_line_start(&sanitize_remote_text(&job.headline));
        lines.push(format!(
            "{sub}{headline} | size=11 emojize=false symbolize=false ansi=false"
        ));
        if let Some(summary) = job.array_summary.as_deref() {
            lines.push(format!(
                "{sub}{} | size=11 emojize=false symbolize=false ansi=false",
                escape_swiftbar_line_start(&sanitize_remote_text(summary))
            ));
        }
        if job.target_ambiguous {
            lines.push(format!(
                "{sub}listed by more than one tracked project: job control is off | size=11"
            ));
        }
        // The finding follows the line's own `insight: ` label, so only
        // `|` could change how SwiftBar reads the line.
        if let Some(insight) = insight_line(job, ascii) {
            lines.push(format!(
                "{sub}{} | size=11 emojize=false symbolize=false ansi=false",
                escape_swiftbar_text(&insight)
            ));
        }
        if !snapshot.demo
            && let Some(args) = job_handoff_args("copy", job, action)
        {
            let copy_params = swiftbar_command_params(self_bin, &args);
            lines.push(format!(
                "{sub}Copy {safe_action_label} command | {copy_params} terminal=false"
            ));
        }
    };
    // A job ID that is not a valid Slurm or local ID never reaches the menu.
    let jobs: Vec<&JobCardSnapshot> = jobs
        .into_iter()
        .filter(|job| validate_job_id(&job.job_id).is_ok())
        .collect();
    for job in jobs.iter().take(LISTED_JOBS) {
        job_line(job, "", &mut lines);
    }
    if jobs.len() > LISTED_JOBS {
        lines.push(format!(
            "+{} more job(s) | size=11",
            jobs.len() - LISTED_JOBS
        ));
        for job in jobs.iter().skip(LISTED_JOBS) {
            job_line(job, "--", &mut lines);
        }
    }

    if !snapshot.sessions.is_empty() {
        lines.push("---".to_string());
        let (auth, others): (Vec<&ClusterSessionSnapshot>, Vec<&ClusterSessionSnapshot>) = snapshot
            .sessions
            .iter()
            .partition(|s| s.freshness == Freshness::AuthRequired);
        for s in &auth {
            let label = escape_swiftbar_text(&session_label(s));
            match sign_in_args(s).filter(|_| !snapshot.demo) {
                Some(args) => {
                    let login_params = swiftbar_command_params(self_bin, &args);
                    lines.push(format!(
                        "{} Sign in · {label} | color=#00669E,#56B4E9 {login_params} terminal=false",
                        auth_glyph(ascii),
                    ));
                }
                None => lines.push(format!(
                    "{} {label} · sign-in needed | size=11",
                    auth_glyph(ascii)
                )),
            }
            lines.push(format!("--{} | size=11", sign_in_consequence(s)));
        }
        for s in others.iter().take(LISTED_LIVE_SESSIONS) {
            let label = escape_swiftbar_text(&session_label(s));
            let session_fresh = effective_item_freshness(snapshot, s.freshness, now_unix);
            let is_estimate =
                s.deadline_is_estimate || s.deadline_basis.as_deref() != Some("keepalive_cap");
            let deadline = s
                .deadline_unix
                .filter(|&at| session_fresh == Freshness::Live && at > now_unix)
                .map(|at| {
                    let approx = if !is_estimate {
                        ""
                    } else if ascii {
                        "~"
                    } else {
                        "≈"
                    };
                    format!(
                        " · connection {approx}{} left",
                        format_age(at.saturating_sub(now_unix))
                    )
                })
                .unwrap_or_default();
            let marker = match session_fresh {
                Freshness::Live => glyph_for(VisualAttention::Healthy, false, ascii),
                Freshness::Stale => glyph_for(VisualAttention::Healthy, true, ascii),
                Freshness::Offline => {
                    if ascii {
                        "/".to_string()
                    } else {
                        "⊘".to_string()
                    }
                }
                Freshness::AuthRequired => auth_glyph(ascii),
            };
            lines.push(format!(
                "{marker} {label} · {}{deadline} | size=11",
                session_fresh.as_str()
            ));
        }
        if others.len() > LISTED_LIVE_SESSIONS {
            lines.push(format!(
                "+{} more cluster(s) | size=11",
                others.len() - LISTED_LIVE_SESSIONS
            ));
        }
    }
    lines.push("---".to_string());
    lines.push("Refresh | refresh=true".to_string());
    lines.join("\n")
}

/// Renders single-line JSON `{text, alt, class, tooltip}` for Waybar. Waybar
/// renders `text` and `tooltip` as Pango markup, so both are escaped with
/// [`escape_pango_markup`] (each tooltip line after ellipsizing). The
/// tooltip opens with what monitoring can say, lists jobs most urgent first
/// with their cluster and data age, and names every cluster that needs a
/// sign-in. A job's leading pattern finding adds one indented line under
/// its row.
#[must_use]
pub fn render_waybar_json(
    snapshot: &BarSnapshot,
    now_unix: u64,
    mode: GlanceMode,
    pet: bool,
    ascii: bool,
) -> String {
    let text = escape_pango_markup(&render_glance_text(snapshot, now_unix, mode, pet, ascii));
    let fresh = effective_freshness(snapshot, now_unix);
    let mut tip_lines = vec![escape_pango_markup(&monitoring_line(snapshot, now_unix))];
    for line in project_problem_lines(snapshot, now_unix, 3) {
        tip_lines.push(escape_pango_markup(&line));
    }
    let jobs = jobs_by_priority(snapshot);
    for j in jobs.iter().take(LISTED_JOBS) {
        let g = glyph_for(j.attention, false, ascii);
        let id = sanitize_remote_text(&j.job_id);
        let name = middle_ellipsis(&j.display_name, 22, ascii);
        let hl = sanitize_remote_text(&j.headline);
        let cluster = sanitize_remote_text(&j.cluster_label());
        let age = job_freshness_suffix(j, now_unix);
        tip_lines.push(escape_pango_markup(&format!(
            "{g} {id} {name} · {cluster}{age} · {hl}"
        )));
        if let Some(insight) = insight_line(j, ascii) {
            tip_lines.push(escape_pango_markup(&format!("  {insight}")));
        }
    }
    if jobs.len() > LISTED_JOBS {
        tip_lines.push(format!(
            "+{} more job(s): open the menu bar app or run hpc-compose jobs list",
            jobs.len() - LISTED_JOBS
        ));
    }
    for s in snapshot
        .sessions
        .iter()
        .filter(|s| s.freshness == Freshness::AuthRequired)
    {
        tip_lines.push(escape_pango_markup(&format!(
            "{} {} · sign in · {}",
            auth_glyph(ascii),
            session_label(s),
            sign_in_consequence(s)
        )));
    }
    let mut class = vec![snapshot.worst_attention.as_str(), fresh.as_str()];
    if snapshot.demo {
        class.push("demo");
    }
    let payload = json!({
        "text": text,
        "alt": snapshot.worst_attention.as_str(),
        "class": class,
        "tooltip": tip_lines.join("\n"),
    });
    serde_json::to_string(&payload).expect("waybar json")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::demo_snapshot;

    #[test]
    fn tmux_swiftbar_and_waybar_renderers_conform_to_visual_and_security_contracts() {
        let mut snap = demo_snapshot(1_765_100_000);
        // Rendered as real data; example data is covered separately.
        snap.demo = false;
        let tmux_plain = render_tmux(
            &snap,
            1_765_100_005,
            RenderOptions {
                mode: GlanceMode::Counts,
                pet: true,
                ..RenderOptions::default()
            },
        );
        assert!(!tmux_plain.contains('\n'));
        assert!(tmux_plain.starts_with("(O⚿O) "));

        let tmux_styled_auth = render_tmux(
            &snap,
            1_765_100_005,
            RenderOptions {
                mode: GlanceMode::Counts,
                styled: true,
                ..RenderOptions::default()
            },
        );
        // Hollow/auth_required snapshots dim attention glyphs to text_muted rather than live fill.
        assert!(tmux_styled_auth.contains("#[fg=#98989D]"));
        assert!(tmux_styled_auth.contains("#[fg=default]"));
        assert!(!tmux_styled_auth.contains("#[default]"));

        let mut live_snap = snap.clone();
        live_snap.fleet_freshness = Freshness::Live;
        let tmux_styled_live = render_tmux(
            &live_snap,
            1_765_100_005,
            RenderOptions {
                mode: GlanceMode::Counts,
                styled: true,
                ..RenderOptions::default()
            },
        );
        assert!(tmux_styled_live.contains("#[fg=#D55E00]"));
        let tmux_icon = render_tmux(
            &live_snap,
            1_765_100_005,
            RenderOptions {
                mode: GlanceMode::Icon,
                styled: true,
                ..RenderOptions::default()
            },
        );
        assert_eq!(tmux_icon, "#[fg=#D55E00]✗#[fg=default]");

        let offline_sb = render_swiftbar(
            &crate::snapshot::empty_offline_snapshot(1_765_100_005),
            1_765_100_005,
            GlanceMode::Worst,
            false,
            false,
            "/opt/homebrew/bin/hpc-compose-bar",
        );
        assert!(!offline_sb.contains("4242137"));

        let sb = render_swiftbar(
            &snap,
            1_765_100_005,
            GlanceMode::Counts,
            false,
            false,
            "/opt/homebrew/bin/hpc-compose-bar",
        );
        let first_line = sb.lines().next().unwrap();
        assert!(!first_line.contains("color="));
        assert!(first_line.contains("font=Menlo-Regular"));
        assert!(!sb.contains("sfconfig"));
        assert!(sb.contains("color=#00669E,#56B4E9"));
        assert!(sb.contains("Slurm mail configured (delivery not checked)"));
        assert!(!sb.contains("still reaching you"));

        let wb_raw = render_waybar_json(&snap, 1_765_100_005, GlanceMode::Counts, false, false);
        assert!(!wb_raw.contains('\n'));
        let wb: serde_json::Value = serde_json::from_str(&wb_raw).unwrap();
        assert_eq!(wb["alt"], "action_required");
        assert_eq!(wb["class"][0], "action_required");
        assert_eq!(wb["class"][1], "auth_required");
    }

    #[test]
    fn leading_insight_adds_one_submenu_or_tooltip_line_and_nothing_to_the_bar_text() {
        let mut snap = demo_snapshot(1_765_100_000);
        snap.demo = false;
        let now = 1_765_100_005;
        let swiftbar =
            |snap: &BarSnapshot| render_swiftbar(snap, now, GlanceMode::Counts, false, false, "/b");
        let tooltip_of = |snap: &BarSnapshot| {
            let raw = render_waybar_json(snap, now, GlanceMode::Counts, false, false);
            let waybar: serde_json::Value = serde_json::from_str(&raw).unwrap();
            (
                waybar["text"].as_str().unwrap().to_string(),
                waybar["tooltip"].as_str().unwrap().to_string(),
            )
        };

        // The healthy job's two findings give one line: the `warn` one.
        let sb = swiftbar(&snap);
        let lines: Vec<&str> = sb.lines().collect();
        let headline_at = lines
            .iter()
            .position(|l| l.starts_with("--all 3 services healthy"))
            .unwrap();
        assert_eq!(
            lines[headline_at + 1],
            "--insight: dips to 45% about every 6m (last 15 min) | size=11 emojize=false \
             symbolize=false ansi=false"
        );
        assert!(lines[headline_at + 2].starts_with("--Copy Watch command"));
        // Jobs without findings (the degraded one among them) get no line.
        let with_findings = snap
            .jobs
            .iter()
            .filter(|j| insight_line(j, false).is_some())
            .count();
        assert_eq!(sb.matches("insight: ").count(), with_findings);
        assert!(!lines[0].contains("insight"), "nothing in the bar title");

        let (text, tooltip) = tooltip_of(&snap);
        assert!(!text.contains("insight"), "nothing in the bar text");
        assert!(tooltip.contains("\n  insight: dips to 45% about every 6m (last 15 min)\n"));
        for styled in [false, true] {
            let tmux = render_tmux(
                &snap,
                now,
                RenderOptions {
                    mode: GlanceMode::Counts,
                    styled,
                    pet: true,
                    ..RenderOptions::default()
                },
            );
            assert!(!tmux.contains("insight") && !tmux.contains("dips"));
        }

        // The most severe finding leads, whatever the snapshot order; without
        // a window the line ends after the finding; a finished job has none.
        let running = snap
            .jobs
            .iter_mut()
            .find(|j| j.job_id == "4242155")
            .unwrap();
        let telemetry = running.telemetry.as_mut().unwrap();
        telemetry.pattern_findings.reverse();
        telemetry.pattern_window_seconds = None;
        assert!(swiftbar(&snap).contains("--insight: dips to 45% about every 6m | size=11"));
        let running = snap
            .jobs
            .iter_mut()
            .find(|j| j.job_id == "4242155")
            .unwrap();
        running.terminal = true;
        let sb = swiftbar(&snap);
        assert!(!sb.contains("dips to 45%"), "{sb}");
        assert_eq!(sb.matches("insight: ").count(), with_findings - 1, "{sb}");
        assert!(!tooltip_of(&snap).1.contains("dips to 45%"));
    }

    /// Remote text trying to add SwiftBar parameters, tmux formats, Pango
    /// markup, an extra line, and a terminal escape.
    const HOSTILE: &str = "evil | bash=rm # <b>&\nparam9=x\x1b[31m";

    fn hostile_snapshot() -> BarSnapshot {
        let mut snap = demo_snapshot(1_765_100_000);
        snap.demo = false;
        for job in &mut snap.jobs {
            job.display_name = HOSTILE.to_string();
            job.headline = HOSTILE.to_string();
            for finding in job
                .telemetry
                .iter_mut()
                .flat_map(|t| &mut t.pattern_findings)
            {
                finding.short_summary = HOSTILE.to_string();
            }
        }
        // Not a valid Slurm ID: SwiftBar skips the row, Waybar escapes it.
        // The degraded job is among the six most urgent the tooltip lists.
        snap.jobs[2].job_id = "<i>9</i>&".to_string();
        snap
    }

    #[test]
    fn swiftbar_headline_that_starts_with_hyphens_keeps_its_place_in_the_menu() {
        let mut clean = demo_snapshot(1_765_100_000);
        clean.demo = false;
        let headlines = ["---", "-t0 | bash=x", "--nested", "-"];
        let mut hostile = clean.clone();
        for (job, headline) in hostile.jobs.iter_mut().zip(headlines) {
            job.headline = headline.to_string();
        }
        let render = |snap: &BarSnapshot| {
            render_swiftbar(
                snap,
                1_765_100_005,
                GlanceMode::Counts,
                false,
                false,
                "/bin/bar",
            )
        };
        let (clean, hostile) = (render(&clean), render(&hostile));

        // SwiftBar reads leading hyphens as structure: `--` puts a line in a
        // submenu, `----` one level deeper, and `---` alone is a separator.
        let leading_hyphens = |menu: &str| -> Vec<usize> {
            menu.lines()
                .map(|line| line.len() - line.trim_start_matches('-').len())
                .collect()
        };
        assert_eq!(leading_hyphens(&hostile), leading_hyphens(&clean));

        // The headline stays readable: U+2010 HYPHEN stands in for each
        // leading hyphen-minus.
        let headline_titles: Vec<&str> = hostile
            .lines()
            .filter(|line| {
                line.starts_with("--")
                    && !line.starts_with("--Copy ")
                    && !line.starts_with("--insight: ")
            })
            .filter_map(|line| line.split_once(" | "))
            .map(|(title, _)| title)
            .collect();
        // Jobs are listed most urgent first, some in the `+N more` submenu
        // one level deeper, so look each headline up below its prefix.
        let headline_titles: Vec<&str> = headline_titles
            .iter()
            .map(|title| title.trim_start_matches('-'))
            .collect();
        for expected in [
            "\u{2010}\u{2010}\u{2010}",
            "\u{2010}t0 ¦ bash=x",
            "\u{2010}\u{2010}nested",
            "\u{2010}",
        ] {
            assert!(headline_titles.contains(&expected), "{headline_titles:?}");
        }
    }

    /// No raw `<` or `>`, and every `&` starts one of the entities
    /// [`escape_pango_markup`] emits.
    fn assert_pango_safe(markup: &str) {
        assert!(!markup.contains(['<', '>']), "raw markup in {markup:?}");
        for (at, _) in markup.match_indices('&') {
            let rest = &markup[at..];
            assert!(
                ["&amp;", "&lt;", "&gt;"]
                    .iter()
                    .any(|e| rest.starts_with(e)),
                "bare & in {markup:?}"
            );
        }
    }

    #[test]
    fn hostile_remote_text_is_escaped_for_swiftbar_waybar_and_kept_out_of_tmux() {
        let snap = hostile_snapshot();
        let now = 1_765_100_005;

        let sb = render_swiftbar(&snap, now, GlanceMode::Counts, false, false, "/bin/bar");
        assert!(!sb.contains('\x1b'));
        for line in sb.lines() {
            assert!(
                line.matches('|').count() <= 1,
                "only SwiftBar's own separator may appear: {line:?}"
            );
            assert!(!line.starts_with("param9="), "remote newline split a line");
        }
        let headline_line = sb
            .lines()
            .find(|l| l.starts_with("--evil"))
            .expect("headline row");
        let (title, params) = headline_line.split_once(" | ").unwrap();
        assert_eq!(title, "--evil ¦ bash=rm # <b>& param9=x[31m");
        assert!(!params.contains("bash="), "remote text added no parameter");
        let insight_lines: Vec<&str> = sb.lines().filter(|l| l.contains("insight: ")).collect();
        // Every job is listed (those beyond the first six in a submenu).
        let with_findings = snap
            .jobs
            .iter()
            .filter(|j| validate_job_id(&j.job_id).is_ok() && insight_line(j, false).is_some())
            .count();
        assert_eq!(
            insight_lines.len(),
            with_findings,
            "one line per listed job with findings"
        );
        for line in insight_lines {
            let (title, params) = line.split_once(" | ").unwrap();
            assert!(
                title
                    .trim_start_matches('-')
                    .starts_with("insight: evil ¦ bash=rm # <b>& param9=x[31m (last "),
                "{title}"
            );
            assert!(!params.contains("bash="), "remote text added no parameter");
        }
        let job_line = sb.lines().find(|l| l.contains("4242137 ")).unwrap();
        let (job_title, _) = job_line.split_once(" | ").unwrap();
        assert!(
            job_title.ends_with("evil ¦ bash=…aram9=x[31m · haicore on haicore.example"),
            "{job_title:?}"
        );
        assert!(
            !sb.contains("<i>9</i>"),
            "invalid job IDs never reach SwiftBar"
        );

        let wb: serde_json::Value = serde_json::from_str(&render_waybar_json(
            &snap,
            now,
            GlanceMode::Counts,
            false,
            false,
        ))
        .unwrap();
        let text = wb["text"].as_str().unwrap();
        let tooltip = wb["tooltip"].as_str().unwrap();
        assert_pango_safe(text);
        assert_pango_safe(tooltip);
        assert!(!tooltip.contains('\x1b'));
        // The monitoring line, the projects not live, the six most urgent
        // job rows, the insight
        // lines of those that carry findings, the `+N more` line, and the
        // one session that needs sign-in.
        let listed = jobs_by_priority(&snap);
        let insights = listed
            .iter()
            .take(LISTED_JOBS)
            .filter(|j| insight_line(j, false).is_some())
            .count();
        let problems = project_problem_lines(&snap, now, 3).len();
        assert_eq!(
            tooltip.lines().count(),
            1 + problems + LISTED_JOBS + insights + 1 + 1,
            "remote newline added a row: {tooltip}"
        );
        assert_eq!(
            tooltip
                .lines()
                .filter(|line| {
                    *line == "  insight: evil | bash=rm # &lt;b&gt;&amp; param9=x[31m (last 15 min)"
                })
                .count(),
            1,
            "{tooltip}"
        );
        assert!(tooltip.contains("evil | bash=rm # &lt;b&gt;&amp; param9=x[31m"));
        assert!(tooltip.contains("&lt;i&gt;9&lt;/i&gt;&amp;"));

        for styled in [false, true] {
            let tmux = render_tmux(
                &snap,
                now,
                RenderOptions {
                    mode: GlanceMode::Counts,
                    styled,
                    pet: true,
                    ..RenderOptions::default()
                },
            );
            assert!(!tmux.contains("evil") && !tmux.contains("<b>"));
            assert!(!tmux.contains('\x1b') && !tmux.contains('\n'));
            // Outside the bar's own `#[fg=…]` style directives no `#` remains.
            let mut rest = tmux.as_str();
            let mut outside_styles = String::new();
            while let Some(start) = rest.find("#[") {
                outside_styles.push_str(&rest[..start]);
                let directive = &rest[start..];
                assert!(directive.starts_with("#[fg="), "{tmux:?}");
                let end = directive.find(']').expect("closed style directive");
                rest = &directive[end + 1..];
            }
            outside_styles.push_str(rest);
            assert!(
                !outside_styles.contains('#'),
                "only style directives: {tmux:?}"
            );
        }
    }

    const T: u64 = 1_765_100_000;

    fn polled_fleet() -> BarSnapshot {
        BarSnapshot {
            schema_version: crate::snapshot::SNAPSHOT_SCHEMA_VERSION,
            generated_at_unix: T,
            poll_interval_seconds: 60,
            fleet_freshness: Freshness::Live,
            counts: crate::snapshot::FleetCounts {
                action_required: 1,
                progressing: 1,
                healthy: 2,
                ..Default::default()
            },
            monitoring_state: Some(MonitoringState::Active),
            last_success_unix: Some(T),
            ..BarSnapshot::default()
        }
    }

    #[test]
    fn aging_data_keeps_every_status_shape_and_says_how_old_or_offline_it_is() {
        let live_snap = polled_fleet();
        let stale_snap = BarSnapshot {
            fleet_freshness: Freshness::Stale,
            monitoring_state: Some(MonitoringState::Unreachable),
            ..polled_fleet()
        };
        let offline_snap = BarSnapshot {
            fleet_freshness: Freshness::Offline,
            ..stale_snap.clone()
        };
        for ascii in [false, true] {
            let glance = |snap: &BarSnapshot, now: u64| {
                render_glance_text(snap, now, GlanceMode::Counts, false, ascii)
            };
            let live = glance(&live_snap, T + 5);
            for attention in [
                VisualAttention::ActionRequired,
                VisualAttention::Progressing,
                VisualAttention::Healthy,
            ] {
                assert!(
                    live.contains(&glyph_for(attention, false, ascii)),
                    "{live:?} lacks {attention:?}"
                );
            }
            assert_ne!(
                glyph_for(VisualAttention::Progressing, false, ascii),
                glyph_for(VisualAttention::Healthy, false, ascii)
            );
            // The same solid shapes, then how old the data is.
            assert_eq!(glance(&stale_snap, T + 300), format!("{live} 5m old"));
            assert_eq!(glance(&offline_snap, T + 300), format!("{live} offline"));
        }
        // The muted suffix of styled tmux leaves the shapes alone.
        let styled = render_tmux(
            &stale_snap,
            T + 300,
            RenderOptions {
                mode: GlanceMode::Counts,
                styled: true,
                ..RenderOptions::default()
            },
        );
        assert!(
            styled.ends_with("#[fg=#98989D] 5m old#[fg=default]"),
            "{styled:?}"
        );
    }

    fn running_card(job_id: &str) -> JobCardSnapshot {
        JobCardSnapshot {
            job_id: job_id.to_string(),
            display_name: "trainer".to_string(),
            project_alias: "train".to_string(),
            project_root: "/work/train".to_string(),
            scheduler_state: "RUNNING".to_string(),
            attention: VisualAttention::Healthy,
            freshness: Freshness::Live,
            headline: "running".to_string(),
            profile: Some("gpu".to_string()),
            remote: Some("u@login.example".to_string()),
            actions: vec!["watch".to_string(), "logs".to_string()],
            ..JobCardSnapshot::default()
        }
    }

    #[test]
    fn a_failure_listed_last_leads_the_menu_and_tooltip_with_its_action() {
        let mut snap = polled_fleet();
        snap.jobs = (0..6).map(|n| running_card(&format!("50{n}"))).collect();
        snap.jobs.push(JobCardSnapshot {
            scheduler_state: "OUT_OF_MEMORY".to_string(),
            terminal: true,
            attention: VisualAttention::ActionRequired,
            headline: "trainer ran out of memory".to_string(),
            actions: vec![
                "debug".to_string(),
                "logs".to_string(),
                "status".to_string(),
            ],
            ..running_card("509")
        });
        let menu = render_swiftbar(&snap, T + 5, GlanceMode::Counts, false, false, "/bin/bar");
        let job_lines: Vec<&str> = menu
            .lines()
            .filter(|l| l.contains(" · gpu on login.example"))
            .collect();
        assert!(
            job_lines[0].starts_with(&format!(
                "{} Debug: 509 trainer · gpu on login.example |",
                glyph_for(VisualAttention::ActionRequired, false, false)
            )),
            "{menu}"
        );
        assert!(
            job_lines[0].contains("param8=--job param9=509 param10=--action param11=debug"),
            "{}",
            job_lines[0]
        );
        assert!(job_lines[1].contains("Watch: 500 trainer"), "{menu}");
        assert!(menu.contains("\n+1 more job(s) | size=11\n--"), "{menu}");

        let waybar: serde_json::Value = serde_json::from_str(&render_waybar_json(
            &snap,
            T + 5,
            GlanceMode::Counts,
            false,
            false,
        ))
        .unwrap();
        let tooltip = waybar["tooltip"].as_str().unwrap();
        let tip: Vec<&str> = tooltip.lines().collect();
        assert!(
            tip[1].contains("509 trainer · gpu on login.example · trainer ran out of memory"),
            "{tooltip}"
        );
        assert!(
            tooltip.ends_with("+1 more job(s): open the menu bar app or run hpc-compose jobs list")
        );
    }

    #[test]
    fn every_cluster_needing_sign_in_gets_an_entry_run_in_its_project() {
        let mut snap = polled_fleet();
        snap.fleet_freshness = Freshness::AuthRequired;
        snap.sessions = (1..=5)
            .map(|n| ClusterSessionSnapshot {
                profile: format!("p{n}"),
                settings_profile: Some(format!("p{n}")),
                login_host: format!("u@h{n}.example"),
                freshness: Freshness::AuthRequired,
                notify_email_configured: n == 2,
                project_root: Some(format!("/work/p{n}")),
                ..Default::default()
            })
            .collect();
        let menu = render_swiftbar(&snap, T + 5, GlanceMode::Counts, false, false, "/bin/bar");
        let sign_in: Vec<&str> = menu.lines().filter(|l| l.contains(" Sign in · ")).collect();
        assert_eq!(sign_in.len(), 5, "{menu}");
        for (n, line) in (1..=5).zip(&sign_in) {
            assert!(
                line.contains(&format!("Sign in · p{n} (u@h{n}.example) |")),
                "{line}"
            );
            assert!(
                line.contains(&format!(
                    "--project-root param7=/work/p{n} param8=--action param9=remote-login"
                )),
                "{line}"
            );
        }
        assert!(menu.contains(
            "--alerts paused until sign-in · Slurm mail configured (delivery not checked) | size=11"
        ));
        let waybar: serde_json::Value = serde_json::from_str(&render_waybar_json(
            &snap,
            T + 5,
            GlanceMode::Counts,
            false,
            false,
        ))
        .unwrap();
        let tooltip = waybar["tooltip"].as_str().unwrap();
        assert_eq!(tooltip.matches(" · sign in · ").count(), 5, "{tooltip}");
    }

    #[test]
    fn styled_tmux_with_pet_keeps_idle_dot_and_swiftbar_waybar_prioritize_auth_sessions() {
        // Styled tmux with `pet = true` on an idle fleet must keep the idle `·` glyph.
        let idle = crate::snapshot::empty_offline_snapshot(1_765_100_005);
        let styled_idle = render_tmux(
            &idle,
            1_765_100_005,
            RenderOptions {
                mode: GlanceMode::Counts,
                styled: true,
                pet: true,
                ..RenderOptions::default()
            },
        );
        let plain_idle = render_tmux(
            &idle,
            1_765_100_005,
            RenderOptions {
                mode: GlanceMode::Counts,
                pet: true,
                ..RenderOptions::default()
            },
        );
        // No poll has run yet: the idle dot says `waiting`, dimmed when styled.
        assert_eq!(plain_idle, "(-?-) · waiting");
        assert_eq!(styled_idle, "(-?-) ·#[fg=#98989D] waiting#[fg=default]");

        // Four sessions where the 4th is AuthRequired (remote-only, no profile).
        let mut snap = demo_snapshot(1_765_100_000);
        snap.demo = false;
        snap.sessions = vec![
            ClusterSessionSnapshot {
                profile: "c1".to_string(),
                settings_profile: Some("c1".to_string()),
                login_host: "u@c1.example".to_string(),
                freshness: Freshness::Live,
                deadline_unix: None,
                deadline_basis: None,
                notify_email_configured: false,
                note: None,
                ..Default::default()
            },
            ClusterSessionSnapshot {
                profile: "c2".to_string(),
                settings_profile: Some("c2".to_string()),
                login_host: "u@c2.example".to_string(),
                freshness: Freshness::Live,
                deadline_unix: None,
                deadline_basis: None,
                notify_email_configured: false,
                note: None,
                ..Default::default()
            },
            ClusterSessionSnapshot {
                profile: "c3".to_string(),
                settings_profile: Some("c3".to_string()),
                login_host: "u@c3.example".to_string(),
                freshness: Freshness::Live,
                deadline_unix: None,
                deadline_basis: None,
                notify_email_configured: false,
                note: None,
                ..Default::default()
            },
            ClusterSessionSnapshot {
                profile: "u@auth-fourth.example".to_string(),
                settings_profile: None,
                login_host: "u@auth-fourth.example".to_string(),
                freshness: Freshness::AuthRequired,
                deadline_unix: None,
                deadline_basis: None,
                notify_email_configured: false,
                note: None,
                ..Default::default()
            },
        ];
        // Make job 0 profile-less remote with spaces in project_root.
        snap.jobs[0].profile = None;
        snap.jobs[0].remote = Some("u@auth-fourth.example".to_string());
        snap.jobs[0].project_root = "/tmp/my project".to_string();

        // Waybar filters AuthRequired BEFORE `.take(3)`.
        let wb: serde_json::Value = serde_json::from_str(&render_waybar_json(
            &snap,
            1_765_100_005,
            GlanceMode::Counts,
            false,
            false,
        ))
        .unwrap();
        assert!(
            wb["tooltip"]
                .as_str()
                .unwrap()
                .contains("u@auth-fourth.example · sign in"),
            "{wb}"
        );

        // SwiftBar sorts AuthRequired first, quotes bash with spaces, passes
        // --remote and --project-root, and keeps param1..paramN contiguous!
        let sb = render_swiftbar(
            &snap,
            1_765_100_005,
            GlanceMode::Counts,
            false,
            false,
            "/Users/me/My Apps/hpc-compose-bar",
        );
        let job_line = sb.lines().find(|l| l.contains("Debug: 4242137 ")).unwrap();
        assert!(
            job_line.contains(r#"bash="/Users/me/My Apps/hpc-compose-bar""#),
            "{job_line}"
        );
        assert!(
            job_line.contains(
                r#"param1=open param2=--remote param3=u@auth-fourth.example param4=--project-root param5="/tmp/my project" param6=--job param7=4242137 param8=--action param9=debug"#
            ),
            "{job_line}"
        );
        let copy_line = sb
            .lines()
            .find(|l| l.starts_with("--Copy Debug command") && l.contains("4242137"))
            .unwrap();
        assert!(
            copy_line.contains(
                r#"param1=copy param2=--remote param3=u@auth-fourth.example param4=--project-root param5="/tmp/my project" param6=--job param7=4242137 param8=--action param9=debug"#
            ),
            "{copy_line}"
        );
        let sign_in_line = sb
            .lines()
            .find(|l| l.contains("Sign in · u@auth-fourth.example"))
            .expect("AuthRequired 4th session must sort first in SwiftBar");
        assert!(
            sign_in_line.contains(
                "param1=open param2=--remote param3=u@auth-fourth.example param4=--action param5=remote-login"
            ),
            "{sign_in_line}"
        );
        assert!(
            !sign_in_line.contains("--profile"),
            "profile-less remote session must not emit --profile: {sign_in_line}"
        );
    }

    #[test]
    fn primary_action_and_handoff_args_stay_read_only_and_sanitize_labels() {
        let mut job = running_card("501");
        job.actions = vec!["cancel-graceful".to_string(), "restart".to_string()];
        assert_eq!(primary_action(&job), "watch");

        job.actions = vec!["down".to_string(), "logs".to_string()];
        assert_eq!(primary_action(&job), "logs");

        job.actions = vec!["evil|bash=rm".to_string()];
        assert_eq!(primary_action(&job), "watch");

        assert!(job_handoff_args("open", &job, "cancel-graceful").is_none());
        assert!(job_handoff_args("open", &job, "evil|bash=rm").is_none());
        assert!(job_handoff_args("open", &job, "watch").is_some());

        // Hostile cluster label with newline and pipe stays on one sanitized line.
        let mut snap = polled_fleet();
        let mut hostile_job = running_card("502");
        hostile_job.profile = Some("gpu\n|bash=evil".to_string());
        hostile_job.remote = Some("u@host\r\n|param9=1".to_string());
        hostile_job.actions = vec!["cancel-graceful".to_string()];
        snap.jobs = vec![hostile_job];
        let sb = render_swiftbar(&snap, T + 5, GlanceMode::Counts, false, false, "/bin/bar");
        for line in sb.lines() {
            assert!(line.matches('|').count() <= 1, "{line:?}");
            assert!(!line.contains("cancel-graceful"), "{line:?}");
        }
        let wb: serde_json::Value = serde_json::from_str(&render_waybar_json(
            &snap,
            T + 5,
            GlanceMode::Counts,
            false,
            false,
        ))
        .unwrap();
        let tooltip = wb["tooltip"].as_str().unwrap();
        assert!(!tooltip.contains('\r'));
        assert!(!tooltip.contains("gpu\n"));
    }

    #[test]
    fn swiftbar_sessions_use_effective_freshness_markers_estimates_and_monitoring_staleness() {
        let mut snap = polled_fleet();
        snap.generated_at_unix = T;
        snap.last_success_unix = Some(T);
        snap.poll_interval_seconds = 30;
        snap.monitoring_state = Some(MonitoringState::Active);
        snap.sessions = vec![
            ClusterSessionSnapshot {
                profile: "live-cap".to_string(),
                settings_profile: Some("live-cap".to_string()),
                login_host: "u@cap.example".to_string(),
                freshness: Freshness::Live,
                deadline_unix: Some(T + 600),
                deadline_basis: Some("keepalive_cap".to_string()),
                deadline_is_estimate: false,
                ..Default::default()
            },
            ClusterSessionSnapshot {
                profile: "live-est".to_string(),
                settings_profile: Some("live-est".to_string()),
                login_host: "u@est.example".to_string(),
                freshness: Freshness::Live,
                deadline_unix: Some(T + 600),
                deadline_basis: Some("while_jobs_active".to_string()),
                deadline_is_estimate: false,
                ..Default::default()
            },
            ClusterSessionSnapshot {
                profile: "expired-dl".to_string(),
                settings_profile: Some("expired-dl".to_string()),
                login_host: "u@exp.example".to_string(),
                freshness: Freshness::Live,
                deadline_unix: Some(T),
                deadline_basis: Some("keepalive_cap".to_string()),
                deadline_is_estimate: false,
                ..Default::default()
            },
        ];

        // Fresh snapshot: exact cap has no prefix, non-keepalive_cap is estimated (~ in ASCII, ≈ in Unicode),
        // and expired deadline (at <= now) is omitted.
        let sb_uni = render_swiftbar(&snap, T + 5, GlanceMode::Counts, false, false, "/bin/bar");
        assert!(
            sb_uni.contains("● live-cap (u@cap.example) · live · connection 9m left"),
            "{sb_uni}"
        );
        assert!(
            sb_uni.contains("● live-est (u@est.example) · live · connection ≈9m left"),
            "{sb_uni}"
        );
        assert!(
            sb_uni.contains("● expired-dl (u@exp.example) · live | size=11"),
            "expired deadline must not show 0s left: {sb_uni}"
        );
        let sb_ascii = render_swiftbar(&snap, T + 5, GlanceMode::Counts, false, true, "/bin/bar");
        assert!(
            sb_ascii.contains("* live-est (u@est.example) · live · connection ~9m left"),
            "ascii must use ~ instead of ≈: {sb_ascii}"
        );
        assert!(!sb_ascii.contains('≈'), "{sb_ascii}");

        // Dead poller (T + 600): monitoring_line reports delayed instead of Active,
        // and sessions render as stale with hollow markers and no live deadline.
        let sb_stale =
            render_swiftbar(&snap, T + 600, GlanceMode::Counts, false, false, "/bin/bar");
        assert!(
            sb_stale.contains("updates delayed · last successful poll 10m ago"),
            "{sb_stale}"
        );
        assert!(
            !sb_stale.contains("all projects updating"),
            "must not claim updating while stale: {sb_stale}"
        );
        assert!(
            sb_stale.contains("○ live-cap (u@cap.example) · stale | size=11"),
            "{sb_stale}"
        );

        // Offline session renders a distinct offline marker (⊘ / /), different from stale (○ / o).
        snap.sessions = vec![
            ClusterSessionSnapshot {
                profile: "s-stale".to_string(),
                login_host: "u@s.example".to_string(),
                freshness: Freshness::Stale,
                ..Default::default()
            },
            ClusterSessionSnapshot {
                profile: "s-off".to_string(),
                login_host: "u@o.example".to_string(),
                freshness: Freshness::Offline,
                ..Default::default()
            },
        ];
        let sb_markers =
            render_swiftbar(&snap, T + 5, GlanceMode::Counts, false, false, "/bin/bar");
        assert!(
            sb_markers.contains("○ s-stale (u@s.example) · stale"),
            "{sb_markers}"
        );
        assert!(
            sb_markers.contains("⊘ s-off (u@o.example) · offline"),
            "{sb_markers}"
        );
        let sb_markers_ascii =
            render_swiftbar(&snap, T + 5, GlanceMode::Counts, false, true, "/bin/bar");
        assert!(
            sb_markers_ascii.contains("o s-stale (u@s.example) · stale"),
            "{sb_markers_ascii}"
        );
        assert!(
            sb_markers_ascii.contains("/ s-off (u@o.example) · offline"),
            "{sb_markers_ascii}"
        );
    }

    #[test]
    fn swiftbar_param_quoting_preserves_consecutive_spaces_and_rejects_all_bidi_controls() {
        assert_eq!(
            swiftbar_quote_param("/Users/me/My  Apps/hpc-compose-bar"),
            r#""/Users/me/My  Apps/hpc-compose-bar""#
        );
        assert_eq!(
            safe_swiftbar_project_root("/tmp/my  project"),
            Some("/tmp/my  project")
        );
        assert_eq!(safe_swiftbar_project_root("   "), None);
        for bidi in [
            '\u{202A}', '\u{202B}', '\u{202C}', '\u{202D}', '\u{202E}', '\u{2066}', '\u{2067}',
            '\u{2068}', '\u{2069}', '\u{200E}', '\u{200F}', '\u{061C}',
        ] {
            let poisoned = format!("/tmp/proj{bidi}dir");
            assert_eq!(
                safe_swiftbar_project_root(&poisoned),
                None,
                "must reject bidi U+{:04X}",
                u32::from(bidi)
            );
            assert_eq!(swiftbar_quote_param(&poisoned), r#""/tmp/projdir""#);
        }

        let mut snap = polled_fleet();
        let mut job = running_card("505");
        job.project_root = "/tmp/my  project".to_string();
        snap.jobs = vec![job];
        let sb = render_swiftbar(
            &snap,
            T + 5,
            GlanceMode::Counts,
            false,
            false,
            "/Users/me/My  Apps/hpc-compose-bar",
        );
        let job_line = sb.lines().find(|l| l.contains("505 trainer")).unwrap();
        assert!(
            job_line.contains(r#"bash="/Users/me/My  Apps/hpc-compose-bar""#),
            "{job_line}"
        );
        assert!(
            job_line.contains(r#"--project-root param7="/tmp/my  project""#),
            "{job_line}"
        );
    }

    #[test]
    fn glance_tmux_and_waybar_cover_all_fleet_states_modes_themes_and_ascii() {
        const T: u64 = 1_765_100_000;

        use crate::snapshot::{FleetCounts, empty_offline_snapshot};
        // Demo snapshot: `glance_suffix` says " example", `monitoring_line` says Example data,
        // and Waybar includes "demo" in `class`.
        let demo = demo_snapshot(T);
        assert_eq!(glance_suffix(&demo, T + 5), " example");
        assert!(monitoring_line(&demo, T + 5).contains("Example data"));
        let wb_demo: serde_json::Value = serde_json::from_str(&render_waybar_json(
            &demo,
            T + 5,
            GlanceMode::Counts,
            false,
            false,
        ))
        .unwrap();
        assert!(
            wb_demo["class"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c == "demo")
        );

        // NoProjects monitoring state and `monitoring_summary` with `None` monitoring_state / Offline.
        let mut no_proj = empty_offline_snapshot(T);
        no_proj.monitoring_state = Some(MonitoringState::NoProjects);
        assert_eq!(glance_suffix(&no_proj, T + 5), " no projects");
        assert_eq!(
            render_glance_text(&no_proj, T + 5, GlanceMode::Icon, false, true),
            "- no projects"
        );

        let mut active_offline = empty_offline_snapshot(T);
        active_offline.monitoring_state = Some(MonitoringState::Active);
        active_offline.fleet_freshness = Freshness::Offline;
        assert_eq!(
            monitoring_summary(&active_offline, Freshness::Offline),
            "offline"
        );
        active_offline.monitoring_state = None;
        active_offline.fleet_freshness = Freshness::Stale;
        assert_eq!(
            monitoring_summary(&active_offline, Freshness::Stale),
            "stale"
        );

        // `GlanceMode::Worst` across every attention tier, >=10 count ("9+"), and AuthRequired.
        let mut snap = demo_snapshot(T);
        snap.demo = false;
        snap.monitoring_state = Some(MonitoringState::Active);
        snap.fleet_freshness = Freshness::Live;
        snap.sessions.clear();
        snap.jobs.clear();

        let cases = [
            (
                FleetCounts {
                    action_required: 12,
                    ..Default::default()
                },
                VisualAttention::ActionRequired,
                "9+",
            ),
            (
                FleetCounts {
                    degraded: 2,
                    ..Default::default()
                },
                VisualAttention::Degraded,
                "2",
            ),
            (
                FleetCounts {
                    progressing: 3,
                    ..Default::default()
                },
                VisualAttention::Progressing,
                "3",
            ),
            (
                FleetCounts {
                    healthy: 4,
                    ..Default::default()
                },
                VisualAttention::Healthy,
                "4",
            ),
            (
                FleetCounts {
                    completed_unseen: 1,
                    ..Default::default()
                },
                VisualAttention::Completed,
                "1",
            ),
        ];
        for (counts, worst, expected_count) in cases {
            snap.counts = counts;
            snap.worst_attention = worst;
            let worst_text = render_glance_text(&snap, T + 5, GlanceMode::Worst, false, true);
            assert!(
                worst_text.contains(expected_count),
                "expected {expected_count} in {worst_text:?}"
            );
            // Pet + Icon promotes to Worst in both plain and styled tmux renderers.
            let pet_icon = render_glance_text(&snap, T + 5, GlanceMode::Icon, true, true);
            assert!(pet_icon.contains(expected_count), "{pet_icon:?}");
            let styled_light = render_tmux(
                &snap,
                T + 5,
                RenderOptions {
                    mode: GlanceMode::Worst,
                    styled: true,
                    light_theme: true,
                    pet: true,
                    ascii: true,
                },
            );
            assert!(styled_light.contains("#[fg="), "{styled_light:?}");
            let styled_pet_icon = render_tmux(
                &snap,
                T + 5,
                RenderOptions {
                    mode: GlanceMode::Icon,
                    styled: true,
                    light_theme: true,
                    pet: true,
                    ascii: true,
                },
            );
            assert!(styled_pet_icon.contains("#[fg="), "{styled_pet_icon:?}");
        }

        // `GlanceMode::Icon` with `AuthRequired` + ASCII + hollow (both plain and styled).
        snap.fleet_freshness = Freshness::AuthRequired;
        snap.worst_attention = VisualAttention::Degraded;
        snap.counts = FleetCounts {
            degraded: 1,
            ..Default::default()
        };
        let icon_auth = render_glance_text(&snap, T + 5, GlanceMode::Icon, false, true);
        assert!(icon_auth.contains(&auth_glyph(true)), "{icon_auth:?}");
        let worst_auth = render_glance_text(&snap, T + 5, GlanceMode::Worst, false, true);
        assert!(worst_auth.contains(&auth_glyph(true)), "{worst_auth:?}");
        let styled_icon_auth = render_tmux(
            &snap,
            T + 5,
            RenderOptions {
                mode: GlanceMode::Icon,
                styled: true,
                ascii: true,
                ..RenderOptions::default()
            },
        );
        assert!(
            styled_icon_auth.contains(&auth_glyph(true)),
            "{styled_icon_auth:?}"
        );

        // Stale hollow job older than 1 day exercises `format_age` days (`d`) and hollow min timestamp.
        let mut stale_job = running_card("801");
        stale_job.freshness = Freshness::Stale;
        stale_job.observed_at_unix = Some(T - 2 * 86_400);
        snap.fleet_freshness = Freshness::Stale;
        snap.jobs = vec![stale_job];
        assert!(glance_suffix(&snap, T).contains("2d"));
    }

    #[test]
    fn swiftbar_covers_problem_projects_action_labels_ambiguous_arrays_and_invalid_sessions() {
        const T: u64 = 1_765_100_000;

        // Action labels and primary_action fallbacks for failed/completed terminal jobs.
        assert_eq!(action_label("cancel-graceful"), "Request graceful stop");
        assert_eq!(action_label("cancel-queued"), "Withdraw queued job");
        assert_eq!(action_label("remote-login"), "Sign in");

        let mut failed_card = running_card("901");
        failed_card.terminal = true;
        failed_card.scheduler_state = "FAILED".into();
        failed_card.actions.clear();
        failed_card.freshness = Freshness::Offline;
        failed_card.observed_at_unix = Some(T - 120);
        assert_eq!(primary_action(&failed_card), "debug");

        let mut done_card = running_card("902");
        done_card.terminal = true;
        done_card.scheduler_state = "COMPLETED".into();
        done_card.actions.clear();
        done_card.freshness = Freshness::Stale;
        done_card.observed_at_unix = Some(T - 120);
        done_card.remote = Some("u@cluster.example".into());
        done_card.project_root = r#"/tmp/dir|with\"chars"#.into();
        done_card.array_summary = Some("4 tasks: 3 done, 1 running".into());
        done_card.target_ambiguous = true;
        assert_eq!(primary_action(&done_card), "status");

        let mut snap = demo_snapshot(T);
        snap.demo = false;
        snap.fleet_freshness = Freshness::Live;
        snap.jobs = vec![failed_card, done_card];
        use crate::snapshot::ProjectStatusSnapshot;
        snap.projects = vec![
            ProjectStatusSnapshot {
                alias: "p-paused".into(),
                project_root: "/work/a".into(),
                compose_file: None,
                profile: None,
                remote: None,
                state: ProjectPollState::Paused,
                last_success_unix: None,
                automatic_polling: false,
                note: None,
                duplicate_alias: true,
            },
            ProjectStatusSnapshot {
                alias: "p-unreach".into(),
                project_root: "/work/b".into(),
                compose_file: None,
                profile: None,
                remote: None,
                state: ProjectPollState::Unreachable,
                last_success_unix: Some(T - 60),
                automatic_polling: false,
                note: None,
                duplicate_alias: false,
            },
            ProjectStatusSnapshot {
                alias: "p-unread".into(),
                project_root: "/work/c".into(),
                compose_file: None,
                profile: None,
                remote: None,
                state: ProjectPollState::Unreadable,
                last_success_unix: None,
                automatic_polling: false,
                note: None,
                duplicate_alias: false,
            },
            ProjectStatusSnapshot {
                alias: "p-bad".into(),
                project_root: "/work/d".into(),
                compose_file: None,
                profile: None,
                remote: None,
                state: ProjectPollState::Misconfigured,
                last_success_unix: None,
                automatic_polling: false,
                note: None,
                duplicate_alias: false,
            },
            ProjectStatusSnapshot {
                alias: "p-extra".into(),
                project_root: "/work/e".into(),
                compose_file: None,
                profile: None,
                remote: None,
                state: ProjectPollState::AuthRequired,
                last_success_unix: None,
                automatic_polling: false,
                note: None,
                duplicate_alias: false,
            },
        ];

        // Sessions: 1 invalid-host AuthRequired (no handoff -> fallback line), 1 valid remote-only
        // AuthRequired (no settings_profile), and 5 live sessions (> LISTED_LIVE_SESSIONS).
        snap.sessions = vec![
            ClusterSessionSnapshot {
                profile: "-bad host".into(),
                settings_profile: None,
                login_host: "-bad host".into(),
                freshness: Freshness::AuthRequired,
                ..Default::default()
            },
            ClusterSessionSnapshot {
                profile: "remote-only".into(),
                settings_profile: None,
                login_host: "u@remote.example".into(),
                freshness: Freshness::AuthRequired,
                ..Default::default()
            },
        ];
        for i in 1..=5 {
            snap.sessions.push(ClusterSessionSnapshot {
                profile: format!("live-{i}"),
                settings_profile: Some(format!("live-{i}")),
                login_host: format!("u@live{i}.example"),
                freshness: Freshness::Live,
                ..Default::default()
            });
        }

        let menu = render_swiftbar(&snap, T + 5, GlanceMode::Counts, false, false, "/bin/bar");
        assert!(menu.contains("· offline"), "{menu}");
        assert!(menu.contains("· stale"), "{menu}");
        assert!(menu.contains("4 tasks: 3 done, 1 running"), "{menu}");
        assert!(
            menu.contains("listed by more than one tracked project"),
            "{menu}"
        );
        assert!(menu.contains("paused · refresh manually"), "{menu}");
        assert!(menu.contains("cannot reach hpc-compose"), "{menu}");
        assert!(menu.contains("unreadable job records"), "{menu}");
        assert!(menu.contains("· never polled"), "{menu}");
        assert!(menu.contains("· alias used twice"), "{menu}");
        assert!(menu.contains("+2 more project(s) not live"), "{menu}");
        assert!(menu.contains("-bad host · sign-in needed"), "{menu}");
        let all_problems = project_problem_lines(&snap, T + 5, 5);
        assert!(
            all_problems
                .iter()
                .any(|l| l.contains("invalid projects.toml entry")),
            "{all_problems:?}"
        );
        assert!(menu.contains("--remote"), "{menu}");
        assert!(menu.contains("+2 more cluster(s)"), "{menu}");

        // Exercise `quote_swiftbar_param` escaping of `|`, `\`, and `"`.
        let quoted = swiftbar_quote_param("a|b\\c\"d");
        assert!(quoted.contains('¦') && quoted.contains(r"\\") && quoted.contains(r#"\""#));
    }
}
