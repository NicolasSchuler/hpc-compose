//! SwiftBar text-only plugin menu renderer with strict parameter quoting and
//! escaping of remote text.

use crate::config::GlanceMode;
use crate::sanitize::{
    contains_bidi_control, escape_swiftbar_line_start, escape_swiftbar_text, is_bidi_control,
    middle_ellipsis, sanitize_remote_text, validate_job_id, validate_remote_host,
    validate_safe_ident,
};
use crate::snapshot::{
    BarSnapshot, ClusterSessionSnapshot, Freshness, JobCardSnapshot, VisualAttention,
    effective_freshness, effective_item_freshness,
};
use crate::tokens::design_tokens;

use super::{
    LISTED_JOBS, LISTED_LIVE_SESSIONS, READ_ONLY_PRIMARY_ACTIONS, action_label, auth_glyph,
    count_noun, format_age, freshness_label, glyph_for, insight_line, job_freshness_suffix,
    jobs_by_priority, monitoring_line, primary_action, project_problem_lines, render_glance_text,
    session_label, sign_in_consequence,
};

/// Quotes a SwiftBar parameter value (such as `bash="..."` or a path with
/// spaces) while preserving exact spaces (including consecutive spaces),
/// stripping control and bidirectional control characters, and escaping
/// `|` / `\` / `"`.
pub(super) fn swiftbar_quote_param(value: &str) -> String {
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

pub(super) fn safe_swiftbar_project_root(root: &str) -> Option<&str> {
    if root.trim().is_empty()
        || contains_bidi_control(root)
        || root.chars().any(|c| c.is_control() || c == '|')
    {
        None
    } else {
        Some(root)
    }
}

/// Arguments of `hpc-compose-bar open`/`copy` for `action` on `job`, or
/// `None` when a field fails validation (then no command is offered).
pub(super) fn job_handoff_args<'a>(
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
        let tokens = design_tokens();
        let sign_in_light = tokens
            .palettes
            .light
            .freshness
            .auth_required
            .banner_label
            .as_str();
        let sign_in_dark = tokens
            .palettes
            .dark
            .freshness
            .auth_required
            .banner_label
            .as_str();
        for s in &auth {
            let label = escape_swiftbar_text(&session_label(s));
            match sign_in_args(s).filter(|_| !snapshot.demo) {
                Some(args) => {
                    let login_params = swiftbar_command_params(self_bin, &args);
                    lines.push(format!(
                        "{} Sign in · {label} | color={sign_in_light},{sign_in_dark} {login_params} terminal=false",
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
