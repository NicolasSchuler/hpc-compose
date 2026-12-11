//! Text/panel host renderers (`tmux`, SwiftBar, Waybar) sharing one visual
//! grammar, figure-space anti-jitter counts, and per-host escaping of remote
//! text (SwiftBar `|` and line-leading `-`, tmux `#`, Waybar Pango `< > &`).

use serde_json::json;

use crate::config::GlanceMode;
use crate::icons::pet_text_twin;
use crate::sanitize::{
    escape_pango_markup, escape_swiftbar_line_start, escape_swiftbar_text, middle_ellipsis,
    sanitize_remote_text, validate_job_id, validate_remote_host, validate_safe_ident,
};
use crate::snapshot::{
    BarSnapshot, ClusterSessionSnapshot, Freshness, JobCardSnapshot, VisualAttention,
    effective_freshness, format_insight_window, leading_insight,
};
use crate::tokens::design_tokens;

fn fmt_count(n: usize, fig_space: &str) -> String {
    if n >= 10 {
        "9+".to_string()
    } else {
        format!("{n}{fig_space}")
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

/// `insight: dips to 45% about every 1m (last 15 min)`: the job's leading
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
    let hollow = fresh.is_hollow();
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
        format!("{} ", pet_text_twin(snapshot.worst_attention, fresh, ascii))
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
    body
}

/// Renders a single-line `tmux` status string (never emits a trailing newline
/// diagnostic; uses `#[fg=default]` rather than `#[default]` when styled).
/// It carries only glyphs and counts, never remote text; remote text bound
/// for tmux must go through [`crate::sanitize::escape_tmux_text`].
#[must_use]
pub fn render_tmux(
    snapshot: &BarSnapshot,
    now_unix: u64,
    mode: GlanceMode,
    styled: bool,
    light_theme: bool,
    pet: bool,
    ascii: bool,
) -> String {
    if !styled {
        return render_glance_text(snapshot, now_unix, mode, pet, ascii);
    }
    let pal = if light_theme {
        &design_tokens().palettes.light
    } else {
        &design_tokens().palettes.dark
    };
    let fresh = effective_freshness(snapshot, now_unix);
    let hollow = fresh.is_hollow();
    let fig = if ascii {
        " "
    } else {
        design_tokens().typography.figure_space.as_str()
    };
    let pet_prefix = if pet {
        format!("{} ", pet_text_twin(snapshot.worst_attention, fresh, ascii))
    } else {
        String::new()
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
        let g = glyph_for(snapshot.worst_attention, hollow, ascii);
        parts.push(format!("#[fg={hex}]{g}#[fg=default]"));
        if fresh == Freshness::AuthRequired {
            let ag = auth_glyph(ascii);
            let ahex = pal.freshness.auth_required.glyph_fill.as_str();
            parts.push(format!("#[fg={ahex}]{ag}#[fg=default]"));
        }
        return format!("{pet_prefix}{}", parts.join(""));
    }
    for (att, n, live_hex) in groups {
        if n > 0 {
            let hex = if hollow {
                pal.neutrals.text_muted.as_str()
            } else {
                live_hex
            };
            let g = glyph_for(att, hollow, ascii);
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
        glyph_for(VisualAttention::None, hollow, ascii)
    } else {
        parts.join("")
    };
    format!("{pet_prefix}{body}")
}

/// Quotes a SwiftBar parameter value (such as `bash="..."` or a path with
/// spaces) while stripping control characters and escaping `|` / `\` / `"`.
fn swiftbar_quote_param(value: &str) -> String {
    let clean = escape_swiftbar_text(&sanitize_remote_text(value));
    let mut out = String::with_capacity(clean.len() + 2);
    out.push('"');
    for ch in clean.chars() {
        match ch {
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
    let trimmed = root.trim();
    if trimmed.is_empty()
        || trimmed
            .chars()
            .any(|c| c.is_control() || c == '|' || c == '\u{202e}')
    {
        None
    } else {
        Some(trimmed)
    }
}

/// Renders a SwiftBar text-only plugin menu (zero `sfconfig`/`image` keys,
/// `Menlo-Regular` default font, no `color=` on header line, `terminal=false`
/// delegating to `hpc-compose-bar open`). Remote text in a line title is
/// escaped with [`escape_swiftbar_text`] so it can never add parameters, and
/// with [`escape_swiftbar_line_start`] where it starts a line, so it can
/// never change the menu structure. A job's leading pattern finding is one
/// more line in the job's submenu.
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
        "freshness: {} · {} job(s) · {} cluster(s) | size=11",
        fresh.as_str(),
        snapshot.jobs.len(),
        snapshot.sessions.len()
    ));
    lines.push("---".to_string());

    for job in snapshot.jobs.iter().take(6) {
        let g = glyph_for(job.attention, job.freshness.is_hollow(), ascii);
        let name = escape_swiftbar_text(&middle_ellipsis(&job.display_name, 24, ascii));
        let action = if job.attention == VisualAttention::ActionRequired && job.terminal {
            "debug"
        } else {
            "watch"
        };
        let valid_job = validate_job_id(&job.job_id).is_ok();
        let valid_prof = job
            .profile
            .as_deref()
            .is_none_or(|p| validate_safe_ident("profile", p).is_ok());
        let valid_remote = job
            .remote
            .as_deref()
            .is_none_or(|r| validate_remote_host(r).is_ok());
        if valid_job && valid_prof && valid_remote {
            let build_args = |subcmd: &'static str| -> Vec<&str> {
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
                args
            };
            let open_params = swiftbar_command_params(self_bin, &build_args("open"));
            let copy_params = swiftbar_command_params(self_bin, &build_args("copy"));
            lines.push(format!(
                "{g} {}  {name} | font=Menlo-Regular size=12 emojize=false symbolize=false ansi=false {open_params} terminal=false",
                job.job_id
            ));
            // The headline follows the `--` submenu prefix directly, so its own
            // leading hyphens would change the nesting or make a separator.
            let headline = escape_swiftbar_line_start(&sanitize_remote_text(&job.headline));
            lines.push(format!(
                "--{headline} | size=11 emojize=false symbolize=false ansi=false"
            ));
            // The finding follows the line's own `insight: ` label, so only
            // `|` could change how SwiftBar reads the line.
            if let Some(insight) = insight_line(job, ascii) {
                lines.push(format!(
                    "--{} | size=11 emojize=false symbolize=false ansi=false",
                    escape_swiftbar_text(&insight)
                ));
            }
            lines.push(format!("--Copy command | {copy_params} terminal=false"));
        }
    }
    if snapshot.jobs.len() > 6 {
        lines.push(format!(
            "+{} more job(s) | size=11",
            snapshot.jobs.len() - 6
        ));
    }

    if !snapshot.sessions.is_empty() {
        lines.push("---".to_string());
        let mut ordered_sessions: Vec<&ClusterSessionSnapshot> = snapshot.sessions.iter().collect();
        ordered_sessions.sort_by_key(|s| usize::from(s.freshness != Freshness::AuthRequired));
        for s in ordered_sessions.into_iter().take(3) {
            let prof = escape_swiftbar_text(&sanitize_remote_text(&s.profile));
            if s.freshness == Freshness::AuthRequired {
                let settings_prof = s
                    .effective_settings_profile()
                    .filter(|p| validate_safe_ident("profile", p).is_ok());
                let valid_host = validate_remote_host(&s.login_host).is_ok();
                if settings_prof.is_some() || valid_host {
                    let mut login_args = vec!["open"];
                    if let Some(p) = settings_prof {
                        login_args.push("--profile");
                        login_args.push(p);
                    }
                    if valid_host {
                        login_args.push("--remote");
                        login_args.push(&s.login_host);
                    }
                    login_args.push("--action");
                    login_args.push("remote-login");
                    let login_params = swiftbar_command_params(self_bin, &login_args);
                    lines.push(format!(
                        "{} Sign in · {prof} | color=#00669E,#56B4E9 {login_params} terminal=false",
                        auth_glyph(ascii),
                    ));
                }
                let msg = if s.notify_email_configured {
                    "still reaching you: Slurm mail"
                } else {
                    "alerts paused until sign-in"
                };
                lines.push(format!("{msg} | size=11"));
            } else {
                lines.push(format!(
                    "{} {prof} · {} | size=11",
                    glyph_for(VisualAttention::Healthy, s.freshness.is_hollow(), ascii),
                    s.freshness.as_str()
                ));
            }
        }
    }
    lines.push("---".to_string());
    lines.push("Refresh | refresh=true".to_string());
    lines.join("\n")
}

/// Renders single-line JSON `{text, alt, class, tooltip}` for Waybar. Waybar
/// renders `text` and `tooltip` as Pango markup, so both are escaped with
/// [`escape_pango_markup`] (each tooltip line after ellipsizing). A job's
/// leading pattern finding adds one indented tooltip line under its row.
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
    let mut tip_lines = Vec::new();
    for j in snapshot.jobs.iter().take(6) {
        let g = glyph_for(j.attention, j.freshness.is_hollow(), ascii);
        let id = sanitize_remote_text(&j.job_id);
        let name = middle_ellipsis(&j.display_name, 22, ascii);
        let hl = sanitize_remote_text(&j.headline);
        tip_lines.push(escape_pango_markup(&format!("{g} {id} {name} · {hl}")));
        if let Some(insight) = insight_line(j, ascii) {
            tip_lines.push(escape_pango_markup(&format!("  {insight}")));
        }
    }
    for s in snapshot
        .sessions
        .iter()
        .filter(|s| s.freshness == Freshness::AuthRequired)
        .take(3)
    {
        tip_lines.push(escape_pango_markup(&format!(
            "{} {} · sign in",
            auth_glyph(ascii),
            sanitize_remote_text(&s.profile)
        )));
    }
    if tip_lines.is_empty() {
        tip_lines.push("No active tracked jobs".to_string());
    }
    let payload = json!({
        "text": text,
        "alt": snapshot.worst_attention.as_str(),
        "class": [snapshot.worst_attention.as_str(), fresh.as_str()],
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
        let snap = demo_snapshot(1_765_100_000);
        let tmux_plain = render_tmux(
            &snap,
            1_765_100_005,
            GlanceMode::Counts,
            false,
            false,
            true,
            false,
        );
        assert!(!tmux_plain.contains('\n'));
        assert!(tmux_plain.starts_with("(O⚿O) "));

        let tmux_styled_auth = render_tmux(
            &snap,
            1_765_100_005,
            GlanceMode::Counts,
            true,
            false,
            false,
            false,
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
            GlanceMode::Counts,
            true,
            false,
            false,
            false,
        );
        assert!(tmux_styled_live.contains("#[fg=#D55E00]"));
        let tmux_icon = render_tmux(
            &live_snap,
            1_765_100_005,
            GlanceMode::Icon,
            true,
            false,
            false,
            false,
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
        assert!(sb.contains("still reaching you: Slurm mail"));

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
            "--insight: dips to 45% about every 1m (last 15 min) | size=11 emojize=false \
             symbolize=false ansi=false"
        );
        assert!(lines[headline_at + 2].starts_with("--Copy command"));
        // Jobs without findings (the degraded one among them) get no line.
        assert_eq!(sb.matches("insight: ").count(), 1);
        assert!(!lines[0].contains("insight"), "nothing in the bar title");

        let (text, tooltip) = tooltip_of(&snap);
        assert!(!text.contains("insight"), "nothing in the bar text");
        assert!(tooltip.contains("\n  insight: dips to 45% about every 1m (last 15 min)\n"));
        for styled in [false, true] {
            let tmux = render_tmux(&snap, now, GlanceMode::Counts, styled, false, true, false);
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
        assert!(swiftbar(&snap).contains("--insight: dips to 45% about every 1m | size=11"));
        let running = snap
            .jobs
            .iter_mut()
            .find(|j| j.job_id == "4242155")
            .unwrap();
        running.terminal = true;
        let sb = swiftbar(&snap);
        assert_eq!(sb.matches("insight: ").count(), 0, "{sb}");
        assert!(!tooltip_of(&snap).1.contains("dips to 45%"));
    }

    /// Remote text trying to add SwiftBar parameters, tmux formats, Pango
    /// markup, an extra line, and a terminal escape.
    const HOSTILE: &str = "evil | bash=rm # <b>&\nparam9=x\x1b[31m";

    fn hostile_snapshot() -> BarSnapshot {
        let mut snap = demo_snapshot(1_765_100_000);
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
        snap.jobs[3].job_id = "<i>9</i>&".to_string();
        snap
    }

    #[test]
    fn swiftbar_headline_that_starts_with_hyphens_keeps_its_place_in_the_menu() {
        let clean = demo_snapshot(1_765_100_000);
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
                    && !line.starts_with("--Copy command")
                    && !line.starts_with("--insight: ")
            })
            .filter_map(|line| line.split_once(" | "))
            .map(|(title, _)| title)
            .collect();
        assert_eq!(
            headline_titles[..headlines.len()],
            [
                "--\u{2010}\u{2010}\u{2010}",
                "--\u{2010}t0 ¦ bash=x",
                "--\u{2010}\u{2010}nested",
                "--\u{2010}"
            ]
        );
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
        assert_eq!(
            insight_lines.len(),
            1,
            "one line per listed job with findings"
        );
        for line in insight_lines {
            let (title, params) = line.split_once(" | ").unwrap();
            assert_eq!(
                title,
                "--insight: evil ¦ bash=rm # <b>& param9=x[31m (last 15 min)"
            );
            assert!(!params.contains("bash="), "remote text added no parameter");
        }
        let job_line = sb.lines().find(|l| l.contains("4242137  ")).unwrap();
        let (job_title, _) = job_line.split_once(" | ").unwrap();
        assert!(
            job_title.ends_with("evil ¦ bash=…aram9=x[31m"),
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
        // The first six job rows, the insight line of the one of them that
        // carries findings, and the one session that needs sign-in.
        assert_eq!(tooltip.lines().count(), 8, "remote newline added a row");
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
            let tmux = render_tmux(&snap, now, GlanceMode::Counts, styled, false, true, false);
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

    #[test]
    fn styled_tmux_with_pet_keeps_idle_dot_and_swiftbar_waybar_prioritize_auth_sessions() {
        // Styled tmux with `pet = true` on an idle fleet must keep the idle `·` glyph.
        let idle = crate::snapshot::empty_offline_snapshot(1_765_100_005);
        let styled_idle = render_tmux(
            &idle,
            1_765_100_005,
            GlanceMode::Counts,
            true,
            false,
            true,
            false,
        );
        let plain_idle = render_tmux(
            &idle,
            1_765_100_005,
            GlanceMode::Counts,
            false,
            false,
            true,
            false,
        );
        assert_eq!(styled_idle, plain_idle);
        assert!(styled_idle.ends_with(" ·"), "{styled_idle:?}");

        // Four sessions where the 4th is AuthRequired (remote-only, no profile).
        let mut snap = demo_snapshot(1_765_100_000);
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
        let job_line = sb.lines().find(|l| l.contains("4242137  ")).unwrap();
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
            .find(|l| l.starts_with("--Copy command") && l.contains("4242137"))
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
}
