//! Plain-text, Starship ANSI, and tmux status-line prompt segment renderers.

use std::env;

use crate::cli::{ColorPolicy, PromptFormat};
use crate::output::contract::{PromptOutput, PromptStateKind};
use crate::term::current_color_policy;
use crate::time_util::format_duration_human;

use super::sanitize_prompt_token;

pub(super) fn format_short_prompt_age(seconds: u64) -> String {
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3600 {
        format!("{}m", seconds / 60)
    } else if seconds < 172_800 {
        format!("{}h", seconds / 3600)
    } else {
        format!("{}d", seconds / 86_400)
    }
}

pub(crate) fn render_prompt_segment(
    out: &PromptOutput,
    format: PromptFormat,
    ascii: bool,
) -> Option<String> {
    if !out.active {
        return None;
    }

    let glyph = match (out.state, out.stale, ascii) {
        (PromptStateKind::Failed, _, false) => "✗",
        (PromptStateKind::Failed, _, true) => "x",
        (PromptStateKind::NeedsAction, _, _) => "!",
        (PromptStateKind::Degraded, false, false) => "▲",
        (PromptStateKind::Degraded, true, false) => "△",
        (PromptStateKind::Degraded, _, true) => "!",
        (PromptStateKind::Running, false, false) => "●",
        (PromptStateKind::Running, true, false) => "○",
        (PromptStateKind::Running, false, true) => "*",
        (PromptStateKind::Running, true, true) => "o",
        (PromptStateKind::Queued, false, false) => "◐",
        (PromptStateKind::Queued, true, false) => "○",
        (PromptStateKind::Queued, false, true) => "~",
        (PromptStateKind::Queued, true, true) => "o",
        (PromptStateKind::Completed, _, false) => "✓",
        (PromptStateKind::Completed, _, true) => "+",
        (PromptStateKind::AuthRequired, _, false) => "⚿",
        (PromptStateKind::AuthRequired, _, true) => "K",
        (PromptStateKind::Idle, _, _) => return None,
    };

    let body = if out.state == PromptStateKind::AuthRequired {
        match out
            .cluster
            .as_deref()
            .map(sanitize_prompt_token)
            .filter(|s| !s.is_empty())
        {
            Some(cluster) => format!("{glyph} 2FA {cluster}"),
            None => format!("{glyph} 2FA login"),
        }
    } else {
        let mut parts: Vec<String> = Vec::new();
        if let Some(job_id) = out
            .job_id
            .as_deref()
            .map(sanitize_prompt_token)
            .filter(|s| !s.is_empty())
        {
            parts.push(format!("{glyph} #{job_id}"));
        } else {
            parts.push(glyph.to_string());
        }
        match out.state {
            PromptStateKind::Failed => {
                parts.push(
                    out.scheduler_state
                        .as_deref()
                        .map(sanitize_prompt_token)
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| "FAILED".to_string()),
                );
            }
            PromptStateKind::Queued => {
                parts.push("PENDING".to_string());
            }
            PromptStateKind::Completed => {
                parts.push("DONE".to_string());
            }
            PromptStateKind::NeedsAction | PromptStateKind::Running | PromptStateKind::Degraded => {
                if out.state == PromptStateKind::NeedsAction {
                    parts.push("NEEDS ACTION".to_string());
                } else if out.state == PromptStateKind::Degraded {
                    parts.push("DEGRADED".to_string());
                }
                if let Some(gpu) = out.gpu_util_pct.filter(|v| v.is_finite()) {
                    parts.push(format!("{gpu:.0}% GPU"));
                } else if let Some(cpu) = out.cpu_util_pct.filter(|v| v.is_finite()) {
                    parts.push(format!("{cpu:.0}% CPU"));
                } else if out.state == PromptStateKind::Running {
                    parts.push("RUNNING".to_string());
                }
                if let Some(phase) = out
                    .active_phase
                    .as_deref()
                    .map(sanitize_prompt_token)
                    .filter(|s| !s.is_empty())
                {
                    parts.push(phase);
                }
            }
            PromptStateKind::AuthRequired | PromptStateKind::Idle => {}
        }
        if let Some(elapsed) = out.elapsed_seconds
            && out.state != PromptStateKind::Queued
        {
            parts.push(format_duration_human(elapsed));
        }
        if out.stale {
            let tag = if out.freshness.as_deref() == Some("auth_required") {
                "(sign-in)".to_string()
            } else if let Some(age) = out.age_seconds.filter(|&s| s >= 60) {
                format!("({} old)", format_short_prompt_age(age))
            } else if out.freshness.as_deref() == Some("offline") {
                "(offline)".to_string()
            } else {
                "(stale)".to_string()
            };
            parts.push(tag);
        }
        if out.extra_jobs > 0 {
            parts.push(format!("(+{})", out.extra_jobs));
        }
        parts.join(" ")
    };

    match format {
        PromptFormat::Text | PromptFormat::Json => Some(body),
        PromptFormat::Starship => {
            let color_enabled = match current_color_policy() {
                ColorPolicy::Never => false,
                ColorPolicy::Always => true,
                ColorPolicy::Auto => env::var_os("NO_COLOR").is_none_or(|v| v.is_empty()),
            };
            if !color_enabled {
                return Some(body);
            }
            let ansi = match (out.state, out.stale) {
                (PromptStateKind::Failed, _) => "\x1b[1;31m",
                (PromptStateKind::NeedsAction, false) => "\x1b[1;33m",
                (PromptStateKind::NeedsAction, true) => "\x1b[33m",
                (PromptStateKind::Degraded, _) => "\x1b[33m",
                (PromptStateKind::AuthRequired, _) => "\x1b[34m",
                (PromptStateKind::Queued, _) => "\x1b[36m",
                (_, true) => "\x1b[2m",
                (PromptStateKind::Running, false) => "\x1b[32m",
                (PromptStateKind::Completed, false) => "\x1b[2;32m",
                (PromptStateKind::Idle, _) => "",
            };
            Some(format!("{ansi}{body}\x1b[0m"))
        }
        PromptFormat::Tmux => {
            let color = match (out.state, out.stale) {
                (PromptStateKind::Failed, _) => "red,bold",
                (PromptStateKind::NeedsAction, false) => "yellow,bold",
                (PromptStateKind::NeedsAction, true) => "yellow",
                (PromptStateKind::Degraded, _) => "yellow",
                (PromptStateKind::AuthRequired, _) => "blue",
                (PromptStateKind::Queued, _) => "cyan",
                (_, true) => "colour245",
                (PromptStateKind::Running, false) => "green",
                (PromptStateKind::Completed, false) => "colour245",
                (PromptStateKind::Idle, _) => "default",
            };
            let escaped = body.replace('#', "##");
            Some(format!("#[fg={color}]{escaped}#[default]"))
        }
    }
}
