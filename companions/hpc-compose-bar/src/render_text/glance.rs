//! Shared compact glance summary and `tmux` status-line renderer.

use crate::config::GlanceMode;
use crate::icons::pet_state_text_twin;
use crate::snapshot::{
    BarSnapshot, Freshness, VisualAttention, derive_pet_state, effective_freshness,
};
use crate::tokens::{ThemePalette, design_tokens};

use super::{auth_glyph, glance_suffix, glyph_for};

fn fmt_count(n: usize, fig_space: &str) -> String {
    if n >= 10 {
        "9+".to_string()
    } else {
        format!("{n}{fig_space}")
    }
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

fn attention_color(
    attention: VisualAttention,
    pal: &ThemePalette,
    light_theme: bool,
    hollow: bool,
) -> &str {
    if hollow {
        return pal.neutrals.text_muted.as_str();
    }
    match attention {
        VisualAttention::ActionRequired => {
            if light_theme {
                pal.attention.action_required.label.as_str()
            } else {
                pal.attention.action_required.fill.as_str()
            }
        }
        VisualAttention::Degraded => {
            if light_theme {
                pal.attention.degraded.label.as_str()
            } else {
                pal.attention.degraded.fill.as_str()
            }
        }
        VisualAttention::Progressing => pal.neutrals.text_primary.as_str(),
        VisualAttention::Healthy => pal.attention.healthy.fill.as_str(),
        VisualAttention::Completed | VisualAttention::None => pal.neutrals.text_secondary.as_str(),
    }
}

fn render_glance_inner(snapshot: &BarSnapshot, now_unix: u64, options: RenderOptions) -> String {
    let RenderOptions {
        mode,
        styled,
        light_theme,
        pet,
        ascii,
    } = options;
    let pal = if light_theme {
        &design_tokens().palettes.light
    } else {
        &design_tokens().palettes.dark
    };
    let fresh = effective_freshness(snapshot, now_unix);
    // Old data dims colors (when styled) while keeping solid status shapes so
    // healthy and running stay distinct; `glance_suffix` says how old.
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
        let pet_state = derive_pet_state(snapshot, now_unix);
        format!("{} ", pet_state_text_twin(pet_state, fresh, ascii))
    } else {
        String::new()
    };
    let suffix = glance_suffix(snapshot, now_unix);
    let suffix = if styled && !suffix.is_empty() {
        format!("#[fg={}]{suffix}#[fg=default]", pal.neutrals.text_muted)
    } else {
        suffix
    };

    let paint = |glyph: String, color: &str| -> String {
        if styled {
            format!("#[fg={color}]{glyph}#[fg=default]")
        } else {
            glyph
        }
    };

    let auth_color = pal.freshness.auth_required.glyph_fill.as_str();

    if effective_mode == GlanceMode::Icon {
        let mut out = paint(
            glyph_for(snapshot.worst_attention, false, ascii),
            attention_color(snapshot.worst_attention, pal, light_theme, hollow),
        );
        if fresh == Freshness::AuthRequired {
            out.push_str(&paint(auth_glyph(ascii), auth_color));
        }
        return format!("{pet_prefix}{out}{suffix}");
    }

    let groups = [
        (
            VisualAttention::ActionRequired,
            snapshot.counts.action_required,
        ),
        (VisualAttention::Degraded, snapshot.counts.degraded),
        (VisualAttention::Progressing, snapshot.counts.progressing),
        (VisualAttention::Healthy, snapshot.counts.healthy),
        (VisualAttention::Completed, snapshot.counts.completed_unseen),
    ];

    let mut parts = Vec::new();
    for (att, n) in groups {
        if n > 0 {
            let g = paint(
                glyph_for(att, false, ascii),
                attention_color(att, pal, light_theme, hollow),
            );
            parts.push(format!("{g}{}", fmt_count(n, fig)));
            if effective_mode == GlanceMode::Worst {
                break;
            }
        }
    }

    if effective_mode == GlanceMode::Worst && !styled {
        let mut body = if parts.is_empty() {
            glyph_for(VisualAttention::None, false, ascii)
        } else {
            parts.join("")
        };
        if fresh == Freshness::AuthRequired {
            body.push_str(&auth_glyph(ascii));
        }
        return format!("{pet_prefix}{body}{suffix}");
    }

    if snapshot.counts.auth_required_clusters > 0 {
        let g = paint(auth_glyph(ascii), auth_color);
        parts.push(format!(
            "{g}{}",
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

/// Renders the compact glance summary string shared by tmux, SwiftBar header, and Waybar.
#[must_use]
pub fn render_glance_text(
    snapshot: &BarSnapshot,
    now_unix: u64,
    mode: GlanceMode,
    pet: bool,
    ascii: bool,
) -> String {
    render_glance_inner(
        snapshot,
        now_unix,
        RenderOptions {
            mode,
            styled: false,
            light_theme: false,
            pet,
            ascii,
        },
    )
}

/// Renders a single-line `tmux` status string (never emits a trailing newline
/// diagnostic; uses `#[fg=default]` rather than `#[default]` when styled).
/// It carries only glyphs and counts, never remote text; remote text bound
/// for tmux must go through [`crate::sanitize::escape_tmux_text`].
#[must_use]
pub fn render_tmux(snapshot: &BarSnapshot, now_unix: u64, options: RenderOptions) -> String {
    render_glance_inner(snapshot, now_unix, options)
}
