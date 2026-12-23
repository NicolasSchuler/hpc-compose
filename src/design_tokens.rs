//! Unified WCAG 2.1 AA, CIELAB, and Machado-2009 CVD-verified visual design
//! tokens shared across the `watch` TUI, deterministic Rust SVG writer,
//! zero-CDN offline HTML report, and external companions.

use std::sync::OnceLock;

use serde::{Deserialize, Serialize};

/// Checked-in canonical design token JSON (`schema/design-tokens.json`).
pub(crate) const DESIGN_TOKENS_JSON: &str = include_str!("../schema/design-tokens.json");

static TOKENS: OnceLock<DesignTokens> = OnceLock::new();

/// Returns the parsed singleton [`DesignTokens`] loaded from
/// `schema/design-tokens.json`.
#[must_use]
pub(crate) fn design_tokens() -> &'static DesignTokens {
    TOKENS.get_or_init(|| {
        serde_json::from_str(DESIGN_TOKENS_JSON)
            .expect("checked-in schema/design-tokens.json must parse")
    })
}

/// Top-level visual design token schema (`schema/design-tokens.json`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct DesignTokens {
    pub(crate) schema_version: u32,
    pub(crate) name: String,
    pub(crate) typography: TypographyTokens,
    pub(crate) hatch: HatchTokens,
    pub(crate) glyphs: StatusGlyphTokens,
    pub(crate) telemetry_glyphs: TelemetryGlyphTokens,
    pub(crate) comparison_series: Vec<ComparisonSeriesToken>,
    pub(crate) palettes: ThemePalettes,
    pub(crate) sequential_ramp: SequentialRampTokens,
    pub(crate) dependency_edges: DependencyEdgeTokens,
}

/// Seven-step single-hue ramp for magnitude encodings such as utilization
/// heat strips. Each step is at least 5 CIE L* units from its neighbour, so
/// the order survives grayscale printing and color-vision deficiency. The
/// light ramp runs pale to dark; the dark ramp runs dim to bright.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SequentialRampTokens {
    pub(crate) light: Vec<String>,
    pub(crate) dark: Vec<String>,
}

/// Connector glyph, ASCII fallback, and print dash pattern for one
/// `depends_on` condition in a service dependency graph.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct DependencyEdgeToken {
    pub(crate) unicode: String,
    pub(crate) ascii: String,
    pub(crate) dash: Vec<u16>,
}

/// Edge styles for the three Compose `depends_on` conditions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct DependencyEdgeTokens {
    pub(crate) started: DependencyEdgeToken,
    pub(crate) healthy: DependencyEdgeToken,
    pub(crate) completed_successfully: DependencyEdgeToken,
}

impl DependencyEdgeTokens {
    /// Returns the edge style for a `depends_on` condition. Accepts both the
    /// Compose spelling (`service_healthy`) and the short form (`healthy`);
    /// anything unrecognised is drawn as a plain `started` edge.
    #[must_use]
    pub(crate) fn for_condition(&self, condition: &str) -> &DependencyEdgeToken {
        match condition {
            "healthy" | "service_healthy" => &self.healthy,
            "completed_successfully" | "service_completed_successfully" => {
                &self.completed_successfully
            }
            _ => &self.started,
        }
    }
}

/// Typography and anti-jitter numeric rules.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct TypographyTokens {
    pub(crate) sans: String,
    pub(crate) mono: String,
    pub(crate) tabular_nums: bool,
    pub(crate) null_placeholder: String,
    pub(crate) figure_space: String,
    pub(crate) never_truncate_job_id: bool,
}

/// Mandatory 45-degree hatch geometry for `not_observed` telemetry regions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct HatchTokens {
    pub(crate) angle_deg: u16,
    pub(crate) stroke_width_pt: f64,
    pub(crate) pitch_pt: f64,
}

/// One canonical glyph and its ASCII fallback(s).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct GlyphPair {
    pub(crate) unicode: String,
    pub(crate) hollow: Option<String>,
    pub(crate) ascii: String,
    pub(crate) hollow_ascii: Option<String>,
    pub(crate) tui_2col: Option<String>,
}

/// Six canonical status and freshness glyphs.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct StatusGlyphTokens {
    pub(crate) action_required: GlyphPair,
    pub(crate) degraded: GlyphPair,
    pub(crate) healthy: GlyphPair,
    pub(crate) progressing: GlyphPair,
    pub(crate) completed: GlyphPair,
    pub(crate) auth_required: GlyphPair,
}

/// Telemetry pattern glyph + ASCII fallback.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SimpleGlyph {
    pub(crate) unicode: String,
    pub(crate) ascii: String,
}

/// Telemetry glyphs shared by TUI and text/table surfaces.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct TelemetryGlyphTokens {
    pub(crate) useful_compute: SimpleGlyph,
    pub(crate) declared_idle: SimpleGlyph,
    pub(crate) undeclared_idle: SimpleGlyph,
    pub(crate) not_observed: SimpleGlyph,
    pub(crate) lower_bound_prefix: SimpleGlyph,
}

/// Colorblind-safe Okabe-Ito comparison series color + print dash pattern.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ComparisonSeriesToken {
    pub(crate) light: String,
    pub(crate) dark: String,
    pub(crate) dash: Vec<u16>,
}

/// Light and dark mode palettes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ThemePalettes {
    pub(crate) light: ThemePalette,
    pub(crate) dark: ThemePalette,
}

/// One theme palette (`light` or `dark`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ThemePalette {
    pub(crate) neutrals: NeutralPalette,
    pub(crate) attention: AttentionPalette,
    pub(crate) freshness: FreshnessPalette,
    pub(crate) telemetry: TelemetryPalette,
}

/// Neutral surface, border, and text colors.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct NeutralPalette {
    pub(crate) surface_base: String,
    pub(crate) surface_card: String,
    pub(crate) surface_inset: String,
    pub(crate) border_hairline: String,
    pub(crate) border_control: String,
    pub(crate) text_primary: String,
    pub(crate) text_secondary: String,
    pub(crate) text_muted: String,
}

/// Attention state colors (fill, label, optional keyline, banner tint).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct AttentionColorToken {
    pub(crate) fill: String,
    pub(crate) label: String,
    pub(crate) keyline: Option<String>,
    pub(crate) keyline_width_pt: f64,
    pub(crate) banner_tint: String,
}

/// All five attention state tokens.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct AttentionPalette {
    pub(crate) action_required: AttentionColorToken,
    pub(crate) degraded: AttentionColorToken,
    pub(crate) healthy: AttentionColorToken,
    pub(crate) progressing: AttentionColorToken,
    pub(crate) completed: AttentionColorToken,
}

/// Auth-required freshness color token.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct AuthFreshnessToken {
    pub(crate) glyph_fill: String,
    pub(crate) banner_label: String,
    pub(crate) banner_tint: String,
}

/// Stale/offline hollow freshness token.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct HollowFreshnessToken {
    pub(crate) glyph_fill: String,
    pub(crate) hollow: bool,
}

/// Freshness state tokens.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FreshnessPalette {
    pub(crate) auth_required: AuthFreshnessToken,
    pub(crate) stale: HollowFreshnessToken,
    pub(crate) offline: HollowFreshnessToken,
}

/// Telemetry encoding colors.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct TelemetryPalette {
    pub(crate) useful_compute: String,
    pub(crate) declared_idle: String,
    pub(crate) undeclared_idle: String,
    pub(crate) not_observed_bg: String,
    pub(crate) not_observed_hatch: String,
    pub(crate) power_energy: String,
}

/// Renders CSS custom properties for Light (default & print) and Dark themes
/// directly from `schema/design-tokens.json`.
#[must_use]
pub(crate) fn render_css_variables(tokens: &DesignTokens) -> String {
    let l = &tokens.palettes.light;
    let d = &tokens.palettes.dark;
    format!(
        ":root,[data-theme=\"light\"]{{\
color-scheme:light;\
--font-sans:{sans};\
--font-mono:{mono};\
--surface-base:{l_base};\
--surface-card:{l_card};\
--surface-inset:{l_inset};\
--border-hairline:{l_hair};\
--border-control:{l_ctrl};\
--text-primary:{l_tp};\
--text-secondary:{l_ts};\
--text-muted:{l_tm};\
--attn-action-fill:{l_af};\
--attn-action-label:{l_al};\
--attn-action-tint:{l_at};\
--attn-degraded-fill:{l_df};\
--attn-degraded-label:{l_dl};\
--attn-degraded-keyline:{l_dk};\
--attn-degraded-tint:{l_dt};\
--attn-healthy-fill:{l_hf};\
--attn-healthy-label:{l_hl};\
--attn-healthy-tint:{l_ht};\
--fresh-auth-glyph:{l_ag};\
--fresh-auth-label:{l_alb};\
--fresh-auth-tint:{l_ati};\
--tel-useful:{l_tu};\
--tel-declared-idle:{l_tdi};\
--tel-undeclared-idle:{l_tui};\
--tel-unobserved-bg:{l_tub};\
--tel-unobserved-hatch:{l_tuh};\
--tel-power:{l_tpw};\
{l_series}{l_ramp}{edge_dash}}}\n\
@media screen and (prefers-color-scheme:dark){{:root:not([data-theme=\"light\"]){{\
color-scheme:dark;\
--surface-base:{d_base};\
--surface-card:{d_card};\
--surface-inset:{d_inset};\
--border-hairline:{d_hair};\
--border-control:{d_ctrl};\
--text-primary:{d_tp};\
--text-secondary:{d_ts};\
--text-muted:{d_tm};\
--attn-action-fill:{d_af};\
--attn-action-label:{d_al};\
--attn-action-tint:{d_at};\
--attn-degraded-fill:{d_df};\
--attn-degraded-label:{d_dl};\
--attn-degraded-keyline:{d_dk};\
--attn-degraded-tint:{d_dt};\
--attn-healthy-fill:{d_hf};\
--attn-healthy-label:{d_hl};\
--attn-healthy-tint:{d_ht};\
--fresh-auth-glyph:{d_ag};\
--fresh-auth-label:{d_alb};\
--fresh-auth-tint:{d_ati};\
--tel-useful:{d_tu};\
--tel-declared-idle:{d_tdi};\
--tel-undeclared-idle:{d_tui};\
--tel-unobserved-bg:{d_tub};\
--tel-unobserved-hatch:{d_tuh};\
--tel-power:{d_tpw};\
{d_series}{d_ramp}}}}}\n\
@media screen{{[data-theme=\"dark\"]{{\
color-scheme:dark;\
--surface-base:{d_base};\
--surface-card:{d_card};\
--surface-inset:{d_inset};\
--border-hairline:{d_hair};\
--border-control:{d_ctrl};\
--text-primary:{d_tp};\
--text-secondary:{d_ts};\
--text-muted:{d_tm};\
--attn-action-fill:{d_af};\
--attn-action-label:{d_al};\
--attn-action-tint:{d_at};\
--attn-degraded-fill:{d_df};\
--attn-degraded-label:{d_dl};\
--attn-degraded-keyline:{d_dk};\
--attn-degraded-tint:{d_dt};\
--attn-healthy-fill:{d_hf};\
--attn-healthy-label:{d_hl};\
--attn-healthy-tint:{d_ht};\
--fresh-auth-glyph:{d_ag};\
--fresh-auth-label:{d_alb};\
--fresh-auth-tint:{d_ati};\
--tel-useful:{d_tu};\
--tel-declared-idle:{d_tdi};\
--tel-undeclared-idle:{d_tui};\
--tel-unobserved-bg:{d_tub};\
--tel-unobserved-hatch:{d_tuh};\
--tel-power:{d_tpw};\
{d_series}{d_ramp}}}}}",
        sans = tokens.typography.sans,
        mono = tokens.typography.mono,
        l_base = l.neutrals.surface_base,
        l_card = l.neutrals.surface_card,
        l_inset = l.neutrals.surface_inset,
        l_hair = l.neutrals.border_hairline,
        l_ctrl = l.neutrals.border_control,
        l_tp = l.neutrals.text_primary,
        l_ts = l.neutrals.text_secondary,
        l_tm = l.neutrals.text_muted,
        l_af = l.attention.action_required.fill,
        l_al = l.attention.action_required.label,
        l_at = l.attention.action_required.banner_tint,
        l_df = l.attention.degraded.fill,
        l_dl = l.attention.degraded.label,
        l_dk = l
            .attention
            .degraded
            .keyline
            .as_deref()
            .unwrap_or("transparent"),
        l_dt = l.attention.degraded.banner_tint,
        l_hf = l.attention.healthy.fill,
        l_hl = l.attention.healthy.label,
        l_ht = l.attention.healthy.banner_tint,
        l_ag = l.freshness.auth_required.glyph_fill,
        l_alb = l.freshness.auth_required.banner_label,
        l_ati = l.freshness.auth_required.banner_tint,
        l_tu = l.telemetry.useful_compute,
        l_tdi = l.telemetry.declared_idle,
        l_tui = l.telemetry.undeclared_idle,
        l_tub = l.telemetry.not_observed_bg,
        l_tuh = l.telemetry.not_observed_hatch,
        l_tpw = l.telemetry.power_energy,
        d_base = d.neutrals.surface_base,
        d_card = d.neutrals.surface_card,
        d_inset = d.neutrals.surface_inset,
        d_hair = d.neutrals.border_hairline,
        d_ctrl = d.neutrals.border_control,
        d_tp = d.neutrals.text_primary,
        d_ts = d.neutrals.text_secondary,
        d_tm = d.neutrals.text_muted,
        d_af = d.attention.action_required.fill,
        d_al = d.attention.action_required.label,
        d_at = d.attention.action_required.banner_tint,
        d_df = d.attention.degraded.fill,
        d_dl = d.attention.degraded.label,
        d_dk = d
            .attention
            .degraded
            .keyline
            .as_deref()
            .unwrap_or("transparent"),
        d_dt = d.attention.degraded.banner_tint,
        d_hf = d.attention.healthy.fill,
        d_hl = d.attention.healthy.label,
        d_ht = d.attention.healthy.banner_tint,
        d_ag = d.freshness.auth_required.glyph_fill,
        d_alb = d.freshness.auth_required.banner_label,
        d_ati = d.freshness.auth_required.banner_tint,
        d_tu = d.telemetry.useful_compute,
        d_tdi = d.telemetry.declared_idle,
        d_tui = d.telemetry.undeclared_idle,
        d_tub = d.telemetry.not_observed_bg,
        d_tuh = d.telemetry.not_observed_hatch,
        d_tpw = d.telemetry.power_energy,
        l_series = tokens
            .comparison_series
            .iter()
            .enumerate()
            .map(|(i, s)| format!("--series-{i}:{};", s.light))
            .collect::<String>(),
        d_series = tokens
            .comparison_series
            .iter()
            .enumerate()
            .map(|(i, s)| format!("--series-{i}:{};", s.dark))
            .collect::<String>(),
        l_ramp = ramp_css_variables(&tokens.sequential_ramp.light),
        d_ramp = ramp_css_variables(&tokens.sequential_ramp.dark),
        edge_dash = edge_dash_css_variables(&tokens.dependency_edges),
    )
}

/// `--ramp-N` custom properties for one theme's sequential ramp.
fn ramp_css_variables(ramp: &[String]) -> String {
    ramp.iter()
        .enumerate()
        .map(|(i, hex)| format!("--ramp-{i}:{hex};"))
        .collect()
}

/// `--edge-dash-*` custom properties usable as SVG `stroke-dasharray`
/// values; an empty dash pattern is a solid line (`none`).
fn edge_dash_css_variables(edges: &DependencyEdgeTokens) -> String {
    [
        ("started", &edges.started),
        ("healthy", &edges.healthy),
        ("completed", &edges.completed_successfully),
    ]
    .into_iter()
    .map(|(name, edge)| {
        let dash = if edge.dash.is_empty() {
            "none".to_string()
        } else {
            edge.dash
                .iter()
                .map(u16::to_string)
                .collect::<Vec<_>>()
                .join(" ")
        };
        format!("--edge-dash-{name}:{dash};")
    })
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Machado, Oliveira & Fernandes (2009) severe (severity 1.0) simulation
    /// matrices, applied in linear sRGB.
    const MACHADO_2009_SEVERE: [(&str, [[f64; 3]; 3]); 3] = [
        (
            "protanopia",
            [
                [0.152286, 1.052583, -0.204868],
                [0.114503, 0.786281, 0.099216],
                [-0.003882, -0.048116, 1.051998],
            ],
        ),
        (
            "deuteranopia",
            [
                [0.367322, 0.860646, -0.227968],
                [0.280085, 0.672501, 0.047413],
                [-0.011820, 0.042940, 0.968881],
            ],
        ),
        (
            "tritanopia",
            [
                [1.255528, -0.076749, -0.178779],
                [-0.078411, 0.930809, 0.147602],
                [0.004733, 0.691367, 0.303900],
            ],
        ),
    ];

    fn parse_hex_rgb(hex: &str) -> [f64; 3] {
        let h = hex.strip_prefix('#').expect("hex prefix");
        assert_eq!(h.len(), 6, "6-digit hex color: {hex}");
        [
            u8::from_str_radix(&h[0..2], 16).unwrap() as f64 / 255.0,
            u8::from_str_radix(&h[2..4], 16).unwrap() as f64 / 255.0,
            u8::from_str_radix(&h[4..6], 16).unwrap() as f64 / 255.0,
        ]
    }

    fn srgb_to_linear(c: f64) -> f64 {
        if c <= 0.04045 {
            c / 12.92
        } else {
            ((c + 0.055) / 1.055).powf(2.4)
        }
    }

    fn relative_luminance(hex: &str) -> f64 {
        let [r, g, b] = parse_hex_rgb(hex).map(srgb_to_linear);
        0.2126 * r + 0.7152 * g + 0.0722 * b
    }

    fn contrast_ratio(a: &str, b: &str) -> f64 {
        let l1 = relative_luminance(a);
        let l2 = relative_luminance(b);
        (l1.max(l2) + 0.05) / (l1.min(l2) + 0.05)
    }

    fn rgb_to_lab(rgb_lin: [f64; 3]) -> [f64; 3] {
        let [r, g, b] = rgb_lin;
        let x = (0.4124564 * r + 0.3575761 * g + 0.1804375 * b) / 0.95047;
        let y = 0.2126729 * r + 0.7151522 * g + 0.0721750 * b;
        let z = (0.0193339 * r + 0.1191920 * g + 0.9503041 * b) / 1.08883;
        let f = |t: f64| {
            if t > 0.008856 {
                t.cbrt()
            } else {
                7.787 * t + 16.0 / 116.0
            }
        };
        let (fx, fy, fz) = (f(x), f(y), f(z));
        [116.0 * fy - 16.0, 500.0 * (fx - fy), 200.0 * (fy - fz)]
    }

    fn cie76(a: [f64; 3], b: [f64; 3]) -> f64 {
        ((a[0] - b[0]).powi(2) + (a[1] - b[1]).powi(2) + (a[2] - b[2]).powi(2)).sqrt()
    }

    fn apply_matrix(m: [[f64; 3]; 3], v: [f64; 3]) -> [f64; 3] {
        [
            (m[0][0] * v[0] + m[0][1] * v[1] + m[0][2] * v[2]).clamp(0.0, 1.0),
            (m[1][0] * v[0] + m[1][1] * v[1] + m[1][2] * v[2]).clamp(0.0, 1.0),
            (m[2][0] * v[0] + m[2][1] * v[1] + m[2][2] * v[2]).clamp(0.0, 1.0),
        ]
    }

    #[test]
    fn design_tokens_satisfy_wcag_aa_cielab_and_machado_cvd_contracts() {
        let t = design_tokens();
        assert_eq!(t.schema_version, 1);
        assert_eq!(t.hatch.angle_deg, 45);
        assert!((t.hatch.stroke_width_pt - 1.0).abs() < 1e-9);
        assert!((t.hatch.pitch_pt - 4.0).abs() < 1e-9);
        assert_eq!(t.typography.null_placeholder, "\u{2014}");
        assert!(t.typography.tabular_nums);
        assert!(t.typography.never_truncate_job_id);

        let l = &t.palettes.light;
        let d = &t.palettes.dark;

        // Exact light auth_required banner label & amber non-darkening guardrails.
        assert_eq!(l.freshness.auth_required.banner_label, "#00669E");
        assert_eq!(l.attention.degraded.fill, "#E69F00");
        assert_eq!(d.attention.degraded.fill, "#E69F00");
        assert_eq!(l.attention.degraded.keyline.as_deref(), Some("#7A4B00"));
        assert!((l.attention.degraded.keyline_width_pt - 1.0).abs() < 1e-9);

        // Verify all 19 WCAG 2.1 AA contrast pairs.
        let pairs: &[(&str, &str, &str, f64)] = &[
            (
                "light text.primary on base",
                &l.neutrals.text_primary,
                &l.neutrals.surface_base,
                4.5,
            ),
            (
                "light text.secondary on base",
                &l.neutrals.text_secondary,
                &l.neutrals.surface_base,
                4.5,
            ),
            (
                "light text.muted on base",
                &l.neutrals.text_muted,
                &l.neutrals.surface_base,
                4.5,
            ),
            (
                "light text.muted on card",
                &l.neutrals.text_muted,
                &l.neutrals.surface_card,
                4.5,
            ),
            (
                "light text.secondary on inset",
                &l.neutrals.text_secondary,
                &l.neutrals.surface_inset,
                4.5,
            ),
            (
                "light hatch muted on inset (non-text >= 3:1)",
                &l.telemetry.not_observed_hatch,
                &l.telemetry.not_observed_bg,
                3.0,
            ),
            (
                "dark text.primary on base",
                &d.neutrals.text_primary,
                &d.neutrals.surface_base,
                4.5,
            ),
            (
                "dark text.secondary on base",
                &d.neutrals.text_secondary,
                &d.neutrals.surface_base,
                4.5,
            ),
            (
                "dark text.muted on base",
                &d.neutrals.text_muted,
                &d.neutrals.surface_base,
                4.5,
            ),
            (
                "dark text.muted on card",
                &d.neutrals.text_muted,
                &d.neutrals.surface_card,
                4.5,
            ),
            (
                "dark text.secondary on inset",
                &d.neutrals.text_secondary,
                &d.neutrals.surface_inset,
                4.5,
            ),
            (
                "light action_required label on tint",
                &l.attention.action_required.label,
                &l.attention.action_required.banner_tint,
                4.5,
            ),
            (
                "dark action_required label on tint",
                &d.attention.action_required.label,
                &d.attention.action_required.banner_tint,
                4.5,
            ),
            (
                "light degraded label on tint",
                &l.attention.degraded.label,
                &l.attention.degraded.banner_tint,
                4.5,
            ),
            (
                "dark degraded label on tint",
                &d.attention.degraded.label,
                &d.attention.degraded.banner_tint,
                4.5,
            ),
            (
                "light healthy label on tint",
                &l.attention.healthy.label,
                &l.attention.healthy.banner_tint,
                4.5,
            ),
            (
                "dark healthy label on tint",
                &d.attention.healthy.label,
                &d.attention.healthy.banner_tint,
                4.5,
            ),
            (
                "light auth_required banner label on tint",
                &l.freshness.auth_required.banner_label,
                &l.freshness.auth_required.banner_tint,
                4.5,
            ),
            (
                "dark auth_required banner label on tint",
                &d.freshness.auth_required.banner_label,
                &d.freshness.auth_required.banner_tint,
                4.5,
            ),
        ];
        for (name, fg, bg, min_ratio) in pairs {
            let ratio = contrast_ratio(fg, bg);
            assert!(
                ratio >= *min_ratio,
                "{name}: contrast {ratio:.2}:1 below {min_ratio}:1 ({fg} on {bg})"
            );
        }

        // CIELAB lightness separation between useful_compute and declared_idle (>= 20 L* units).
        let useful_lab = rgb_to_lab(parse_hex_rgb(&l.telemetry.useful_compute).map(srgb_to_linear));
        let decl_lab = rgb_to_lab(parse_hex_rgb(&l.telemetry.declared_idle).map(srgb_to_linear));
        assert!((decl_lab[0] - useful_lab[0]).abs() >= 20.0);

        // Machado-2009 severe protanopia, deuteranopia, and tritanopia separation between
        // action_required vermilion (#D55E00) and auth_required blue (#0072B2).
        let machado_matrices = &MACHADO_2009_SEVERE;
        let verm_lin = parse_hex_rgb(&l.attention.action_required.fill).map(srgb_to_linear);
        let blue_lin = parse_hex_rgb(&l.freshness.auth_required.glyph_fill).map(srgb_to_linear);
        for (cvd, mat) in machado_matrices {
            let d_e = cie76(
                rgb_to_lab(apply_matrix(*mat, verm_lin)),
                rgb_to_lab(apply_matrix(*mat, blue_lin)),
            );
            assert!(
                d_e >= 25.0,
                "Machado-2009 {cvd} CIE76 separation {d_e:.1} too small between vermilion and blue"
            );
        }

        // CSS variable generation contains both light and screen-scoped dark tokens.
        let css = render_css_variables(t);
        assert!(css.contains("--fresh-auth-label:#00669E"));
        assert!(css.contains("--attn-degraded-keyline:#7A4B00"));
        assert!(css.contains("@media screen{[data-theme=\"dark\"]{"));
        assert!(css.contains("@media screen and (prefers-color-scheme:dark)"));
        assert!(css.contains("--series-0:"));
        // The annotations panel's neutral borders use text_secondary on surface_inset (>= 4.5:1).
        assert!(
            contrast_ratio(&l.neutrals.text_secondary, &l.neutrals.surface_inset) >= 4.5,
            "light text_secondary on surface_inset must meet WCAG AA"
        );
        assert!(
            contrast_ratio(&l.neutrals.text_primary, &l.neutrals.surface_inset) >= 4.5,
            "light text_primary on surface_inset must meet WCAG AA"
        );
        assert_eq!(t.glyphs.action_required.unicode, "\u{2717}");
        assert_eq!(t.glyphs.degraded.unicode, "\u{25b2}");
        assert_eq!(t.glyphs.healthy.unicode, "\u{25cf}");
        assert_eq!(t.glyphs.progressing.unicode, "\u{25d0}");
        assert_eq!(t.glyphs.completed.unicode, "\u{2713}");
        assert_eq!(t.glyphs.auth_required.unicode, "\u{26bf}");
    }

    fn lightness(rgb_lin: [f64; 3]) -> f64 {
        rgb_to_lab(rgb_lin)[0]
    }

    /// Asserts that L* strictly increases or strictly decreases along `values`
    /// with every step at least `min_step` apart.
    fn assert_monotonic_lightness(label: &str, values: &[f64], min_step: f64) {
        let ascending = values.last() > values.first();
        for (i, pair) in values.windows(2).enumerate() {
            let step = if ascending {
                pair[1] - pair[0]
            } else {
                pair[0] - pair[1]
            };
            assert!(
                step >= min_step,
                "{label}: L* step {i}->{} is {step:.2} (< {min_step}); L* = {values:.1?}",
                i + 1
            );
        }
    }

    /// Every pair of comparison series stays apart in both themes, not only
    /// neighbours in the list: a page with two or six groups can put any two
    /// of them on top of each other. The dash pattern is a second cue, so the
    /// floor under simulated color blindness is lower than the one for normal
    /// vision, but no pair may collapse into one color.
    #[test]
    fn every_comparison_series_pair_is_distinguishable_with_and_without_cvd() {
        const MIN_NORMAL_DELTA_E: f64 = 30.0;
        const MIN_CVD_DELTA_E: f64 = 10.0;
        const MIN_CARD_CONTRAST: f64 = 3.0;
        let t = design_tokens();
        assert_eq!(t.comparison_series.len(), 6);
        let light: Vec<&str> = t
            .comparison_series
            .iter()
            .map(|s| s.light.as_str())
            .collect();
        let dark: Vec<&str> = t
            .comparison_series
            .iter()
            .map(|s| s.dark.as_str())
            .collect();
        for (theme, series) in [("light", &light), ("dark", &dark)] {
            for (i, a) in series.iter().enumerate() {
                for (j, b) in series.iter().enumerate().skip(i + 1) {
                    let a_lin = parse_hex_rgb(a).map(srgb_to_linear);
                    let b_lin = parse_hex_rgb(b).map(srgb_to_linear);
                    let normal = cie76(rgb_to_lab(a_lin), rgb_to_lab(b_lin));
                    assert!(
                        normal >= MIN_NORMAL_DELTA_E,
                        "{theme} series {i} ({a}) and {j} ({b}): delta E {normal:.1} in normal vision"
                    );
                    for (cvd, matrix) in &MACHADO_2009_SEVERE {
                        let simulated = cie76(
                            rgb_to_lab(apply_matrix(*matrix, a_lin)),
                            rgb_to_lab(apply_matrix(*matrix, b_lin)),
                        );
                        assert!(
                            simulated >= MIN_CVD_DELTA_E,
                            "{theme} series {i} ({a}) and {j} ({b}): delta E {simulated:.1} under {cvd}"
                        );
                    }
                }
            }
        }
        // The dark colors are drawn on the card and, in the header, on the page.
        let neutrals = &t.palettes.dark.neutrals;
        for (i, color) in dark.iter().enumerate() {
            for surface in [&neutrals.surface_card, &neutrals.surface_base] {
                let contrast = contrast_ratio(color, surface);
                assert!(
                    contrast >= MIN_CARD_CONTRAST,
                    "dark series {i} ({color}) on {surface}: contrast {contrast:.2}"
                );
            }
        }
    }

    #[test]
    fn sequential_ramps_are_monotonic_in_lightness_and_under_machado_cvd() {
        let t = design_tokens();
        for (theme, ramp, expect_ascending) in [
            ("light", &t.sequential_ramp.light, false),
            ("dark", &t.sequential_ramp.dark, true),
        ] {
            assert_eq!(ramp.len(), 7, "{theme} ramp must have seven steps");
            let linear: Vec<[f64; 3]> = ramp
                .iter()
                .map(|hex| parse_hex_rgb(hex).map(srgb_to_linear))
                .collect();
            let l_star: Vec<f64> = linear.iter().copied().map(lightness).collect();
            assert_eq!(
                l_star.last() > l_star.first(),
                expect_ascending,
                "{theme} ramp runs the wrong way: L* = {l_star:.1?}"
            );
            assert_monotonic_lightness(&format!("{theme} ramp"), &l_star, 5.0);

            // The order must survive every severe Machado-2009 simulation. The
            // simulated steps may compress, so only strict ordering is required.
            for (cvd, matrix) in &MACHADO_2009_SEVERE {
                let simulated: Vec<f64> = linear
                    .iter()
                    .map(|rgb| lightness(apply_matrix(*matrix, *rgb)))
                    .collect();
                assert_monotonic_lightness(&format!("{theme} ramp under {cvd}"), &simulated, 0.5);
                assert_eq!(
                    simulated.last() > simulated.first(),
                    expect_ascending,
                    "{theme} ramp under {cvd} reverses direction: L* = {simulated:.1?}"
                );
            }
        }

        let css = render_css_variables(t);
        assert!(css.contains("--ramp-0:#EEF6F3;--ramp-1:#CDE8DE;"));
        assert!(css.contains("--ramp-6:#9BEBD3;"));
    }

    #[test]
    fn dependency_edges_cover_every_compose_condition_with_ascii_fallbacks() {
        let edges = &design_tokens().dependency_edges;
        assert_eq!(edges.started.unicode, "\u{2500}\u{25b6}");
        assert_eq!(edges.healthy.unicode, "\u{2550}\u{25b6}");
        assert_eq!(edges.completed_successfully.unicode, "\u{2504}\u{25b6}");
        assert_eq!(edges.for_condition("service_healthy").ascii, "=>");
        assert_eq!(edges.for_condition("healthy").ascii, "=>");
        assert_eq!(
            edges.for_condition("service_completed_successfully").ascii,
            "..>"
        );
        assert_eq!(edges.for_condition("service_started").ascii, "->");
        assert_eq!(edges.for_condition("unknown").ascii, "->");
        for edge in [
            &edges.started,
            &edges.healthy,
            &edges.completed_successfully,
        ] {
            assert!(edge.ascii.is_ascii(), "ASCII fallback {:?}", edge.ascii);
            assert!(
                edge.dash.len() % 2 == 0,
                "dash pattern pairs: {:?}",
                edge.dash
            );
        }
        // Dash patterns distinguish the edge kinds in print, where color is lost.
        assert!(edges.started.dash.is_empty());
        assert_ne!(edges.healthy.dash, edges.completed_successfully.dash);

        let css = render_css_variables(design_tokens());
        assert!(css.contains("--edge-dash-started:none;"));
        assert!(css.contains("--edge-dash-healthy:6 2;"));
        assert!(css.contains("--edge-dash-completed:2 2;"));
    }

    #[test]
    fn dark_theme_css_emits_degraded_keyline_token_instead_of_hardcoding_transparent() {
        let mut tokens = design_tokens().clone();
        tokens.palettes.dark.attention.degraded.keyline = Some("#F0B840".to_string());
        let css = render_css_variables(&tokens);
        assert_eq!(
            css.matches("--attn-degraded-keyline:#F0B840;").count(),
            2,
            "both prefers-color-scheme:dark and [data-theme=\"dark\"] must emit dark.attention.degraded.keyline:\n{css}"
        );

        tokens.palettes.dark.attention.degraded.keyline = None;
        let fallback_css = render_css_variables(&tokens);
        assert_eq!(
            fallback_css
                .matches("--attn-degraded-keyline:transparent;")
                .count(),
            2
        );
    }
}
