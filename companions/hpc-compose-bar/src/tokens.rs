//! Loads the canonical shared visual design tokens (`schema/design-tokens.json`)
//! without linking against core `hpc-compose` Rust internals.

use std::sync::OnceLock;

use serde::Deserialize;

/// Raw JSON source embedded from `schema/design-tokens.json`.
pub const DESIGN_TOKENS_JSON: &str = include_str!("../../../schema/design-tokens.json");

static TOKENS: OnceLock<DesignTokens> = OnceLock::new();

/// Returns the parsed, lazily initialized shared [`DesignTokens`].
#[must_use]
pub fn design_tokens() -> &'static DesignTokens {
    TOKENS.get_or_init(|| {
        serde_json::from_str(DESIGN_TOKENS_JSON)
            .expect("checked-in schema/design-tokens.json must parse")
    })
}

/// Top-level visual design tokens shared across CLI, status lines, and menu-bar UIs.
#[derive(Debug, Clone, Deserialize)]
pub struct DesignTokens {
    /// Design-token schema version number.
    pub schema_version: u32,
    /// Shared typographic placeholders and spacing glyphs.
    pub typography: TypographyTokens,
    /// Status and freshness glyphs for Unicode and ASCII renderers.
    pub glyphs: StatusGlyphTokens,
    /// Light and dark color palettes.
    pub palettes: ThemePalettes,
}

/// Shared typography characters used across compact status renderers.
#[derive(Debug, Clone, Deserialize)]
pub struct TypographyTokens {
    /// Placeholder shown for absent numeric metrics (for example `—`).
    pub null_placeholder: String,
    /// Figure-width space for tabular alignment.
    pub figure_space: String,
}

/// Unicode and ASCII glyph variants for a single status state.
#[derive(Debug, Clone, Deserialize)]
pub struct GlyphPair {
    /// Filled Unicode glyph for live observations.
    pub unicode: String,
    /// Optional hollow Unicode glyph for stale/carried-forward observations.
    pub hollow: Option<String>,
    /// Filled ASCII fallback glyph.
    pub ascii: String,
    /// Optional hollow ASCII fallback glyph.
    pub hollow_ascii: Option<String>,
}

/// Status and freshness glyphs keyed by urgency and session state.
#[derive(Debug, Clone, Deserialize)]
pub struct StatusGlyphTokens {
    /// Glyph pair for jobs requiring immediate operator action.
    pub action_required: GlyphPair,
    /// Glyph pair for degraded jobs.
    pub degraded: GlyphPair,
    /// Glyph pair for healthy running jobs.
    pub healthy: GlyphPair,
    /// Glyph pair for queued or starting jobs.
    pub progressing: GlyphPair,
    /// Glyph pair for unseen completed jobs.
    pub completed: GlyphPair,
    /// Glyph pair for clusters requiring SSH sign-in.
    pub auth_required: GlyphPair,
}

/// Light and dark theme color palettes.
#[derive(Debug, Clone, Deserialize)]
pub struct ThemePalettes {
    /// Palette tuned for light desktop surfaces.
    pub light: ThemePalette,
    /// Palette tuned for dark desktop surfaces.
    pub dark: ThemePalette,
}

/// Complete color token set for one appearance theme.
#[derive(Debug, Clone, Deserialize)]
pub struct ThemePalette {
    /// Neutral foreground text hierarchy colors.
    pub neutrals: NeutralPalette,
    /// Semantic colors for job attention levels.
    pub attention: AttentionPalette,
    /// Semantic colors for freshness and authentication banners.
    pub freshness: FreshnessPalette,
}

/// Neutral text colors ordered by visual emphasis.
#[derive(Debug, Clone, Deserialize)]
pub struct NeutralPalette {
    /// Primary text hex color.
    pub text_primary: String,
    /// Secondary text hex color.
    pub text_secondary: String,
    /// Muted metadata text hex color.
    pub text_muted: String,
}

/// Color triplet for one semantic attention state.
#[derive(Debug, Clone, Deserialize)]
pub struct AttentionToken {
    /// Indicator fill hex color.
    pub fill: String,
    /// Text label hex color.
    pub label: String,
    /// Optional border/keyline hex color.
    pub keyline: Option<String>,
}

/// Semantic attention color tokens.
#[derive(Debug, Clone, Deserialize)]
pub struct AttentionPalette {
    /// Colors for `action_required` states.
    pub action_required: AttentionToken,
    /// Colors for `degraded` states.
    pub degraded: AttentionToken,
    /// Colors for `healthy` states.
    pub healthy: AttentionToken,
}

/// Colors for `auth_required` freshness indicators.
#[derive(Debug, Clone, Deserialize)]
pub struct AuthFreshnessToken {
    /// Glyph fill hex color.
    pub glyph_fill: String,
    /// Banner text hex color.
    pub banner_label: String,
}

/// Semantic freshness color tokens.
#[derive(Debug, Clone, Deserialize)]
pub struct FreshnessPalette {
    /// Colors for clusters needing SSH re-authentication.
    pub auth_required: AuthFreshnessToken,
}
