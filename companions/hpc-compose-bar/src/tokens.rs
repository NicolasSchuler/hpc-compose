//! Loads the canonical shared visual design tokens (`schema/design-tokens.json`)
//! without linking against core `hpc-compose` Rust internals.

use std::sync::OnceLock;

use serde::Deserialize;

pub const DESIGN_TOKENS_JSON: &str = include_str!("../../../schema/design-tokens.json");

static TOKENS: OnceLock<DesignTokens> = OnceLock::new();

#[must_use]
pub fn design_tokens() -> &'static DesignTokens {
    TOKENS.get_or_init(|| {
        serde_json::from_str(DESIGN_TOKENS_JSON)
            .expect("checked-in schema/design-tokens.json must parse")
    })
}

#[derive(Debug, Clone, Deserialize)]
pub struct DesignTokens {
    pub schema_version: u32,
    pub typography: TypographyTokens,
    pub glyphs: StatusGlyphTokens,
    pub palettes: ThemePalettes,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TypographyTokens {
    pub null_placeholder: String,
    pub figure_space: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct GlyphPair {
    pub unicode: String,
    pub hollow: Option<String>,
    pub ascii: String,
    pub hollow_ascii: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StatusGlyphTokens {
    pub action_required: GlyphPair,
    pub degraded: GlyphPair,
    pub healthy: GlyphPair,
    pub progressing: GlyphPair,
    pub completed: GlyphPair,
    pub auth_required: GlyphPair,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ThemePalettes {
    pub light: ThemePalette,
    pub dark: ThemePalette,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ThemePalette {
    pub neutrals: NeutralPalette,
    pub attention: AttentionPalette,
    pub freshness: FreshnessPalette,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NeutralPalette {
    pub text_primary: String,
    pub text_secondary: String,
    pub text_muted: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AttentionToken {
    pub fill: String,
    pub label: String,
    pub keyline: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AttentionPalette {
    pub action_required: AttentionToken,
    pub degraded: AttentionToken,
    pub healthy: AttentionToken,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AuthFreshnessToken {
    pub glyph_fill: String,
    pub banner_label: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct FreshnessPalette {
    pub auth_required: AuthFreshnessToken,
}
