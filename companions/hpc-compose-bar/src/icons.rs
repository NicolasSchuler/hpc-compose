//! Deterministic 18x18pt monochrome vector icons, 24x24 / 48x48 ARGB32 Linux
//! `ksni` pixmaps, and 5-cell creature text twins for BOTH:
//! - Default GPU compute chip: a rounded chip frame with pins around three
//!   vertical telemetry waveform bars (`▂▅▇`), a bottom-right attention badge
//!   (`●`, `◐`, `▲`, `✗`, `✓`; outlined when the state is only last known) on
//!   a knocked-out ring, hollow squares when the data is delayed, a slash when
//!   offline, and a key glyph when sign-in is required.
//! - Batch the lynx: the eyes show attention, the silhouette shows freshness,
//!   the chip's badge sits in the lower right corner at 7/9 of its size, and a
//!   confirmed completion earns a ticket there instead. The macOS companion
//!   also uses expressive poses and a three-frame transition blink.
//!
//! Vector geometry (points, y down) is mirrored exactly by
//! `MenuBarIconRenderer` in `macos/Sources/HpcComposeBarCore/MenuBarIcons.swift`:
//! - Chip frame: 1pt stroke on the rounded rect `1.5..15.5` (`rx = 3`), so its
//!   edges land on whole pixels at both 1x and 2x.
//! - Live: pins `5..6` / `11..12` on every side plus solid bars `x = 3, 7, 11`
//!   (3pt wide) rising to `y = 10, 7, 4` from the `y = 13` baseline.
//! - Stale: no pins (unplugged) and three hollow 3pt squares at `y = 5..8`,
//!   above the badge.
//! - Offline: no pins and an empty chip struck through from `(16, 1)` to
//!   `(1, 16)` (1.2pt stroke on a cleared 1pt margin), clear of the badge.
//! - Sign-in required: no pins and a key (bow ring `r = 2.5` at `(11, 6)`).
//! - Badge: inscribed in `r = 4.5` around `(13.5, 13.5)`; chip content within
//!   `r = 5.5` is cleared first, leaving a uniform 1pt negative-space ring.
//!   Observed live the badge is solid (`◐` is a left half-disc completed by a
//!   ring on the right); last known it is a 1.2pt outline: an empty ring
//!   (healthy), a ring with a centre dot (progressing), a ring holding `✓`
//!   (completed), a ring holding `✗` (action required), or the `▲` outline
//!   (degraded).

use clap::ValueEnum;

use crate::snapshot::{Freshness, PetState, VisualAttention};

mod raster;
mod svg;
#[cfg(test)]
mod tests;

pub use raster::{rasterize_argb32_24, rasterize_pet_state_argb32_24, upscale_argb32_24_to_48};
pub use svg::{render_icon_svg, render_pet_pose_svg};

/// Optional one-shot transition blink frame (`None` = static at rest, 0 timers).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlinkFrame {
    /// F1 (0..30ms): old state with open eyes squashed vertically.
    SquashOld,
    /// F2 (30..60ms): new state with both eyes closed `-`.
    ClosedNew,
    /// F3 (60..90ms): new state with open eyes half-open.
    SquashNew,
}

/// Closed eye shape set shared by SVG and 24px bitmap renderers for Batch the
/// lynx (mirroring Swift's `Eye` enum instead of raw `char` tags).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EyeStyle {
    /// Flat horizontal dash (`-`).
    Closed,
    /// Gentle downward arc (`u`, sleeping/dozing).
    Soft,
    /// Medium circular dot (`o`).
    Open,
    /// Wide circular alert eye (`O`).
    Wide,
    /// Wide eye with specular highlight dot (`B`, perked/sprinting).
    Bright,
    /// Happy upward chevron (`^`, celebrating/completed).
    Happy,
}

/// Expressive pet pose (mirrors Swift `PetPose`). `Rest` is the static menu
/// bar pose; the others drive short, motion-gated animations in the macOS app.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum PetPose {
    /// Static neutral menu-bar pose.
    Rest,
    /// Left ear twitch + glance left (alternates with `WorkingB` while busy).
    WorkingA,
    /// Right ear twitch + glance right.
    WorkingB,
    /// Tall perked ears and bright eyes on hover.
    HoverPerk,
    /// Ears flattened sideways, wide eyes, slight crouch.
    AlertBounce,
    /// `^.^` eyes, a 1pt hop, and a ground shadow.
    CelebrateHop,
    /// Peaceful closed eyes, relaxed ears, and a floating `z`.
    SleepingZ,
    /// Weight-lifting crouch with overhead barbell (`model_load` / startup).
    LoadingA,
    /// Weight-lifting press with raised barbell.
    LoadingB,
    /// Forward lean with left speed ticks (high GPU compute).
    SprintingA,
    /// Alternate stride with shifted speed ticks.
    SprintingB,
    /// Strained brow with right-side sweat droplet (near VRAM/power limit).
    Sweating,
    /// Droopy ears, half-lidded eyes, and a small side `z` (idle watchdog).
    Dozing,
}

impl PetPose {
    /// Every expressive [`PetPose`] variant in canonical gallery order.
    pub const ALL: [Self; 13] = [
        Self::Rest,
        Self::WorkingA,
        Self::WorkingB,
        Self::HoverPerk,
        Self::AlertBounce,
        Self::CelebrateHop,
        Self::SleepingZ,
        Self::LoadingA,
        Self::LoadingB,
        Self::SprintingA,
        Self::SprintingB,
        Self::Sweating,
        Self::Dozing,
    ];

    /// Stable kebab-case identifier for CLI flags and SVG accessibility labels.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Rest => "rest",
            Self::WorkingA => "working-a",
            Self::WorkingB => "working-b",
            Self::HoverPerk => "hover-perk",
            Self::AlertBounce => "alert-bounce",
            Self::CelebrateHop => "celebrate-hop",
            Self::SleepingZ => "sleeping-z",
            Self::LoadingA => "loading-a",
            Self::LoadingB => "loading-b",
            Self::SprintingA => "sprinting-a",
            Self::SprintingB => "sprinting-b",
            Self::Sweating => "sweating",
            Self::Dozing => "dozing",
        }
    }

    /// `(left ear tip, right ear tip, vertical offset, eye glance offset)`.
    pub(super) const fn geometry(self) -> ((f64, f64), (f64, f64), f64, f64) {
        match self {
            Self::Rest => ((1.2, 1.0), (16.8, 1.0), 0.0, 0.0),
            Self::WorkingA => ((2.8, 2.5), (16.8, 1.0), 0.0, -0.5),
            Self::WorkingB => ((1.2, 1.0), (15.2, 2.5), 0.0, 0.5),
            Self::HoverPerk => ((2.5, 0.6), (15.5, 0.6), 0.0, 0.0),
            Self::AlertBounce => ((0.7, 5.0), (17.3, 5.0), 0.5, 0.0),
            Self::CelebrateHop => ((1.2, 1.6), (16.8, 1.6), -1.0, 0.0),
            Self::SleepingZ => ((2.0, 2.5), (16.0, 2.5), 0.0, 0.0),
            Self::LoadingA => ((1.8, 2.2), (16.2, 2.2), 1.6, 0.0),
            Self::LoadingB => ((1.5, 1.8), (16.5, 1.8), 1.1, 0.0),
            Self::SprintingA => ((0.4, 2.2), (15.4, 1.4), 0.2, 0.9),
            Self::SprintingB => ((0.8, 1.8), (15.8, 2.0), -0.3, 1.1),
            Self::Sweating => ((1.0, 3.2), (17.0, 3.2), 0.4, -0.3),
            Self::Dozing => ((0.6, 3.8), (16.4, 3.4), 0.6, 0.0),
        }
    }

    /// Primary static pose representing a [`PetState`].
    #[must_use]
    pub const fn for_state(state: PetState) -> Self {
        match state {
            PetState::Sleeping => Self::SleepingZ,
            PetState::Loading => Self::LoadingA,
            PetState::Working => Self::WorkingA,
            PetState::Sprinting => Self::SprintingA,
            PetState::Sweating => Self::Sweating,
            PetState::Dozing => Self::Dozing,
            PetState::Celebrating => Self::CelebrateHop,
            PetState::Alert => Self::AlertBounce,
        }
    }
}

/// Constant 5-cell text twin for a telemetry-/phase-reactive [`PetState`]
/// (`tmux` / SwiftBar / Waybar).
#[must_use]
pub fn pet_state_text_twin(state: PetState, freshness: Freshness, ascii: bool) -> &'static str {
    let nose_idx = match freshness {
        Freshness::Live => 0,
        Freshness::Stale | Freshness::Offline => 1,
        Freshness::AuthRequired => {
            if ascii {
                3
            } else {
                2
            }
        }
    };
    match (state, nose_idx) {
        (PetState::Sleeping, 0) => "(-.-)",
        (PetState::Sleeping, 1) => "(-?-)",
        (PetState::Sleeping, 2) => "(-⚿-)",
        (PetState::Sleeping, _) => "(-K-)",

        (PetState::Loading, 0) => "(o.-)",
        (PetState::Loading, 1) => "(o?-)",
        (PetState::Loading, 2) => "(o⚿-)",
        (PetState::Loading, _) => "(oK-)",

        (PetState::Working, 0) => "(o.o)",
        (PetState::Working, 1) => "(o?o)",
        (PetState::Working, 2) => "(o⚿o)",
        (PetState::Working, _) => "(oKo)",

        (PetState::Sprinting, 0) => "(>.>)",
        (PetState::Sprinting, 1) => "(>?>)",
        (PetState::Sprinting, 2) => "(>⚿>)",
        (PetState::Sprinting, _) => "(>K>)",

        (PetState::Sweating, 0) => "(@.@)",
        (PetState::Sweating, 1) => "(@?@)",
        (PetState::Sweating, 2) => "(@⚿@)",
        (PetState::Sweating, _) => "(@K@)",

        (PetState::Dozing, 0) => "(u.z)",
        (PetState::Dozing, 1) => "(u?z)",
        (PetState::Dozing, 2) => "(u⚿z)",
        (PetState::Dozing, _) => "(uKz)",

        (PetState::Celebrating, 0) => "(^.^)",
        (PetState::Celebrating, 1) => "(^?^)",
        (PetState::Celebrating, 2) => "(^⚿^)",
        (PetState::Celebrating, _) => "(^K^)",

        (PetState::Alert, 0) => "(O.O)",
        (PetState::Alert, 1) => "(O?O)",
        (PetState::Alert, 2) => "(O⚿O)",
        (PetState::Alert, _) => "(OKO)",
    }
}

/// Whether Batch wears the chip's badge. The key, the offline slash, and the
/// ticket of a live completion each take that corner for themselves.
pub(super) fn pet_carries_badge(attention: VisualAttention, freshness: Freshness) -> bool {
    match freshness {
        Freshness::Live => !matches!(
            attention,
            VisualAttention::None | VisualAttention::Completed
        ),
        Freshness::Stale => attention != VisualAttention::None,
        Freshness::Offline | Freshness::AuthRequired => false,
    }
}

/// Resting expressions are shared by the SVG and Linux tray renderers.
pub(super) const fn lynx_eyes(attention: VisualAttention) -> (EyeStyle, EyeStyle) {
    match attention {
        VisualAttention::None => (EyeStyle::Closed, EyeStyle::Closed),
        VisualAttention::Progressing => (EyeStyle::Open, EyeStyle::Closed),
        VisualAttention::Healthy => (EyeStyle::Open, EyeStyle::Open),
        VisualAttention::Degraded => (EyeStyle::Wide, EyeStyle::Open),
        VisualAttention::ActionRequired => (EyeStyle::Wide, EyeStyle::Wide),
        VisualAttention::Completed => (EyeStyle::Happy, EyeStyle::Happy),
    }
}
