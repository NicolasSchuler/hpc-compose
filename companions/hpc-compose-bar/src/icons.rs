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

use crate::snapshot::{Freshness, PetState, VisualAttention};
use clap::ValueEnum;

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
    const fn geometry(self) -> ((f64, f64), (f64, f64), f64, f64) {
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

/// Constant 5-cell text twin for the opt-in status pet (`tmux` / SwiftBar / Waybar).
#[must_use]
pub fn pet_text_twin(
    attention: VisualAttention,
    freshness: Freshness,
    ascii: bool,
) -> &'static str {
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
    match (attention, nose_idx) {
        (VisualAttention::None, 0) => "(-.-)",
        (VisualAttention::None, 1) => "(-?-)",
        (VisualAttention::None, 2) => "(-⚿-)",
        (VisualAttention::None, _) => "(-K-)",

        (VisualAttention::Progressing, 0) => "(o.-)",
        (VisualAttention::Progressing, 1) => "(o?-)",
        (VisualAttention::Progressing, 2) => "(o⚿-)",
        (VisualAttention::Progressing, _) => "(oK-)",

        (VisualAttention::Healthy, 0) => "(o.o)",
        (VisualAttention::Healthy, 1) => "(o?o)",
        (VisualAttention::Healthy, 2) => "(o⚿o)",
        (VisualAttention::Healthy, _) => "(oKo)",

        (VisualAttention::Degraded, 0) => "(O.o)",
        (VisualAttention::Degraded, 1) => "(O?o)",
        (VisualAttention::Degraded, 2) => "(O⚿o)",
        (VisualAttention::Degraded, _) => "(OKo)",

        (VisualAttention::ActionRequired, 0) => "(O.O)",
        (VisualAttention::ActionRequired, 1) => "(O?O)",
        (VisualAttention::ActionRequired, 2) => "(O⚿O)",
        (VisualAttention::ActionRequired, _) => "(OKO)",

        (VisualAttention::Completed, 0) => "(^.^)",
        (VisualAttention::Completed, 1) => "(^?^)",
        (VisualAttention::Completed, 2) => "(^⚿^)",
        (VisualAttention::Completed, _) => "(^K^)",
    }
}

/// Renders an 18x18pt monochrome template SVG (`viewBox="0 0 18 18"`) for either
/// the default GPU chip icon or Batch the lynx at rest.
#[must_use]
pub fn render_icon_svg(
    attention: VisualAttention,
    freshness: Freshness,
    pet: bool,
    blink: Option<BlinkFrame>,
) -> String {
    if pet {
        render_pet_pose_svg(attention, freshness, PetPose::Rest, blink)
    } else {
        render_stack_svg(attention, freshness)
    }
}

/// Chip frame (always drawn).
const CHIP_FRAME_SVG: &str = r#"<rect x="1.5" y="1.5" width="14" height="14" rx="3" fill="none" stroke="currentColor" stroke-width="1"/>"#;
/// Live-only chip pins: two per side, symmetric around the frame centre (8.5).
const CHIP_PINS_SVG: &str = r#"<path d="M5,0h1v1h-1Z M11,0h1v1h-1Z M5,16h1v1h-1Z M11,16h1v1h-1Z M0,5h1v1h-1Z M0,11h1v1h-1Z M16,5h1v1h-1Z M16,11h1v1h-1Z" fill="currentColor"/>"#;
/// Live telemetry waveform `▂▅▇`.
const LIVE_BARS_SVG: &str =
    r#"<path d="M3,10h3v3h-3Z M7,7h3v6h-3Z M11,4h3v9h-3Z" fill="currentColor"/>"#;
/// Stale: three hollow squares across the upper chip (signal unknown).
const STALE_SQUARES_SVG: &str = r#"<path fill-rule="evenodd" d="M3,5h3v3h-3Z M4,6h1v1h-1Z M7,5h3v3h-3Z M8,6h1v1h-1Z M11,5h3v3h-3Z M12,6h1v1h-1Z" fill="currentColor"/>"#;
/// Offline: slash from the top-right to the bottom-left corner of the chip.
const OFFLINE_SLASH_SVG: &str = r#"<path d="M16,1L1,16" fill="none" stroke="currentColor" stroke-width="1.2" stroke-linecap="round"/>"#;
/// Mask cut-out clearing a 1pt margin on both sides of [`OFFLINE_SLASH_SVG`].
const OFFLINE_SLASH_CUT_SVG: &str = r##"<path d="M16,1L1,16" fill="none" stroke="#000" stroke-width="3.2" stroke-linecap="round"/>"##;
/// Sign-in key across the upper chip: bow ring right, shaft with two teeth left.
const KEY_SVG: &str = r#"<path fill-rule="evenodd" d="M8.5,6A2.5,2.5 0 1 0 13.5,6A2.5,2.5 0 1 0 8.5,6Z M10,6A1,1 0 1 0 12,6A1,1 0 1 0 10,6Z" fill="currentColor"/>
    <path d="M3,5h6v2h-6Z M4,7h1v2h-1Z M6,7h1v2h-1Z" fill="currentColor"/>"#;
/// Mask cut-out clearing the 1pt ring around the badge.
const BADGE_CUT_SVG: &str = r##"<circle cx="13.5" cy="13.5" r="5.5" fill="#000"/>"##;
/// [`BADGE_CUT_SVG`] for the smaller badge of the pet.
const PET_BADGE_CUT_SVG: &str = r##"<circle cx="14.5" cy="14.5" r="4.28" fill="#000"/>"##;

/// The 1.2pt ring that outlines a last-known badge.
macro_rules! badge_ring_svg {
    () => {
        r#"<path fill-rule="evenodd" d="M9,13.5A4.5,4.5 0 1 0 18,13.5A4.5,4.5 0 1 0 9,13.5Z M10.2,13.5A3.3,3.3 0 1 0 16.8,13.5A3.3,3.3 0 1 0 10.2,13.5Z" fill="currentColor"/>"#
    };
}

/// The `✗` inside the ring of a last-known `action_required` badge.
const ACTION_REQUIRED_HOLLOW_SVG: &str = concat!(
    badge_ring_svg!(),
    r#"<path d="M11.95,11.95L15.05,15.05M15.05,11.95L11.95,15.05" fill="none" stroke="currentColor" stroke-width="1.4"/>"#
);

fn badge_svg(attention: VisualAttention, hollow: bool) -> &'static str {
    match (attention, hollow) {
        (VisualAttention::None, _) => "",
        (VisualAttention::Healthy, false) => {
            r#"<circle cx="13.5" cy="13.5" r="4.5" fill="currentColor"/>"#
        }
        (VisualAttention::Progressing, false) => {
            r#"<path fill-rule="evenodd" d="M9,13.5A4.5,4.5 0 1 0 18,13.5A4.5,4.5 0 1 0 9,13.5Z M13.5,10.2A3.3,3.3 0 0 1 13.5,16.8Z" fill="currentColor"/>"#
        }
        (VisualAttention::Healthy, true) => badge_ring_svg!(),
        (VisualAttention::Progressing, true) => concat!(
            badge_ring_svg!(),
            r#"<circle cx="13.5" cy="13.5" r="1.3" fill="currentColor"/>"#
        ),
        (VisualAttention::Degraded, false) => {
            r#"<path d="M13.5,9.4L17.9,17H9.1Z" fill="currentColor"/>"#
        }
        (VisualAttention::Degraded, true) => {
            r#"<path fill-rule="evenodd" d="M13.5,9.4L17.9,17H9.1Z M13.5,11.8L15.81,15.8H11.19Z" fill="currentColor"/>"#
        }
        (VisualAttention::ActionRequired, false) => {
            r#"<path d="M11.2,11.2L15.8,15.8M15.8,11.2L11.2,15.8" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round"/>"#
        }
        (VisualAttention::ActionRequired, true) => ACTION_REQUIRED_HOLLOW_SVG,
        (VisualAttention::Completed, false) => {
            r#"<path d="M11.05,13.75L12.85,15.55L16.05,11.45" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"/>"#
        }
        (VisualAttention::Completed, true) => concat!(
            badge_ring_svg!(),
            r#"<path d="M11.6,13.4L12.9,14.8L15.3,12" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linejoin="round"/>"#
        ),
    }
}

fn render_stack_svg(attention: VisualAttention, freshness: Freshness) -> String {
    // The chip is drawn through a mask of `cutouts`; `overlays` go on top.
    let mut chip = vec![CHIP_FRAME_SVG];
    let mut cutouts = Vec::new();
    let mut overlays = Vec::new();
    match freshness {
        Freshness::Live => chip.extend([CHIP_PINS_SVG, LIVE_BARS_SVG]),
        Freshness::Stale => chip.push(STALE_SQUARES_SVG),
        Freshness::Offline => {
            cutouts.push(OFFLINE_SLASH_CUT_SVG);
            overlays.push(OFFLINE_SLASH_SVG);
        }
        Freshness::AuthRequired => chip.push(KEY_SVG),
    }
    let badge = badge_svg(attention, freshness.is_hollow());
    if !badge.is_empty() {
        cutouts.push(BADGE_CUT_SVG);
        overlays.push(badge);
    }
    let a = attention.as_str();
    let f = freshness.as_str();
    let body = if cutouts.is_empty() {
        chip.iter()
            .map(|el| format!("  {el}\n"))
            .collect::<String>()
    } else {
        // Unique mask ID so several inlined SVGs never collide.
        let mask_id = format!("hpc-chip-cut-{a}-{f}");
        let cutouts = cutouts.concat();
        let chip_body: String = chip.iter().map(|el| format!("    {el}\n")).collect();
        let overlays: String = overlays.iter().map(|el| format!("  {el}\n")).collect();
        format!(
            r##"  <defs><mask id="{mask_id}"><rect width="18" height="18" fill="#fff"/>{cutouts}</mask></defs>
  <g mask="url(#{mask_id})">
{chip_body}  </g>
{overlays}"##
        )
    };
    format!(
        r#"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 18 18" width="18" height="18" role="img" aria-label="hpc-compose {a} {f}">
{body}</svg>
"#
    )
}

/// Whether Batch wears the chip's badge. The key, the offline slash, and the
/// ticket of a live completion each take that corner for themselves.
fn pet_carries_badge(attention: VisualAttention, freshness: Freshness) -> bool {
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
fn lynx_eyes(attention: VisualAttention) -> (char, char) {
    match attention {
        VisualAttention::None => ('-', '-'),
        VisualAttention::Progressing => ('o', '-'),
        VisualAttention::Healthy => ('o', 'o'),
        VisualAttention::Degraded => ('O', 'o'),
        VisualAttention::ActionRequired => ('O', 'O'),
        VisualAttention::Completed => ('^', '^'),
    }
}

/// Renders Batch in an 18pt square. Only a live completion carries a ticket,
/// even if a click triggers the celebratory pose on another job.
#[must_use]
pub fn render_pet_pose_svg(
    attention: VisualAttention,
    freshness: Freshness,
    pose: PetPose,
    blink: Option<BlinkFrame>,
) -> String {
    let ((lx, ly), (rx, ry), dy, eye_dx) = pose.geometry();
    // Leave room for the key or slash without crossing the expression.
    let hollow = freshness.is_hollow();
    let auth = freshness == Freshness::AuthRequired;
    let mut body_d = format!("M0.7,10.6L2,6L{lx},{ly}L7,4H11L{rx},{ry}L16,6L17.3,10.6");
    if !auth {
        body_d.push_str(if freshness == Freshness::Offline {
            "M11.3,15.3"
        } else {
            "L15.6,10.6L17.3,14L13.9,13.2L14.5,16L11.3,15.3"
        });
        body_d.push_str("L9,16.8L6.7,15.3L3.5,16L4.1,13.2L0.7,14L2.4,10.6L0.7,10.6");
    }
    let ticket = !hollow && attention == VisualAttention::Completed;
    let (left_eye, right_eye) = match (blink, pose) {
        (Some(BlinkFrame::ClosedNew), _) => ('-', '-'),
        (_, PetPose::HoverPerk) if attention == VisualAttention::Healthy => ('B', 'B'),
        (_, PetPose::AlertBounce) => ('O', 'O'),
        (_, PetPose::CelebrateHop) if attention != VisualAttention::ActionRequired => ('^', '^'),
        (_, PetPose::SleepingZ) => ('u', 'u'),
        (_, PetPose::LoadingA | PetPose::LoadingB) => ('o', '-'),
        (_, PetPose::SprintingA | PetPose::SprintingB) => ('B', 'B'),
        (_, PetPose::Sweating) => ('O', 'o'),
        (_, PetPose::Dozing) => ('u', '-'),
        _ => lynx_eyes(attention),
    };
    let squashed = matches!(blink, Some(BlinkFrame::SquashOld | BlinkFrame::SquashNew));
    let ey = 8.0;

    // `cut` is the colour for the eye in the solid silhouette's mask (`#000`)
    // or the ink in the hollow outline; `keep` re-adds a highlight (`#fff`).
    let eye_svg = |cx: f64, kind: char, ink: &str, keep: &str| -> String {
        match kind {
            '-' => format!(
                r#"  <rect x="{x:.2}" y="{y:.2}" width="4" height="1.5" fill="{ink}"/>"#,
                x = cx - 2.0,
                y = ey - 0.5
            ),
            '^' => format!(
                r#"  <path d="M{x0:.2},{y1:.2}L{cx:.2},{y0:.2}L{x1:.2},{y1:.2}" fill="none" stroke="{ink}" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"/>"#,
                x0 = cx - 1.75,
                x1 = cx + 1.75,
                y0 = ey - 1.5,
                y1 = ey + 1.0
            ),
            'u' => format!(
                r#"  <path d="M{x0:.2},{y0:.2}Q{cx:.2},{y1:.2} {x1:.2},{y0:.2}" fill="none" stroke="{ink}" stroke-width="1.3" stroke-linecap="round"/>"#,
                x0 = cx - 1.8,
                x1 = cx + 1.8,
                y0 = ey - 0.4,
                y1 = ey + 1.4
            ),
            'o' if squashed => {
                format!(r#"  <ellipse cx="{cx:.2}" cy="{ey:.2}" rx="1.5" ry="0.75" fill="{ink}"/>"#)
            }
            'O' | 'B' if squashed => {
                format!(
                    r#"  <ellipse cx="{cx:.2}" cy="{ey:.2}" rx="2.25" ry="1.12" fill="{ink}"/>"#
                )
            }
            'o' => format!(r#"  <circle cx="{cx:.2}" cy="{ey:.2}" r="1.5" fill="{ink}"/>"#),
            'B' if hollow => {
                format!(r#"  <circle cx="{cx:.2}" cy="{ey:.2}" r="1.85" fill="{ink}"/>"#)
            }
            'O' if hollow => format!(
                r#"  <circle cx="{cx:.2}" cy="{ey:.2}" r="1.8" fill="none" stroke="{ink}" stroke-width="1.1"/>"#
            ),
            'O' => format!(r#"  <circle cx="{cx:.2}" cy="{ey:.2}" r="2.25" fill="{ink}"/>"#),
            'B' => format!(
                r#"  <circle cx="{cx:.2}" cy="{ey:.2}" r="2.4" fill="{ink}"/>
  <circle cx="{hx:.2}" cy="{hy:.2}" r="0.65" fill="{keep}"/>"#,
                hx = cx + 0.75,
                hy = ey - 0.75
            ),
            _ => String::new(),
        }
    };
    let (ink, keep) = if hollow {
        ("currentColor", "none")
    } else {
        ("#000", "#fff")
    };
    let (lcx, rcx) = (5.5 + eye_dx, 12.5 + eye_dx);
    let mut face = format!(
        "{}\n{}\n",
        eye_svg(lcx, left_eye, ink, keep),
        eye_svg(rcx, right_eye, ink, keep)
    );
    // The cross stays on the face only where no badge says it.
    if !auth
        && attention == VisualAttention::ActionRequired
        && !pet_carries_badge(attention, freshness)
    {
        face.push_str(&format!(
            r#"  <path d="M7.65,11L10.35,13.7M10.35,11L7.65,13.7" fill="none" stroke="{ink}" stroke-width="1.4" stroke-linecap="round"/>"#
        ));
    } else {
        face.push_str(&format!(
            r#"  <path d="M7.3,11.4L9,10.25L10.7,11.4L9,12.7Z" fill="{ink}"/>"#
        ));
    }

    let mut content = format!("  <g transform=\"translate(0 {dy})\">\n");
    if hollow {
        content.push_str(&format!(
            r#"  <path d="{body_d}" fill="none" stroke="currentColor" stroke-width="1.2" stroke-linecap="round" stroke-linejoin="round"/>
{face}
"#
        ));
        if freshness == Freshness::Offline {
            content.push_str(
                r#"  <path d="M12,16.8L17,11.8" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round"/>"#,
            );
            content.push('\n');
        }
        if auth {
            content.push_str(
                r#"  <path fill-rule="evenodd" d="M1,14.5A2.5,2.5 0 1 0 6,14.5A2.5,2.5 0 1 0 1,14.5Z M2.5,14.5A1,1 0 1 0 4.5,14.5A1,1 0 1 0 2.5,14.5Z" fill="currentColor"/>
  <rect x="5.5" y="13.5" width="10.5" height="2" fill="currentColor"/>
  <rect x="10.5" y="15.5" width="1.5" height="1.5" fill="currentColor"/>
  <rect x="14.5" y="15.5" width="1.5" height="1.5" fill="currentColor"/>"#,
            );
            content.push('\n');
        }
    } else {
        // Solid template silhouette with unique mask ID so multiple inlined SVGs never collide.
        let blink_tag = match blink {
            None => "rest",
            Some(BlinkFrame::SquashOld) => "f1",
            Some(BlinkFrame::ClosedNew) => "f2",
            Some(BlinkFrame::SquashNew) => "f3",
        };
        let mask_id = format!(
            "hpc-pet-cut-{}-{}-{}-{blink_tag}",
            attention.as_str(),
            freshness.as_str(),
            pose.as_str()
        );
        if ly < 2.5 {
            face.push_str(r##"  <path d="M3.3,3.3L5.7,4.9L3.4,5.6Z" fill="#000"/>"##);
        }
        if ry < 2.5 {
            face.push_str(r##"  <path d="M14.7,3.3L12.3,4.9L14.6,5.6Z" fill="#000"/>"##);
        }
        if ticket {
            face.push_str(r##"  <rect x="-3.8" y="-3.1" width="7.6" height="6.2" rx="1" transform="translate(14.35 14.1) rotate(20)" fill="#000"/>"##);
        }
        content.push_str(&format!(
            r##"  <defs><mask id="{mask_id}"><rect width="18" height="18" fill="#fff"/>
{face}  </mask></defs>
  <path d="{body_d}" fill="currentColor" mask="url(#{mask_id})"/>"##
        ));
        if ticket {
            content.push_str(r#"  <path transform="translate(14.35 14.1) rotate(20)" fill="currentColor" fill-rule="evenodd" d="M-3-2.25H3V-0.8Q1.5,0 3,0.8V2.25H-3V0.8Q-1.5,0 -3,-0.8Z M-1.5-1.4H1.5V-0.4H-1.5Z M-1.5,0.4H0.6V1.4H-1.5Z"/>"#);
        }
        content.push('\n');
    }
    content.push_str("  </g>\n");
    match pose {
        PetPose::SleepingZ => content.push_str(
            r#"  <path d="M7.6,0.6H10.2L7.6,3H10.4" fill="none" stroke="currentColor" stroke-width="0.9" stroke-linecap="round" stroke-linejoin="round"/>
"#,
        ),
        PetPose::CelebrateHop => content.push_str(
            r#"  <rect x="6" y="17.1" width="6" height="0.8" rx="0.4" fill="currentColor"/>
"#,
        ),
        PetPose::LoadingA => content.push_str(
            r#"  <rect x="3.0" y="1.1" width="12.0" height="0.9" rx="0.45" fill="currentColor"/>
  <rect x="2.6" y="0.4" width="1.5" height="2.3" rx="0.5" fill="currentColor"/>
  <rect x="13.9" y="0.4" width="1.5" height="2.3" rx="0.5" fill="currentColor"/>
"#,
        ),
        PetPose::LoadingB => content.push_str(
            r#"  <rect x="3.0" y="0.6" width="12.0" height="0.9" rx="0.45" fill="currentColor"/>
  <rect x="2.6" y="0.0" width="1.5" height="2.1" rx="0.5" fill="currentColor"/>
  <rect x="13.9" y="0.0" width="1.5" height="2.1" rx="0.5" fill="currentColor"/>
"#,
        ),
        PetPose::SprintingA => content.push_str(
            r#"  <path d="M0.3,3.0H2.3M0.3,5.2H1.9" fill="none" stroke="currentColor" stroke-width="0.9" stroke-linecap="round"/>
"#,
        ),
        PetPose::SprintingB => content.push_str(
            r#"  <path d="M0.3,2.3H2.4M0.5,4.5H2.1" fill="none" stroke="currentColor" stroke-width="0.9" stroke-linecap="round"/>
"#,
        ),
        PetPose::Sweating => content.push_str(
            r#"  <path d="M16.1,0.5C16.1,0.5 17.5,2.1 17.5,2.9A1.4,1.4 0 0 1 14.7,2.9C14.7,2.1 16.1,0.5 16.1,0.5Z" fill="currentColor"/>
"#,
        ),
        PetPose::Dozing => content.push_str(
            r#"  <path d="M13.8,0.8H16.2L13.8,2.9H16.3" fill="none" stroke="currentColor" stroke-width="0.9" stroke-linecap="round" stroke-linejoin="round"/>
"#,
        ),
        _ => {}
    }
    if pet_carries_badge(attention, freshness) {
        let mask_id = format!(
            "hpc-pet-cut-{}-{}-{}-badge",
            attention.as_str(),
            freshness.as_str(),
            pose.as_str()
        );
        content = format!(
            r##"  <defs><mask id="{mask_id}"><rect width="18" height="18" fill="#fff"/>{PET_BADGE_CUT_SVG}</mask></defs>
  <g mask="url(#{mask_id})">
{content}  </g>
  <g transform="translate(4 4) scale(0.7778)">{}</g>
"##,
            badge_svg(attention, hollow)
        );
    }

    format!(
        r#"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 18 18" width="18" height="18" role="img" aria-label="hpc-compose Batch the lynx, {a}, {f}, {p}">
{content}</svg>
"#,
        a = attention.as_str(),
        f = freshness.as_str(),
        p = pose.as_str(),
    )
}

/// Generates a crisp 24x24 hard-alpha ARGB32 (big-endian network byte order for
/// `ksni::Icon::data`) pixmap painted in `ink_rgb` (`[r, g, b]`).
#[must_use]
pub fn rasterize_argb32_24(
    attention: VisualAttention,
    freshness: Freshness,
    pet: bool,
    ink_rgb: [u8; 3],
) -> Vec<u8> {
    let mut mask = [[false; 24]; 24];
    if pet {
        draw_pet_bitmap_24(&mut mask, attention, attention, freshness);
    } else {
        draw_stack_bitmap_24(&mut mask, attention, freshness);
    }
    bitmap_to_argb32(&mask, ink_rgb)
}

/// Generates a crisp 24x24 hard-alpha ARGB32 tray icon for Batch the lynx
/// reacting to a specific [`PetState`] (used by Linux `ksni` when `pet_enabled`
/// is active).
#[must_use]
pub fn rasterize_pet_state_argb32_24(
    attention: VisualAttention,
    freshness: Freshness,
    state: PetState,
    ink_rgb: [u8; 3],
) -> Vec<u8> {
    let expression = match state {
        // A degraded job alerts too, but the cross is for failures alone.
        PetState::Alert => attention.worst(VisualAttention::Degraded),
        PetState::Celebrating => VisualAttention::Completed,
        PetState::Sleeping => VisualAttention::None,
        PetState::Loading => VisualAttention::Progressing,
        PetState::Sweating | PetState::Dozing => VisualAttention::Degraded,
        PetState::Working | PetState::Sprinting => attention.worst(VisualAttention::Healthy),
    };
    let mut mask = [[false; 24]; 24];
    draw_pet_bitmap_24(&mut mask, expression, attention, freshness);
    // Add crisp top-edge state cues in the 24x24 pixel grid so every PetState
    // is visually distinguishable in the Linux tray.
    match state {
        PetState::Loading => {
            // Overhead barbell bar across the top between the ears.
            fill_rect(&mut mask, 5, 1, 14, 2, true);
            fill_rect(&mut mask, 4, 0, 2, 4, true);
            fill_rect(&mut mask, 18, 0, 2, 4, true);
        }
        PetState::Sprinting => {
            // Two speed streaks along the top-left edge.
            fill_rect(&mut mask, 0, 4, 3, 1, true);
            fill_rect(&mut mask, 0, 7, 2, 1, true);
        }
        PetState::Sweating => {
            // Sweat droplet on top-right brow.
            fill_rect(&mut mask, 20, 0, 2, 2, true);
            fill_rect(&mut mask, 19, 2, 4, 2, true);
            fill_rect(&mut mask, 20, 4, 2, 1, true);
        }
        PetState::Dozing => {
            // Small side `z` at top-right.
            fill_rect(&mut mask, 18, 0, 4, 1, true);
            mask[1][20] = true;
            mask[2][19] = true;
            fill_rect(&mut mask, 18, 3, 4, 1, true);
        }
        PetState::Sleeping => {
            // Centered `z` between the ears.
            fill_rect(&mut mask, 10, 0, 4, 1, true);
            mask[1][12] = true;
            mask[2][11] = true;
            fill_rect(&mut mask, 10, 3, 4, 1, true);
        }
        PetState::Working | PetState::Celebrating | PetState::Alert => {}
    }
    bitmap_to_argb32(&mask, ink_rgb)
}

/// Nearest-neighbour 2x upscale (48x48 ARGB32) for HiDPI Linux `ksni` trays.
#[must_use]
pub fn upscale_argb32_24_to_48(src24: &[u8]) -> Vec<u8> {
    let mut dst = vec![0u8; 48 * 48 * 4];
    for y in 0..24 {
        for x in 0..24 {
            let si = (y * 24 + x) * 4;
            let px = &src24[si..si + 4];
            for dy in 0..2 {
                for dx in 0..2 {
                    let di = ((y * 2 + dy) * 48 + (x * 2 + dx)) * 4;
                    dst[di..di + 4].copy_from_slice(px);
                }
            }
        }
    }
    dst
}

fn bitmap_to_argb32(mask: &[[bool; 24]; 24], rgb: [u8; 3]) -> Vec<u8> {
    let mut out = Vec::with_capacity(24 * 24 * 4);
    for row in mask {
        for &on in row {
            if on {
                out.extend_from_slice(&[255, rgb[0], rgb[1], rgb[2]]);
            } else {
                out.extend_from_slice(&[0, 0, 0, 0]);
            }
        }
    }
    out
}

fn fill_rect(mask: &mut [[bool; 24]; 24], x0: usize, y0: usize, w: usize, h: usize, val: bool) {
    for row in mask.iter_mut().skip(y0).take(h) {
        for cell in row.iter_mut().skip(x0).take(w) {
            *cell = val;
        }
    }
}

/// Sets every pixel whose centre lies within `r` of `(cx, cy)`.
fn fill_disc(mask: &mut [[bool; 24]; 24], cx: f64, cy: f64, r: f64, val: bool) {
    for (y, row) in mask.iter_mut().enumerate() {
        for (x, cell) in row.iter_mut().enumerate() {
            let (dx, dy) = (x as f64 + 0.5 - cx, y as f64 + 0.5 - cy);
            if dx * dx + dy * dy <= r * r {
                *cell = val;
            }
        }
    }
}

fn stamp(mask: &mut [[bool; 24]; 24], x0: usize, y0: usize, rows: &[&str]) {
    for (dy, line) in rows.iter().enumerate() {
        for (dx, ch) in line.bytes().enumerate() {
            if ch == b'X' {
                mask[y0 + dy][x0 + dx] = true;
            }
        }
    }
}

/// 24px chip: 2px frame (1px "thin" when hollow) with rounded corners, then
/// pins and 4px bars `▂▅▇` (live), three hollow squares (stale), a slash
/// (offline), or a key (sign-in), and a 12x12 badge on a cleared disc of
/// radius 7.5 (the vector geometry scaled by 4/3).
fn draw_stack_bitmap_24(
    mask: &mut [[bool; 24]; 24],
    attention: VisualAttention,
    freshness: Freshness,
) {
    let hollow = freshness.is_hollow();
    let thick = if hollow { 1 } else { 2 };
    fill_rect(mask, 1, 1, 20, 20, true);
    fill_rect(
        mask,
        1 + thick,
        1 + thick,
        20 - 2 * thick,
        20 - 2 * thick,
        false,
    );
    // Round the corners: drop each outer corner pixel, fill the inner diagonal.
    let (near, far) = (thick + 1, 20 - thick);
    for (x, y) in [(1, 1), (20, 1), (1, 20), (20, 20)] {
        mask[y][x] = false;
    }
    for (x, y) in [(near, near), (far, near), (near, far), (far, far)] {
        mask[y][x] = true;
    }

    match freshness {
        Freshness::Live => {
            for at in [6, 14] {
                fill_rect(mask, at, 0, 2, 1, true);
                fill_rect(mask, at, 21, 2, 1, true);
                fill_rect(mask, 0, at, 1, 2, true);
                fill_rect(mask, 21, at, 1, 2, true);
            }
            fill_rect(mask, 4, 13, 4, 4, true);
            fill_rect(mask, 9, 9, 4, 8, true);
            fill_rect(mask, 14, 5, 4, 12, true);
        }
        Freshness::Stale => {
            for x in [4, 9, 14] {
                fill_rect(mask, x, 7, 4, 4, true);
                fill_rect(mask, x + 1, 8, 2, 2, false);
            }
        }
        Freshness::Offline => {
            // Two-pixel slash on the anti-diagonal with a two-pixel cleared
            // margin on both sides.
            for (y, row) in mask.iter_mut().enumerate().take(22).skip(1) {
                for (x, cell) in row.iter_mut().enumerate() {
                    match x + y {
                        21 | 22 => *cell = true,
                        19..=24 => *cell = false,
                        _ => {}
                    }
                }
            }
        }
        Freshness::AuthRequired => {
            fill_disc(mask, 14.0, 8.0, 3.4, true);
            fill_disc(mask, 14.0, 8.0, 1.3, false);
            fill_rect(mask, 4, 7, 7, 2, true);
            fill_rect(mask, 5, 9, 2, 2, true);
            fill_rect(mask, 8, 9, 2, 2, true);
        }
    }

    if let Some(rows) = badge_bitmap_12(attention, hollow) {
        fill_disc(mask, 18.0, 18.0, 7.5, false);
        stamp(mask, 12, 12, &rows);
    }
}

/// Ring that outlines a last-known badge. `middle` are its four middle rows,
/// which also hold whatever the ring encloses.
const fn ringed_badge_12(middle: [&'static str; 4]) -> [&'static str; 12] {
    [
        "....XXXX....",
        "..XXXXXXXX..",
        ".XXX....XXX.",
        ".XX......XX.",
        middle[0],
        middle[1],
        middle[2],
        middle[3],
        ".XX......XX.",
        ".XXX....XXX.",
        "..XXXXXXXX..",
        "....XXXX....",
    ]
}

/// The 12x12 badge of the 24px chip: solid glyphs for a live state, outlined
/// ones for a last-known state (see the module docs).
fn badge_bitmap_12(attention: VisualAttention, hollow: bool) -> Option<[&'static str; 12]> {
    match (attention, hollow) {
        (VisualAttention::None, _) => None,
        (VisualAttention::Healthy, false) => Some([
            "....XXXX....",
            "..XXXXXXXX..",
            ".XXXXXXXXXX.",
            ".XXXXXXXXXX.",
            "XXXXXXXXXXXX",
            "XXXXXXXXXXXX",
            "XXXXXXXXXXXX",
            "XXXXXXXXXXXX",
            ".XXXXXXXXXX.",
            ".XXXXXXXXXX.",
            "..XXXXXXXX..",
            "....XXXX....",
        ]),
        (VisualAttention::Progressing, false) => Some([
            "....XXXX....",
            "..XXXXXXXX..",
            ".XXXXX..XXX.",
            ".XXXXX...XX.",
            "XXXXXX....XX",
            "XXXXXX....XX",
            "XXXXXX....XX",
            "XXXXXX....XX",
            ".XXXXX...XX.",
            ".XXXXX..XXX.",
            "..XXXXXXXX..",
            "....XXXX....",
        ]),
        (VisualAttention::Healthy, true) => Some(ringed_badge_12([
            "XX........XX",
            "XX........XX",
            "XX........XX",
            "XX........XX",
        ])),
        (VisualAttention::Progressing, true) => Some(ringed_badge_12([
            "XX...XX...XX",
            "XX..XXXX..XX",
            "XX..XXXX..XX",
            "XX...XX...XX",
        ])),
        (VisualAttention::Degraded, false) => Some([
            "............",
            ".....XX.....",
            ".....XX.....",
            "....XXXX....",
            "....XXXX....",
            "...XXXXXX...",
            "...XXXXXX...",
            "..XXXXXXXX..",
            "..XXXXXXXX..",
            ".XXXXXXXXXX.",
            ".XXXXXXXXXX.",
            "XXXXXXXXXXXX",
        ]),
        (VisualAttention::Degraded, true) => Some([
            "............",
            ".....XX.....",
            ".....XX.....",
            "....XXXX....",
            "....XXXX....",
            "...XX..XX...",
            "...XX..XX...",
            "..XX....XX..",
            "..XX....XX..",
            ".XX......XX.",
            ".XXXXXXXXXX.",
            "XXXXXXXXXXXX",
        ]),
        (VisualAttention::ActionRequired, false) => Some([
            "............",
            ".XXX....XXX.",
            ".XXXX..XXXX.",
            "..XXXXXXXX..",
            "...XXXXXX...",
            "....XXXX....",
            "....XXXX....",
            "...XXXXXX...",
            "..XXXXXXXX..",
            ".XXXX..XXXX.",
            ".XXX....XXX.",
            "............",
        ]),
        (VisualAttention::ActionRequired, true) => Some(ringed_badge_12([
            "XX.XX..XX.XX",
            "XX...XX...XX",
            "XX...XX...XX",
            "XX.XX..XX.XX",
        ])),
        (VisualAttention::Completed, false) => Some([
            "............",
            "............",
            ".........XX.",
            "........XXX.",
            ".......XXX..",
            ".XX...XXX...",
            ".XXX.XXX....",
            "..XXXXX.....",
            "...XXX......",
            "....X.......",
            "............",
            "............",
        ]),
        (VisualAttention::Completed, true) => Some(ringed_badge_12([
            "XX....XX..XX",
            "XX.X.XX...XX",
            "XX.XXX....XX",
            "XX..X.....XX",
        ])),
    }
}

/// The 9x9 badge of the 24px lynx: the chip's badge in one-pixel lines.
fn badge_bitmap_9(attention: VisualAttention, hollow: bool) -> Option<[&'static str; 9]> {
    match (attention, hollow) {
        (VisualAttention::None, _) => None,
        (VisualAttention::Healthy, false) => Some([
            "..XXXXX..",
            ".XXXXXXX.",
            "XXXXXXXXX",
            "XXXXXXXXX",
            "XXXXXXXXX",
            "XXXXXXXXX",
            "XXXXXXXXX",
            ".XXXXXXX.",
            "..XXXXX..",
        ]),
        (VisualAttention::Healthy, true) => Some([
            "..XXXXX..",
            ".X.....X.",
            "X.......X",
            "X.......X",
            "X.......X",
            "X.......X",
            "X.......X",
            ".X.....X.",
            "..XXXXX..",
        ]),
        (VisualAttention::Progressing, false) => Some([
            "..XXXXX..",
            ".XXXX..X.",
            "XXXXX...X",
            "XXXXX...X",
            "XXXXX...X",
            "XXXXX...X",
            "XXXXX...X",
            ".XXXX..X.",
            "..XXXXX..",
        ]),
        (VisualAttention::Progressing, true) => Some([
            "..XXXXX..",
            ".X.....X.",
            "X.......X",
            "X..XXX..X",
            "X..XXX..X",
            "X..XXX..X",
            "X.......X",
            ".X.....X.",
            "..XXXXX..",
        ]),
        (VisualAttention::Degraded, false) => Some([
            "....X....",
            "....X....",
            "...XXX...",
            "...XXX...",
            "..XXXXX..",
            "..XXXXX..",
            ".XXXXXXX.",
            ".XXXXXXX.",
            "XXXXXXXXX",
        ]),
        (VisualAttention::Degraded, true) => Some([
            "....X....",
            "....X....",
            "...X.X...",
            "...X.X...",
            "..X...X..",
            "..X...X..",
            ".X.....X.",
            ".X.....X.",
            "XXXXXXXXX",
        ]),
        (VisualAttention::ActionRequired, false) => Some([
            "XX.....XX",
            "XXX...XXX",
            ".XXX.XXX.",
            "..XXXXX..",
            "...XXX...",
            "..XXXXX..",
            ".XXX.XXX.",
            "XXX...XXX",
            "XX.....XX",
        ]),
        (VisualAttention::ActionRequired, true) => Some([
            "..XXXXX..",
            ".X.....X.",
            "X.X...X.X",
            "X..X.X..X",
            "X...X...X",
            "X..X.X..X",
            "X.X...X.X",
            ".X.....X.",
            "..XXXXX..",
        ]),
        (VisualAttention::Completed, false) => Some([
            ".........",
            "........X",
            ".......XX",
            "......XX.",
            "XX...XX..",
            ".XX.XX...",
            "..XXX....",
            "...X.....",
            ".........",
        ]),
        (VisualAttention::Completed, true) => Some([
            "..XXXXX..",
            ".X.....X.",
            "X.....X.X",
            "X.....X.X",
            "X.X..X..X",
            "X..X.X..X",
            "X...X...X",
            ".X.....X.",
            "..XXXXX..",
        ]),
    }
}

/// Batch in 24px. `attention` picks the expression and `badge` the status the
/// corner badge states: a pose such as lifting while a model loads changes
/// the face, never the status.
fn draw_pet_bitmap_24(
    mask: &mut [[bool; 24]; 24],
    attention: VisualAttention,
    badge: VisualAttention,
    freshness: Freshness,
) {
    let mut body = [[false; 24]; 24];
    // Pixel-align the flared ears, cheek tufts and pointed chin on the tray.
    stamp(
        &mut body,
        0,
        1,
        &[
            ".XX..................XX.",
            ".XXXX..............XXXX.",
            "..XXXXX..........XXXXX..",
            "..XXXXXXX......XXXXXXX..",
            "..XXXXXXXXXXXXXXXXXXXX..",
            "..XXXXXXXXXXXXXXXXXXXX..",
            "..XXXXXXXXXXXXXXXXXXXX..",
            "..XXXXXXXXXXXXXXXXXXXX..",
            "..XXXXXXXXXXXXXXXXXXXX..",
            ".XXXXXXXXXXXXXXXXXXXXXX.",
            ".XXXXXXXXXXXXXXXXXXXXXX.",
            ".XXXXXXXXXXXXXXXXXXXXXX.",
            "XXXXXXXXXXXXXXXXXXXXXXXX",
            "....XXXXXXXXXXXXXXXX....",
            "...XXXXXXXXXXXXXXXXXX...",
            "..XXXXXXXXXXXXXXXXXXXX..",
            ".XXXXXXXXXXXXXXXXXXXXXX.",
            ".XXXXXXXXXXXXXXXXXXXXXX.",
            ".....XXXXXXXXXXXXXX.....",
            ".....XXX.XXXXXX.XXX.....",
            "....XX....XXXX....XX....",
            "...........XX...........",
        ],
    );

    let hollow = freshness.is_hollow();
    let auth = freshness == Freshness::AuthRequired;
    if hollow {
        for r in 0..24 {
            if auth && r > 13 {
                continue;
            }
            for c in 0..24 {
                if !body[r][c] {
                    continue;
                }
                let edge = r == 0
                    || r == 23
                    || c == 0
                    || c == 23
                    || !body[r - 1][c]
                    || !body[r + 1][c]
                    || !body[r][c - 1]
                    || !body[r][c + 1];
                if edge {
                    mask[r][c] = true;
                }
            }
        }
    } else {
        *mask = body;
        for (y, row) in mask.iter_mut().enumerate().take(7).skip(4) {
            for x in 4..=y {
                row[x] = false;
                row[23 - x] = false;
            }
        }
    }

    let ink = hollow; // On live solid silhouette, eyes are cut out (false); on hollow outline, ink (true).
    let (l_eye, r_eye) = lynx_eyes(attention);
    let stamp_eye = |m: &mut [[bool; 24]; 24], x0: usize, kind: char| match kind {
        '-' => fill_rect(m, x0, 10, 6, 2, ink),
        'o' => fill_disc(m, x0 as f64 + 3.0, 11.0, 2.0, ink),
        'O' => {
            fill_disc(m, x0 as f64 + 3.0, 11.0, 3.0, ink);
            if hollow {
                fill_rect(m, x0 + 2, 10, 2, 2, false);
            }
        }
        '^' => {
            fill_rect(m, x0 + 2, 9, 2, 2, ink);
            fill_rect(m, x0 + 1, 10, 4, 2, ink);
            fill_rect(m, x0, 11, 2, 2, ink);
            fill_rect(m, x0 + 4, 11, 2, 2, ink);
        }
        _ => {}
    };
    stamp_eye(mask, 4, l_eye);
    stamp_eye(mask, 14, r_eye);
    if attention == VisualAttention::ActionRequired && !auth && !pet_carries_badge(badge, freshness)
    {
        for (i, inset) in [0, 1, 1, 0].into_iter().enumerate() {
            fill_rect(mask, 9 + inset, 15 + i, 2, 1, ink);
            fill_rect(mask, 13 - inset, 15 + i, 2, 1, ink);
        }
    } else {
        fill_rect(mask, 11, 14, 2, 3, ink);
        fill_rect(mask, 9, 15, 6, 1, ink);
        fill_rect(mask, 10, 16, 4, 1, ink);
    }
    let ticket = attention == VisualAttention::Completed && !hollow;
    if ticket {
        // The small ticket has two punched lines and a clear margin.
        fill_rect(mask, 14, 14, 10, 10, false);
        stamp(
            mask,
            15,
            15,
            &[
                ".XXX.....",
                ".XXXXXX..",
                ".XX...XXX",
                "..XXX..XX",
                "XX..XXXX.",
                "XXXX..X..",
                "..XXXXX..",
                ".....XX..",
            ],
        );
    }
    if !ticket
        && pet_carries_badge(badge, freshness)
        && let Some(rows) = badge_bitmap_9(badge, hollow)
    {
        fill_disc(mask, 19.5, 19.5, 5.7, false);
        stamp(mask, 15, 15, &rows);
    }
    if auth {
        fill_rect(mask, 1, 17, 5, 5, true);
        fill_rect(mask, 2, 18, 3, 3, false);
        fill_rect(mask, 6, 18, 15, 3, true);
        fill_rect(mask, 14, 21, 2, 2, true);
        fill_rect(mask, 18, 21, 2, 2, true);
    }
    if freshness == Freshness::Offline {
        // Offline, unlike merely stale: a two-pixel slash across the lower
        // right of the outline, on a cleared margin (the chip's mark). It
        // stays clear of the eyes and the belly cross.
        for (y, row) in mask.iter_mut().enumerate().skip(12) {
            for (x, cell) in row.iter_mut().enumerate().skip(12) {
                match x + y {
                    37 | 38 => *cell = true,
                    35 | 36 | 39 | 40 => *cell = false,
                    _ => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const STATES: [VisualAttention; 6] = [
        VisualAttention::None,
        VisualAttention::Progressing,
        VisualAttention::Healthy,
        VisualAttention::Degraded,
        VisualAttention::ActionRequired,
        VisualAttention::Completed,
    ];
    const FRESHES: [Freshness; 4] = [
        Freshness::Live,
        Freshness::Stale,
        Freshness::Offline,
        Freshness::AuthRequired,
    ];

    #[test]
    fn lynx_states_have_distinct_svg_geometry_and_transparent_tray_pixels() {
        let mut svgs = std::collections::BTreeSet::new();
        let mut bitmaps = std::collections::BTreeSet::new();
        for s in STATES {
            for f in FRESHES {
                for pose in [PetPose::Rest, PetPose::HoverPerk] {
                    let svg = render_pet_pose_svg(s, f, pose, None);
                    assert!(svg.contains(r#"viewBox="0 0 18 18""#));
                    assert!(svg.contains("Batch the lynx"));
                    let mask = format!(
                        "hpc-pet-cut-{}-{}-{}",
                        s.as_str(),
                        f.as_str(),
                        pose.as_str()
                    );
                    let geometry = svg.split_once('>').unwrap().1.replace(&mask, "mask");
                    assert!(svgs.insert(geometry), "duplicate {s:?} {f:?} {pose:?}");
                }
                let px24 = rasterize_argb32_24(s, f, true, [245, 245, 247]);
                assert_eq!(px24.len(), 24 * 24 * 4);
                assert!(
                    px24.as_chunks::<4>()
                        .0
                        .iter()
                        .all(|p| *p == [0; 4] || *p == [255, 245, 245, 247])
                );
                assert_eq!(&px24[..4], &[0; 4]);
                let px48 = upscale_argb32_24_to_48(&px24);
                assert_eq!(px48.len(), 48 * 48 * 4);
                assert!(bitmaps.insert(px24), "duplicate {s:?} {f:?}");
                for ascii in [true, false] {
                    assert_eq!(pet_text_twin(s, f, ascii).chars().count(), 5);
                }
            }
        }
    }

    #[test]
    fn only_a_live_completion_carries_a_ticket_even_during_a_hop_or_blink() {
        for state in STATES {
            for freshness in FRESHES {
                let ticket = state == VisualAttention::Completed && freshness == Freshness::Live;
                assert!(!(ticket && pet_carries_badge(state, freshness)));
                for pose in PetPose::ALL {
                    for blink in [
                        None,
                        Some(BlinkFrame::SquashOld),
                        Some(BlinkFrame::ClosedNew),
                        Some(BlinkFrame::SquashNew),
                    ] {
                        let svg = render_pet_pose_svg(state, freshness, pose, blink);
                        assert_eq!(svg.contains("rotate(20)"), ticket);
                        assert_eq!(
                            svg.contains("M7.65,11L10.35,13.7"),
                            state == VisualAttention::ActionRequired
                                && freshness == Freshness::Offline
                        );
                    }
                }
            }
        }
        for blink in [
            BlinkFrame::SquashOld,
            BlinkFrame::ClosedNew,
            BlinkFrame::SquashNew,
        ] {
            let svg = render_icon_svg(VisualAttention::Healthy, Freshness::Live, true, Some(blink));
            assert_eq!(svg.contains("<ellipse"), blink != BlinkFrame::ClosedNew);
        }
    }

    #[test]
    fn chip_icon_encodes_freshness_auth_and_badge_with_knockout() {
        for s in STATES {
            for f in FRESHES {
                let svg = render_icon_svg(s, f, false, None);
                assert!(svg.contains(CHIP_FRAME_SVG), "chip frame always drawn");
                assert_eq!(svg.contains(CHIP_PINS_SVG), f == Freshness::Live);
                assert_eq!(svg.contains(LIVE_BARS_SVG), f == Freshness::Live);
                assert_eq!(svg.contains(KEY_SVG), f == Freshness::AuthRequired);
                assert_eq!(svg.contains(STALE_SQUARES_SVG), f == Freshness::Stale);
                assert_eq!(
                    svg.contains(OFFLINE_SLASH_SVG) && svg.contains(OFFLINE_SLASH_CUT_SVG),
                    f == Freshness::Offline,
                    "only an offline chip is struck through, on a cleared margin"
                );
                let has_badge = s != VisualAttention::None;
                assert_eq!(svg.contains(BADGE_CUT_SVG), has_badge);
                assert_eq!(
                    svg.contains(badge_ring_svg!()),
                    f != Freshness::Live
                        && !matches!(s, VisualAttention::None | VisualAttention::Degraded),
                    "every last-known badge but the triangle is outlined by a ring ({s:?}, {f:?})"
                );
                assert_eq!(
                    svg.contains(ACTION_REQUIRED_HOLLOW_SVG),
                    f != Freshness::Live && s == VisualAttention::ActionRequired,
                    "a last-known action_required badge is a cross in a ring ({s:?}, {f:?})"
                );
                assert!(
                    !svg.contains("<rect x=\"1\" y=\"1\" width=\"12\""),
                    "no ☰ bars"
                );
            }
        }
        let a = render_icon_svg(VisualAttention::Healthy, Freshness::Live, false, None);
        let b = render_icon_svg(VisualAttention::Degraded, Freshness::Live, false, None);
        assert!(
            a.contains("hpc-chip-cut-healthy-live") && b.contains("hpc-chip-cut-degraded-live")
        );
    }

    #[test]
    fn chip_bitmap_keeps_badge_separated_and_bars_visible() {
        let live = rasterize_argb32_24(VisualAttention::None, Freshness::Live, false, [1, 2, 3]);
        let alpha = |px: &[u8], x: usize, y: usize| px[(y * 24 + x) * 4];
        assert_eq!(alpha(&live, 15, 5), 255, "tallest bar top");
        assert_eq!(alpha(&live, 6, 0), 255, "top pin");
        assert_eq!(alpha(&live, 3, 10), 0, "padding left of first bar");

        let failed = rasterize_argb32_24(
            VisualAttention::ActionRequired,
            Freshness::Live,
            false,
            [1, 2, 3],
        );
        assert_eq!(alpha(&failed, 16, 16), 255, "badge stroke");
        assert_eq!(
            alpha(&failed, 14, 16),
            0,
            "knockout ring clears the bar foot"
        );
        assert_eq!(alpha(&failed, 15, 6), 255, "bar above the badge survives");

        let stale = rasterize_argb32_24(VisualAttention::None, Freshness::Stale, false, [1, 2, 3]);
        assert_eq!(alpha(&stale, 6, 0), 0, "no pins when hollow");
        assert_eq!(
            (alpha(&stale, 4, 7), alpha(&stale, 5, 8)),
            (255, 0),
            "hollow square and its hole"
        );
        assert_eq!(alpha(&stale, 2, 10), 0, "thin 1px frame when hollow");
    }

    #[test]
    fn chip_badge_is_solid_when_observed_live_and_outlined_when_last_known() {
        use VisualAttention::{ActionRequired, Completed, Degraded, Healthy, Progressing};
        let alpha = |attention, freshness, x: usize, y: usize| {
            rasterize_argb32_24(attention, freshness, false, [1, 2, 3])[(y * 24 + x) * 4]
        };
        let live = Freshness::Live;
        // The badge covers x, y = 12..24; row 18 runs through its centre.
        assert_eq!(alpha(Healthy, live, 18, 18), 255, "full disc");
        assert_eq!(
            (
                alpha(Progressing, live, 15, 18),
                alpha(Progressing, live, 20, 18),
                alpha(Progressing, live, 23, 18)
            ),
            (255, 0, 255),
            "left half solid, right half an open ring"
        );
        assert_eq!(alpha(Degraded, live, 17, 19), 255, "solid triangle");
        assert_eq!(
            (
                alpha(ActionRequired, live, 18, 18),
                alpha(ActionRequired, live, 12, 18)
            ),
            (255, 0),
            "bare cross"
        );
        assert_eq!(
            (
                alpha(VisualAttention::None, live, 11, 19),
                alpha(Healthy, live, 11, 19)
            ),
            (255, 0),
            "the badge clears a ring out of the chip frame"
        );
        for f in [
            Freshness::Stale,
            Freshness::Offline,
            Freshness::AuthRequired,
        ] {
            assert_eq!(
                (alpha(Healthy, f, 12, 18), alpha(Healthy, f, 18, 18)),
                (255, 0),
                "empty ring ({f:?})"
            );
            assert_eq!(
                (
                    alpha(Progressing, f, 12, 18),
                    alpha(Progressing, f, 15, 18),
                    alpha(Progressing, f, 18, 18)
                ),
                (255, 0, 255),
                "ring with a centre dot ({f:?})"
            );
            assert_eq!(
                (
                    alpha(ActionRequired, f, 12, 18),
                    alpha(ActionRequired, f, 18, 18),
                    alpha(ActionRequired, f, 15, 16),
                    alpha(ActionRequired, f, 18, 16)
                ),
                (255, 255, 255, 0),
                "ring holding a cross ({f:?})"
            );
            assert_eq!(
                (alpha(Completed, f, 12, 18), alpha(Completed, f, 16, 19)),
                (255, 255),
                "ring holding a check mark ({f:?})"
            );
            assert_eq!(
                (alpha(Degraded, f, 17, 13), alpha(Degraded, f, 17, 19)),
                (255, 0),
                "triangle outline ({f:?})"
            );
        }
    }

    #[test]
    fn pet_wears_the_status_badge_on_a_cleared_margin() {
        use VisualAttention::{ActionRequired, Completed, Degraded, Healthy, Progressing};
        let alpha = |attention, freshness, x: usize, y: usize| {
            rasterize_argb32_24(attention, freshness, true, [1, 2, 3])[(y * 24 + x) * 4]
        };
        // The badge covers x, y = 15..24; (19, 19) is its centre.
        for attention in [Healthy, Progressing, Degraded, ActionRequired] {
            assert_eq!(
                alpha(attention, Freshness::Live, 19, 19),
                255,
                "{attention:?}"
            );
            assert_eq!(
                (
                    alpha(VisualAttention::None, Freshness::Live, 14, 18),
                    alpha(attention, Freshness::Live, 14, 18)
                ),
                (255, 0),
                "the badge clears a margin out of the silhouette ({attention:?})"
            );
        }
        assert_eq!(
            (
                alpha(Healthy, Freshness::Stale, 15, 19),
                alpha(Healthy, Freshness::Stale, 19, 19),
                alpha(ActionRequired, Freshness::Stale, 19, 19),
                alpha(ActionRequired, Freshness::Stale, 17, 17)
            ),
            (255, 0, 255, 255),
            "last known: an empty ring, or a ring holding a cross"
        );
        for state in STATES {
            for freshness in FRESHES {
                let svg = render_pet_pose_svg(state, freshness, PetPose::Rest, None);
                assert_eq!(
                    svg.contains(PET_BADGE_CUT_SVG),
                    pet_carries_badge(state, freshness),
                    "{state:?} {freshness:?}"
                );
            }
            for freshness in [Freshness::Offline, Freshness::AuthRequired] {
                assert!(!pet_carries_badge(state, freshness), "slash or key there");
            }
        }
        assert!(pet_carries_badge(Completed, Freshness::Stale));

        // A pose never changes the status: a degraded alert has no cross.
        let tray = |attention, state| {
            rasterize_pet_state_argb32_24(attention, Freshness::Live, state, [1, 2, 3])
        };
        let corner = |px: &[u8]| -> Vec<u8> {
            (15..24)
                .flat_map(|y| (15..24).map(move |x| (y * 24 + x) * 4))
                .map(|at| px[at])
                .collect()
        };
        assert_eq!(
            corner(&tray(Degraded, PetState::Alert)),
            corner(&rasterize_argb32_24(
                Degraded,
                Freshness::Live,
                true,
                [1, 2, 3]
            ))
        );
        assert_ne!(
            corner(&tray(Degraded, PetState::Alert)),
            corner(&tray(ActionRequired, PetState::Alert))
        );
    }

    #[test]
    fn offline_pet_differs_from_stale_pet_at_24_and_48_px_and_as_svg() {
        for attention in STATES {
            let stale = rasterize_argb32_24(attention, Freshness::Stale, true, [1, 2, 3]);
            let offline = rasterize_argb32_24(attention, Freshness::Offline, true, [1, 2, 3]);
            assert_ne!(stale, offline, "24 px {attention:?}");
            assert_ne!(
                upscale_argb32_24_to_48(&stale),
                upscale_argb32_24_to_48(&offline),
                "48 px {attention:?}"
            );
            let geometry = |f: Freshness| {
                render_pet_pose_svg(attention, f, PetPose::Rest, None).replace(f.as_str(), "")
            };
            assert_ne!(
                geometry(Freshness::Stale),
                geometry(Freshness::Offline),
                "svg {attention:?}"
            );
        }
        // The slash spares the eyes, and the cross of a failure, which only
        // the offline face carries: a stale one wears the badge instead.
        let alpha = |px: &[u8], x: usize, y: usize| px[(y * 24 + x) * 4];
        let failed = |f| rasterize_argb32_24(VisualAttention::ActionRequired, f, true, [1, 2, 3]);
        let (stale, offline) = (failed(Freshness::Stale), failed(Freshness::Offline));
        assert_eq!((alpha(&offline, 9, 18), alpha(&stale, 9, 18)), (255, 0));
        for (x, y) in [(4, 10), (19, 12)] {
            assert_eq!(alpha(&stale, x, y), 255);
            assert_eq!(alpha(&stale, x, y), alpha(&offline, x, y), "({x}, {y})");
        }
        assert_eq!((alpha(&offline, 23, 15), alpha(&stale, 23, 15)), (255, 0));
    }

    #[test]
    fn offline_chip_is_struck_through_and_the_badge_spares_slash_and_key() {
        let pixels =
            |attention, freshness| rasterize_argb32_24(attention, freshness, false, [1, 2, 3]);
        let alpha = |px: &[u8], x: usize, y: usize| px[(y * 24 + x) * 4];
        let offline = pixels(VisualAttention::None, Freshness::Offline);
        let stale = pixels(VisualAttention::None, Freshness::Stale);
        assert_eq!(
            (alpha(&offline, 11, 11), alpha(&stale, 11, 11)),
            (255, 0),
            "only the offline chip carries the slash"
        );
        assert_eq!(
            (alpha(&offline, 18, 1), alpha(&stale, 18, 1)),
            (0, 255),
            "the slash sits on a margin cleared out of the frame"
        );
        assert_eq!(alpha(&offline, 4, 7), 0, "an offline chip is empty");
        let failed_offline = pixels(VisualAttention::ActionRequired, Freshness::Offline);
        assert_eq!(alpha(&failed_offline, 11, 11), 255, "slash beside a badge");

        // The key lies in the rows above the badge's cleared ring.
        let key_rows = 11 * 24 * 4;
        assert_eq!(
            pixels(VisualAttention::None, Freshness::AuthRequired)[..key_rows],
            pixels(VisualAttention::Healthy, Freshness::AuthRequired)[..key_rows],
            "the badge leaves the sign-in key whole"
        );
    }

    #[test]
    fn every_chip_state_renders_differently_as_svg_and_as_bitmap() {
        let mut svgs = std::collections::BTreeSet::new();
        let mut bitmaps = std::collections::BTreeSet::new();
        for s in STATES {
            for f in FRESHES {
                // Compare geometry only: drop the state names from the label
                // and the mask ID.
                let (a, fresh) = (s.as_str(), f.as_str());
                let geometry = render_icon_svg(s, f, false, None)
                    .replace(&format!("hpc-compose {a} {fresh}"), "")
                    .replace(&format!("hpc-chip-cut-{a}-{fresh}"), "");
                assert!(svgs.insert(geometry), "SVG of {s:?} {f:?} repeats");
                assert!(
                    bitmaps.insert(rasterize_argb32_24(s, f, false, [1, 2, 3])),
                    "bitmap of {s:?} {f:?} repeats"
                );
            }
        }
    }

    #[test]
    fn pet_poses_render_distinct_expressive_svgs() {
        let mut seen = std::collections::BTreeSet::new();
        for pose in PetPose::ALL {
            for f in FRESHES {
                let svg = render_pet_pose_svg(VisualAttention::Healthy, f, pose, None);
                assert!(svg.contains(r#"viewBox="0 0 18 18""#));
                assert!(svg.contains(pose.as_str()));
                if f == Freshness::Live {
                    // Compare geometry only: drop the pose name from labels and IDs.
                    let geometry = svg.replace(pose.as_str(), "");
                    assert!(seen.insert(geometry), "pose {pose:?} must differ");
                }
            }
        }
        let sleeping = render_pet_pose_svg(
            VisualAttention::None,
            Freshness::Live,
            PetPose::SleepingZ,
            None,
        );
        assert!(sleeping.contains("M7.6,0.6H10.2L7.6,3H10.4"), "floating z");
        let hover = render_pet_pose_svg(
            VisualAttention::Healthy,
            Freshness::Live,
            PetPose::HoverPerk,
            None,
        );
        assert!(hover.contains(r##"r="0.65" fill="#fff""##), "eye sparkle");
        assert!(hover.contains("L2.5,0.6L7,4"), "tall perked ears");
        let alert = render_pet_pose_svg(
            VisualAttention::ActionRequired,
            Freshness::Live,
            PetPose::AlertBounce,
            None,
        );
        assert!(
            alert.contains("L0.7,5L7,4") && alert.contains("translate(0 0.5)"),
            "flattened ears, crouched"
        );
        assert_eq!(
            render_pet_pose_svg(
                VisualAttention::Healthy,
                Freshness::Live,
                PetPose::Rest,
                None
            ),
            render_icon_svg(VisualAttention::Healthy, Freshness::Live, true, None)
        );
    }

    #[test]
    fn pet_states_have_distinct_24px_tray_bitmaps_and_five_cell_text_twins() {
        let mut live_bitmaps = std::collections::BTreeSet::new();
        for state in PetState::ALL {
            let px = rasterize_pet_state_argb32_24(
                VisualAttention::Healthy,
                Freshness::Live,
                state,
                [255; 3],
            );
            assert_eq!(px.len(), 24 * 24 * 4);
            assert!(
                live_bitmaps.insert(px),
                "24px Linux tray icon for PetState::{state:?} must be distinct"
            );
            for f in FRESHES {
                for ascii in [false, true] {
                    assert_eq!(
                        pet_state_text_twin(state, f, ascii).chars().count(),
                        5,
                        "text twin for ({state:?}, {f:?}, ascii={ascii}) must stay 5 cells"
                    );
                }
            }
        }
    }
}
