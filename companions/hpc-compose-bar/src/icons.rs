//! Deterministic 18x18pt monochrome vector icons, 24x24 / 48x48 ARGB32 Linux
//! `ksni` pixmaps, and 5-cell creature text twins for BOTH:
//! - Default GPU compute chip: a rounded chip frame with pins around three
//!   vertical telemetry waveform bars (`▂▅▇`), a bottom-right attention badge
//!   (`●`, `◐`, `▲`, `✗`, `✓`; outlined when the state is only last known) on
//!   a knocked-out ring, hollow squares when the data is delayed, a slash when
//!   offline, and a key glyph when sign-in is required.
//! - Opt-in ear-tufted cluster creature pet with expressive poses and a
//!   3-frame one-shot transition blink.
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
//!   (completed), an outlined square (action required, cleanly distinct from
//!   both the ring and the triangle at 1x), or the `▲` outline (degraded).

use crate::snapshot::{Freshness, VisualAttention};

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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PetPose {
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
}

impl PetPose {
    pub const ALL: [Self; 7] = [
        Self::Rest,
        Self::WorkingA,
        Self::WorkingB,
        Self::HoverPerk,
        Self::AlertBounce,
        Self::CelebrateHop,
        Self::SleepingZ,
    ];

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
        }
    }

    /// `(left ear tip, right ear tip, vertical offset, eye glance offset)`.
    const fn geometry(self) -> ((f64, f64), (f64, f64), f64, f64) {
        match self {
            Self::Rest => ((2.5, 1.0), (15.5, 1.0), 0.0, 0.0),
            Self::WorkingA => ((3.5, 2.0), (15.5, 1.0), 0.0, -0.6),
            Self::WorkingB => ((2.5, 1.0), (14.5, 2.0), 0.0, 0.6),
            Self::HoverPerk => ((3.0, 0.0), (15.0, 0.0), 0.0, 0.0),
            Self::AlertBounce => ((0.5, 5.0), (17.5, 5.0), 0.5, 0.0),
            Self::CelebrateHop => ((2.5, 1.0), (15.5, 1.0), -1.0, 0.0),
            Self::SleepingZ => ((3.0, 2.5), (15.0, 2.5), 0.0, 0.0),
        }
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
/// the default GPU chip icon or the opt-in cluster creature pet at rest.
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

/// The 1.2pt ring that outlines a last-known badge.
macro_rules! badge_ring_svg {
    () => {
        r#"<path fill-rule="evenodd" d="M9,13.5A4.5,4.5 0 1 0 18,13.5A4.5,4.5 0 1 0 9,13.5Z M10.2,13.5A3.3,3.3 0 1 0 16.8,13.5A3.3,3.3 0 1 0 10.2,13.5Z" fill="currentColor"/>"#
    };
}

/// Outlined square for a last-known `action_required` badge (7x7pt, 1.2pt
/// wall, centered on `(13.5, 13.5)` so its edges land on whole pixels at 1x
/// and stay cleanly distinct from the circular rings and hollow triangle).
const ACTION_REQUIRED_HOLLOW_SVG: &str = r#"<path fill-rule="evenodd" d="M10,10h7v7h-7Z M11.2,11.2h4.6v4.6h-4.6Z" fill="currentColor"/>"#;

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

/// Renders the 18x18pt pet in `pose` (see [`PetPose`]); `blink` squashes or
/// closes the eyes for the one-shot transition blink.
#[must_use]
pub fn render_pet_pose_svg(
    attention: VisualAttention,
    freshness: Freshness,
    pose: PetPose,
    blink: Option<BlinkFrame>,
) -> String {
    let ((lx, ly), (rx, ry), dy, eye_dx) = pose.geometry();
    let body_d = format!(
        "M{lx},{ly}L7,{t}H11L{rx},{ry}L17,{s}V{b}A4.5,4.5 0 0 1 12.5,{f}H5.5A4.5,4.5 0 0 1 1,{b}V{s}Z",
        ly = ly + dy,
        ry = ry + dy,
        t = 4.0 + dy,
        s = 8.5 + dy,
        b = 12.5 + dy,
        f = 17.0 + dy,
    );
    let hollow = freshness.is_hollow();
    let auth = freshness == Freshness::AuthRequired;
    let (left_eye, right_eye) = match (blink, pose) {
        (Some(BlinkFrame::ClosedNew), _) => ('-', '-'),
        (_, PetPose::HoverPerk) => ('B', 'B'),
        (_, PetPose::AlertBounce) => ('O', 'O'),
        (_, PetPose::CelebrateHop) => ('^', '^'),
        (_, PetPose::SleepingZ) => ('u', 'u'),
        _ => match attention {
            VisualAttention::None => ('-', '-'),
            VisualAttention::Progressing => ('o', '-'),
            VisualAttention::Healthy => ('o', 'o'),
            VisualAttention::Degraded => ('O', 'o'),
            VisualAttention::ActionRequired => ('O', 'O'),
            VisualAttention::Completed => ('^', '^'),
        },
    };
    let belly_x = attention == VisualAttention::ActionRequired
        && !auth
        && !matches!(pose, PetPose::CelebrateHop | PetPose::SleepingZ);
    let squashed = matches!(blink, Some(BlinkFrame::SquashOld | BlinkFrame::SquashNew));
    let ey = 8.0 + dy;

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
                r#"  <path d="M{x0:.2},{y1:.2}L{cx:.2},{y0:.2}L{x1:.2},{y1:.2}" fill="none" stroke="{ink}" stroke-width="1.5" stroke-linecap="round"/>"#,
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
            'O' | 'B' if hollow => format!(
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
    let belly_svg = |ink: &str, width: f64| -> String {
        format!(
            r#"  <path d="M7.5,{y0:.2}L10.5,{y1:.2}M10.5,{y0:.2}L7.5,{y1:.2}" fill="none" stroke="{ink}" stroke-width="{width}" stroke-linecap="round"/>"#,
            y0 = 11.8 + dy,
            y1 = 14.8 + dy
        )
    };
    let (lcx, rcx) = (5.5 + eye_dx, 12.5 + eye_dx);

    let mut content = String::new();
    if hollow {
        let outline_d = if auth {
            format!(
                "M1,{b}V{s}L{lx},{ly}L7,{t}H11L{rx},{ry}L17,{s}V{b}",
                b = 11.5 + dy,
                s = 8.5 + dy,
                ly = ly + dy,
                ry = ry + dy,
                t = 4.0 + dy,
            )
        } else {
            body_d.clone()
        };
        content.push_str(&format!(
            r#"  <path d="{outline_d}" fill="none" stroke="currentColor" stroke-width="1.2" stroke-linecap="round"/>"#
        ));
        content.push('\n');
        for (cx, kind) in [(lcx, left_eye), (rcx, right_eye)] {
            content.push_str(&eye_svg(cx, kind, "currentColor", "none"));
            content.push('\n');
        }
        if belly_x {
            content.push_str(&belly_svg("currentColor", 1.35));
            content.push('\n');
        }
        if freshness == Freshness::Offline {
            // Offline, unlike merely stale: the chip's slash, across the
            // lower right of the outline.
            content.push_str(
                r#"  <path d="M11.4,17.3L17.3,11.4" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round"/>"#,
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
        let mut mask_cutouts = String::new();
        for (cx, kind) in [(lcx, left_eye), (rcx, right_eye)] {
            mask_cutouts.push_str(&eye_svg(cx, kind, "#000", "#fff"));
            mask_cutouts.push('\n');
        }
        if belly_x {
            mask_cutouts.push_str(&belly_svg("#000", 1.4));
            mask_cutouts.push('\n');
        }
        content.push_str(&format!(
            r##"  <defs><mask id="{mask_id}"><rect width="18" height="18" fill="#fff"/>
{mask_cutouts}  </mask></defs>
  <path d="{body_d}" fill="currentColor" mask="url(#{mask_id})"/>"##
        ));
        content.push('\n');
    }
    match pose {
        PetPose::SleepingZ => content.push_str(
            r#"  <path d="M7.6,0.6H10.2L7.6,3H10.4" fill="none" stroke="currentColor" stroke-width="0.9" stroke-linecap="round" stroke-linejoin="round"/>
"#,
        ),
        PetPose::CelebrateHop => content.push_str(
            r#"  <rect x="6" y="17.1" width="6" height="0.8" rx="0.4" fill="currentColor"/>
"#,
        ),
        _ => {}
    }

    format!(
        r#"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 18 18" width="18" height="18" role="img" aria-label="hpc-compose pet {a} {f} {p}">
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
        draw_pet_bitmap_24(&mut mask, attention, freshness);
    } else {
        draw_stack_bitmap_24(&mut mask, attention, freshness);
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
        (VisualAttention::ActionRequired, true) => Some([
            "............",
            ".XXXXXXXXXX.",
            ".XXXXXXXXXX.",
            ".XX......XX.",
            ".XX......XX.",
            ".XX......XX.",
            ".XX......XX.",
            ".XX......XX.",
            ".XX......XX.",
            ".XXXXXXXXXX.",
            ".XXXXXXXXXX.",
            "............",
        ]),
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

fn draw_pet_bitmap_24(
    mask: &mut [[bool; 24]; 24],
    attention: VisualAttention,
    freshness: Freshness,
) {
    let mut body = [[false; 24]; 24];
    // Ear tufts + rounded head/body silhouette (rows 1..22).
    for (r, cols) in [
        (1usize, [(3usize, 5usize), (19, 21)].as_slice()),
        (2, [(3, 6), (18, 21)].as_slice()),
        (3, [(2, 8), (16, 22)].as_slice()),
        (4, [(2, 9), (15, 22)].as_slice()),
        (5, [(2, 22)].as_slice()),
    ] {
        for &(lo, hi) in cols {
            body[r][lo..hi].fill(true);
        }
    }
    for row in body.iter_mut().take(19).skip(6) {
        for cell in row.iter_mut().take(23).skip(1) {
            *cell = true;
        }
    }
    for (r, range) in [(19usize, 2..22), (20, 3..21), (21, 4..20), (22, 6..18)] {
        for c in range {
            body[r][c] = true;
        }
    }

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
    }

    let ink = hollow; // On live solid silhouette, eyes are cut out (false); on hollow outline, ink (true).
    let (l_eye, r_eye, belly) = match attention {
        VisualAttention::None => ('-', '-', false),
        VisualAttention::Progressing => ('o', '-', false),
        VisualAttention::Healthy => ('o', 'o', false),
        VisualAttention::Degraded => ('O', 'o', false),
        VisualAttention::ActionRequired => ('O', 'O', !auth),
        VisualAttention::Completed => ('^', '^', false),
    };
    let stamp_eye = |m: &mut [[bool; 24]; 24], x0: usize, kind: char| match kind {
        '-' => fill_rect(m, x0, 10, 6, 2, ink),
        'o' => fill_rect(m, x0 + 1, 8, 4, 4, ink),
        'O' => fill_rect(m, x0, 7, 6, 6, ink),
        '^' => {
            fill_rect(m, x0 + 2, 8, 2, 1, ink);
            fill_rect(m, x0 + 1, 9, 4, 1, ink);
            fill_rect(m, x0, 10, 2, 1, ink);
            fill_rect(m, x0 + 4, 10, 2, 1, ink);
        }
        _ => {}
    };
    stamp_eye(mask, 4, l_eye);
    stamp_eye(mask, 14, r_eye);
    if belly {
        for i in 0..6 {
            mask[15 + i][9 + i] = ink;
            mask[15 + i][14 - i] = ink;
        }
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
    fn renders_all_18_stack_and_pet_svgs_and_24x24_48x48_argb32_pixmaps() {
        for s in STATES {
            for f in [Freshness::Live, Freshness::Stale, Freshness::AuthRequired] {
                let s_svg = render_icon_svg(s, f, false, None);
                assert!(s_svg.contains(r#"viewBox="0 0 18 18""#));
                let p_svg = render_icon_svg(s, f, true, None);
                assert!(p_svg.contains(r#"viewBox="0 0 18 18""#));
                let px24 = rasterize_argb32_24(s, f, true, [245, 245, 247]);
                assert_eq!(px24.len(), 24 * 24 * 4);
                let px48 = upscale_argb32_24_to_48(&px24);
                assert_eq!(px48.len(), 48 * 48 * 4);
                assert_eq!(pet_text_twin(s, f, true).chars().count(), 5);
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
                        && matches!(
                            s,
                            VisualAttention::Healthy
                                | VisualAttention::Progressing
                                | VisualAttention::Completed
                        ),
                    "last-known healthy/progressing/completed badges are outlined by a ring ({s:?}, {f:?})"
                );
                assert_eq!(
                    svg.contains(ACTION_REQUIRED_HOLLOW_SVG),
                    f != Freshness::Live && s == VisualAttention::ActionRequired,
                    "last-known action_required badge is an outlined square ({s:?}, {f:?})"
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
                    alpha(ActionRequired, f, 13, 13),
                    alpha(ActionRequired, f, 18, 18),
                    alpha(Healthy, f, 13, 13)
                ),
                (255, 0, 0),
                "outlined square clearly distinct from ring ({f:?})"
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
        // The slash spares the eyes and the belly cross of a failure.
        let alpha = |px: &[u8], x: usize, y: usize| px[(y * 24 + x) * 4];
        let failed = |f| rasterize_argb32_24(VisualAttention::ActionRequired, f, true, [1, 2, 3]);
        let (stale, offline) = (failed(Freshness::Stale), failed(Freshness::Offline));
        for (x, y) in [(4, 7), (19, 12), (9, 15), (14, 20), (14, 15), (9, 20)] {
            assert_eq!(alpha(&stale, x, y), alpha(&offline, x, y), "({x}, {y})");
        }
        assert_eq!((alpha(&offline, 19, 19), alpha(&stale, 19, 19)), (255, 0));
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
        assert!(hover.contains("M3,0L7,4"), "tall perked ears");
        let alert = render_pet_pose_svg(
            VisualAttention::ActionRequired,
            Freshness::Live,
            PetPose::AlertBounce,
            None,
        );
        assert!(alert.contains("M0.5,5.5L7,4.5"), "flattened ears, crouched");
        assert!(
            alert.contains("M7.5,12.30L10.5,15.30"),
            "belly X still marks failure"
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
}
