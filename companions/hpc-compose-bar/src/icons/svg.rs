//! Monochrome 18x18pt template SVG renderers for the GPU compute chip and
//! Batch the lynx.

use crate::snapshot::{Freshness, VisualAttention};

use super::{BlinkFrame, EyeStyle, PetPose, lynx_eyes, pet_carries_badge};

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
pub(super) const CHIP_FRAME_SVG: &str = r#"<rect x="1.5" y="1.5" width="14" height="14" rx="3" fill="none" stroke="currentColor" stroke-width="1"/>"#;
/// Live-only chip pins: two per side, symmetric around the frame centre (8.5).
pub(super) const CHIP_PINS_SVG: &str = r#"<path d="M5,0h1v1h-1Z M11,0h1v1h-1Z M5,16h1v1h-1Z M11,16h1v1h-1Z M0,5h1v1h-1Z M0,11h1v1h-1Z M16,5h1v1h-1Z M16,11h1v1h-1Z" fill="currentColor"/>"#;
/// Live telemetry waveform `▂▅▇`.
pub(super) const LIVE_BARS_SVG: &str =
    r#"<path d="M3,10h3v3h-3Z M7,7h3v6h-3Z M11,4h3v9h-3Z" fill="currentColor"/>"#;
/// Stale: three hollow squares across the upper chip (signal unknown).
pub(super) const STALE_SQUARES_SVG: &str = r#"<path fill-rule="evenodd" d="M3,5h3v3h-3Z M4,6h1v1h-1Z M7,5h3v3h-3Z M8,6h1v1h-1Z M11,5h3v3h-3Z M12,6h1v1h-1Z" fill="currentColor"/>"#;
/// Offline: slash from the top-right to the bottom-left corner of the chip.
pub(super) const OFFLINE_SLASH_SVG: &str = r#"<path d="M16,1L1,16" fill="none" stroke="currentColor" stroke-width="1.2" stroke-linecap="round"/>"#;
/// Mask cut-out clearing a 1pt margin on both sides of [`OFFLINE_SLASH_SVG`].
pub(super) const OFFLINE_SLASH_CUT_SVG: &str = r##"<path d="M16,1L1,16" fill="none" stroke="#000" stroke-width="3.2" stroke-linecap="round"/>"##;
/// Sign-in key across the upper chip: bow ring right, shaft with two teeth left.
pub(super) const KEY_SVG: &str = r#"<path fill-rule="evenodd" d="M8.5,6A2.5,2.5 0 1 0 13.5,6A2.5,2.5 0 1 0 8.5,6Z M10,6A1,1 0 1 0 12,6A1,1 0 1 0 10,6Z" fill="currentColor"/>
    <path d="M3,5h6v2h-6Z M4,7h1v2h-1Z M6,7h1v2h-1Z" fill="currentColor"/>"#;
/// Mask cut-out clearing the 1pt ring around the badge.
pub(super) const BADGE_CUT_SVG: &str = r##"<circle cx="13.5" cy="13.5" r="5.5" fill="#000"/>"##;
/// [`BADGE_CUT_SVG`] for the smaller badge of the pet.
pub(super) const PET_BADGE_CUT_SVG: &str =
    r##"<circle cx="14.5" cy="14.5" r="4.28" fill="#000"/>"##;

/// The 1.2pt ring that outlines a last-known badge.
pub(super) const BADGE_RING_SVG: &str = r#"<path fill-rule="evenodd" d="M9,13.5A4.5,4.5 0 1 0 18,13.5A4.5,4.5 0 1 0 9,13.5Z M10.2,13.5A3.3,3.3 0 1 0 16.8,13.5A3.3,3.3 0 1 0 10.2,13.5Z" fill="currentColor"/>"#;

macro_rules! badge_ring_svg {
    () => {
        r#"<path fill-rule="evenodd" d="M9,13.5A4.5,4.5 0 1 0 18,13.5A4.5,4.5 0 1 0 9,13.5Z M10.2,13.5A3.3,3.3 0 1 0 16.8,13.5A3.3,3.3 0 1 0 10.2,13.5Z" fill="currentColor"/>"#
    };
}

/// The `✗` inside the ring of a last-known `action_required` badge.
pub(super) const ACTION_REQUIRED_HOLLOW_SVG: &str = concat!(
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
        (VisualAttention::Healthy, true) => BADGE_RING_SVG,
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

fn pet_body_path(left_ear: (f64, f64), right_ear: (f64, f64), freshness: Freshness) -> String {
    let (lx, ly) = left_ear;
    let (rx, ry) = right_ear;
    let mut body_d = format!("M0.7,10.6L2,6L{lx},{ly}L7,4H11L{rx},{ry}L16,6L17.3,10.6");
    if freshness != Freshness::AuthRequired {
        body_d.push_str(if freshness == Freshness::Offline {
            "M11.3,15.3"
        } else {
            "L15.6,10.6L17.3,14L13.9,13.2L14.5,16L11.3,15.3"
        });
        body_d.push_str("L9,16.8L6.7,15.3L3.5,16L4.1,13.2L0.7,14L2.4,10.6L0.7,10.6");
    }
    body_d
}

const fn resolve_pet_eyes(
    attention: VisualAttention,
    pose: PetPose,
    blink: Option<BlinkFrame>,
) -> (EyeStyle, EyeStyle) {
    match (blink, pose) {
        (Some(BlinkFrame::ClosedNew), _) => (EyeStyle::Closed, EyeStyle::Closed),
        (_, PetPose::HoverPerk) if matches!(attention, VisualAttention::Healthy) => {
            (EyeStyle::Bright, EyeStyle::Bright)
        }
        (_, PetPose::AlertBounce) => (EyeStyle::Wide, EyeStyle::Wide),
        (_, PetPose::CelebrateHop) if !matches!(attention, VisualAttention::ActionRequired) => {
            (EyeStyle::Happy, EyeStyle::Happy)
        }
        (_, PetPose::SleepingZ) => (EyeStyle::Soft, EyeStyle::Soft),
        (_, PetPose::LoadingA | PetPose::LoadingB) => (EyeStyle::Open, EyeStyle::Closed),
        (_, PetPose::SprintingA | PetPose::SprintingB) => (EyeStyle::Bright, EyeStyle::Bright),
        (_, PetPose::Sweating) => (EyeStyle::Wide, EyeStyle::Open),
        (_, PetPose::Dozing) => (EyeStyle::Soft, EyeStyle::Closed),
        _ => lynx_eyes(attention),
    }
}

fn render_pet_eye_svg(
    cx: f64,
    kind: EyeStyle,
    squashed: bool,
    hollow: bool,
    ink: &str,
    keep: &str,
) -> String {
    const EY: f64 = 8.0;
    match kind {
        EyeStyle::Closed => format!(
            r#"  <rect x="{x:.2}" y="{y:.2}" width="4" height="1.5" fill="{ink}"/>"#,
            x = cx - 2.0,
            y = EY - 0.5
        ),
        EyeStyle::Happy => format!(
            r#"  <path d="M{x0:.2},{y1:.2}L{cx:.2},{y0:.2}L{x1:.2},{y1:.2}" fill="none" stroke="{ink}" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"/>"#,
            x0 = cx - 1.75,
            x1 = cx + 1.75,
            y0 = EY - 1.5,
            y1 = EY + 1.0
        ),
        EyeStyle::Soft => format!(
            r#"  <path d="M{x0:.2},{y0:.2}Q{cx:.2},{y1:.2} {x1:.2},{y0:.2}" fill="none" stroke="{ink}" stroke-width="1.3" stroke-linecap="round"/>"#,
            x0 = cx - 1.8,
            x1 = cx + 1.8,
            y0 = EY - 0.4,
            y1 = EY + 1.4
        ),
        EyeStyle::Open if squashed => {
            format!(r#"  <ellipse cx="{cx:.2}" cy="{EY:.2}" rx="1.5" ry="0.75" fill="{ink}"/>"#)
        }
        EyeStyle::Wide | EyeStyle::Bright if squashed => {
            format!(r#"  <ellipse cx="{cx:.2}" cy="{EY:.2}" rx="2.25" ry="1.12" fill="{ink}"/>"#)
        }
        EyeStyle::Open => format!(r#"  <circle cx="{cx:.2}" cy="{EY:.2}" r="1.5" fill="{ink}"/>"#),
        EyeStyle::Bright if hollow => {
            format!(r#"  <circle cx="{cx:.2}" cy="{EY:.2}" r="1.85" fill="{ink}"/>"#)
        }
        EyeStyle::Wide if hollow => format!(
            r#"  <circle cx="{cx:.2}" cy="{EY:.2}" r="1.8" fill="none" stroke="{ink}" stroke-width="1.1"/>"#
        ),
        EyeStyle::Wide => {
            format!(r#"  <circle cx="{cx:.2}" cy="{EY:.2}" r="2.25" fill="{ink}"/>"#)
        }
        EyeStyle::Bright => format!(
            r#"  <circle cx="{cx:.2}" cy="{EY:.2}" r="2.4" fill="{ink}"/>
  <circle cx="{hx:.2}" cy="{hy:.2}" r="0.65" fill="{keep}"/>"#,
            hx = cx + 0.75,
            hy = EY - 0.75
        ),
    }
}

fn render_pet_eyes(
    attention: VisualAttention,
    freshness: Freshness,
    pose: PetPose,
    blink: Option<BlinkFrame>,
    eye_dx: f64,
) -> String {
    let hollow = freshness.is_hollow();
    let auth = freshness == Freshness::AuthRequired;
    let (left_eye, right_eye) = resolve_pet_eyes(attention, pose, blink);
    let squashed = matches!(blink, Some(BlinkFrame::SquashOld | BlinkFrame::SquashNew));
    let (ink, keep) = if hollow {
        ("currentColor", "none")
    } else {
        ("#000", "#fff")
    };
    let (lcx, rcx) = (5.5 + eye_dx, 12.5 + eye_dx);
    let mut face = format!(
        "{}\n{}\n",
        render_pet_eye_svg(lcx, left_eye, squashed, hollow, ink, keep),
        render_pet_eye_svg(rcx, right_eye, squashed, hollow, ink, keep)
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
    face
}

fn render_pet_pose_ornament(pose: PetPose) -> &'static str {
    match pose {
        PetPose::SleepingZ => {
            r#"  <path d="M7.6,0.6H10.2L7.6,3H10.4" fill="none" stroke="currentColor" stroke-width="0.9" stroke-linecap="round" stroke-linejoin="round"/>
"#
        }
        PetPose::CelebrateHop => {
            r#"  <rect x="6" y="17.1" width="6" height="0.8" rx="0.4" fill="currentColor"/>
"#
        }
        PetPose::LoadingA => {
            r#"  <rect x="3.0" y="1.1" width="12.0" height="0.9" rx="0.45" fill="currentColor"/>
  <rect x="2.6" y="0.4" width="1.5" height="2.3" rx="0.5" fill="currentColor"/>
  <rect x="13.9" y="0.4" width="1.5" height="2.3" rx="0.5" fill="currentColor"/>
"#
        }
        PetPose::LoadingB => {
            r#"  <rect x="3.0" y="0.6" width="12.0" height="0.9" rx="0.45" fill="currentColor"/>
  <rect x="2.6" y="0.0" width="1.5" height="2.1" rx="0.5" fill="currentColor"/>
  <rect x="13.9" y="0.0" width="1.5" height="2.1" rx="0.5" fill="currentColor"/>
"#
        }
        PetPose::SprintingA => {
            r#"  <path d="M0.3,3.0H2.3M0.3,5.2H1.9" fill="none" stroke="currentColor" stroke-width="0.9" stroke-linecap="round"/>
"#
        }
        PetPose::SprintingB => {
            r#"  <path d="M0.3,2.3H2.4M0.5,4.5H2.1" fill="none" stroke="currentColor" stroke-width="0.9" stroke-linecap="round"/>
"#
        }
        PetPose::Sweating => {
            r#"  <path d="M16.1,0.5C16.1,0.5 17.5,2.1 17.5,2.9A1.4,1.4 0 0 1 14.7,2.9C14.7,2.1 16.1,0.5 16.1,0.5Z" fill="currentColor"/>
"#
        }
        PetPose::Dozing => {
            r#"  <path d="M13.8,0.8H16.2L13.8,2.9H16.3" fill="none" stroke="currentColor" stroke-width="0.9" stroke-linecap="round" stroke-linejoin="round"/>
"#
        }
        _ => "",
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
    let hollow = freshness.is_hollow();
    let auth = freshness == Freshness::AuthRequired;
    let body_d = pet_body_path((lx, ly), (rx, ry), freshness);
    let ticket = !hollow && attention == VisualAttention::Completed;
    let mut face = render_pet_eyes(attention, freshness, pose, blink, eye_dx);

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
    content.push_str(render_pet_pose_ornament(pose));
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
