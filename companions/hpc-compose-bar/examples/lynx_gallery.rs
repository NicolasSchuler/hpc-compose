//! Export the manual's illustrations directly from the companion renderers.
//! Run with `cargo run --example lynx_gallery -- path/to/output`.

use std::fmt::Write;
use std::{env, fs, io, path::PathBuf};

use hpc_compose_bar::icons::{BlinkFrame, PetPose, rasterize_argb32_24, render_pet_pose_svg};
use hpc_compose_bar::snapshot::{Freshness, VisualAttention};

const STATES: [(VisualAttention, &str); 6] = [
    (VisualAttention::None, "Idle"),
    (VisualAttention::Progressing, "Progressing"),
    (VisualAttention::Healthy, "Healthy"),
    (VisualAttention::Degraded, "Degraded"),
    (VisualAttention::ActionRequired, "Action required"),
    (VisualAttention::Completed, "Completed"),
];
const COLUMNS: [(Freshness, &str); 4] = [
    (Freshness::Live, "Live"),
    (Freshness::Stale, "Delayed"),
    (Freshness::Offline, "Offline"),
    (Freshness::AuthRequired, "Sign-in"),
];

const SHEET_WIDTH: usize = 560;
const POSES_PER_ROW: usize = 7;
const POSE_COL_START: usize = 46;
const POSE_COL_STEP: usize = 78;
const POSE_ROW_START: usize = 18;
const POSE_ROW_STEP: usize = 84;
const ICON_SIZE: usize = 36;
const ICON_HALF: usize = ICON_SIZE / 2;

fn sheet(title: &str, width: usize, height: usize, ink: &str, background: &str) -> String {
    format!(
        r#"<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" role="img" aria-labelledby="title"
  font-family="system-ui, Helvetica, Arial, sans-serif" font-size="18" font-weight="500" color="{ink}" fill="{ink}">
<title id="title">{title}</title>
<rect width="{width}" height="{height}" rx="14" fill="{background}"/>
"#
    )
}

/// Trace horizontal runs of opaque pixels at the tray's native resolution.
fn linux_icon(state: VisualAttention, freshness: Freshness) -> String {
    let pixels = rasterize_argb32_24(state, freshness, true, [255; 3]);
    let mut path = String::new();
    for (y, row) in pixels.as_chunks::<96>().0.iter().enumerate() {
        let mut x = 0;
        while x < 24 {
            if row[x * 4] == 0 {
                x += 1;
                continue;
            }
            let start = x;
            while x < 24 && row[x * 4] != 0 {
                x += 1;
            }
            write!(path, "M{start} {y}H{x}v1H{start}Z").unwrap();
        }
    }
    format!(r#"<path shape-rendering="crispEdges" d="{path}"/>"#)
}

fn state_sheet(linux: bool) -> String {
    let mut svg = if linux {
        sheet(
            "Batch in the Linux tray",
            SHEET_WIDTH,
            374,
            "#f1faf9",
            "#102236",
        )
    } else {
        sheet(
            "Batch in the menu bar",
            SHEET_WIDTH,
            374,
            "#102844",
            "#eff7f8",
        )
    };
    for (column, (freshness, label)) in COLUMNS.into_iter().enumerate() {
        let x = 213 + 96 * column;
        writeln!(
            svg,
            r#"<text x="{x}" y="32" text-anchor="middle" font-weight="700">{label}</text>"#
        )
        .unwrap();
        for (row, (state, name)) in STATES.into_iter().enumerate() {
            let y = 78 + 52 * row;
            if column == 0 {
                writeln!(svg, r#"<text x="20" y="{}">{name}</text>"#, y + 6).unwrap();
                writeln!(svg, r#"<path d="M18 {}h524v1H18Z" opacity=".14"/>"#, y - 27).unwrap();
            }
            let (icon, half) = if linux {
                (linux_icon(state, freshness), 12)
            } else {
                (
                    render_pet_pose_svg(state, freshness, PetPose::Rest, None),
                    9,
                )
            };
            writeln!(
                svg,
                r#"<g transform="translate({} {}) scale(2)">{icon}</g>"#,
                x - half * 2,
                y - half * 2
            )
            .unwrap();
        }
    }
    svg + "</svg>\n"
}

fn poses() -> String {
    use VisualAttention::{ActionRequired, Completed, Healthy, None as Idle, Progressing};
    let total = PetPose::ALL.len();
    let cols = total.clamp(1, POSES_PER_ROW);
    let rows = total.div_ceil(POSES_PER_ROW).max(1);
    let width = (POSE_COL_START + (cols - 1) * POSE_COL_STEP + POSE_COL_START).max(SHEET_WIDTH);
    let divider_y = 14 + rows * POSE_ROW_STEP;
    let height = divider_y + 86;
    let mut svg = sheet(
        "Batch’s poses and three blink frames",
        width,
        height,
        "#102844",
        "#eff7f8",
    );
    for (i, pose) in PetPose::ALL.into_iter().enumerate() {
        let (label, state) = match pose {
            PetPose::Rest => ("Rest", Healthy),
            PetPose::WorkingA => ("Left", Healthy),
            PetPose::WorkingB => ("Right", Healthy),
            PetPose::HoverPerk => ("Hover", Healthy),
            PetPose::AlertBounce => ("Alert", ActionRequired),
            PetPose::CelebrateHop => ("Hop", Completed),
            PetPose::SleepingZ => ("Sleep", Idle),
            PetPose::LoadingA => ("LoadA", Progressing),
            PetPose::LoadingB => ("LoadB", Progressing),
            PetPose::SprintingA => ("RunA", Healthy),
            PetPose::SprintingB => ("RunB", Healthy),
            PetPose::Sweating => ("Sweat", Healthy),
            PetPose::Dozing => ("Doze", Idle),
        };
        let row = i / POSES_PER_ROW;
        let col = i % POSES_PER_ROW;
        let row_items = (total - row * POSES_PER_ROW).min(POSES_PER_ROW);
        let row_offset = (cols - row_items) * POSE_COL_STEP / 2;
        let x = POSE_COL_START + row_offset + col * POSE_COL_STEP;
        let icon_x = x - ICON_HALF;
        let icon_y = POSE_ROW_START + row * POSE_ROW_STEP;
        let label_y = icon_y + 61;
        assert!(
            icon_x + ICON_SIZE <= width && icon_y + ICON_SIZE <= divider_y,
            "pose {label} icon ({icon_x}, {icon_y}) overflows viewport {width}x{divider_y}"
        );
        assert!(
            x < width && label_y < divider_y,
            "pose {label} label ({x}, {label_y}) overflows viewport {width}x{divider_y}"
        );
        let icon = render_pet_pose_svg(state, Freshness::Live, pose, None);
        writeln!(
            svg,
            r#"<g transform="translate({icon_x} {icon_y}) scale(2)">{icon}</g>"#,
        )
        .unwrap();
        writeln!(
            svg,
            r#"<text x="{x}" y="{label_y}" text-anchor="middle">{label}</text>"#
        )
        .unwrap();
    }
    let divider_w = width - 36;
    writeln!(
        svg,
        r#"<path d="M18 {divider_y}h{divider_w}v1H18Z" opacity=".14"/>
<text x="24" y="{}" font-weight="700">Blink</text>
<text x="24" y="{}" font-size="16">30 ms per frame</text>"#,
        divider_y + 34,
        divider_y + 60,
    )
    .unwrap();
    for (i, (frame, state)) in [
        (BlinkFrame::SquashOld, Progressing),
        (BlinkFrame::ClosedNew, Healthy),
        (BlinkFrame::SquashNew, Healthy),
    ]
    .into_iter()
    .enumerate()
    {
        let icon = render_pet_pose_svg(state, Freshness::Live, PetPose::Rest, Some(frame));
        let x = 220 + i * 116;
        let blink_icon_x = x + 24;
        let blink_icon_y = divider_y + 24;
        assert!(
            blink_icon_x + ICON_SIZE <= width && blink_icon_y + ICON_SIZE <= height,
            "blink frame {} icon ({blink_icon_x}, {blink_icon_y}) overflows viewport {width}x{height}",
            i + 1
        );
        writeln!(
            svg,
            r#"<text x="{x}" y="{}">{}</text>"#,
            divider_y + 48,
            i + 1
        )
        .unwrap();
        writeln!(
            svg,
            r#"<g transform="translate({blink_icon_x} {blink_icon_y}) scale(2)">{icon}</g>"#,
        )
        .unwrap();
    }
    svg + "</svg>\n"
}

fn main() -> io::Result<()> {
    let out = PathBuf::from(env::args_os().nth(1).expect("supply the output directory"));
    fs::create_dir_all(&out)?;
    fs::write(out.join("batch-states.svg"), state_sheet(false))?;
    fs::write(out.join("batch-linux.svg"), state_sheet(true))?;
    fs::write(out.join("batch-poses.svg"), poses())?;
    for (state, name) in [
        (VisualAttention::Healthy, "batch-menu.svg"),
        (VisualAttention::Completed, "batch-done.svg"),
    ] {
        fs::write(
            out.join(name),
            render_pet_pose_svg(state, Freshness::Live, PetPose::Rest, None),
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_view_box(svg: &str) -> (usize, usize) {
        let marker = r#"viewBox="0 0 "#;
        let start = svg.find(marker).expect("missing viewBox") + marker.len();
        let end = svg[start..].find('"').expect("unterminated viewBox");
        let mut parts = svg[start..start + end].split_whitespace();
        let width: usize = parts.next().unwrap().parse().unwrap();
        let height: usize = parts.next().unwrap().parse().unwrap();
        (width, height)
    }

    #[test]
    fn poses_svg_fits_all_pet_poses_and_blink_frames_inside_viewbox() {
        let svg = poses();
        let (vb_w, vb_h) = parse_view_box(&svg);

        // Every PetPose::ALL variant must appear in the generated SVG.
        for pose in PetPose::ALL {
            let needle = format!(", {}\"", pose.as_str());
            assert!(
                svg.contains(&needle),
                "poses SVG missing pose {}",
                pose.as_str()
            );
        }

        // Every top-level scaled icon group (`translate(x y) scale(2)`) must fit inside viewBox.
        let marker = r#"<g transform="translate("#;
        let mut rest = svg.as_str();
        let mut icon_count = 0usize;
        while let Some(idx) = rest.find(marker) {
            rest = &rest[idx + marker.len()..];
            let end = rest.find(')').expect("unterminated translate");
            if !rest[end..].starts_with(") scale(2)\">") {
                continue;
            }
            let mut coords = rest[..end].split_whitespace();
            let x: usize = coords.next().unwrap().parse().unwrap();
            let y: usize = coords.next().unwrap().parse().unwrap();
            assert!(
                x + ICON_SIZE <= vb_w && y + ICON_SIZE <= vb_h,
                "icon box ({x}..{}, {y}..{}) exceeds viewBox {vb_w}x{vb_h}",
                x + ICON_SIZE,
                y + ICON_SIZE
            );
            icon_count += 1;
        }
        assert_eq!(
            icon_count,
            PetPose::ALL.len() + 3,
            "expected all 13 poses plus 3 blink frames"
        );

        // Every <text x="..." y="..."> anchor must also lie inside viewBox.
        let text_marker = r#"<text x=""#;
        let mut text_rest = svg.as_str();
        let mut text_count = 0usize;
        while let Some(idx) = text_rest.find(text_marker) {
            text_rest = &text_rest[idx + text_marker.len()..];
            let x_end = text_rest.find('"').expect("unterminated x");
            let x: usize = text_rest[..x_end].parse().unwrap();
            let y_marker = r#"" y=""#;
            let y_start = text_rest.find(y_marker).expect("missing y") + y_marker.len();
            let y_end = text_rest[y_start..].find('"').expect("unterminated y");
            let y: usize = text_rest[y_start..y_start + y_end].parse().unwrap();
            assert!(
                x < vb_w && y < vb_h,
                "text anchor ({x}, {y}) exceeds viewBox {vb_w}x{vb_h}"
            );
            text_count += 1;
        }
        assert_eq!(
            text_count,
            PetPose::ALL.len() + 5,
            "expected 13 pose labels plus Blink heading, subtitle, and 3 frame numbers"
        );
    }
}
