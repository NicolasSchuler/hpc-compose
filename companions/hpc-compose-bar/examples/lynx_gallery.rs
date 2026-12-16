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

fn sheet(title: &str, height: usize, ink: &str, background: &str) -> String {
    format!(
        r#"<svg xmlns="http://www.w3.org/2000/svg" width="560" height="{height}" viewBox="0 0 560 {height}" role="img" aria-labelledby="title"
  font-family="system-ui, Helvetica, Arial, sans-serif" font-size="18" font-weight="500" color="{ink}" fill="{ink}">
<title id="title">{title}</title>
<rect width="560" height="{height}" rx="14" fill="{background}"/>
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
        sheet("Batch in the Linux tray", 374, "#f1faf9", "#102236")
    } else {
        sheet("Batch in the menu bar", 374, "#102844", "#eff7f8")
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
    let mut svg = sheet(
        "Batch’s poses and three blink frames",
        184,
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
        let x = 46 + i * 78;
        let icon = render_pet_pose_svg(state, Freshness::Live, pose, None);
        writeln!(
            svg,
            r#"<g transform="translate({} 18) scale(2)">{icon}</g>"#,
            x - 18
        )
        .unwrap();
        writeln!(
            svg,
            r#"<text x="{x}" y="79" text-anchor="middle">{label}</text>"#
        )
        .unwrap();
    }
    svg.push_str(
        r#"<path d="M18 98h524v1H18Z" opacity=".14"/>
<text x="24" y="132" font-weight="700">Blink</text>
<text x="24" y="158" font-size="16">30 ms per frame</text>
"#,
    );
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
        writeln!(svg, r#"<text x="{x}" y="146">{}</text>"#, i + 1).unwrap();
        writeln!(
            svg,
            r#"<g transform="translate({} 122) scale(2)">{icon}</g>"#,
            x + 24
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
