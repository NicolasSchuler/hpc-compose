use super::svg::{
    ACTION_REQUIRED_HOLLOW_SVG, BADGE_CUT_SVG, BADGE_RING_SVG, CHIP_FRAME_SVG, CHIP_PINS_SVG,
    KEY_SVG, LIVE_BARS_SVG, OFFLINE_SLASH_CUT_SVG, OFFLINE_SLASH_SVG, PET_BADGE_CUT_SVG,
    STALE_SQUARES_SVG,
};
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
                        state == VisualAttention::ActionRequired && freshness == Freshness::Offline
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
                svg.contains(BADGE_RING_SVG),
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
    assert!(a.contains("hpc-chip-cut-healthy-live") && b.contains("hpc-chip-cut-degraded-live"));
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
    let pixels = |attention, freshness| rasterize_argb32_24(attention, freshness, false, [1, 2, 3]);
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
