//! Hard-alpha 24x24 and 48x48 ARGB32 bitmap rasterizers for Linux `ksni` tray
//! icons (GPU chip and Batch the lynx).

use crate::snapshot::{Freshness, PetState, VisualAttention};

use super::{EyeStyle, lynx_eyes, pet_carries_badge};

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

fn stamp_pet_eye(mask: &mut [[bool; 24]; 24], x0: usize, kind: EyeStyle, hollow: bool) {
    // On live solid silhouette, eyes are cut out (false); on hollow outline, ink (true).
    let ink = hollow;
    match kind {
        EyeStyle::Closed | EyeStyle::Soft => fill_rect(mask, x0, 10, 6, 2, ink),
        EyeStyle::Open => fill_disc(mask, x0 as f64 + 3.0, 11.0, 2.0, ink),
        EyeStyle::Wide | EyeStyle::Bright => {
            fill_disc(mask, x0 as f64 + 3.0, 11.0, 3.0, ink);
            if hollow {
                fill_rect(mask, x0 + 2, 10, 2, 2, false);
            }
        }
        EyeStyle::Happy => {
            fill_rect(mask, x0 + 2, 9, 2, 2, ink);
            fill_rect(mask, x0 + 1, 10, 4, 2, ink);
            fill_rect(mask, x0, 11, 2, 2, ink);
            fill_rect(mask, x0 + 4, 11, 2, 2, ink);
        }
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

    let ink = hollow;
    let (l_eye, r_eye) = lynx_eyes(attention);
    stamp_pet_eye(mask, 4, l_eye, hollow);
    stamp_pet_eye(mask, 14, r_eye, hollow);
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
