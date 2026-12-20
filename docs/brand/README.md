# Batch the lynx

[Browse the artwork and downloads](../src/brand-assets.md) or
[see the menu bar states](../src/menu-bar-companion.md#choose-batch-the-lynx).

<p>
  <img src="hpc-compose-mark.png" width="148" alt="Batch carrying one ticket for three services">
  <img src="../src/favicon.svg" width="148" alt="Compact face">
  <img src="../src/brand/batch-pin.png" width="148" alt="Transparent enamel pin">
</p>

## Choose an asset

| For | File |
| --- | --- |
| README and slides | [Transparent square mark](hpc-compose-mark.png) or [stacked logo](hpc-compose-logo.png) |
| Browser tabs and small app icons | [Compact face](../src/favicon.svg) |
| Profile pictures | [Light](../src/brand/batch-light.png) or [navy](../src/brand/batch-navy.png) |
| Horizontal placement | [On light](hpc-compose-wordmark-on-light.png) or [on dark](hpc-compose-wordmark-on-dark.png) |
| Link previews | [1200 × 630 social image](hpc-compose-social-preview.png) |
| README hero | [Wide](hpc-compose-hero.png) or [narrow](hpc-compose-hero-narrow.png) |

GitHub stores its repository preview separately. Changing the tracked PNG
updates the manual's link preview only.

## Update the artwork

Edit [the full SVG](../src/brand/batch.svg) or [the compact SVG](../src/favicon.svg).
The main colors are ink navy `#102844`, turquoise `#16d3b8`, amber
`#ffb332` and off-white `#f1faf9`. The transparent enamel pin is a
separate illustration.

From the repository root, export the PNGs with `resvg` and Avenir Next
on macOS. Readers and the documentation build use the checked-in files.

```bash
bash docs/brand/render.sh
```

The same script regenerates the pictures the manual takes from the tool:

- The run receipts and the gap chart in `docs/src/images/` are printed by
  `hpc-compose stats` from the two recorded runs in
  `tests/fixtures/run-receipts`, so the script builds the CLI first.
- The hero frames ([wide](hero.svg), [narrow](hero-narrow.svg)) are drawn by
  hand around that receipt. Keep their YAML identical to the one on the
  [manual’s home page](../src/README.md).
- Each concept diagram is drawn once as `*-light.svg`. Its dark twin is the
  same file with the color swap in [`diagram-dark.sed`](diagram-dark.sed).

The [Rust companion](../../companions/hpc-compose-bar/src/icons.rs)
renders the menu and Linux tray illustrations. The [Swift renderer](../../companions/hpc-compose-bar/macos/Sources/HpcComposeBarCore/MenuBarIcons.swift)
draws the native templates. After changing either, regenerate the sheets
and compare them at 1× and 2×. The last two commands require macOS.

```bash
cargo run --locked --manifest-path companions/hpc-compose-bar/Cargo.toml \
  --example lynx_gallery -- docs/src/brand
swift run --package-path companions/hpc-compose-bar/macos hpc-compose-bar-selftest \
  --icon-sheet docs/src/brand/macos-light.png --icon-scale 4
swift run --package-path companions/hpc-compose-bar/macos hpc-compose-bar-selftest \
  --icon-sheet docs/src/brand/macos-dark.png --icon-scale 4 --appearance dark
```

The popover screenshots use the app's offscreen `--render-png` mode with
`--example-data` and a single synthetic running or completed job.
Use example snapshots for documentation so no monitored jobs appear.
