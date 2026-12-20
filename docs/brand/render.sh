#!/usr/bin/env bash
# Export the editable SVGs for raster-only hosts. The manual builds from
# the checked-in exports, so readers and CI don't need resvg or these fonts.
set -euo pipefail
cd "$(dirname "$0")"

src=../src
art="$src/brand"
images="$src/images"

# Concept diagrams are drawn once in the light palette. tests/docs_examples.rs
# checks that every dark file is the light file with this color swap.
for light in "$images"/*-light.svg; do
  sed -f diagram-dark.sed "$light" > "${light%-light.svg}-dark.svg"
done

# Receipts and the gap chart are the tool's own output for the tracked two-run
# archive: job 205 was sampled almost throughout, job 194 has a telemetry gap.
# tests/docs_examples.rs regenerates them and fails when they drift.
stats() {
  (cd ../.. && cargo run --locked --quiet -- --offline stats \
    --archive-root tests/fixtures/run-receipts "$@" > /dev/null)
}
stats --job-id 205 --receipt-layout summary --receipt-svg docs/src/images/receipt-clean.svg
stats --job-id 194 --receipt-layout summary --receipt-svg docs/src/images/receipt-gap.svg
stats --job-id 205 --receipt-svg docs/src/images/receipt-full.svg
stats --job-id 205 --receipt-layout summary --receipt-backdrop transparent \
  --receipt-svg docs/src/images/receipt-on-navy.svg
stats --job-id 194 --svg docs/src/images/run-gap.svg

# The receipt names fonts this machine may not have, so name the fallbacks.
hero() {
  resvg --zoom "$2" --monospace-family Menlo --sans-serif-family 'Helvetica Neue' "$1.svg" "hpc-compose-$1.png"
}
hero hero 2
hero hero-narrow 1.5

resvg "$art/batch.svg" "$art/batch.png"
resvg "$src/favicon.svg" "$src/favicon.png"
cp "$art/batch.png" hpc-compose-mark.png

render() {
  resvg --resources-dir "$art" --monospace-family Menlo --sans-serif-family 'Helvetica Neue' - "$1"
}

for theme in light navy; do
  bg='#f0f9f8'
  if [[ "$theme" == navy ]]; then bg='#102236'; fi
  render "$art/batch-$theme.png" <<SVG
<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink" width="1024" height="1024">
  <rect width="1024" height="1024" fill="$bg"/>
  <image xlink:href="batch.svg" x="112" y="112" width="800" height="800"/>
</svg>
SVG
done

for theme in light dark; do
  ink='#102844'
  if [[ "$theme" == dark ]]; then ink='#f1faf9'; fi
  render "hpc-compose-wordmark-on-$theme.png" <<SVG
<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink" width="1536" height="360">
  <image xlink:href="batch.svg" x="32" y="20" width="320" height="320"/>
  <text x="385" y="232" fill="$ink" font-family="Avenir Next, sans-serif" font-size="183"
        font-weight="700" letter-spacing="-7">hpc-compose</text>
</svg>
SVG
  cp "hpc-compose-wordmark-on-$theme.png" "$art/wordmark-on-$theme.png"
done

render hpc-compose-logo.png <<'SVG'
<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink" width="1536" height="1024">
  <image xlink:href="batch.svg" x="448" y="39" width="640" height="640"/>
  <text x="768" y="887" text-anchor="middle" fill="#102844" font-family="Avenir Next, sans-serif"
        font-size="200" font-weight="700" letter-spacing="-7">hpc-compose</text>
</svg>
SVG
cp hpc-compose-logo.png ../logo.png
cp hpc-compose-logo.png "$src/logo.png"

render hpc-compose-social-preview.png <<'SVG'
<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink" width="1200" height="630">
  <rect width="1200" height="630" fill="#102236"/>
  <image xlink:href="batch.svg" x="50" y="48" width="200" height="200"/>
  <g font-family="Avenir Next, sans-serif">
    <text x="60" y="338" font-size="88" font-weight="700" letter-spacing="-4" fill="#f1faf9">hpc-compose</text>
    <text x="64" y="412" font-size="45" font-weight="500" fill="#f1faf9">Run multiple services</text>
    <text x="64" y="468" font-size="45" font-weight="600" fill="#51e5cf">in one Slurm job.</text>
    <text x="64" y="556" font-size="35" font-weight="600" fill="#ffb332">Every job leaves a receipt.</text>
  </g>
  <image xlink:href="../images/receipt-on-navy.svg" x="724" y="20" width="443.5" height="590"/>
</svg>
SVG
cp hpc-compose-social-preview.png "$src/social-preview.png"
