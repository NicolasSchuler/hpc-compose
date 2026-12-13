#!/usr/bin/env bash
# Export the editable SVGs for raster-only hosts. The manual builds from
# the checked-in exports, so readers and CI don't need resvg or these fonts.
set -euo pipefail
cd "$(dirname "$0")"

src=../src
art="$src/brand"
resvg "$art/batch.svg" "$art/batch.png"
resvg "$src/favicon.svg" "$src/favicon.png"
cp "$art/batch.png" hpc-compose-mark.png

render() {
  resvg --resources-dir "$art" - "$1"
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
  <image xlink:href="batch.svg" x="50" y="91" width="448" height="448"/>
  <g font-family="Avenir Next, sans-serif">
    <text x="528" y="270" font-size="98" font-weight="700" letter-spacing="-4" fill="#f1faf9">hpc-compose</text>
    <text x="533" y="363" font-size="52" font-weight="500" fill="#f1faf9">Run multiple services</text>
    <text x="533" y="429" font-size="52" font-weight="600" fill="#51e5cf">in one Slurm job.</text>
  </g>
</svg>
SVG
cp hpc-compose-social-preview.png "$src/social-preview.png"
