#!/usr/bin/env bash
# Wraps the SwiftPM `hpc-compose-bar-app` product into HpcComposeBar.app: a
# menu bar agent (LSUIElement, no Dock icon) with a bundle identifier, which
# native UNUserNotificationCenter banners require, ad-hoc signed for local use.
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: bundle-app.sh [--debug | --release] [--output-dir DIR] [--skip-build]

Builds the hpc-compose-bar-app SwiftPM product (release by default) and wraps
it into HpcComposeBar.app with an LSUIElement Info.plist and an ad-hoc
signature.

  --debug           bundle the debug build
  --release         bundle the release build (default)
  --output-dir DIR  directory for HpcComposeBar.app (default: macos/.build/bundle)
  --skip-build      reuse the existing build products
EOF
}

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
package_dir="$(cd "${script_dir}/.." && pwd)"
bar_dir="$(cd "${package_dir}/.." && pwd)"
configuration="release"
output_dir="${package_dir}/.build/bundle"
skip_build=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --debug) configuration="debug" ;;
    --release) configuration="release" ;;
    --output-dir)
      if [[ $# -lt 2 || -z "$2" ]]; then
        echo "bundle-app.sh: --output-dir needs a directory" >&2
        exit 2
      fi
      output_dir="$2"
      shift
      ;;
    --skip-build) skip_build=1 ;;
    -h | --help)
      usage
      exit 0
      ;;
    *)
      echo "bundle-app.sh: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
  shift
done

if [[ "$(uname -s)" != "Darwin" ]]; then
  echo "bundle-app.sh: HpcComposeBar.app can only be built on macOS" >&2
  exit 1
fi

mkdir -p "${output_dir}"
output_dir="$(cd "${output_dir}" && pwd)"

# Resolve any relative CARGO_TARGET_DIR against the caller's working directory
# BEFORE changing into ${package_dir} so cargo build and the bundled CLI path
# always agree and never fall back silently to a stale binary on PATH.
if [[ -n "${CARGO_TARGET_DIR:-}" ]]; then
  if [[ "${CARGO_TARGET_DIR}" != /* ]]; then
    if [[ -d "${CARGO_TARGET_DIR}" ]]; then
      CARGO_TARGET_DIR="$(cd "${CARGO_TARGET_DIR}" && pwd)"
    elif [[ "${skip_build}" -eq 0 ]]; then
      mkdir -p "${CARGO_TARGET_DIR}"
      CARGO_TARGET_DIR="$(cd "${CARGO_TARGET_DIR}" && pwd)"
    else
      CARGO_TARGET_DIR="${PWD}/${CARGO_TARGET_DIR}"
    fi
  fi
  export CARGO_TARGET_DIR
  cargo_target_dir="${CARGO_TARGET_DIR}"
else
  cargo_target_dir="${bar_dir}/target"
fi

cd "${package_dir}"
if [[ "${skip_build}" -eq 0 ]]; then
  swift build --configuration "${configuration}" --product hpc-compose-bar-app
fi
bin_dir="$(swift build --configuration "${configuration}" --show-bin-path)"
executable="${bin_dir}/hpc-compose-bar-app"
if [[ ! -x "${executable}" ]]; then
  echo "bundle-app.sh: ${executable} is missing; build it or drop --skip-build" >&2
  exit 1
fi

# Build and bundle the companion Rust CLI (`hpc-compose-bar`) beside the app
# executable so Finder/Spotlight launches work without cargo/PATH setup.
if [[ "${skip_build}" -eq 0 ]]; then
  if [[ "${configuration}" == "release" ]]; then
    (cd "${bar_dir}" && cargo build --locked --release)
  else
    (cd "${bar_dir}" && cargo build --locked)
  fi
fi
bar_cli="${cargo_target_dir}/${configuration}/hpc-compose-bar"
if [[ ! -x "${bar_cli}" ]]; then
  echo "bundle-app.sh: expected built CLI binary at ${bar_cli}, but it was not found; build companions/hpc-compose-bar (configuration: ${configuration}) or drop --skip-build" >&2
  exit 1
fi

# The companion crate's version is the single source of truth.
version="$(sed -n 's/^version = "\([^"]*\)"$/\1/p' "${package_dir}/../Cargo.toml" | head -n 1)"
if [[ -z "${version}" ]]; then
  echo "bundle-app.sh: cannot read the package version from ../Cargo.toml" >&2
  exit 1
fi

# The Finder and notification icon is in colour. AppKit draws the live
# menu bar template separately. Use the simpler face at small pixel sizes.
art="${package_dir}/../../../docs/src"
icons="$(mktemp -d)"
trap 'rm -rf "${icons}"' EXIT
mkdir "${icons}/Batch.iconset"
for size in 16 32 128 256 512; do
  for scale in 1 2; do
    pixels=$((size * scale))
    source_png="${art}/brand/batch.png"
    if (( pixels <= 32 )); then source_png="${art}/favicon.png"; fi
    suffix=""
    if (( scale == 2 )); then suffix="@2x"; fi
    sips -z "${pixels}" "${pixels}" "${source_png}" \
      --out "${icons}/Batch.iconset/icon_${size}x${size}${suffix}.png" >/dev/null
  done
done
iconutil -c icns "${icons}/Batch.iconset" -o "${icons}/Batch.icns"

app="${output_dir}/HpcComposeBar.app"
rm -rf "${app}"
mkdir -p "${app}/Contents/MacOS" "${app}/Contents/Resources"
cp "${executable}" "${app}/Contents/MacOS/hpc-compose-bar-app"
cp "${bar_cli}" "${app}/Contents/MacOS/hpc-compose-bar"
chmod 755 "${app}/Contents/MacOS/hpc-compose-bar-app" "${app}/Contents/MacOS/hpc-compose-bar"
cp "${icons}/Batch.icns" "${app}/Contents/Resources/"

cat >"${app}/Contents/Info.plist" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleDevelopmentRegion</key>
  <string>en</string>
  <key>CFBundleDisplayName</key>
  <string>hpc-compose bar</string>
  <key>CFBundleExecutable</key>
  <string>hpc-compose-bar-app</string>
  <key>CFBundleIconFile</key>
  <string>Batch.icns</string>
  <key>CFBundleIdentifier</key>
  <string>io.github.nicolasschuler.hpc-compose-bar</string>
  <key>CFBundleInfoDictionaryVersion</key>
  <string>6.0</string>
  <key>CFBundleName</key>
  <string>HpcComposeBar</string>
  <key>CFBundlePackageType</key>
  <string>APPL</string>
  <key>CFBundleShortVersionString</key>
  <string>${version}</string>
  <key>CFBundleVersion</key>
  <string>${version}</string>
  <key>LSMinimumSystemVersion</key>
  <string>14.0</string>
  <key>LSUIElement</key>
  <true/>
  <key>NSHighResolutionCapable</key>
  <true/>
</dict>
</plist>
EOF
plutil -lint "${app}/Contents/Info.plist" >/dev/null

codesign --force --sign - --timestamp=none "${app}/Contents/MacOS/hpc-compose-bar"
codesign --force --sign - --timestamp=none "${app}"
codesign --verify --strict "${app}"
echo "Built ${app} (${configuration}, version ${version}, ad-hoc signed)"
