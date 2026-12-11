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

# The companion crate's version is the single source of truth.
version="$(sed -n 's/^version = "\([^"]*\)"$/\1/p' "${package_dir}/../Cargo.toml" | head -n 1)"
if [[ -z "${version}" ]]; then
  echo "bundle-app.sh: cannot read the package version from ../Cargo.toml" >&2
  exit 1
fi

app="${output_dir}/HpcComposeBar.app"
rm -rf "${app}"
mkdir -p "${app}/Contents/MacOS" "${app}/Contents/Resources"
cp "${executable}" "${app}/Contents/MacOS/hpc-compose-bar-app"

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

codesign --force --sign - --timestamp=none "${app}"
codesign --verify --strict "${app}"
echo "Built ${app} (${configuration}, version ${version}, ad-hoc signed)"
