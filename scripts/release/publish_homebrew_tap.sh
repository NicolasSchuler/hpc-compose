#!/usr/bin/env bash
# Open or update a pull request publishing Formula/hpc-compose.rb to NicolasSchuler/homebrew-tap.
set -euo pipefail

: "${RELEASE_TAG:?RELEASE_TAG is required}"
: "${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is required}"
: "${GH_TOKEN:?GH_TOKEN is required}"

if [ -z "${HOMEBREW_TAP_TOKEN:-}" ]; then
  echo "HOMEBREW_TAP_TOKEN secret is not configured; skipping NicolasSchuler/homebrew-tap PR."
  exit 0
fi

latest_release_tag="$(gh api "repos/${GITHUB_REPOSITORY}/releases/latest" --jq '.tag_name')"
if [ "${RELEASE_TAG}" != "${latest_release_tag}" ]; then
  echo "tap publish for ${RELEASE_TAG} was superseded by latest published release ${latest_release_tag}" >&2
  exit 1
fi

tap_repo="NicolasSchuler/homebrew-tap"
tap_branch="hpc-compose-${RELEASE_TAG}"
tap_dir="$(mktemp -d)"
trap 'rm -rf "${tap_dir}"' EXIT

auth_header="$(printf 'x-access-token:%s' "${HOMEBREW_TAP_TOKEN}" | base64 | tr -d '\n')"
export GIT_CONFIG_COUNT=1
export GIT_CONFIG_KEY_0="http.https://github.com/.extraheader"
export GIT_CONFIG_VALUE_0="AUTHORIZATION: basic ${auth_header}"

git clone --depth 1 --branch main "https://github.com/${tap_repo}.git" "${tap_dir}"
mkdir -p "${tap_dir}/Formula"
cp Formula/hpc-compose.rb "${tap_dir}/Formula/hpc-compose.rb"

if [ -z "$(git -C "${tap_dir}" status --porcelain -- Formula/hpc-compose.rb)" ]; then
  echo "${tap_repo} Formula/hpc-compose.rb already up to date"
  exit 0
fi

remote_tap_oid="$(git -C "${tap_dir}" ls-remote --heads origin "refs/heads/${tap_branch}" | awk 'NR == 1 { print $1 }')"
if [ -n "${remote_tap_oid}" ]; then
  git -C "${tap_dir}" fetch --no-tags origin "refs/heads/${tap_branch}:refs/remotes/origin/${tap_branch}"
fi

git -C "${tap_dir}" config user.name "github-actions[bot]"
git -C "${tap_dir}" config user.email "41898282+github-actions[bot]@users.noreply.github.com"
git -C "${tap_dir}" switch -c "${tap_branch}"
git -C "${tap_dir}" add Formula/hpc-compose.rb
git -C "${tap_dir}" commit -m "Update hpc-compose to ${RELEASE_TAG}"
git -C "${tap_dir}" push "--force-with-lease=refs/heads/${tap_branch}:${remote_tap_oid}" \
  origin "HEAD:refs/heads/${tap_branch}"

pr_title="Update hpc-compose to ${RELEASE_TAG}"
pr_body="Automated formula update for \`hpc-compose\` ${RELEASE_TAG} from ${GITHUB_REPOSITORY}."
pr_number="$(GH_TOKEN="${HOMEBREW_TAP_TOKEN}" gh pr list \
  --repo "${tap_repo}" \
  --head "${tap_branch}" \
  --base main \
  --state open \
  --json number \
  --jq '.[0].number')"

if [ -n "${pr_number}" ]; then
  GH_TOKEN="${HOMEBREW_TAP_TOKEN}" gh pr edit "${pr_number}" \
    --repo "${tap_repo}" \
    --title "${pr_title}" \
    --body "${pr_body}"
else
  GH_TOKEN="${HOMEBREW_TAP_TOKEN}" gh pr create \
    --repo "${tap_repo}" \
    --base main \
    --head "${tap_branch}" \
    --title "${pr_title}" \
    --body "${pr_body}"
fi
