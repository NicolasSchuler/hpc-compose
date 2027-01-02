#!/usr/bin/env bash
# Open or update the formula-refresh PR on main after verifying RELEASE_TAG is still latest.
set -euo pipefail

: "${RELEASE_TAG:?RELEASE_TAG is required}"
: "${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is required}"
: "${GH_TOKEN:?GH_TOKEN is required}"

branch="release/homebrew-formula-${RELEASE_TAG}"
latest_release_tag="$(gh api "repos/${GITHUB_REPOSITORY}/releases/latest" --jq '.tag_name')"
if [ "${RELEASE_TAG}" != "${latest_release_tag}" ]; then
  echo "formula refresh for ${RELEASE_TAG} was superseded by latest published release ${latest_release_tag} before PR mutation" >&2
  exit 1
fi

stale_pr_numbers="$(gh pr list \
  --repo "${GITHUB_REPOSITORY}" \
  --base main \
  --state open \
  --limit 100 \
  --json number,headRefName \
  --jq ".[] | select(.headRefName | startswith(\"release/homebrew-formula-\")) | select(.headRefName != \"${branch}\") | .number")"
while IFS= read -r stale_pr_number; do
  if [ -n "${stale_pr_number}" ]; then
    gh pr close "${stale_pr_number}" \
      --repo "${GITHUB_REPOSITORY}" \
      --comment "Superseded by the published ${RELEASE_TAG} release."
  fi
done <<< "${stale_pr_numbers}"

if git diff --quiet -- Formula/hpc-compose.rb .github/latest-published-release; then
  echo "Formula and published-release marker already up to date"
  exit 0
fi

self_auth_header="$(printf 'x-access-token:%s' "${GH_TOKEN}" | base64 | tr -d '\n')"
export GIT_CONFIG_COUNT=1
export GIT_CONFIG_KEY_0="http.https://github.com/.extraheader"
export GIT_CONFIG_VALUE_0="AUTHORIZATION: basic ${self_auth_header}"

remote_branch_oid="$(git ls-remote --heads origin "refs/heads/${branch}" | awk 'NR == 1 { print $1 }')"
if [ -n "${remote_branch_oid}" ]; then
  git fetch --no-tags origin "refs/heads/${branch}:refs/remotes/origin/${branch}"
fi
git config user.name "github-actions[bot]"
git config user.email "41898282+github-actions[bot]@users.noreply.github.com"
git switch -c "${branch}"
git add Formula/hpc-compose.rb .github/latest-published-release
git commit -m "Update published release metadata for ${RELEASE_TAG}"
git push \
  "--force-with-lease=refs/heads/${branch}:${remote_branch_oid}" \
  origin "HEAD:refs/heads/${branch}"

pr_body="Refresh \`Formula/hpc-compose.rb\` and the latest-published marker for the ${RELEASE_TAG} assets."
pr_number="$(gh pr list \
  --repo "${GITHUB_REPOSITORY}" \
  --head "${branch}" \
  --base main \
  --state open \
  --json number \
  --jq '.[0].number')"

if [ -n "${pr_number}" ]; then
  gh pr edit "${pr_number}" \
    --repo "${GITHUB_REPOSITORY}" \
    --title "Update Homebrew formula for ${RELEASE_TAG}" \
    --body "${pr_body}"
else
  gh pr create \
    --repo "${GITHUB_REPOSITORY}" \
    --base main \
    --head "${branch}" \
    --title "Update Homebrew formula for ${RELEASE_TAG}" \
    --body "${pr_body}"
fi
