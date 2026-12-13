# Make hpc-compose easier to try, use and explain

## What readers should be able to do

| Reader | First useful result | How to check it |
| --- | --- | --- |
| Researcher browsing GitHub | Explain why two services share a job and why the worker waits | Read the README on a phone, then expand the sample plan |
| New user with a laptop | Preview the supplied YAML without a cluster account | Run the exact offline command in an empty project on a released CLI and the development build |
| User on a login node | Recognize the point of submission, the cost and a successful result | Follow the separate CPU walkthrough to its one submission and its expected log line |
| Returning user | Find how to watch, compare, export, submit remotely or diagnose a job | Open each task from navigation, search and an existing deep link |
| Assistant or developer integrating one | Identify capabilities, limits, applicable CLI version and allowed actions | Follow both index names through Markdown, examples, schemas and the command policy |

This continues the [original redesign](documentation-redesign.md). At the
start of this work the repository already has a themed mdBook manual and two
identical index files. GitHub Pages serves an older book. The published CLI
is 0.2.4, the Homebrew formula points to 0.1.52 and the development build
identifies itself as 0.4.0. Recheck release metadata before changing it.

## Implementation order

### 1. Restore a reliable path from source to readers

- Inspect the failing CI jobs for the reviewed commit. Correct the Linux
  terminal test's platform-specific pointer argument, the placement of
  cargo-deny options and the Swift self-test entry point. Keep the same
  checks in CI and local recipes. Reproduce the failing checks where the
  host supports them.
- Confirm the latest published release and both macOS archive digests
  against GitHub release assets. Update the formula and release marker
  together. Test the actual preview through the release binary. Keep
  release-only and development-only features distinguishable in the manual.
- Retain the successful full-CI requirement and exact commit checkout in
  the Pages workflow. Keep source links useful before deployment. Check
  the built site under the project prefix as well as at the server root.
- Treat ordinary `preflight` and `debug --preflight` as checks that may
  write in the selected cache. Preserve the stronger approval for
  `--fs-probes` and the sensitive-output rules. Update the source policy,
  generated copies, skill guidance and behavior tests together.

### 2. Make the first interaction clear

- Use the existing light and dark wordmarks, accessible alternative text,
  one sentence about the generated batch script and four entry links.
  Keep the project links, supported runtime boundaries and versioned citation.
- Use the complete Redis example, an explicit filename and a quiet offline
  tree. Explain the TCP check and the worker's condition in two short lines.
  Put the exact example output in a disclosure so the result remains legible
  on a narrow phone. Show how a YAML time limit becomes a Slurm directive.
- Link the README to the annotated examples and the offline walkthrough.
  Keep the finite CPU job in a separate directory and guide. Explain the
  shared storage requirement and effects before each cluster action.
- Check the examples as a user would copy them. Keep YAML and terminal
  output in sync with the shipped examples. Preserve the existing contract
  that the preview never includes a live submission.

### 3. Give each recurring task a short guide

- Add direct navigation for watching jobs, comparing runs, exporting
  results and submitting remotely. Rework troubleshooting around the
  symptom and the first useful check. Keep stable destinations for
  existing bookmarks and maintain one detailed reference per subject.
- Start each guide with the outcome, prerequisites and side effects.
  Show one command per decision, its expected result, how to interpret it
  and what to do if the result is missing. Separate common tasks from
  advanced flags and implementation details.
- Show real Watch and report views using synthetic data only. Keep the
  text useful without images. Check that screenshots have legible labels,
  meaningful alternative text and no personal or cluster identifiers.
- Give each submission, probe, deletion and alternative YAML fragment
  its own copy target. Validate fragments in an enclosing service. Keep
  deliberate sequences of harmless commands together where that helps.
- Use plain task names in headings, the sidebar, search and incoming links.
  Reuse mdBook navigation, the existing palette and keyboard controls.
  Check search results for everyday queries, including “compare runs”.

### 4. Make the same material useful to assistants

- Start the AI guide with a copyable, chat-only prompt and a clear way to
  supply examples without a repository clone. Give skill-aware users a
  separate path for matching their installed version and permissions.
- Refine `llms.txt` as a small map of purpose, use cases, unsupported
  features, version matching, safe discovery and task links. Generate
  `llm.txt` from that source. Include a way to discover the entire manual
  while distinguishing the essential and extended selections.
- Test that each chapter advertises its Markdown source, links resolve,
  both aliases agree, includes expand, and existing context size limits
  hold. Check that shell instructions in a downloaded bundle remain clear.

### 5. Verify the complete reader journey

1. Run focused documentation, policy, workflow and formula contract tests.
   Exercise copy behavior in the rendered book, including the multi-command
   menus identified in the review. Check command failures and examples
   without contacting a scheduler or using credentials.
2. Run `just check`, `just companions-check`, `just docs-check` and
   `just examples-check` for the affected surfaces. Use the repository's
   pinned tools where available. Keep all accessibility and link checks.
3. Inspect the rendered README and manual in light and dark modes. Check
   phone and desktop layouts, keyboard navigation, search, code copy,
   disclosure controls, local outlines, anchor links and print layout.
   Check every chapter for unexpected page-wide scrolling.
4. Review the final diff against the starting checkout. Resolve confirmed
   issues, rerun affected checks and record local results separately from
   anything dependent on GitHub Actions, a different platform or Slurm.

## Publication boundary

This change prepares the repository locally. No push, merge, release,
deployment, scheduler action or external message is part of the local work.
After a separately authorized push, the existing workflow must finish full
CI and publish the successful commit. Its verification job must compare the
served homepage and generated files with that build. Check the public
manual, both index URLs and their linked resources before reporting the
new documentation as live.

## Local verification on 13 December 2026

- The [README](../../README.md) preview and
  [time-limit explanation](../src/offline-preview.md) matched the output of
  0.2.1, a fresh install of [0.2.4](https://github.com/NicolasSchuler/hpc-compose/releases/tag/v0.2.4)
  and the development build. Both Homebrew archive digests matched the
  published assets. The CLI now explains when to create a missing mount
  source. Preflight still checks it before job setup runs.
- `just check` passed with 2,589 tests and one doctest. The schema-writing
  test remained skipped. `just examples-check` validated and rendered all
  48 examples. Scheduler and SSH examples used local test doubles or
  synthetic records. No job was submitted to a cluster.
- `just docs-check` passed with zero link errors and 49 of 49 accessibility
  checks passing. All previous chapter heading targets still resolve.
  Browser checks covered five widths from 320 to 1,440 pixels, search,
  keyboard navigation, copying, A4 and US Letter printing, and opening
  the built manual from disk. Both index names served identical content
  at the site root and under the project prefix.
- `just companions-check` passed locally with cargo-deny 0.22.3. The
  [CI workflow](../../.github/workflows/ci.yml) pins 0.19.9. Running that
  version against the tray companion still fails on the unmaintained
  transitive dependencies [zvariant](https://rustsec.org/advisories/RUSTSEC-2026-0370.html),
  [zbus_names](https://rustsec.org/advisories/RUSTSEC-2026-0371.html) and
  [zvariant_derive](https://rustsec.org/advisories/RUSTSEC-2026-0372.html).
  Track the [upstream migration](https://github.com/iovxw/ksni/issues/44)
  and rerun the pinned check before publishing. The audit policy and
  Pages success requirement remain in place.
