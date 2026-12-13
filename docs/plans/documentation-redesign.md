# Documentation redesign

## Outcome

A researcher arriving from GitHub can explain what hpc-compose does, see
why service readiness matters and inspect a real plan without cluster access.
A user on a login node can submit one small job deliberately and recognize
success. A returning user can find a command, field or recovery recipe directly.
An assistant can find version-appropriate sources and distinguish inspection,
execution, quota use and sensitive output.

## Design and scope

Keep mdBook, the existing square mark, navy and teal palette, repository
examples and stable chapter paths. Use a compact masthead, a readable text
column, prominent search, an offline plan and task links. Desktop readers
have room for chapter navigation and a local outline. On a phone the command
and its explanation stay together in reading order. Both bright lab displays
and dark terminals need legible text, controls and code. Use the existing
theme choices, local assets, keyboard controls, print support and copy
behavior. Avoid adding a web framework or an external font service.

This work changes the documentation, site generation, publishing checks and
their tests. It leaves the CLI, runtime, schemas, command policy, CI success
requirement and release process intact. No live jobs, pushes or deployments
are part of local implementation.

## Work sequence

### 1. Make the built manual verifiable

- Inspect the failed documentation job and reproduce what is possible locally.
  Correct the documentation-specific causes and retain all checked pages.
  Record unrelated CI blockers separately.
- Keep the Pages build pinned to the successful CI commit. Show readers which
  source version the manual describes and how to find release-matched help.
  After a future deployment, check the served files against the triggering
  checkout, with a bounded allowance for Pages propagation.
- Verify links from the built site, including project-relative URLs under
  `/hpc-compose/`. Check generated files over a local HTTP server.

### 2. Make the GitHub README a short introduction

- Replace the repeated wordmark, tagline and inventory with a compact brand
  header, plain-language purpose and links to installation, docs, examples
  and AI guidance. Keep a direct link to the repository source for offline use.
- Demonstrate `service_healthy` with `examples/app-redis-worker.yaml`. Label
  the excerpt, link the complete file, show the offline command and explain
  what to look for. Check the command in a fresh directory as an installed
  CLI user would run it.
- Separate the first cluster job from the preview. Keep supported platforms,
  Compose limitations, project links, license, help and the versioned citation
  easy to find. Put alternative installation instructions in the manual.

### 3. Organize the manual by task

- Reorder `docs/src/SUMMARY.md` around getting started, writing a job, running
  and monitoring, and reference. Retain the conceptual, site, AI and project
  chapters. Check inbound links to any headings that change.
- On the overview, lead with the actual workflow and a short plan excerpt.
  Link readers to coordinated services, distributed training, notebooks and
  run comparison. Make a separate offline path easy to find.
- Rework the first job around version, local checks, cluster checks, one
  submission and confirmation. Provide the full `minimal-batch` example
  without requiring a clone. Explain the default runtime, shared paths,
  resource use, failure recovery and expected `COMPLETED` state and log.
- Replace internal terminology and introductory decision tables with direct
  guidance. Keep detailed reference tables where comparison helps. Separate
  commands with different effects so a copy action never submits a job as
  part of a preview.

### 4. Implement the responsive theme

- Update the existing templates, CSS and progressive enhancements. Keep a
  route home, search, theme switching and the active chapter accessible.
  Give long chapters an outline and allow wide tables and code to scroll
  independently. Preserve native links, focus order and readable print output.
- Render the README and representative pages at desktop and mobile widths in
  light and dark modes. Exercise navigation, search, keyboard shortcuts,
  expansion, code copy, zoom or narrow widths, and deep links. Measure all
  chapters for horizontal overflow and check the first command on a phone.

### 5. Publish one agent index under both spellings

- Explain capabilities, scope, version matching, safe offline discovery and
  authorization in `llms.txt`. Generate the identical site alias `llm.txt`.
  Advertise the index and matching Markdown from HTML pages.
- Keep the essential context focused. Move long reference and site-specific
  chapters to the optional list, preserve all selected full-context chapters,
  and check actual sizes. Keep policy and schema bytes unchanged.
- Validate the links in raw Markdown, expand source includes, and ensure the
  index and generated output agree. Add regression tests for missing files,
  both names, links and context selection.

### 6. Verify and review

- Run the repository documentation gate, focused project contracts, changed
  script checks and workflow lint. Run `just check` for Rust changes.
  Inspect generated output locally under the Pages prefix as well as at root.
- Request a read-only independent final review of the diff and rendered
  behavior. Verify findings, correct confirmed issues and rerun affected
  checks. Compare the worktree to its starting state.
- Report the local results and remaining remote prerequisites separately.
  A successful future Pages deployment and its public checks are required
  before calling the live site current.
