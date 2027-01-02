// File inventory, log excerpts, chain-of-custody verification cards, and
// application-metric axis helpers shared by single-run and comparison views.

// The files of the run in the inventory's order, one group per kind and per
// artifact bundle: [{ key, kind, name, rows, bytes, stated, expanded }].
function fileGroups(entries) {
  const groups = [];
  const byKey = new Map();
  const groupFor = (key, kind, name, expanded) => {
    let g = byKey.get(key);
    if (!g) {
      g = { key, kind, name, rows: [], bytes: 0, stated: null, expanded };
      byKey.set(key, g);
      groups.push(g);
    }
    return g;
  };
  for (const e of entries) {
    if (e.kind === "bundle") {
      // The bundle row states the size and the file count of the whole
      // bundle, listed or not ("<name> · 9 files" or "<name> · 5000+ files").
      const g = groupFor("bundle:" + e.bundle, "Artifacts", e.bundle || e.label, false);
      g.bytes = e.size_bytes || 0;
      const count = /· (\d+)(\+)? files?$/.exec(e.label || "");
      if (count) {
        g.stated = Number(count[1]);
        g.truncated = !!count[2];
      }
      g.path = e.relative_path;
    } else if (e.kind === "artifact") {
      const g = groupFor(e.bundle != null ? ("bundle:" + e.bundle) : "artifact", "Artifacts", e.bundle || "", false);
      g.rows.push(e);
      if (g.stated == null) g.bytes += e.size_bytes || 0;
    } else {
      const g = groupFor(e.kind, FILE_KIND_LABELS[e.kind] || e.kind, "", e.kind === "log");
      g.rows.push(e);
      g.bytes += e.size_bytes || 0;
    }
  }
  return groups;
}

// Neutral pill counting the error and warning lines of one log: the glyphs
// carry the severity, the text stays neutral.
function logFindingsPill(entry, onOpen) {
  const errors = entry.error_lines || 0, warnings = entry.warning_lines || 0;
  const pill = el(onOpen ? "button" : "span", "pill pill-neutral" + (onOpen ? " pill-btn" : ""));
  if (onOpen) {
    pill.type = "button";
    pill.title = "Show these lines";
    pill.addEventListener("click", onOpen);
  }
  const part = (glyph, cls, text) => {
    const g = el("span", cls, glyph);
    g.setAttribute("aria-hidden", "true");
    pill.appendChild(g);
    pill.appendChild(document.createTextNode(text));
  };
  if (errors > 0) part("✗", "glyph-err", plural(errors, "error", "errors"));
  if (errors > 0 && warnings > 0) pill.appendChild(el("span", "pill-sep", "·"));
  if (warnings > 0) part("▲", "glyph-warn", plural(warnings, "warning", "warnings"));
  return pill;
}

function makeFoldCard(titleText, ariaLabel, openByDefault) {
  const card = el("section", "card card-fold");
  card.setAttribute("aria-label", ariaLabel || titleText);
  const det = el("details", "card-details");
  if (openByDefault) det.open = true;
  const sum = el("summary");
  const titleEl = el("span", "fold-title");
  titleEl.setAttribute("role", "heading");
  titleEl.setAttribute("aria-level", "2");
  const caret = el("span", "fold-caret", "▶");
  caret.setAttribute("aria-hidden", "true");
  titleEl.appendChild(caret);
  titleEl.appendChild(document.createTextNode(titleText));
  sum.appendChild(titleEl);
  const tools = el("span", "card-tools");
  sum.appendChild(tools);
  det.appendChild(sum);
  const body = el("div", "card-details-body");
  det.appendChild(body);
  card.appendChild(det);
  return { card, details: det, summary: sum, tools, body };
}

function shortDigest(hex, n) {
  if (!hex) return ND;
  const s = String(hex);
  return s.length > (n || 12) ? s.slice(0, n || 12) : s;
}

function shortImageRef(ref) {
  if (!ref) return ND;
  const s = String(ref);
  const idx = s.indexOf("@sha256:");
  if (idx >= 0 && s.length > idx + 20) {
    return s.slice(0, idx + 20) + "…";
  }
  return s;
}

function makeCustodyReceiptBadge(receipt, roleLabel) {
  if (!receipt) {
    return el("span", "pill pill-neutral", (roleLabel ? roleLabel + ": " : "") + "Unverified");
  }
  const backend = String(receipt.backend || "verified").replace(/_/g, " ");
  const principal = receipt.principal || receipt.key_fingerprint || "";
  const txt = "Recorded at prepare: verified (" + backend + (principal ? ", " + principal : "") + ")";
  const p = el("span", "pill pill-auth", txt);
  p.title = "Prepare-time container verification receipt (fingerprint " + (receipt.key_fingerprint || ND) + ", namespace " + (receipt.namespace || ND) + ").";
  return p;
}

function appendCustodyBody(container, custody) {
  const anchors = [];
  if (custody.git_sha) {
    anchors.push({
      k: "Git commit",
      v: shortDigest(custody.git_sha, 12) + (custody.git_branch ? " (" + custody.git_branch + ")" : ""),
      title: custody.git_sha,
      pill: custody.git_dirty ? { cls: "pill pill-warn", text: "dirty" } : null
    });
  }
  if (custody.source_content_hash) {
    anchors.push({ k: "Source snapshot", v: "sha256:" + shortDigest(custody.source_content_hash, 12), title: custody.source_content_hash });
  }
  if (custody.script_sha256) {
    anchors.push({ k: "Rendered script", v: "sha256:" + shortDigest(custody.script_sha256, 12), title: custody.script_sha256 });
  }
  if (custody.effective_config_sha256) {
    anchors.push({ k: "Effective config", v: "sha256:" + shortDigest(custody.effective_config_sha256, 12), title: custody.effective_config_sha256 });
  }
  if (anchors.length > 0) {
    const grid = el("div", "custody-anchors");
    for (const a of anchors) {
      const box = el("div", "custody-anchor");
      box.appendChild(el("span", "custody-anchor-k", a.k));
      const val = el("div", "custody-anchor-v");
      const code = el("span", null, a.v);
      if (a.title) code.title = a.title;
      val.appendChild(code);
      if (a.pill) val.appendChild(el("span", a.pill.cls, a.pill.text));
      box.appendChild(val);
      grid.appendChild(box);
    }
    container.appendChild(grid);
  }

  const svcs = custody.services || [];
  if (svcs.length > 0) {
    const list = el("div", "custody-services");
    for (const svc of svcs) {
      const row = el("div", "custody-svc");
      const head = el("div", "custody-svc-head");
      head.appendChild(el("span", null, svc.service));
      if (svc.wrap_label) {
        const wp = el("span", "pill pill-warn mono", "wrap: " + svc.wrap_label + (svc.wrap_argv_sha256 ? " · " + shortDigest(svc.wrap_argv_sha256, 10) : ""));
        if (svc.wrap_argv_sha256) wp.title = "Profiler/command wrapper argv SHA-256: " + svc.wrap_argv_sha256;
        head.appendChild(wp);
      }
      row.appendChild(head);

      const chain = el("div", "custody-chain");
      const pushStep = (label, fullTitle) => {
        if (chain.childNodes.length > 0) {
          const arrow = el("span", "custody-arrow");
          arrow.setAttribute("aria-hidden", "true");
          chain.appendChild(arrow);
        }
        // An image reference may break before its digest, never inside a name.
        const st = el("span", "custody-step");
        const at = label.indexOf("@");
        st.appendChild(document.createTextNode(at > 0 ? label.slice(0, at) : label));
        if (at > 0) {
          st.appendChild(document.createElement("wbr"));
          st.appendChild(document.createTextNode(label.slice(at)));
        }
        if (fullTitle) st.title = fullTitle;
        chain.appendChild(st);
      };
      if (svc.image_ref) pushStep(shortImageRef(svc.image_ref), svc.image_ref);
      if (svc.registry_digest) pushStep("oci " + shortDigest(svc.registry_digest, 19), svc.registry_digest);
      if (svc.base_artifact_sha256) {
        pushStep("base sha256:" + shortDigest(svc.base_artifact_sha256, 12), svc.base_artifact_sha256);
      }
      if (svc.base_verification) {
        chain.appendChild(makeCustodyReceiptBadge(svc.base_verification, "base"));
      }
      if (svc.prepare_recipe_sha256) {
        pushStep("prepare recipe:" + shortDigest(svc.prepare_recipe_sha256, 12), svc.prepare_recipe_sha256);
      }
      if (svc.artifact_sha256) {
        pushStep("runtime sha256:" + shortDigest(svc.artifact_sha256, 12), svc.artifact_sha256);
      }
      if (svc.runtime_verification) {
        chain.appendChild(makeCustodyReceiptBadge(svc.runtime_verification, "runtime"));
      } else if (!svc.base_verification && (svc.image_ref || svc.artifact_sha256)) {
        chain.appendChild(makeCustodyReceiptBadge(null, null));
      }
      row.appendChild(chain);
      list.appendChild(row);
    }
    container.appendChild(list);
  }
}

function appendExternalVerifyCallout(container, archiveLabel, embeddedInBundle) {
  const hasConcreteArchive = Boolean(archiveLabel && archiveLabel !== ARCHIVE_ROOT_PLACEHOLDER);
  const bundleDisplay = hasConcreteArchive ? archiveLabel : "<bundle-dir-or-tarball>";
  const bundleArg = hasConcreteArchive ? shellQuote(archiveLabel) : "<bundle-dir-or-tarball>";
  const callout = el("div", "custody-callout");
  const head = el("div", "custody-callout-head");
  head.appendChild(el("span", "pill pill-neutral", embeddedInBundle ? "Sealed inside bundle" : "Generated from archive"));
  head.appendChild(el("strong", null, "Verify detached signatures externally via CLI"));
  callout.appendChild(head);
  callout.appendChild(el("p", "custody-callout-note",
    embeddedInBundle
      ? "This offline HTML file lives inside the sealed bundle and intentionally never claims self-verified signature status. Run either command outside the browser against your trusted public key or allowed_signers file:"
      : ("Generated from the sealed bundle " + bundleDisplay + "; verify the bundle with either command outside the browser against your trusted public key or allowed_signers file:")));
  const bar = el("div", "cmd-list");
  const cmds = [
    ["Verify bundle (hpc-compose)", "hpc-compose jobs export --verify " + bundleArg + " --verify-key <pubkey.pub>"],
    ["Verify SHA256SUMS (OpenSSH)", "ssh-keygen -Y verify -f allowed_signers -I <principal> -n hpc-compose:bundle:v1 -s SIGNATURES/<author>.sshsig < SHA256SUMS"]
  ];
  for (const [label, command] of cmds) bar.appendChild(copyCommandButton(label, command));
  callout.appendChild(bar);
  container.appendChild(callout);
}

function renderChainOfCustody(model) {
  const custody = model.chain_of_custody;
  if (!custody) return null;
  const embedded = model.embedded_in_bundle === true;
  const svcs = custody.services || [];
  const verifiedCount = svcs.filter(s => s.base_verification || s.runtime_verification).length;
  const wrappedCount = svcs.filter(s => s.wrap_label).length;
  const fold = makeFoldCard("Provenance & Chain of Custody", "Provenance and chain of custody", true);
  fold.tools.appendChild(el("span", "pill pill-neutral", embedded ? "Sealed inside bundle · verify externally" : "External verification via CLI"));
  if (verifiedCount > 0) {
    fold.tools.appendChild(el("span", "pill pill-auth", verifiedCount + "/" + svcs.length + " container receipt" + (verifiedCount === 1 ? "" : "s")));
  }
  if (wrappedCount > 0) {
    fold.tools.appendChild(el("span", "pill pill-warn", wrappedCount + " profiler wrap" + (wrappedCount === 1 ? "" : "s")));
  }
  appendCustodyBody(fold.body, custody);
  appendExternalVerifyCallout(fold.body, model.archive_label, embedded);
  return fold.card;
}

function renderComparisonChainOfCustody(model, embeddedInBundle) {
  const withCustody = (model.runs || []).filter(r => r && r.chain_of_custody);
  if (withCustody.length === 0) return null;
  const embedded = embeddedInBundle === true;
  const fold = makeFoldCard("Provenance & Chain of Custody", "Provenance and chain of custody", false);
  fold.tools.appendChild(el("span", "pill pill-neutral", embedded ? "Sealed inside bundle · verify externally" : "External verification via CLI"));
  fold.tools.appendChild(el("span", "pill pill-neutral", plural(withCustody.length, "run", "runs")));
  for (const r of withCustody) {
    const blk = el("div", "custody-run-block");
    blk.appendChild(el("h4", "custody-run-title", "Job " + r.job_id + (r.display_name && r.display_name !== ("Job " + r.job_id) ? " · " + r.display_name : "")));
    appendCustodyBody(blk, r.chain_of_custody);
    fold.body.appendChild(blk);
  }
  appendExternalVerifyCallout(fold.body, model.archive_label, embedded);
  return fold.card;
}

function renderFiles(model, openByDefault) {
  const inv = model.files_inventory || {};
  const entries = inv.entries || [];
  const quick = inv.quick_commands || [];
  const findings = model.log_findings || [];
  const fold = makeFoldCard("Files, Logs & Commands", "Files and commands", !!openByDefault);
  const card = fold.card;
  const outerDet = fold.details;
  const body = fold.body;
  const groups = fileGroups(entries);
  // A lone group has nothing to make room for.
  if (groups.length === 1) groups[0].expanded = true;
  // Artifact files the inventory left out and no bundle row accounts for.
  const unlistedInGroups = groups.reduce((a, g) => a + Math.max(0, (g.stated || 0) - g.rows.length), 0);
  const unlistedElsewhere = Math.max(0, (inv.omitted_artifact_files || 0) - unlistedInGroups);
  const fileCount = groups.reduce((a, g) => a + Math.max(g.rows.length, g.stated || 0), 0) + unlistedElsewhere;
  const total = groups.reduce((a, g) => a + g.bytes, 0);
  const totalLogFindings = findings.reduce((a, f) => a + (f.error_lines || 0) + (f.warning_lines || 0), 0);
  if (totalLogFindings > 0) {
    const hasErr = findings.some(f => (f.error_lines || 0) > 0);
    fold.tools.appendChild(el("span", hasErr ? "pill pill-err" : "pill pill-warn", plural(totalLogFindings, "log warning or error", "log warnings & errors")));
  }
  fold.tools.appendChild(el("span", "pill pill-neutral", plural(fileCount, "file", "files") + " · " + fmtBytes(total)));
  if (quick.length) {
    const bar = el("div", "quick-bar");
    for (const [label, command] of quick) bar.appendChild(copyCommandButton(label, command));
    body.appendChild(bar);
    // Where the commands work: they name the run through the project or the
    // archive directory they were made for, so say which.
    const note = el("p", "quick-note");
    if (model.live === true) {
      note.appendChild(document.createTextNode("Run these from the project directory the job was submitted from"));
      if (model.compose_file_name) {
        note.appendChild(document.createTextNode(" (compose file "));
        note.appendChild(el("code", null, model.compose_file_name));
        note.appendChild(document.createTextNode(")"));
      }
      note.appendChild(document.createTextNode(": they find the job through its project."));
    } else if (model.archive_label === ARCHIVE_ROOT_PLACEHOLDER) {
      // An archive reached by an absolute directory is named by a placeholder
      // in every command of the report.
      note.appendChild(el("code", null, ARCHIVE_ROOT_PLACEHOLDER));
      note.appendChild(document.createTextNode(" in these commands stands for the directory of this archive."));
    } else {
      note.appendChild(document.createTextNode("Run these from the directory that contains "));
      note.appendChild(el("code", null, model.archive_label));
      note.appendChild(document.createTextNode(" (the extracted bundle root)."));
    }
    body.appendChild(note);
  }
  // A sealed archive without logs never gains any: say so instead of
  // offering a command that would print nothing.
  if (model.live !== true && !entries.some(e => e.kind === "log")) {
    const note = el("p", "quick-note");
    note.appendChild(document.createTextNode("Logs were left out of this archive, so no log command is offered. Whoever exported it can include them after review with "));
    note.appendChild(el("code", null, "jobs export --include-logs"));
    note.appendChild(document.createTextNode("."));
    body.appendChild(note);
  }

  // Warning and error lines per log; opened from the pill of a log row.
  const findingsDet = el("details", "excerpts");
  const findingBlocks = new Map();
  // The lines of the log are brought into view and marked for a moment with
  // a bar at their left edge: a mark, not an outline that reads as focus.
  let jumpTimer = null;
  const openFindings = label => {
    outerDet.open = true;
    findingsDet.open = true;
    const block = findingBlocks.get(label);
    if (!block) return;
    findingBlocks.forEach(b => b.classList.remove("jump-hit"));
    block.classList.add("jump-hit");
    block.scrollIntoView({ behavior: "auto", block: "center" });
    if (jumpTimer != null) clearTimeout(jumpTimer);
    jumpTimer = setTimeout(() => block.classList.remove("jump-hit"), 2400);
  };

  if (entries.length) {
    const tbl = el("table", "files-table");
    tbl.setAttribute("aria-label", "Produced files");
    const thead = el("thead");
    const hr = el("tr");
    // Fixed column widths: collapsing a group must not move the columns.
    for (const [h, cls] of [["File", null], ["Size", "col-size num"], ["SHA-256", "col-sha"], ["Notes", "col-notes"], ["Command", "col-cmd"]]) hr.appendChild(el("th", cls, h));
    thead.appendChild(hr);
    tbl.appendChild(thead);
    const tbody = el("tbody");
    const toggles = [];
    for (const g of groups) {
      const count = Math.max(g.rows.length, g.stated || 0);
      const unlisted = count - g.rows.length;
      const gr = el("tr", "group-row");
      const gtd = el("td");
      gtd.colSpan = 5;
      const toggle = el("button", "group-toggle");
      toggle.type = "button";
      const caret = el("span", "caret", "▶");
      caret.setAttribute("aria-hidden", "true");
      toggle.appendChild(caret);
      toggle.appendChild(el("span", null, g.kind));
      const meta = el("span", "group-meta");
      if (g.name) {
        meta.appendChild(el("b", null, g.name));
        meta.appendChild(document.createTextNode(" · "));
      }
      meta.appendChild(document.createTextNode((g.truncated ? (count + "+ files") : plural(count, "file", "files")) + " · " + fmtBytes(g.bytes)));
      toggle.appendChild(meta);
      gtd.appendChild(toggle);
      gr.appendChild(gtd);
      tbody.appendChild(gr);
      const rows = [];
      for (const e of g.rows) {
        const tr = el("tr");
        const tdFile = el("td");
        const fileCell = el("div", "file-cell");
        fileCell.appendChild(el("span", "file-label", e.label));
        fileCell.appendChild(pathEl("file-path", e.relative_path));
        tdFile.appendChild(fileCell);
        tr.appendChild(tdFile);
        tr.appendChild(el("td", "num", e.size_bytes == null ? ND : fmtBytes(e.size_bytes)));
        const tdSha = el("td", "mono", e.sha256 ? e.sha256.slice(0, 12) : ND);
        if (e.sha256) tdSha.title = e.sha256;
        tr.appendChild(tdSha);
        const tdNote = el("td");
        if ((e.error_lines || 0) > 0 || (e.warning_lines || 0) > 0) {
          const listed = e.kind === "log" && findings.some(f => f.label === e.label);
          tdNote.appendChild(logFindingsPill(e, listed ? () => openFindings(e.label) : null));
        } else if (e.error_lines === 0) {
          tdNote.appendChild(el("span", "muted", e.warning_lines === 0 ? "no warnings or errors" : "no error lines"));
        }
        tr.appendChild(tdNote);
        const tdCopy = el("td", "copy-cell");
        const what = e.cli_command || e.relative_path;
        const b = el("button", "btn btn-sm", e.cli_command ? "Copy command" : "Copy path");
        b.type = "button";
        b.title = what;
        b.addEventListener("click", () => copyText(what, b));
        tdCopy.appendChild(b);
        tr.appendChild(tdCopy);
        rows.push(tr);
      }
      if (unlisted > 0) {
        const tr = el("tr", "more-row");
        const td = el("td", null, "+" + unlisted + " more in " + (g.path || "the bundle") + " (not listed here)");
        td.colSpan = 5;
        tr.appendChild(td);
        rows.push(tr);
      }
      const setExpanded = on => {
        toggle.setAttribute("aria-expanded", String(on));
        for (const tr of rows) tr.classList.toggle("hidden", !on);
      };
      toggle.addEventListener("click", () => {
        setExpanded(toggle.getAttribute("aria-expanded") !== "true");
        syncExpandAll();
      });
      for (const tr of rows) tbody.appendChild(tr);
      setExpanded(g.expanded);
      toggles.push({ toggle, setExpanded });
    }
    if (unlistedElsewhere > 0) {
      const tr = el("tr", "more-row");
      const td = el("td", null, "+" + unlistedElsewhere + " more artifact " + (unlistedElsewhere === 1 ? "file" : "files") + " (not listed here)");
      td.colSpan = 5;
      tr.appendChild(td);
      tbody.appendChild(tr);
    }
    tbl.appendChild(tbody);
    const expandAll = el("button", "btn btn-sm", "Expand all");
    expandAll.type = "button";
    const allExpanded = () => toggles.every(t => t.toggle.getAttribute("aria-expanded") === "true");
    function syncExpandAll() {
      const all = allExpanded();
      expandAll.textContent = all ? "Collapse all" : "Expand all";
      expandAll.setAttribute("aria-expanded", String(all));
    }
    expandAll.addEventListener("click", () => {
      const on = !allExpanded();
      for (const t of toggles) t.setExpanded(on);
      syncExpandAll();
    });
    syncExpandAll();
    const filesBar = el("div", "files-bar");
    filesBar.appendChild(expandAll);
    body.appendChild(filesBar);
    body.appendChild(tbl);
  } else {
    body.appendChild(el("p", "empty-note", "No produced files were found for this job."));
  }
  // A live report is rendered from a staged copy of the run without its
  // artifacts (they can be many gigabytes): say so instead of showing nothing.
  if (model.live === true && !entries.some(e => e.kind === "bundle" || e.kind === "artifact")) {
    const listed = quick.find(pair => pair[1].indexOf("hpc-compose artifacts ") === 0);
    const note = el("p", "files-note");
    note.appendChild(document.createTextNode("Artifacts are not listed in a live report · "));
    note.appendChild(el("code", null, listed ? listed[1] : ("hpc-compose artifacts --job-id " + shellQuote(model.job_id))));
    body.appendChild(note);
  }

  const excerpts = model.log_excerpts || [];
  const findingLines = findings.reduce((a, f) => a + (f.error_lines || 0) + (f.warning_lines || 0), 0);
  const logsExported = entries.some(e => e.kind === "log");
  const summaryParts = [];
  if (findings.length) summaryParts.push(plural(findingLines, "warning or error line", "warning and error lines") + " in " + plural(findings.length, "log", "logs"));
  if (excerpts.length) summaryParts.push(excerpts.length + " at lifecycle events");
  // "none" is a statement about logs that were read; without them the
  // report says that it has no logs.
  findingsDet.appendChild(el("summary", null, "Log excerpts" + (summaryParts.length ? " (" + summaryParts.join(" · ") + ")" : (logsExported ? " (none)" : " (logs not included)"))));
  findingsDet.appendChild(el("h4", "excerpt-group", "Warnings and errors"));
  if (findings.length) {
    for (const f of findings) {
      const block = el("div", "logf-block");
      const bHead = el("div", "logf-head");
      bHead.appendChild(el("div", "excerpt-head", f.label));
      const counts = [];
      if (f.error_lines > 0) counts.push(plural(f.error_lines, "error", "errors"));
      if (f.warning_lines > 0) counts.push(plural(f.warning_lines, "warning", "warnings"));
      const shown = (f.lines || []).length;
      const all = (f.error_lines || 0) + (f.warning_lines || 0);
      bHead.appendChild(el("span", "logf-count", counts.join(" · ") + (shown < all ? " · first " + shown + " shown" : "")));
      block.appendChild(bHead);
      const list = el("div", "logf");
      for (const line of (f.lines || [])) {
        const row = el("div", "logf-line");
        const no = el("span", "logf-no", line.line_number > 0 ? String(line.line_number) : "…");
        no.title = line.line_number > 0 ? ("line " + line.line_number) : "from log tail";
        row.appendChild(no);
        const g = el("span", line.severity === "error" ? "glyph-err" : "glyph-warn", line.severity === "error" ? "✗" : "▲");
        g.title = line.severity;
        row.appendChild(g);
        row.appendChild(el("span", "logf-text", line.text));
        list.appendChild(row);
      }
      block.appendChild(list);
      findingBlocks.set(f.label, block);
      findingsDet.appendChild(block);
    }
  } else {
    findingsDet.appendChild(el("p", "empty-note", logsExported
      ? "No warning or error lines were found in the exported logs."
      : "No log text is embedded in this report: warning and error lines are listed only for logs exported with the bundle (jobs export --include-logs)."));
  }
  findingsDet.appendChild(el("h4", "excerpt-group", "At lifecycle events"));
  const excerptBlocks = new Map();
  if (excerpts.length) {
    for (const ex of excerpts) {
      const block = el("div", "logf-block");
      block.appendChild(el("div", "excerpt-head", ex.service + " · byte offset " + ex.log_offset));
      block.appendChild(el("pre", "excerpt-pre", (ex.lines || []).join("\n")));
      block.tabIndex = -1;
      excerptBlocks.set(ex.service + "@" + ex.log_offset, block);
      findingsDet.appendChild(block);
    }
  } else {
    findingsDet.appendChild(el("p", "empty-note", logsExported
      ? "No lifecycle event of this run points into a log."
      : "No log text is embedded in this report. Export the bundle with jobs export --include-logs to include excerpts."));
  }
  body.appendChild(findingsDet);
  // Other cards open the lines of one log, or the excerpt at one event,
  // after the click `e` on their control; focus follows to the lines.
  card.openFindings = (label, e) => {
    const block = findingBlocks.get(label);
    if (!block) return false;
    openFindings(label);
    if (!block.hasAttribute("tabindex")) block.tabIndex = -1;
    focusFromAction(block, e);
    return true;
  };
  card.hasExcerpt = (service, offset) => excerptBlocks.has(service + "@" + offset);
  card.openExcerpt = (service, offset, e) => {
    const block = excerptBlocks.get(service + "@" + offset);
    if (!block) return;
    outerDet.open = true;
    findingsDet.open = true;
    block.scrollIntoView({ behavior: "auto", block: "center" });
    focusFromAction(block, e);
  };
  return card;
}

// How an allocation-wide total may be stated, by its evidence class: the
// prefix of the value, whether a value is stated at all, and the sub-line
// that says why (none for a complete total).
function totalByEvidence(evidenceClass, uptimeText) {
  if (evidenceClass === "partial_node_scope") return { prefix: "", stated: false, sub: "not stated · allocation only partly observed" };
  if (evidenceClass === "lower_bound") return { prefix: GE, stated: true, sub: "lower bound · " + (uptimeText ? "telemetry uptime " + uptimeText : "gaps excluded") };
  return { prefix: "", stated: true, sub: null };
}

function fmtAppVal(v, unit) {
  if (v == null || !isFinite(v)) return ND;
  const av = Math.abs(v);
  let s;
  if (av === 0) s = "0";
  else if (av >= 100) s = v.toFixed(1).replace(/\.0$/, "");
  else if (av >= 1) s = v.toFixed(2).replace(/\.?0+$/, "");
  else if (av >= 0.01) s = v.toFixed(3).replace(/\.?0+$/, "");
  else s = v.toPrecision(3);
  if (!unit) return s;
  return unit === "%" ? (s + "%") : (s + " " + unit);
}
function appMetricAxis(vals) {
  let lo = Infinity, hi = -Infinity;
  for (const v of vals) {
    if (v == null || !isFinite(v)) continue;
    if (v < lo) lo = v;
    if (v > hi) hi = v;
  }
  if (!isFinite(lo) || !isFinite(hi)) return { range: [0, 1], splits: [0, 0.5, 1] };
  if (hi === lo) {
    const pad = Math.abs(hi) > 0 ? Math.abs(hi) * 0.15 : 1;
    lo = lo >= 0 ? Math.max(0, lo - pad) : lo - pad;
    hi = hi + pad;
  } else {
    const pad = (hi - lo) * 0.1;
    lo = (lo >= 0 && lo - pad <= 0) ? 0 : (lo - pad);
    hi = hi + pad;
  }
  const tk = niceTicks(lo, hi, 2);
  const step = tk.step;
  const rLo = (lo >= 0) ? Math.max(0, Math.floor(lo / step) * step) : Math.floor(lo / step) * step;
  const rHi = Math.ceil(hi / step) * step;
  const splits = [];
  for (let v = rLo; v <= rHi + step * 1e-6 && splits.length < 6; v += step) splits.push(Math.round(v / step) * step);
  return { range: [rLo, rHi], splits: splits.length >= 2 ? splits : [rLo, (rLo + rHi) / 2, rHi] };
}
