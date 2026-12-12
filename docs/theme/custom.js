// hpc-compose additions to the stock mdBook theme. book.js (loaded before this
// file) owns chapter shortcuts, the sidebar, the help popup and copy buttons;
// the code below adjusts their keyboard and labeling behavior without forking
// book.js.

const HPC_SHELL_LANGUAGES = new Set(["bash", "sh", "shell", "console", "zsh"]);

// Splits a shell snippet into the commands a paste would run: comments and
// blank lines are skipped, backslash continuations are joined, and heredoc
// bodies stay with the command that opened them.
function hpcShellCommands(text) {
  const commands = [];
  let current = "";
  let heredocEnd = null;
  for (const raw of text.split("\n")) {
    const line = raw.trim();
    if (heredocEnd !== null) {
      if (line === heredocEnd) {
        heredocEnd = null;
      }
      continue;
    }
    if (!current && (line === "" || line.startsWith("#"))) {
      continue;
    }
    const continued = line.endsWith("\\");
    const body = continued ? line.slice(0, -1).trim() : line;
    current = current ? `${current} ${body}` : body;
    const heredoc = body.match(/<<-?\s*['"]?([A-Za-z_][A-Za-z0-9_]*)['"]?/);
    if (heredoc) {
      heredocEnd = heredoc[1];
    }
    if (!continued) {
      commands.push(current);
      current = "";
    }
  }
  if (current) {
    commands.push(current);
  }
  return commands;
}

document.addEventListener("DOMContentLoaded", () => {
  const title = document.querySelector(".menu-title");
  if (title && title.dataset.hpcComposeLogo !== "true") {
    const logo = document.createElement("img");
    logo.src = `${window.HPC_COMPOSE_ROOT || ""}favicon.png`;
    logo.alt = "";
    logo.setAttribute("aria-hidden", "true");
    logo.className = "hpc-compose-header-logo";

    title.prepend(logo);
    title.dataset.hpcComposeLogo = "true";
  }

  // ---------------------------------------------------------------------
  // Scroll regions: wide tables and long code lines scroll sideways. Each
  // overflowing region becomes focusable, gets a name taken from the nearest
  // heading, and shows an edge shadow on the side that has more content.
  // ---------------------------------------------------------------------
  const headings = Array.from(
    document.querySelectorAll("main h1, main h2, main h3, main h4"),
  );
  const headingBefore = (element) => {
    let found = null;
    for (const heading of headings) {
      if (heading.compareDocumentPosition(element) & Node.DOCUMENT_POSITION_FOLLOWING) {
        found = heading;
      } else {
        break;
      }
    }
    return (found ? found.textContent : document.title).trim();
  };

  const scrollRegions = [];
  document.querySelectorAll("main table").forEach((table) => {
    let scroller = table.parentElement;
    if (
      !scroller.classList.contains("table-wrapper") &&
      !scroller.classList.contains("table-scroll")
    ) {
      scroller = document.createElement("div");
      table.parentNode.insertBefore(scroller, table);
      scroller.appendChild(table);
    }
    scroller.classList.add("table-scroll");
    const columnCount = Math.max(
      0,
      ...Array.from(table.rows).map((row) => row.cells.length),
    );
    if (columnCount >= 3) {
      scroller.classList.add("wide");
    }
    if (columnCount >= 5) {
      scroller.classList.add("stack-in-print");
    }

    // Header names on every cell let print stack very wide tables.
    const headerCells = Array.from(table.tHead?.rows[0]?.cells ?? []);
    if (headerCells.length > 0) {
      Array.from(table.tBodies).forEach((body) => {
        Array.from(body.rows).forEach((row) => {
          Array.from(row.cells).forEach((cell, index) => {
            const label = headerCells[index]?.textContent.trim();
            if (label) {
              cell.dataset.label = label;
            }
          });
        });
      });
    }

    // Print lets only long unbroken tokens split mid-word, so short
    // identifiers such as HPC001 keep their column width on paper.
    table.querySelectorAll("code, a").forEach((element) => {
      const text = element.textContent.trim();
      if (text.length > 16 && !/\s/.test(text)) {
        element.classList.add("long-token");
      }
    });

    let host = scroller.parentElement;
    if (!host.classList.contains("scroll-cue-host")) {
      host = document.createElement("div");
      host.className = "scroll-cue-host table-cue-host";
      scroller.parentNode.insertBefore(host, scroller);
      host.appendChild(scroller);
    }
    scrollRegions.push({
      scroller,
      host,
      table,
      label: `Table under “${headingBefore(table)}”`,
    });
  });

  document.querySelectorAll("main pre > code").forEach((code) => {
    const pre = code.parentElement;
    pre.classList.add("scroll-cue-host");
    scrollRegions.push({
      scroller: code,
      host: pre,
      label: `Code under “${headingBefore(pre)}”`,
    });
  });

  // Disambiguate scroll regions that share the same heading and kind so each
  // `role="region"` landmark keeps a distinct accessible name.
  const scrollLabelCounts = new Map();
  scrollRegions.forEach((region) => {
    scrollLabelCounts.set(
      region.label,
      (scrollLabelCounts.get(region.label) ?? 0) + 1,
    );
  });
  const scrollLabelSeen = new Map();
  scrollRegions.forEach((region) => {
    if (scrollLabelCounts.get(region.label) > 1) {
      const index = (scrollLabelSeen.get(region.label) ?? 0) + 1;
      scrollLabelSeen.set(region.label, index);
      region.label = `${region.label} (${index})`;
    }
  });

  const updateScrollEdges = ({ scroller, host }) => {
    const hidden = scroller.scrollWidth - scroller.clientWidth;
    const overflows = hidden > 1;
    host.classList.toggle("scroll-more-start", overflows && scroller.scrollLeft > 1);
    host.classList.toggle(
      "scroll-more-end",
      overflows && scroller.scrollLeft < hidden - 1,
    );
  };

  const updateScrollRegions = () => {
    scrollRegions.forEach((region) => {
      const { scroller, label, table } = region;
      const overflows = scroller.scrollWidth > scroller.clientWidth + 1;
      if (table) {
        // Keep the identifier column in view while the rest scrolls, but only
        // when every other column still fits beside it in full.
        const widths = Array.from(table.rows[0]?.cells ?? []).map(
          (cell) => cell.getBoundingClientRect().width,
        );
        const firstWidth = widths[0] ?? 0;
        const widestOther = Math.max(0, ...widths.slice(1));
        scroller.classList.toggle(
          "sticky-first",
          overflows && firstWidth > 0 && firstWidth + widestOther <= scroller.clientWidth,
        );
      }
      if (overflows) {
        scroller.tabIndex = 0;
        scroller.setAttribute("role", "region");
        scroller.setAttribute("aria-label", `${label}, scrolls sideways`);
      } else {
        scroller.removeAttribute("tabindex");
        scroller.removeAttribute("role");
        scroller.removeAttribute("aria-label");
      }
      updateScrollEdges(region);
    });
  };

  scrollRegions.forEach((region) => {
    region.scroller.addEventListener("scroll", () => updateScrollEdges(region), {
      passive: true,
    });
  });
  let scrollUpdatePending = false;
  const scheduleScrollUpdate = () => {
    if (scrollUpdatePending) {
      return;
    }
    scrollUpdatePending = true;
    window.requestAnimationFrame(() => {
      scrollUpdatePending = false;
      updateScrollRegions();
    });
  };
  scheduleScrollUpdate();
  window.addEventListener("resize", scheduleScrollUpdate);
  window.addEventListener("load", scheduleScrollUpdate);
  document.fonts?.ready.then(scheduleScrollUpdate);

  // ---------------------------------------------------------------------
  // Chapter shortcuts: book.js turns Left/Right into chapter changes on the
  // document. Stop those keys before book.js sees them while focus is in a
  // scroll region, a menu, an open disclosure or the help dialog, so the
  // browser scrolls the focused region instead of leaving the page.
  // ---------------------------------------------------------------------
  const helpContainer = document.getElementById("mdbook-help-container");
  const helpPopup = document.getElementById("mdbook-help-popup");
  const helpIsOpen = () =>
    Boolean(helpContainer) && getComputedStyle(helpContainer).display !== "none";

  const chapterKeysSuspended = (target) => {
    if (helpIsOpen()) {
      return true;
    }
    if (!(target instanceof Element)) {
      return false;
    }
    if (target.isContentEditable) {
      return true;
    }
    if (
      target.closest(
        ".table-scroll, pre, [role='dialog'], [role='menu'], details[open]",
      )
    ) {
      return true;
    }
    for (let element = target; element && element !== document.body; element = element.parentElement) {
      const overflowX = getComputedStyle(element).overflowX;
      if (
        (overflowX === "auto" || overflowX === "scroll") &&
        element.scrollWidth > element.clientWidth + 1
      ) {
        return true;
      }
    }
    return false;
  };

  document.addEventListener(
    "keydown",
    (event) => {
      if (event.key !== "ArrowLeft" && event.key !== "ArrowRight") {
        return;
      }
      if (event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) {
        return;
      }
      const target = event.composedPath()[0] || event.target;
      // book.js already ignores text fields; leave their own handlers alone.
      if (/^(?:input|select|textarea)$/i.test(target.nodeName || "")) {
        return;
      }
      if (chapterKeysSuspended(target)) {
        event.stopPropagation();
      }
    },
    true,
  );

  // ---------------------------------------------------------------------
  // Contents toggle: a real button with aria-expanded (book.js keeps it in
  // sync through the hidden checkbox). Opening moves focus to the current
  // chapter link; Escape closes the panel at narrow widths and returns focus
  // to the button. Shrinking the window below the docked-sidebar width hides
  // the panel without changing the stored preference.
  // ---------------------------------------------------------------------
  const sidebarToggle = document.getElementById("mdbook-sidebar-toggle");
  const sidebarAnchor = document.getElementById("mdbook-sidebar-toggle-anchor");
  const sidebar = document.getElementById("mdbook-sidebar");
  const narrowQuery = window.matchMedia("(max-width: 1079px)");

  const storedSidebar = () => {
    try {
      return localStorage.getItem("mdbook-sidebar");
    } catch {
      return null;
    }
  };
  const restoreStoredSidebar = (value) => {
    try {
      if (value === null) {
        localStorage.removeItem("mdbook-sidebar");
      } else {
        localStorage.setItem("mdbook-sidebar", value);
      }
    } catch {
      // Storage can be unavailable (private mode, file://); nothing to restore.
    }
  };

  const setSidebarVisible = (visible, { persist }) => {
    if (!sidebarAnchor || sidebarAnchor.checked === visible) {
      return;
    }
    const saved = storedSidebar();
    if (visible) {
      sidebar.style.display = "";
      // Force a reflow so the slide-in transition runs after display changes.
      void sidebar.offsetHeight;
    }
    sidebarAnchor.checked = visible;
    sidebarAnchor.dispatchEvent(new Event("change"));
    if (!persist) {
      restoreStoredSidebar(saved);
    }
  };

  const focusCurrentChapterLink = () => {
    const link =
      sidebar.querySelector("a.active") || sidebar.querySelector("a[href]");
    if (link) {
      link.focus({ preventScroll: true });
      link.scrollIntoView({ block: "nearest" });
    }
  };

  if (sidebarToggle && sidebarAnchor && sidebar) {
    sidebarToggle.addEventListener("click", () => {
      const opening = !sidebarAnchor.checked;
      setSidebarVisible(opening, { persist: true });
      if (opening) {
        focusCurrentChapterLink();
      }
    });

    sidebar.addEventListener("keydown", (event) => {
      if (event.key !== "Escape" || !narrowQuery.matches || !sidebarAnchor.checked) {
        return;
      }
      event.preventDefault();
      setSidebarVisible(false, { persist: false });
      sidebarToggle.focus();
    });

    narrowQuery.addEventListener("change", () => {
      if (narrowQuery.matches) {
        if (sidebarAnchor.checked) {
          const focusWasInside = sidebar.contains(document.activeElement);
          setSidebarVisible(false, { persist: false });
          if (focusWasInside) {
            sidebarToggle.focus();
          }
        }
      } else if (storedSidebar() !== "hidden") {
        setSidebarVisible(true, { persist: false });
      }
    });
  }

  // ---------------------------------------------------------------------
  // Help dialog (opened by book.js on `?`): modal while visible. The page
  // behind it becomes inert, focus moves into the dialog, Tab stays inside
  // it, and closing returns focus to where it was.
  // ---------------------------------------------------------------------
  const helpClose = document.getElementById("mdbook-help-close");
  let helpReturnFocus = null;
  const pageOutsideHelp = () =>
    Array.from(document.body.children).filter((child) => child !== helpContainer);

  if (helpContainer && helpPopup) {
    new MutationObserver(() => {
      const open = helpIsOpen();
      if (open && helpReturnFocus === null) {
        helpReturnFocus = document.activeElement || document.body;
        pageOutsideHelp().forEach((child) => {
          child.inert = true;
        });
        helpPopup.focus();
      } else if (!open && helpReturnFocus !== null) {
        pageOutsideHelp().forEach((child) => {
          child.inert = false;
        });
        const previous = helpReturnFocus;
        helpReturnFocus = null;
        if (previous instanceof HTMLElement && document.contains(previous)) {
          previous.focus({ preventScroll: true });
        }
      }
    }).observe(helpContainer, { attributes: true, attributeFilter: ["style"] });

    helpPopup.addEventListener("keydown", (event) => {
      if (event.key !== "Tab") {
        return;
      }
      const focusable = Array.from(
        helpPopup.querySelectorAll("a[href], button:not([disabled])"),
      );
      if (focusable.length === 0) {
        event.preventDefault();
        return;
      }
      const first = focusable[0];
      const last = focusable[focusable.length - 1];
      if (event.shiftKey && (document.activeElement === first || document.activeElement === helpPopup)) {
        event.preventDefault();
        last.focus();
      } else if (!event.shiftKey && document.activeElement === last) {
        event.preventDefault();
        first.focus();
      }
    });

    // book.js closes the dialog on Escape and removes its own listener; reuse
    // that path so no stale Escape handler is left behind.
    helpClose?.addEventListener("click", () => {
      document.dispatchEvent(
        new KeyboardEvent("keydown", { key: "Escape", bubbles: true }),
      );
      if (helpIsOpen()) {
        helpContainer.style.display = "none";
      }
    });
  }

  // ---------------------------------------------------------------------
  // Phone-width "More" disclosure for print, repository and edit links.
  // ---------------------------------------------------------------------
  const moreMenu = document.getElementById("mdbook-more-menu");
  if (moreMenu) {
    const summary = moreMenu.querySelector("summary");
    moreMenu.addEventListener("keydown", (event) => {
      if (event.key === "Escape" && moreMenu.open) {
        event.stopPropagation();
        moreMenu.open = false;
        summary.focus();
      }
    });
    moreMenu.addEventListener("focusout", (event) => {
      if (
        moreMenu.open &&
        event.relatedTarget &&
        !moreMenu.contains(event.relatedTarget)
      ) {
        moreMenu.open = false;
      }
    });
    document.addEventListener("click", (event) => {
      if (moreMenu.open && !moreMenu.contains(event.target)) {
        moreMenu.open = false;
      }
    });
  }

  // ---------------------------------------------------------------------
  // Copy buttons: name what a click copies. Shell blocks state the command
  // count and list every command in the tooltip; one-command blocks carry
  // the full command in the accessible name.
  // ---------------------------------------------------------------------
  document.querySelectorAll("main pre").forEach((pre) => {
    const button = pre.querySelector(".clip-button");
    const code = pre.querySelector("code");
    if (!button || !code) {
      return;
    }
    const language =
      Array.from(code.classList)
        .find((name) => name.startsWith("language-"))
        ?.slice("language-".length) ?? "";
    const text = code.textContent;
    const commands = HPC_SHELL_LANGUAGES.has(language)
      ? hpcShellCommands(text)
      : [];
    let label;
    let detail;
    if (commands.length === 1) {
      label = `Copy command: ${commands[0]}`;
      detail = label;
    } else if (commands.length > 1) {
      label = `Copy ${commands.length} commands`;
      detail = `${label}:\n${commands.join("\n")}`;
    } else {
      const lines = text.split("\n").filter((line) => line.trim() !== "").length;
      const kind =
        language && language !== "text" ? language.toUpperCase() : "text";
      label = `Copy ${kind} (${lines} ${lines === 1 ? "line" : "lines"})`;
      detail = label;
    }
    button.setAttribute("aria-label", label);
    button.title = detail;
  });

  document.querySelectorAll('main input[type="checkbox"]').forEach((checkbox) => {
    const itemText = checkbox.parentElement?.textContent?.trim();
    checkbox.setAttribute(
      "aria-label",
      itemText ? `Checklist item: ${itemText}` : "Checklist item",
    );
  });

});
