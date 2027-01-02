// hpc-compose additions to the stock mdBook theme. book.js (loaded before this
// file) owns chapter shortcuts, the sidebar, the help popup and copy buttons;
// the code below adjusts their keyboard and labeling behavior without forking
// book.js.

const HPC_SHELL_LANGUAGES = new Set(["bash", "sh", "shell", "console", "zsh"]);
const HPC_DARK_THEMES = ["navy", "coal", "ayu"];
const HPC_OUTLINE_MIN_WIDTH_PX = 960;
const HPC_NARROW_SIDEBAR_QUERY = "(max-width: 1079px)";
const HPC_WIDE_TABLE_MIN_COLS = 3;
const HPC_STACK_PRINT_MIN_COLS = 5;
const HPC_LONG_TOKEN_MIN_LEN = 16;
const HPC_SUSPEND_CHAPTER_KEYS_SELECTOR =
  ".table-scroll, pre, [role='dialog'], [role='menu'], details[open]";
const HPC_PROMPT_LABELS = Object.freeze({
  "start-in-a-chat": "Copy prompt: Start in a chat",
  "copy-paste-prompt": "Copy prompt: Review a project with an installed skill",
});

function hpcCodeLanguage(code) {
  const prefix = "language-";
  const name = Array.from(code.classList).find((token) =>
    token.startsWith(prefix),
  );
  return name?.slice(prefix.length) ?? "";
}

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

// Each concept diagram is a <picture> with a dark <source>. Without this the
// browser picks by the system color scheme, which is wrong once a reader
// chooses a theme by hand.
function hpcSyncDiagramTheme() {
  const dark = HPC_DARK_THEMES.some((theme) =>
    document.documentElement.classList.contains(theme),
  );
  for (const source of document.querySelectorAll("picture.diagram > source")) {
    source.media = dark ? "all" : "not all";
  }
}

function initDiagramThemeSync() {
  hpcSyncDiagramTheme();
  new MutationObserver(hpcSyncDiagramTheme).observe(document.documentElement, {
    attributes: true,
    attributeFilter: ["class"],
  });
}

function initSidebarActivePage() {
  const active = document.querySelector("#mdbook-sidebar a.active");
  active?.setAttribute("aria-current", "page");
}

// mdBook listens for keyup. Pasting from a menu, using the clear button or
// dictating a query can change the input without a physical key.
function initSearchInputFallback() {
  const search = document.getElementById("mdbook-searchbar");
  search?.addEventListener("input", (event) => {
    if (!event.isComposing) {
      search.dispatchEvent(new Event("keyup"));
    }
  });
}

// Reuse mdBook's section links and scroll tracking. Keep the outline inside
// the contents drawer until the article has room for a second column.
function initPageOutlineRail(main, content) {
  const outline = document.querySelector("#mdbook-sidebar .on-this-page");
  if (!outline || !content || main?.classList.contains("overview")) {
    return;
  }
  const home = outline.previousElementSibling;
  const rail = document.createElement("nav");
  rail.className = "chapter page-outline";
  rail.setAttribute("aria-label", "On this page");
  const title = document.createElement("strong");
  title.textContent = "On this page";
  rail.append(title);
  new ResizeObserver(([entry]) => {
    if (entry.contentRect.width >= HPC_OUTLINE_MIN_WIDTH_PX && !rail.isConnected) {
      rail.append(outline);
      content.append(rail);
    } else if (entry.contentRect.width < HPC_OUTLINE_MIN_WIDTH_PX && rail.isConnected) {
      home?.after(outline);
      rail.remove();
    }
  }).observe(content);
}

// Keep the step number in the source heading and in copied links.
function initGuideStepNumbers() {
  document.querySelectorAll(".guide h2 > a.header").forEach((link) => {
    const first = link.firstChild;
    const number = first?.nodeValue?.match(/^(\d+)\. /);
    if (!number) return;
    const badge = document.createElement("span");
    badge.className = "step-number";
    badge.textContent = number[1];
    first.replaceData(0, number[0].length, " ");
    link.prepend(badge);
  });
}

// mdBook renders fold controls as anchors without an href. Keep its click
// handling and make the controls usable with the keyboard as well.
function initChapterFoldKeyboard() {
  document.querySelectorAll(".chapter-fold-toggle").forEach((toggle) => {
    const item = toggle.closest("li");
    if (!item) return;
    const label = toggle.previousElementSibling?.textContent?.trim() ?? "";
    const update = () => {
      toggle.setAttribute("aria-expanded", item.classList.contains("expanded"));
    };
    toggle.setAttribute("role", "button");
    toggle.setAttribute("aria-label", `Toggle sections under ${label}`);
    toggle.tabIndex = 0;
    toggle.addEventListener("keydown", (event) => {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        toggle.click();
      }
    });
    update();
    new MutationObserver(update).observe(item, {
      attributes: true,
      attributeFilter: ["class"],
    });
  });
}

function createSectionLookup() {
  const headings = Array.from(
    document.querySelectorAll("main h1, main h2, main h3, main h4"),
  );
  const sectionBefore = (element) => {
    let found = null;
    for (const heading of headings) {
      if (
        heading.compareDocumentPosition(element) &
        Node.DOCUMENT_POSITION_FOLLOWING
      ) {
        found = heading;
      } else {
        break;
      }
    }
    return found;
  };
  const headingBefore = (element) =>
    (sectionBefore(element)?.textContent ?? document.title).trim();
  return { sectionBefore, headingBefore };
}

function collectTableScrollRegions(headingBefore) {
  const regions = [];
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
    if (columnCount >= HPC_WIDE_TABLE_MIN_COLS) {
      scroller.classList.add("wide");
    }
    if (columnCount >= HPC_STACK_PRINT_MIN_COLS) {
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
      if (text.length > HPC_LONG_TOKEN_MIN_LEN && !/\s/.test(text)) {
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
    regions.push({
      scroller,
      host,
      table,
      label: `Table under “${headingBefore(table)}”`,
    });
  });
  return regions;
}

function collectCodeScrollRegions(headingBefore) {
  const regions = [];
  document.querySelectorAll("main pre > code").forEach((code) => {
    // Narrow browsers can wrap immediately after a hyphen, even in "-f".
    // Group shell flags without changing the text used by Copy or search.
    if (HPC_SHELL_LANGUAGES.has(hpcCodeLanguage(code))) {
      for (const node of Array.from(code.childNodes)) {
        if (node.nodeType !== Node.TEXT_NODE) continue;
        const parts = node.data.split(/\B(--?[a-zA-Z][\w-]*)/g);
        if (parts.length === 1) continue;
        node.replaceWith(
          ...parts.map((text, index) => {
            if (index % 2 === 0) return text;
            const flag = document.createElement("span");
            flag.className = "shell-flag";
            flag.textContent = text;
            return flag;
          }),
        );
      }
    }
    const pre = code.parentElement;
    pre.classList.add("scroll-cue-host");
    regions.push({
      scroller: code,
      host: pre,
      label: `Code under “${headingBefore(pre)}”`,
    });
  });
  return regions;
}

// Scroll regions: wide tables and long code lines scroll sideways. Each
// overflowing region becomes focusable, gets a name taken from the nearest
// heading, and shows an edge shadow on the side that has more content.
function initScrollRegions(content, headingBefore) {
  const scrollRegions = [
    ...collectTableScrollRegions(headingBefore),
    ...collectCodeScrollRegions(headingBefore),
  ];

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
    host.classList.toggle(
      "scroll-more-start",
      overflows && scroller.scrollLeft > 1,
    );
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
          overflows &&
            firstWidth > 0 &&
            firstWidth + widestOther <= scroller.clientWidth,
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
  document.addEventListener("toggle", scheduleScrollUpdate, true);
  if (content) {
    new ResizeObserver(scheduleScrollUpdate).observe(content);
  }
  document.fonts?.ready.then(scheduleScrollUpdate);
}

// Chapter shortcuts: book.js turns Left/Right into chapter changes on the
// document. Stop those keys before book.js sees them while focus is in a
// scroll region, a menu, an open disclosure or the help dialog, so the
// browser scrolls the focused region instead of leaving the page.
function initChapterShortcutGuard(helpIsOpen) {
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
    if (target.closest(HPC_SUSPEND_CHAPTER_KEYS_SELECTOR)) {
      return true;
    }
    for (
      let element = target;
      element && element !== document.body;
      element = element.parentElement
    ) {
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
}

// Contents toggle: a real button with aria-expanded (book.js keeps it in sync
// through the hidden checkbox). Opening moves focus to the current chapter
// link; Escape closes the panel at narrow widths and returns focus to the
// button. Shrinking the window below the docked-sidebar width hides the panel
// without changing the stored preference.
function initSidebarDrawer() {
  const sidebarToggle = document.getElementById("mdbook-sidebar-toggle");
  const sidebarAnchor = document.getElementById("mdbook-sidebar-toggle-anchor");
  const sidebar = document.getElementById("mdbook-sidebar");
  if (!sidebarToggle || !sidebarAnchor || !sidebar) {
    return;
  }

  const narrowQuery = window.matchMedia(HPC_NARROW_SIDEBAR_QUERY);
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
    if (sidebarAnchor.checked === visible) {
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

  const syncSidebar = () => {
    sidebar.inert = !sidebarAnchor.checked;
  };
  syncSidebar();
  sidebarAnchor.addEventListener("change", syncSidebar);

  // Close the overlay on a link, an outside click or focus moving to another
  // control, including mdBook's keyboard shortcut for search.
  const dismissDrawer = (event) => {
    if (
      !narrowQuery.matches ||
      !sidebarAnchor.checked ||
      sidebarToggle.contains(event.target)
    ) {
      return;
    }
    if (
      !sidebar.contains(event.target) ||
      (event.type === "click" && event.target.closest("a[href]"))
    ) {
      setSidebarVisible(false, { persist: false });
    }
  };
  document.addEventListener("click", dismissDrawer);
  document.addEventListener("focusin", dismissDrawer);

  sidebarToggle.addEventListener("click", () => {
    const opening = !sidebarAnchor.checked;
    setSidebarVisible(opening, { persist: !narrowQuery.matches });
    if (opening) {
      focusCurrentChapterLink();
    }
  });

  sidebar.addEventListener("keydown", (event) => {
    if (
      event.key !== "Escape" ||
      !narrowQuery.matches ||
      !sidebarAnchor.checked
    ) {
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

// Help dialog (opened by book.js on `?`): modal while visible. The page behind
// it becomes inert, focus moves into the dialog, Tab stays inside it, and
// closing returns focus to where it was.
function initHelpDialogTrap(helpContainer, helpPopup, helpIsOpen) {
  if (!helpContainer || !helpPopup) {
    return;
  }
  const helpClose = document.getElementById("mdbook-help-close");
  let helpReturnFocus = null;
  const pageOutsideHelp = () =>
    Array.from(document.body.children).filter(
      (child) => child !== helpContainer,
    );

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
    if (
      event.shiftKey &&
      (document.activeElement === first || document.activeElement === helpPopup)
    ) {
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

// Secondary actions including print, Markdown and edit links.
function initMoreMenu() {
  const moreMenu = document.getElementById("mdbook-more-menu");
  if (!moreMenu) {
    return;
  }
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

// Copy buttons: name what a click copies. Shell blocks state the command count
// and list every command in the tooltip; one-command blocks carry the full
// command in the accessible name.
function initCopyButtonLabels(sectionBefore) {
  document.querySelectorAll("main pre").forEach((pre) => {
    const button = pre.querySelector(".clip-button");
    const code = pre.querySelector("code");
    if (!button || !code) {
      return;
    }
    const language = hpcCodeLanguage(code);
    const text = code.textContent;
    const commands = HPC_SHELL_LANGUAGES.has(language)
      ? hpcShellCommands(text)
      : [];
    let label;
    let detail;
    const explicitLabel = pre.dataset.copyLabel || code.dataset.copyLabel;
    const section = language === "text" ? sectionBefore(pre)?.id : null;
    const promptLabel =
      explicitLabel || (section ? HPC_PROMPT_LABELS[section] : null);
    if (promptLabel) {
      pre.classList.add("prompt");
      label = promptLabel;
      detail = label;
    } else if (commands.length === 1) {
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
}

function initChecklistLabels() {
  document.querySelectorAll('main input[type="checkbox"]').forEach((checkbox) => {
    const itemText = checkbox.parentElement?.textContent?.trim();
    checkbox.setAttribute(
      "aria-label",
      itemText ? `Checklist item: ${itemText}` : "Checklist item",
    );
  });
}

document.addEventListener("DOMContentLoaded", () => {
  const main = document.querySelector("main");
  const content = document.getElementById("mdbook-content");
  const helpContainer = document.getElementById("mdbook-help-container");
  const helpPopup = document.getElementById("mdbook-help-popup");
  const helpIsOpen = () =>
    Boolean(helpContainer) && getComputedStyle(helpContainer).display !== "none";
  const { sectionBefore, headingBefore } = createSectionLookup();

  initDiagramThemeSync();
  initSidebarActivePage();
  initSearchInputFallback();
  initPageOutlineRail(main, content);
  initGuideStepNumbers();
  initChapterFoldKeyboard();
  initScrollRegions(content, headingBefore);
  initChapterShortcutGuard(helpIsOpen);
  initSidebarDrawer();
  initHelpDialogTrap(helpContainer, helpPopup, helpIsOpen);
  initMoreMenu();
  initCopyButtonLabels(sectionBefore);
  initChecklistLabels();
});
