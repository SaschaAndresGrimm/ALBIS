/**
 * XDS Results -> Statistics…: what CORRECT.LP and IDXREF.LP say about a run,
 * in four tabs -- Overall, By resolution, Indexing, Files. It only shows
 * information, so it has no primary button (docs/UI_GUIDE.md › Dialogs); the
 * footer can put the shells' limits on the image as resolution rings, and
 * copy the shell table as tab-separated text for a spreadsheet or a report.
 *
 * Everything shown comes from files a user chose, so it is written with
 * textContent, never as HTML.
 */

import { t } from "./i18n.js";
import { cellText, spaceGroupText } from "./xds_run_utils.js";

const TABS = ["overall", "shells", "indexing", "files"];

const SHELL_COLUMNS = [
  { key: "resolution", label: "xds.stats.col.resolution" },
  { key: "observed", label: "xds.stats.col.observed", digits: 0 },
  { key: "unique", label: "xds.stats.col.unique", digits: 0 },
  { key: "completeness", label: "xds.stats.col.completeness", digits: 1 },
  { key: "i_sigma", label: "xds.stats.col.i_sigma", digits: 2 },
  { key: "r_meas", label: "xds.stats.col.r_meas", digits: 1 },
  { key: "cc_half", label: "xds.stats.col.cc_half", digits: 1, mark: "cc_half_significant" },
  { key: "anomalous_corr", label: "xds.stats.col.anomalous", digits: 0, mark: "anomalous_significant" },
  { key: "sig_ano", label: "xds.stats.col.sig_ano", digits: 3 },
];

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

function number(value, digits) {
  return Number.isFinite(value) ? Number(value).toFixed(digits) : "–";
}

function shellCell(shell, column, isTotal) {
  if (column.key === "resolution") {
    if (isTotal) return t("xds.stats.total");
    const high = number(shell.d_min, 2);
    return shell.d_max ? `${number(shell.d_max, 2)} – ${high}` : `∞ – ${high}`;
  }
  const text = number(shell[column.key], column.digits);
  return column.mark && shell[column.mark] ? `${text}*` : text;
}

/** The shell table as tab-separated text, headed by the column names. */
export function shellTableText(statistics) {
  const rows = [SHELL_COLUMNS.map((column) => t(column.label))];
  for (const shell of statistics?.shells || []) rows.push(SHELL_COLUMNS.map((column) => shellCell(shell, column, false)));
  if (statistics?.total) rows.push(SHELL_COLUMNS.map((column) => shellCell(statistics.total, column, true)));
  return `${rows.map((row) => row.join("\t")).join("\n")}\n`;
}

/** The d-spacings of the shells' limits, high resolution last. */
export function shellLimits(statistics) {
  return (statistics?.shells || []).map((shell) => shell.d_min).filter((d) => Number.isFinite(d) && d > 0);
}

function facts(pairs) {
  const list = el("dl", "xds-facts");
  for (const [label, value] of pairs) {
    if (value === null || value === undefined || value === "") continue;
    list.append(el("dt", "", label), el("dd", "", value));
  }
  return list;
}

function renderOverall(page, summary) {
  const crystal = summary.crystal || {};
  const total = summary.statistics?.total || null;
  const shells = summary.statistics?.shells || [];
  const high = shells.length ? shells[shells.length - 1].d_min : null;
  const low = shells[0]?.d_max;
  const resolutionText = Number.isFinite(high)
    ? `${Number.isFinite(low) ? number(low, 2) : "∞"} – ${number(high, 2)} Å`
    : null;
  // The labels say "(%)" already.
  const percent = (value, digits = 1) => (Number.isFinite(value) ? number(value, digits) : null);
  page.append(
    facts([
      [t("xds.fact.space_group"), spaceGroupText(crystal.space_group)],
      [t("xds.fact.cell"), cellText(crystal.cell)],
      [t("xds.fact.resolution"), resolutionText],
      [t("xds.stats.col.completeness"), total ? percent(total.completeness) : null],
      [t("xds.stats.col.i_sigma"), total ? number(total.i_sigma, 2) : null],
      [t("xds.stats.col.cc_half"), total ? percent(total.cc_half) : null],
      [t("xds.stats.col.r_meas"), total ? percent(total.r_meas) : null],
      [t("xds.fact.isa"), Number.isFinite(crystal.isa) ? number(crystal.isa, 2) : null],
      [t("xds.stats.col.anomalous"), total && Number.isFinite(total.anomalous_corr) ? percent(total.anomalous_corr, 0) : null],
      [t("xds.stats.col.sig_ano"), total && Number.isFinite(total.sig_ano) ? number(total.sig_ano, 3) : null],
      [t("xds.fact.wilson_b"), Number.isFinite(crystal.wilson_b) ? `${number(crystal.wilson_b, 1)} Å²` : null],
      [t("xds.fact.observations"), total ? number(total.observed, 0) : null],
      [t("xds.fact.friedel"), summary.data?.friedels_law ? t(summary.data.friedels_law === "FALSE" ? "xds.fact.friedel_false" : "xds.fact.friedel_true") : null],
    ]),
  );
  if (!summary.statistics) page.append(el("p", "xds-note", t("xds.stats.no_correct")));
  if (summary.warnings?.length) {
    page.append(el("div", "xds-group-title", t("xds.stats.warnings")));
    const list = el("ul", "xds-warnings");
    for (const warning of summary.warnings) {
      const item = el("li", "", warning.text);
      item.prepend(el("span", "xds-warning-file", `${warning.file} `));
      list.append(item);
    }
    page.append(list);
  }
}

function table(headings, rows, { highlight = () => false, numeric = () => true } = {}) {
  const wrap = el("div", "xds-table-wrap");
  const tableEl = el("table", "xds-table");
  const head = el("tr");
  headings.forEach((heading, index) => {
    const th = el("th", numeric(index) ? "is-number" : "", heading);
    th.scope = "col";
    head.append(th);
  });
  const thead = el("thead");
  thead.append(head);
  const tbody = el("tbody");
  rows.forEach((row, rowIndex) => {
    const tr = el("tr", highlight(rowIndex) ? "is-highlighted" : "");
    row.forEach((cell, index) => tr.append(el("td", numeric(index) ? "is-number" : "", cell)));
    tbody.append(tr);
  });
  tableEl.append(thead, tbody);
  wrap.append(tableEl);
  return wrap;
}

function renderShells(page, summary) {
  const statistics = summary.statistics;
  if (!statistics?.shells?.length) {
    page.append(el("p", "xds-note", t("xds.stats.no_correct")));
    return;
  }
  const rows = statistics.shells.map((shell) => SHELL_COLUMNS.map((column) => shellCell(shell, column, false)));
  if (statistics.total) rows.push(SHELL_COLUMNS.map((column) => shellCell(statistics.total, column, true)));
  page.append(
    table(
      SHELL_COLUMNS.map((column) => t(column.label)),
      rows,
      { highlight: (index) => index === statistics.shells.length, numeric: (index) => index > 0 },
    ),
    el("p", "xds-note", t("xds.stats.significance_note")),
  );
}

function renderIndexing(page, summary) {
  const indexing = summary.indexing;
  if (!indexing) {
    page.append(el("p", "xds-note", t("xds.stats.no_idxref")));
    return;
  }
  if (Number.isFinite(indexing.indexed) && Number.isFinite(indexing.spots)) {
    const share = indexing.spots ? Math.round((100 * indexing.indexed) / indexing.spots) : 0;
    page.append(el("p", "xds-lead", t("xds.stats.indexed", { indexed: indexing.indexed, spots: indexing.spots, share })));
  }
  if (indexing.lattices?.length) {
    const rows = indexing.lattices.map((row) => [
      row.plausible ? "*" : "",
      String(row.character),
      row.lattice,
      number(row.quality, 1),
      cellText(row.cell),
    ]);
    page.append(
      table(
        ["", t("xds.stats.col.character"), t("xds.stats.col.lattice"), t("xds.stats.col.quality"), t("xds.fact.cell")],
        rows,
        { highlight: (index) => indexing.lattices[index].plausible, numeric: (index) => index === 1 || index === 3 },
      ),
      el("p", "xds-note", t("xds.stats.lattice_note")),
    );
  }
}

function renderFiles(page, summary) {
  page.append(el("div", "xds-group-title", t("xds.stats.files_read")));
  const read = el("ul", "xds-file-list");
  for (const name of summary.files || []) read.append(el("li", "", name));
  page.append(read);
  if (summary.missing?.length) {
    page.append(el("div", "xds-group-title", t("xds.stats.files_missing")));
    const missing = el("ul", "xds-file-list");
    for (const name of summary.missing) missing.append(el("li", "", t(`xds.missing.${name.replace(/\W/g, "_").toLowerCase()}`, { name })));
    page.append(missing);
  }
  if (summary.problems?.length) {
    page.append(el("div", "xds-group-title", t("xds.stats.files_unreadable")));
    const problems = el("ul", "xds-file-list");
    for (const problem of summary.problems) problems.append(el("li", "", `${problem.file}: ${problem.message}`));
    page.append(problems);
  }
}

const RENDERERS = { overall: renderOverall, shells: renderShells, indexing: renderIndexing, files: renderFiles };

export function createXdsStatsDialog({ elements, callbacks }) {
  const { modal, closeBtn, doneBtn, source, ringsBtn, copyBtn } = elements;
  const { openModal, closeModal, showRings, copy } = callbacks;
  let summary = null;
  let tab = "overall";

  const tabButtons = () => Array.from(modal?.querySelectorAll("[data-xds-tab-button]") || []);
  const pages = () => Array.from(modal?.querySelectorAll("[data-xds-tab]") || []);

  function selectTab(name, { focus = false } = {}) {
    tab = TABS.includes(name) ? name : "overall";
    tabButtons().forEach((button) => {
      const active = button.dataset.xdsTabButton === tab;
      button.classList.toggle("is-active", active);
      button.setAttribute("aria-selected", active ? "true" : "false");
      button.tabIndex = active ? 0 : -1;
      if (active && focus) button.focus();
    });
    pages().forEach((page) => {
      const active = page.dataset.xdsTab === tab;
      page.classList.toggle("is-active", active);
      page.hidden = !active;
    });
    // The pages share one scrolling area, which keeps the dialog's height;
    // a tab opens at its top, not where the last one was left.
    const area = pages()[0]?.parentElement;
    if (area) area.scrollTop = 0;
  }

  function render() {
    if (!summary) return;
    if (source) source.textContent = t("xds.stats.source", { folder: summary.folder });
    pages().forEach((page) => {
      page.replaceChildren();
      RENDERERS[page.dataset.xdsTab]?.(page, summary);
    });
    const hasShells = Boolean(summary.statistics?.shells?.length);
    if (ringsBtn) ringsBtn.disabled = !hasShells;
    if (copyBtn) copyBtn.disabled = !hasShells;
  }

  function open(nextSummary) {
    summary = nextSummary;
    render();
    selectTab(tab);
    openModal?.(modal, { focusTarget: tabButtons().find((button) => button.dataset.xdsTabButton === tab) });
  }

  function close() {
    closeModal?.(modal);
  }

  tabButtons().forEach((button) => {
    button.addEventListener("click", () => selectTab(button.dataset.xdsTabButton));
    button.addEventListener("keydown", (event) => {
      const step = { ArrowRight: 1, ArrowLeft: -1 }[event.key];
      if (!step) return;
      event.preventDefault();
      const index = TABS.indexOf(tab);
      selectTab(TABS[(index + step + TABS.length) % TABS.length], { focus: true });
    });
  });
  closeBtn?.addEventListener("click", close);
  doneBtn?.addEventListener("click", close);
  modal?.addEventListener("click", (event) => {
    if (event.target === modal || event.target.classList?.contains("modal-backdrop")) close();
  });
  ringsBtn?.addEventListener("click", () => {
    showRings?.(shellLimits(summary?.statistics));
    close();
  });
  copyBtn?.addEventListener("click", () => copy?.(shellTableText(summary?.statistics)));

  return { open, close, render, isOpen: () => Boolean(modal?.classList.contains("is-open")) };
}
