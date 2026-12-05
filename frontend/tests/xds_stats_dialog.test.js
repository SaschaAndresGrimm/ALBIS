import { beforeAll, describe, expect, it, vi } from "vitest";
import fs from "node:fs";

import { createXdsStatsDialog, shellLimits, shellTableText } from "../modules/xds_stats_dialog.js";
import { initializeI18n } from "../modules/i18n.js";

beforeAll(async () => {
  const catalogue = JSON.parse(fs.readFileSync("frontend/locales/en.json", "utf8"));
  globalThis.fetch = vi.fn(async () => ({ ok: true, json: async () => catalogue }));
  await initializeI18n({ backendLanguage: "en" });
});

const shell = (d_max, d_min, extra = {}) => ({
  d_max,
  d_min,
  observed: 100,
  unique: 10,
  possible: 10,
  completeness: 99.5,
  r_observed: 3,
  r_expected: 3,
  compared: 100,
  i_sigma: 20.25,
  r_meas: 3.8,
  cc_half: 99.9,
  cc_half_significant: true,
  anomalous_corr: 43,
  anomalous_significant: false,
  sig_ano: 1.257,
  ...extra,
});

const SUMMARY = {
  folder: "xds",
  files: ["CORRECT.LP", "IDXREF.LP"],
  missing: ["XDS_ASCII.HKL"],
  problems: [{ file: "INIT.LP", message: "Nothing in it could be read." }],
  data: { friedels_law: "FALSE" },
  crystal: { space_group: 177, cell: [98.28, 98.28, 170.94, 90, 90, 120], isa: 23.59, wilson_b: 19.47 },
  statistics: { shells: [shell(null, 9.69), shell(9.69, 3.29)], total: shell(null, null) },
  indexing: {
    indexed: 24120,
    spots: 27189,
    lattices: [{ character: 44, lattice: "aP", quality: 0, cell: [98.2, 98.2, 171.4, 90.1, 90, 119.9], plausible: true }],
  },
  warnings: [{ file: "IDXREF.LP", text: "!!! WARNING !!! <b>not html</b>" }],
};

function setup() {
  document.body.innerHTML = `
    <div id="modal">
      <button data-xds-tab-button="overall"></button><button data-xds-tab-button="shells"></button>
      <button data-xds-tab-button="indexing"></button><button data-xds-tab-button="files"></button>
      <div data-xds-tab="overall"></div><div data-xds-tab="shells"></div>
      <div data-xds-tab="indexing"></div><div data-xds-tab="files"></div>
      <p id="source"></p><button id="rings"></button><button id="copy"></button>
    </div>`;
  const byId = (id) => document.getElementById(id);
  const callbacks = { openModal: vi.fn((modal) => modal.classList.add("is-open")), closeModal: vi.fn(), showRings: vi.fn(), copy: vi.fn() };
  const dialog = createXdsStatsDialog({
    elements: { modal: byId("modal"), source: byId("source"), ringsBtn: byId("rings"), copyBtn: byId("copy") },
    callbacks,
  });
  const page = (name) => document.querySelector(`[data-xds-tab="${name}"]`);
  return { dialog, callbacks, byId, page };
}

describe("the XDS Statistics dialog", () => {
  it("shows the shells from low to high resolution, with XDS's significance marks", () => {
    const { dialog, page } = setup();
    dialog.open(SUMMARY);
    const rows = [...page("shells").querySelectorAll("tbody tr")].map((row) => row.firstChild.textContent);
    expect(rows).toEqual(["∞ – 9.69", "9.69 – 3.29", "Total"]);
    expect(page("shells").textContent).toContain("99.9*");
    expect(page("overall").textContent).toContain("P622 (177)");
    expect(page("overall").textContent).toContain("Off (anomalous pairs kept apart)");
  });

  it("writes XDS's warnings as text, never as HTML", () => {
    const { dialog, page } = setup();
    dialog.open(SUMMARY);
    expect(page("overall").querySelector("b")).toBeNull();
    expect(page("overall").textContent).toContain("<b>not html</b>");
  });

  it("lists what is missing, and what it costs", () => {
    const { dialog, page } = setup();
    dialog.open(SUMMARY);
    expect(page("files").textContent).toContain("XDS_ASCII.HKL: no reflections to show on the image");
    expect(page("files").textContent).toContain("INIT.LP: Nothing in it could be read.");
    expect(page("indexing").textContent).toContain("24120 of 27189 spots indexed (89 %).");
  });

  it("opens each tab at its top, not where the last one was scrolled to", () => {
    // Overall opened halfway down after the long Indexing table was scrolled.
    const { dialog, page } = setup();
    dialog.open(SUMMARY);
    const area = page("overall").parentElement;
    document.querySelector('[data-xds-tab-button="indexing"]').click();
    area.scrollTop = 300;
    document.querySelector('[data-xds-tab-button="overall"]').click();
    expect(area.scrollTop).toBe(0);
  });

  it("switches tabs and shows only the chosen page", () => {
    const { dialog, page } = setup();
    dialog.open(SUMMARY);
    document.querySelector('[data-xds-tab-button="files"]').click();
    expect(page("files").hidden).toBe(false);
    expect(page("overall").hidden).toBe(true);
  });

  it("puts the shell limits on the image as rings, and copies the table", () => {
    const { dialog, callbacks, byId } = setup();
    dialog.open(SUMMARY);
    byId("rings").click();
    expect(callbacks.showRings).toHaveBeenCalledWith([9.69, 3.29]);
    byId("copy").click();
    expect(callbacks.copy.mock.calls[0][0].split("\n")[0]).toContain("Resolution (Å)\tObserved");
  });

  it("gives the limits and the table without a dialog", () => {
    expect(shellLimits(SUMMARY.statistics)).toEqual([9.69, 3.29]);
    expect(shellTableText(SUMMARY.statistics).trim().split("\n")).toHaveLength(4);
  });
});
