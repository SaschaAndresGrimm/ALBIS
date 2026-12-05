import fs from "node:fs";
import path from "node:path";

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { GEOMETRY_OVERRIDE_STORAGE_KEY } from "../modules/geometry_params.js";
import { createAnalysisState } from "../modules/state.js";

const EN = JSON.parse(fs.readFileSync(path.join(process.cwd(), "frontend", "locales", "en.json"), "utf8"));

const HEADER = {
  distanceMm: 200,
  pixelSizeXUm: 172,
  pixelSizeYUm: 172,
  energyEv: 12000,
  centerX: 1000,
  centerY: 1100,
};

function memoryStorage() {
  const map = new Map();
  return {
    getItem: (key) => (map.has(key) ? map.get(key) : null),
    setItem: (key, value) => map.set(key, String(value)),
    map,
  };
}

function buildElements() {
  const input = () => document.createElement("input");
  const div = () => document.createElement("div");
  const inline = document.createElement("div");
  inline.innerHTML = `
    <span data-geometry-inline-values></span>
    <span data-geometry-inline-manual class="is-hidden"></span>
    <button data-geometry-edit></button>`;
  const overrideToggle = input();
  overrideToggle.type = "checkbox";
  const section = document.createElement("section");
  const enterManual = document.createElement("button");
  enterManual.setAttribute("data-geometry-enter-manual", "");
  section.append(overrideToggle, enterManual);
  return {
    sectionStateEl: div(),
    summaryChipEl: div(),
    overrideToggle,
    overrideHint: div(),
    inputs: {
      distanceMm: input(),
      pixelSizeXUm: input(),
      pixelSizeYUm: input(),
      energyEv: input(),
      centerX: input(),
      centerY: input(),
    },
    hints: { distanceMm: div(), pixelSize: div(), energyEv: div(), center: div() },
    resetButton: document.createElement("button"),
    geometryFile: input(),
    geometryFileHint: div(),
    geometryBrowse: document.createElement("button"),
    geometryClear: document.createElement("button"),
    geometryStatusEl: div(),
    inlineSummaries: [inline],
  };
}

async function setup({ storage = memoryStorage(), state = { file: "a.cbf", hasFrame: false } } = {}) {
  vi.resetModules();
  global.fetch = vi.fn(async () => ({ ok: true, json: async () => EN }));
  const i18n = await import("../modules/i18n.js");
  await i18n.initializeI18n({ backendLanguage: "en" });
  const { createGeometryParamsController } = await import("../modules/geometry_params_controller.js");
  const elements = buildElements();
  const analysisState = createAnalysisState();
  const callbacks = {
    onParamsChanged: vi.fn(),
    onPixelAspectChanged: vi.fn(),
    reloadGeometry: vi.fn(),
    revealSection: vi.fn(),
    setSectionBadgeState: (el, tone, message) => {
      el.dataset.tone = tone;
      el.textContent = message;
    },
    setSummaryChip: (el, text, tone = "default") => {
      el.dataset.tone = tone;
      el.textContent = text;
    },
  };
  const controller = createGeometryParamsController({
    apiBase: "/api",
    state,
    analysisState,
    elements,
    callbacks,
    storage,
  });
  return { controller, elements, analysisState, state, callbacks, storage };
}

function type(input, value) {
  input.value = value;
  input.dispatchEvent(new Event("input"));
}

describe("geometry_params_controller", () => {
  beforeEach(() => {
    localStorage.clear();
  });

  afterEach(() => {
    vi.restoreAllMocks();
    delete global.fetch;
  });

  it("notifies nothing while it is being built, yet a saved override is already in effect", async () => {
    // app.js builds this controller before the overlays exist. A notification
    // from the first recompute reached code that was not initialised yet and
    // stopped the whole app from starting.
    const storage = memoryStorage();
    storage.setItem(
      GEOMETRY_OVERRIDE_STORAGE_KEY,
      JSON.stringify({ v: 1, enabled: true, values: { distanceMm: 305 }, geometryFile: "" }),
    );
    const { analysisState, callbacks } = await setup({ storage });

    expect(callbacks.onParamsChanged).not.toHaveBeenCalled();
    expect(callbacks.onPixelAspectChanged).not.toHaveBeenCalled();
    expect(analysisState.distanceMm).toBe(305);
  });

  it("shows the file's values read-only while the override is off", async () => {
    const { controller, elements, analysisState } = await setup();
    controller.setSource(HEADER, "image");

    expect(elements.inputs.distanceMm.readOnly).toBe(true);
    expect(elements.inputs.distanceMm.value).toBe("200");
    expect(elements.summaryChipEl.textContent).toBe("From metadata");

    type(elements.inputs.distanceMm, "305");
    expect(analysisState.distanceMm).toBe(200);
  });

  it("applies a typed value, marks it, and says what the file had", async () => {
    const { controller, elements, analysisState, storage } = await setup();
    controller.setSource(HEADER, "image");
    elements.overrideToggle.checked = true;
    elements.overrideToggle.dispatchEvent(new Event("change"));

    type(elements.inputs.distanceMm, "305");

    expect(analysisState.distanceMm).toBe(305);
    expect(elements.inputs.distanceMm.classList.contains("is-overridden")).toBe(true);
    expect(elements.hints.distanceMm.textContent).toBe("Metadata: 200");
    expect(elements.summaryChipEl.textContent).toBe("Manual");
    expect(JSON.parse(storage.getItem(GEOMETRY_OVERRIDE_STORAGE_KEY)).values.distanceMm).toBe(305);
  });

  it("keeps the override for the next file, while the rest follows that file", async () => {
    const { controller, analysisState } = await setup();
    controller.setSource(HEADER, "image");
    controller.setOverrideValues({ distanceMm: 305 });

    controller.setSource({ ...HEADER, distanceMm: 100, energyEv: 8048 }, "image");

    expect(analysisState.distanceMm).toBe(305);
    expect(analysisState.energyEv).toBe(8048);
  });

  it("supplies what a file lacks, and reports the file as incomplete without it", async () => {
    const { controller, elements, analysisState } = await setup();
    controller.setSource({ energyEv: 8048 }, "image");

    expect(elements.summaryChipEl.textContent).toBe("Incomplete");
    // A missing value shows as "—" in its field and says so on its own row.
    expect(elements.inputs.distanceMm.value).toBe("");
    expect(elements.hints.distanceMm.textContent).toBe("Not in the metadata");
    expect(elements.hints.distanceMm.classList.contains("is-info")).toBe(false);
    // The field itself is marked, so the row reads as missing at a glance.
    expect(elements.hints.distanceMm.classList.contains("is-missing")).toBe(true);
    expect(elements.inputs.distanceMm.classList.contains("is-missing")).toBe(true);
    // What the file does state needs no line.
    expect(elements.hints.energyEv.classList.contains("is-hidden")).toBe(true);

    controller.setOverrideValues({ distanceMm: 120, pixelSizeXUm: 75, centerX: 500, centerY: 510 });
    expect(analysisState.distanceMm).toBe(120);
    expect(analysisState.pixelSizeUm).toBe(75);
    expect(analysisState.pixelSizeYUm).toBe(75);
  });

  it("says what the switch does only once it is on and nothing is entered yet", async () => {
    const { controller, elements } = await setup();
    controller.setSource(HEADER, "image");
    expect(elements.overrideHint.classList.contains("is-hidden")).toBe(true);

    controller.setOverrideEnabled(true);
    expect(elements.overrideHint.classList.contains("is-hidden")).toBe(false);

    // From the first value on, the state line says it.
    controller.setOverrideValues({ distanceMm: 305 });
    expect(elements.overrideHint.classList.contains("is-hidden")).toBe(true);
  });

  it("shows Reset only while an override is in effect", async () => {
    const { controller, elements } = await setup();
    controller.setSource(HEADER, "image");
    expect(elements.resetButton.hidden).toBe(true);

    controller.setOverrideValues({ distanceMm: 305 });
    expect(elements.resetButton.hidden).toBe(false);

    controller.resetOverride();
    expect(elements.resetButton.hidden).toBe(true);
  });

  it("offers to enter missing values by hand, and takes you to the first one", async () => {
    const { controller, elements } = await setup();
    const button = elements.overrideToggle.parentElement.querySelector("[data-geometry-enter-manual]");
    document.body.append(elements.overrideToggle.parentElement);
    document.body.append(elements.inputs.distanceMm);
    controller.setSource(HEADER, "image");
    expect(button.hidden).toBe(true);

    controller.setSource({ energyEv: 8048 }, "image");
    expect(button.hidden).toBe(false);

    button.click();
    expect(elements.overrideToggle.checked).toBe(true);
    expect(button.hidden).toBe(true);
    expect(document.activeElement).toBe(elements.inputs.distanceMm);
  });

  it("says the metadata has nothing when an overridden value had no counterpart", async () => {
    const { controller, elements } = await setup();
    controller.setSource({ energyEv: 8048 }, "image");

    controller.setOverrideValues({ distanceMm: 120 });

    expect(elements.hints.distanceMm.textContent).toBe("Not in the metadata");
  });

  it("returns an emptied field to the file's value", async () => {
    const { controller, elements, analysisState } = await setup();
    controller.setSource(HEADER, "image");
    controller.setOverrideValues({ distanceMm: 305 });

    type(elements.inputs.distanceMm, "");

    expect(analysisState.distanceMm).toBe(200);
  });

  it("rejects an impossible value with a hint and keeps the previous one", async () => {
    const { controller, elements, analysisState } = await setup();
    controller.setSource(HEADER, "image");
    controller.setOverrideEnabled(true);

    type(elements.inputs.distanceMm, "-3");

    expect(analysisState.distanceMm).toBe(200);
    expect(elements.inputs.distanceMm.classList.contains("is-invalid")).toBe(true);
    expect(elements.hints.distanceMm.textContent).toBe(EN["validation.rings.distance_positive"]);
  });

  it("comes back in the next session", async () => {
    const storage = memoryStorage();
    const first = await setup({ storage });
    first.controller.setOverrideValues({ energyEv: 8048 });

    const second = await setup({ storage });
    second.controller.setSource(HEADER, "image");

    expect(second.analysisState.energyEv).toBe(8048);
    expect(second.elements.overrideToggle.checked).toBe(true);
  });

  it("applies a chosen geometry file only while the override is on", async () => {
    const { controller, callbacks } = await setup();

    controller.setGeometryFile("/data/refined.expt");
    expect(controller.getActiveGeometryFile()).toBe("/data/refined.expt");
    expect(callbacks.reloadGeometry).toHaveBeenCalledTimes(1);

    controller.setOverrideEnabled(false);
    expect(controller.getActiveGeometryFile()).toBe("");
    expect(callbacks.reloadGeometry).toHaveBeenCalledTimes(2);
  });

  it("takes an XDS run's geometry as its own source, without switching the override on", async () => {
    // Ticking Use XDS geometry used to go through setGeometryFile, which
    // switched Override manually on and marked values nobody typed as manual.
    const { controller, callbacks, elements } = await setup();
    controller.setRunGeometryFile("/runs/xds/GXPARM.XDS");
    expect(controller.getActiveGeometryFile()).toBe("/runs/xds/GXPARM.XDS");
    expect(controller.geometryFileOrigin()).toBe("xds");
    expect(controller.overrideInEffect()).toBe(false);
    expect(elements.overrideToggle.checked).toBe(false);
    expect(callbacks.reloadGeometry).toHaveBeenCalledTimes(1);
    const tag = elements.inlineSummaries[0].querySelector("[data-geometry-inline-manual]");
    expect(tag.textContent).toBe("XDS");
    expect(tag.classList.contains("is-hidden")).toBe(false);

    controller.setRunGeometryFile("/runs/xds/GXPARM.XDS");
    expect(callbacks.reloadGeometry).toHaveBeenCalledTimes(1);
    controller.setRunGeometryFile("");
    expect(controller.getActiveGeometryFile()).toBe("");
    expect(callbacks.reloadGeometry).toHaveBeenCalledTimes(2);
  });

  it("lets the user's own geometry file win over the XDS run's", async () => {
    const { controller } = await setup();
    controller.setRunGeometryFile("/runs/xds/GXPARM.XDS");
    controller.setGeometryFile("/data/refined.expt");
    expect(controller.getActiveGeometryFile()).toBe("/data/refined.expt");
    expect(controller.geometryFileOrigin()).toBe("override");
    controller.setOverrideEnabled(false);
    expect(controller.getActiveGeometryFile()).toBe("/runs/xds/GXPARM.XDS");
  });

  it("resets to the metadata, dropping the geometry file too", async () => {
    const { controller, analysisState, callbacks } = await setup();
    controller.setSource(HEADER, "image");
    controller.setOverrideValues({ distanceMm: 305 });
    controller.setGeometryFile("/data/refined.expt");
    callbacks.reloadGeometry.mockClear();

    controller.resetOverride();

    expect(analysisState.distanceMm).toBe(200);
    expect(controller.getActiveGeometryFile()).toBe("");
    expect(callbacks.reloadGeometry).toHaveBeenCalledTimes(1);
    expect(controller.overrideInEffect()).toBe(false);
  });

  it("treats a dragged beam centre as an override", async () => {
    const { controller, analysisState, elements } = await setup();
    controller.setSource(HEADER, "image");

    controller.setBeamCenter(1080, 2595);

    expect(analysisState.centerX).toBe(1080);
    expect(analysisState.centerY).toBe(2595);
    expect(elements.overrideToggle.checked).toBe(true);
  });

  it("summarises the values in effect where the rings and peaks are, and links to the section", async () => {
    const { controller, elements, callbacks } = await setup();
    controller.setSource(HEADER, "image");
    const inline = elements.inlineSummaries[0];

    expect(inline.querySelector("[data-geometry-inline-values]").textContent).toBe(
      "200 mm · 172 µm · 12000 eV · beam 1000, 1100",
    );
    expect(inline.querySelector("[data-geometry-inline-manual]").classList.contains("is-hidden")).toBe(true);

    controller.setOverrideValues({ distanceMm: 305 });
    expect(inline.querySelector("[data-geometry-inline-manual]").classList.contains("is-hidden")).toBe(false);

    inline.querySelector("[data-geometry-edit]").click();
    expect(callbacks.revealSection).toHaveBeenCalledTimes(1);
  });

  it("lays the image out again as soon as a pixel size changes its aspect", async () => {
    const { controller, elements, state, callbacks } = await setup({ state: { file: "a.h5", hasFrame: true } });
    controller.setSource({ ...HEADER, pixelSizeXUm: 75, pixelSizeYUm: 75 }, "hdf5");
    controller.setOverrideEnabled(true);
    callbacks.onPixelAspectChanged.mockClear();

    // Typing is enough: no Enter, no panning the image afterwards.
    type(elements.inputs.pixelSizeYUm, "225");

    expect(state.pixelAspect).toBe(3);
    expect(callbacks.onPixelAspectChanged).toHaveBeenCalledTimes(1);

    // A change that keeps the aspect needs no new layout.
    type(elements.inputs.energyEv, "9000");
    expect(callbacks.onPixelAspectChanged).toHaveBeenCalledTimes(1);
  });

  it("follows an override changed in another window", async () => {
    const { controller, analysisState, storage } = await setup();
    controller.setSource(HEADER, "image");

    storage.setItem(
      GEOMETRY_OVERRIDE_STORAGE_KEY,
      JSON.stringify({ v: 1, enabled: true, values: { distanceMm: 410 }, geometryFile: "" }),
    );
    window.dispatchEvent(new StorageEvent("storage", { key: GEOMETRY_OVERRIDE_STORAGE_KEY }));

    expect(analysisState.distanceMm).toBe(410);
  });
});
