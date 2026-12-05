import { beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import fs from "node:fs";

import { createXdsController, XDS_PREFS_STORAGE_KEY, XDS_RUNS_STORAGE_KEY } from "../modules/xds_controller.js";
import { initializeI18n } from "../modules/i18n.js";

const catalogue = JSON.parse(fs.readFileSync("frontend/locales/en.json", "utf8"));

beforeAll(async () => {
  globalThis.fetch = vi.fn(async () => ({ ok: true, json: async () => catalogue }));
  await initializeI18n({ backendLanguage: "en" });
});

const shell = (d_min, d_max) => ({
  d_min,
  d_max,
  observed: 1,
  unique: 1,
  possible: 1,
  completeness: 96.4,
  r_observed: 1,
  r_expected: 1,
  compared: 1,
  i_sigma: 8,
  r_meas: 7,
  cc_half: 99.8,
  cc_half_significant: true,
  anomalous_corr: 43,
});

const summary = (overrides = {}) => ({
  folder: "xds",
  files: ["CORRECT.LP", "GXPARM.XDS", "XDS_ASCII.HKL"],
  missing: [],
  problems: [],
  geometry: {
    file: "GXPARM.XDS",
    kind: "refined",
    orgx: 482.96,
    orgy: 164.82,
    distance_mm: 39.82,
    wavelength_a: 3.35093,
    nx: 1030,
    ny: 1064,
    qx: 0.075,
    qy: 0.075,
    center_x_px: 480.5,
    center_y_px: 165.96,
  },
  data: { template: "collect_01_00001_??????.h5", data_range: [1, 3600] },
  crystal: { space_group: 177, cell: [98.28, 98.28, 170.94, 90, 90, 120], isa: 23.59 },
  statistics: { shells: [shell(9.69, null), shell(3.29, 9.69)], total: shell(null, null) },
  per_image: [{ key: "scale", source: "INTEGRATE.LP", images: [1, 2, 3], values: [1, 0.9, 0.8] }],
  reflections: { file: "XDS_ASCII.HKL", count: 3 },
  warnings: [],
  ...overrides,
});

// ZD 10.4 is on frame 10; 11.2 one frame on, and 3 frames wide, so a fifth
// of it is on frame 10 too.
function reflections(first, last) {
  return {
    first,
    last,
    total: 2,
    truncated: false,
    h: [0, 1],
    k: [0, 1],
    l: [6, 0],
    x: [435.0, 100.0],
    y: [122.9, 200.0],
    z: [10.4, 11.2],
    intensity: [1108, 3],
    sigma: [48, 3],
    i_sigma: [23.03, 1],
    d: [28.49, 85.1],
    width: [3, 3],
  };
}

let requests;
let runSummary;

function serve() {
  requests = [];
  globalThis.fetch = vi.fn(async (url) => {
    const text = String(url);
    requests.push(text);
    const json = (body) => ({ ok: true, status: 200, headers: new Headers(), json: async () => body });
    if (text.includes("/xds/run?")) {
      if (text.includes("empty")) {
        return { ok: false, status: 404, headers: new Headers(), json: async () => ({ detail: "No XDS files" }), text: async () => "" };
      }
      return json(runSummary);
    }
    if (text.includes("/xds/reflections?")) {
      const query = new URL(text, "http://x").searchParams;
      return json(reflections(Number(query.get("first")), Number(query.get("last"))));
    }
    if (text.includes("/xds/find?")) {
      return json({ ...reflections(10, 10), h: [0], k: [0], l: [6], x: [435], y: [122.9], z: [10.4], i_sigma: [23], d: [28.5], intensity: [1], sigma: [1], width: [3], total: 1 });
    }
    return json({});
  });
}

const flush = async () => {
  for (let i = 0; i < 4; i += 1) await new Promise((resolve) => setTimeout(resolve, 0));
};

function setup({ file = "data/collect_01_00001_master.h5", origin = "" } = {}) {
  document.body.innerHTML = `
    <div id="wrap"></div>
    <input id="toggle" type="checkbox" /><div id="state"></div><span id="summary"></span>
    <div id="run-row" hidden><span id="run-name"></span><button id="change"></button><button id="clear"></button></div>
    <div id="source"><input id="path" /><button id="browse"></button><label id="recent-field"><select id="recent"></select></label></div>
    <div id="run" hidden><button id="stats"></button><dl id="facts"></dl></div>
    <div id="geometry" hidden><label><input id="use" type="checkbox" /></label><div id="geometry-hint"></div>
    <button id="anyway" hidden></button></div>
    <div id="reflections" hidden>
      <input id="auto" type="checkbox" /><input id="spread" type="number" />
      <select id="labels"><option value="auto"></option><option value="all"></option><option value="off"></option></select>
      <input id="find" /><button id="find-next"></button>
      <strong id="strong"></strong><strong id="medium"></strong><strong id="weak"></strong>
      <div id="reflection-hint"></div>
    </div>`;
  const byId = (id) => document.getElementById(id);
  const state = { file, frameIndex: 10, frameSum: 1, frameCount: 3600, hasFrame: true, width: 1030, height: 1064, zoom: 1 };
  const analysisState = { geometrySource: { values: { pixelSizeXUm: 75, energyEv: 12398.419843320026 / 3.35093, centerX: 1077, centerY: 1107, distanceMm: 110 } } };
  const callbacks = {
    apiBase: "/api",
    theme: {},
    setStatus: vi.fn(),
    openFileBrowser: vi.fn(),
    setRunGeometryFile: vi.fn(),
    getGeometryFileOrigin: () => origin,
    getSourceGeometry: () => analysisState.geometrySource.values,
    getRingParams: () => ({ energyEv: 12398.419843320026 / 3.35093, markerX: 480.5, markerY: 165.96, distanceMm: 39.82 }),
    showRings: vi.fn(),
  };
  const core = {
    overlayRender: { schedulePeakOverlay: vi.fn() },
    framePlayback: { requestFrame: vi.fn() },
    overviewViewport: { setViewCenter: vi.fn() },
  };
  const controller = createXdsController({
    core,
    state,
    analysisState,
    elements: {
      canvasWrap: byId("wrap"),
      xdsToggle: byId("toggle"),
      xdsStateEl: byId("state"),
      xdsSummaryEl: byId("summary"),
      xdsRunRow: byId("run-row"),
      xdsRunName: byId("run-name"),
      xdsChange: byId("change"),
      xdsClear: byId("clear"),
      xdsSource: byId("source"),
      xdsPath: byId("path"),
      xdsBrowse: byId("browse"),
      xdsRecent: byId("recent"),
      xdsRecentField: byId("recent-field"),
      xdsRun: byId("run"),
      xdsFacts: byId("facts"),
      xdsStatsBtn: byId("stats"),
      xdsUseGeometry: byId("use"),
      xdsGeometryHint: byId("geometry-hint"),
      xdsUseAnyway: byId("anyway"),
      xdsGeometry: byId("geometry"),
      xdsReflections: byId("reflections"),
      xdsSpreadAuto: byId("auto"),
      xdsSpread: byId("spread"),
      xdsLabels: byId("labels"),
      xdsFind: byId("find"),
      xdsFindNext: byId("find-next"),
      xdsReflectionHint: byId("reflection-hint"),
      xdsCountStrong: byId("strong"),
      xdsCountMedium: byId("medium"),
      xdsCountWeak: byId("weak"),
    },
    callbacks,
  });
  return { controller, state, analysisState, callbacks, core, byId };
}

function switchOn(byId) {
  byId("toggle").checked = true;
  byId("toggle").dispatchEvent(new Event("change"));
}

beforeEach(() => {
  localStorage.clear();
  runSummary = summary();
  serve();
});

describe("XDS Results: the run", () => {
  it("shows the run by name, its quality, and the file's beam centre beside XDS's when it is off the detector", async () => {
    const { controller, byId } = setup();
    controller.onFrameChange();
    await controller.loadRun("xds/CORRECT.LP");
    expect(requests[0]).toContain("/xds/run?path=xds");
    expect(byId("run-row").hidden).toBe(false);
    expect(byId("source").hidden).toBe(true);
    expect(byId("run-name").textContent).toBe("xds");
    const facts = byId("facts").textContent;
    expect(facts).toContain("P622 (177)");
    expect(facts).toContain("3.29 Å (ISa 23.6)");
    expect(facts).toContain("96.4 % complete, CC½ 99.8 %, anomalous 43 %");
    expect(facts).toContain("480.5, 166.0 px");
    expect(facts).toContain("off the detector");
    expect(byId("state").textContent).toBe("Run in xds, made from this data set.");
  });

  it("offers the runs used before", async () => {
    const { controller, byId } = setup();
    await controller.loadRun("first");
    await controller.loadRun("xds");
    const options = [...byId("recent").options].map((option) => option.value);
    expect(options).toEqual(["", "first"]);
    expect(byId("recent-field").hidden).toBe(false);
  });

  it("says when the folder holds no XDS run, and leaves the folder field open", async () => {
    const { controller, byId } = setup();
    await controller.loadRun("empty");
    expect(byId("state").classList.contains("is-warning")).toBe(true);
    expect(byId("run").hidden).toBe(true);
    expect(byId("source").hidden).toBe(false);
  });
});

describe("XDS Results: geometry", () => {
  it("uses a refined run's geometry by default, as its own source, and remembers a no", async () => {
    const { controller, callbacks, byId } = setup();
    controller.onFrameChange();
    await controller.loadRun("xds");
    expect(callbacks.setRunGeometryFile).toHaveBeenLastCalledWith("xds/GXPARM.XDS");
    expect(byId("use").checked).toBe(true);
    byId("use").checked = false;
    byId("use").dispatchEvent(new Event("change"));
    expect(callbacks.setRunGeometryFile).toHaveBeenLastCalledWith("");
    expect(JSON.parse(localStorage.getItem(XDS_PREFS_STORAGE_KEY)).geometryOff).toEqual(["xds"]);
  });

  it("leaves XDS.INP's starting values off until asked", async () => {
    runSummary = summary({ geometry: { ...summary().geometry, file: "XDS.INP", kind: "starting" } });
    const { controller, callbacks, byId } = setup();
    controller.onFrameChange();
    await controller.loadRun("xds");
    expect(callbacks.setRunGeometryFile).toHaveBeenLastCalledWith("");
    expect(byId("use").checked).toBe(false);
    expect(byId("geometry-hint").textContent).toContain("starting values");
  });

  it("says when the Detector Geometry's own file wins", async () => {
    const { controller, byId } = setup({ origin: "override" });
    controller.onFrameChange();
    await controller.loadRun("xds");
    expect(byId("geometry-hint").textContent).toContain("Data → Detector Geometry");
  });
});

describe("XDS Results: another file", () => {
  it("keeps the run for a file of the same collection", async () => {
    const { controller, state, callbacks } = setup();
    controller.onFrameChange();
    await controller.loadRun("xds");
    state.file = "data/collect_01_00001_data_000002.h5";
    controller.onFrameChange();
    expect(controller.getFolder()).toBe("xds");
    expect(controller.isSetAside()).toBe(false);
    expect(callbacks.setRunGeometryFile).toHaveBeenLastCalledWith("xds/GXPARM.XDS");
  });

  it("sets the run aside for another collection, says why, and uses it anyway when asked", async () => {
    const { controller, state, callbacks, byId, analysisState } = setup();
    controller.onFrameChange();
    await controller.loadRun("xds");
    switchOn(byId);
    await flush();
    state.file = "data/collect_01_00002_master.h5";
    controller.onFrameChange();
    expect(controller.getFolder()).toBe("xds");
    expect(controller.isSetAside()).toBe(true);
    expect(byId("state").textContent).toContain("collect_01_00002_master.h5");
    expect(callbacks.setRunGeometryFile).toHaveBeenLastCalledWith("");
    expect(analysisState.xdsMarkers).toEqual([]);
    expect(byId("anyway").hidden).toBe(false);
    byId("anyway").click();
    await flush();
    expect(controller.isSetAside()).toBe(false);
    expect(callbacks.setRunGeometryFile).toHaveBeenLastCalledWith("xds/GXPARM.XDS");
    expect(analysisState.xdsMarkers.length).toBeGreaterThan(0);
  });

  it("sets the run aside when its strong reflections miss the frame's spots, whatever the names say", async () => {
    // Three of one customer's runs shared a template name, a detector and a
    // wavelength; only the pixels told them apart.
    const strongBatch = (first, last) => ({
      ...reflections(first, last),
      h: [1, 2, 3, 4, 5, 6],
      k: [0, 0, 0, 0, 0, 0],
      l: [0, 0, 0, 0, 0, 0],
      x: [100, 200, 300, 400, 500, 600],
      y: [300, 300, 300, 300, 300, 300],
      z: [10.4, 10.4, 10.4, 10.4, 10.4, 10.4],
      i_sigma: [30, 30, 30, 30, 30, 30],
      intensity: [1, 1, 1, 1, 1, 1],
      sigma: [1, 1, 1, 1, 1, 1],
      d: [3, 3, 3, 3, 3, 3],
      width: [3, 3, 3, 3, 3, 3],
    });
    const original = globalThis.fetch;
    globalThis.fetch = vi.fn(async (url) => {
      if (String(url).includes("/xds/reflections?")) {
        const query = new URL(String(url), "http://x").searchParams;
        const body = strongBatch(Number(query.get("first")), Number(query.get("last")));
        return { ok: true, status: 200, headers: new Headers(), json: async () => body };
      }
      return original(url);
    });
    const { controller, state, callbacks } = setup();
    state.dataRaw = new Uint32Array(1030 * 1064).fill(1);
    controller.onFrameChange();
    await controller.loadRun("xds");
    await flush();
    controller.onFrameChange();
    expect(controller.isSetAside()).toBe(true);
    expect(callbacks.setRunGeometryFile).toHaveBeenLastCalledWith("");
    // The same frame with spots where the reflections are: it fits.
    [100, 200, 300, 400, 500, 600].forEach((x) => {
      state.dataRaw[300 * 1030 + x] = 50;
    });
    controller.onFrameChange();
    expect(controller.isSetAside()).toBe(false);
    expect(callbacks.setRunGeometryFile).toHaveBeenLastCalledWith("xds/GXPARM.XDS");
  });

  it("brings back the run a file had", async () => {
    const first = setup();
    first.controller.onFrameChange();
    await first.controller.loadRun("xds");
    expect(JSON.parse(localStorage.getItem(XDS_RUNS_STORAGE_KEY))).toEqual({
      "file:data/collect_01_00001_master.h5": "xds",
    });
    const second = setup();
    second.controller.onFrameChange();
    await flush();
    expect(second.controller.getFolder()).toBe("xds");
  });
});

describe("XDS Results: reflections", () => {
  it("in Auto, marks every reflection with part of it on the frame, and counts the frame's own", async () => {
    const { controller, analysisState, byId } = setup();
    controller.onFrameChange();
    await controller.loadRun("xds");
    switchOn(byId);
    await flush();
    expect(analysisState.xdsMarkers.map((item) => [item.l, item.away])).toEqual([[6, 0], [0, 1]]);
    expect(analysisState.xdsMarkers[1].share).toBeGreaterThan(0.01);
    expect(byId("strong").textContent).toBe("1");
    expect(byId("summary").textContent).toBe("1 on frame · 1 nearby");
  });

  it("with a number instead of Auto, marks those centred within that many frames", async () => {
    localStorage.setItem(XDS_PREFS_STORAGE_KEY, JSON.stringify({ enabled: true, spreadAuto: false, spread: 0 }));
    const { controller, analysisState } = setup();
    controller.onFrameChange();
    await controller.loadRun("xds");
    await flush();
    expect(analysisState.xdsMarkers.map((item) => item.l)).toEqual([6]);
  });

  it("does not ask again while stepping inside what it fetched", async () => {
    const { controller, state, byId } = setup();
    controller.onFrameChange();
    await controller.loadRun("xds");
    switchOn(byId);
    await flush();
    const asked = requests.filter((url) => url.includes("/xds/reflections?")).length;
    state.frameIndex = 12;
    controller.onFrameChange();
    await flush();
    expect(requests.filter((url) => url.includes("/xds/reflections?")).length).toBe(asked);
  });

  it("describes the reflection under the cursor, and pins it on a click", async () => {
    const { controller, byId, analysisState } = setup();
    controller.onFrameChange();
    await controller.loadRun("xds");
    switchOn(byId);
    await flush();
    const note = controller.cursorNote(123 * 1030 + 435);
    expect(note).toContain("hkl 0 0 6");
    expect(note).toMatch(/% on this frame/);
    expect(controller.cursorNote(0)).toBe("");
    controller.cursorNote(123 * 1030 + 435);
    const wrap = byId("wrap");
    wrap.dispatchEvent(new MouseEvent("pointerdown", { button: 0, clientX: 5, clientY: 5 }));
    wrap.dispatchEvent(new MouseEvent("pointerup", { button: 0, clientX: 6, clientY: 5 }));
    expect(analysisState.xdsFound).toMatchObject({ h: 0, k: 0, l: 6 });
    expect(byId("reflection-hint").textContent).toContain("0 0 6: I 1,108 ± 48");
  });

  it("says in view, not on frame, with Sum on, and names the frame a reflection is centred on", async () => {
    const { controller, state, byId } = setup();
    state.frameSum = 10;
    controller.onFrameChange();
    await controller.loadRun("xds");
    switchOn(byId);
    await flush();
    expect(byId("summary").textContent).toMatch(/in view/);
    const note = controller.cursorNote(123 * 1030 + 435);
    expect(note).toMatch(/% in view/);
    expect(note).toContain("centred on frame 11");
  });

  it("labels the reflection under the pointer, and keeps the Labels choice", async () => {
    const { controller, byId, analysisState } = setup();
    controller.onFrameChange();
    await controller.loadRun("xds");
    switchOn(byId);
    await flush();
    controller.cursorNote(123 * 1030 + 435);
    expect(analysisState.xdsHovered).toMatchObject({ h: 0, k: 0, l: 6 });
    byId("wrap").dispatchEvent(new MouseEvent("pointerleave"));
    expect(analysisState.xdsHovered).toBeNull();
    byId("labels").value = "off";
    byId("labels").dispatchEvent(new Event("change"));
    expect(analysisState.xdsLabelMode).toBe("off");
    expect(JSON.parse(localStorage.getItem(XDS_PREFS_STORAGE_KEY)).labels).toBe("off");
  });

  it("goes to each observation Find hkl finds", async () => {
    const { controller, core, byId, analysisState } = setup();
    controller.onFrameChange();
    await controller.loadRun("xds");
    byId("find").value = "0 0 6";
    byId("find-next").click();
    await flush();
    expect(core.framePlayback.requestFrame).not.toHaveBeenCalled(); // already on frame 10
    expect(core.overviewViewport.setViewCenter).toHaveBeenCalledWith(435.5, 123.4);
    expect(analysisState.xdsFound).toMatchObject({ h: 0, k: 0, l: 6 });
    expect(byId("reflection-hint").textContent).toBe("0 0 6: observation 1 of 1, on frame 11");
  });
});
