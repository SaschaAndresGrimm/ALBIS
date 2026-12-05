import { beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import fs from "node:fs";

import { createXdsController, XDS_RUNS_STORAGE_KEY } from "../modules/xds_controller.js";
import { initializeI18n } from "../modules/i18n.js";

const catalogue = JSON.parse(fs.readFileSync("frontend/locales/en.json", "utf8"));

beforeAll(async () => {
  globalThis.fetch = vi.fn(async () => ({ ok: true, json: async () => catalogue }));
  await initializeI18n({ backendLanguage: "en" });
});

const SUMMARY = {
  folder: "xds",
  files: ["CORRECT.LP", "GXPARM.XDS", "XDS_ASCII.HKL"],
  missing: ["XDS.INP"],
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
  data: { template: "collect_??????.h5", data_range: [1, 3600] },
  crystal: { space_group: 177, cell: [98.28, 98.28, 170.94, 90, 90, 120], isa: 23.59 },
  statistics: {
    shells: [
      { d_min: 9.69, d_max: null, observed: 1, unique: 1, possible: 1, completeness: 99, r_observed: 1, r_expected: 1, compared: 1, i_sigma: 77, r_meas: 3.8, cc_half: 100, cc_half_significant: true },
      { d_min: 3.29, d_max: 9.69, observed: 1, unique: 1, possible: 1, completeness: 79, r_observed: 1, r_expected: 1, compared: 1, i_sigma: 8, r_meas: 14.8, cc_half: 98.5, cc_half_significant: true },
    ],
    total: null,
  },
  per_image: [{ key: "scale", source: "INTEGRATE.LP", images: [1, 2, 3], values: [1, 0.9, 0.8] }],
  reflections: { file: "XDS_ASCII.HKL", count: 3 },
  warnings: [],
};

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
  };
}

let requests;

function serve(routes) {
  requests = [];
  globalThis.fetch = vi.fn(async (url) => {
    requests.push(String(url));
    const found = routes.find(([pattern]) => String(url).includes(pattern));
    if (!found) return { ok: false, status: 404, headers: new Headers(), json: async () => ({ detail: "nope" }), text: async () => "" };
    return { ok: true, status: 200, headers: new Headers({ "content-type": "application/json" }), json: async () => found[1](String(url)) };
  });
}

const flush = () => new Promise((resolve) => setTimeout(resolve, 0));

function setup({ geometryFile = "" } = {}) {
  document.body.innerHTML = `
    <input id="toggle" type="checkbox" /><div id="state"></div><span id="summary"></span>
    <input id="path" /><button id="browse"></button><button id="clear"></button>
    <div id="run" hidden><dl id="facts"></dl>
      <label><input id="use" type="checkbox" /></label><div id="geometry-hint"></div>
      <input id="spread" type="number" /><input id="find" /><button id="find-next"></button>
      <div id="reflection-hint"></div><strong id="strong"></strong><strong id="medium"></strong><strong id="weak"></strong>
      <select id="series"></select><button id="stats"></button>
    </div>
    <button id="copy"></button>`;
  const byId = (id) => document.getElementById(id);
  const state = { file: "data/collect_master.h5", frameIndex: 10, frameSum: 1, frameCount: 3600, hasFrame: true, width: 1030, height: 1064, zoom: 1 };
  const analysisState = {};
  let activeGeometry = geometryFile;
  const callbacks = {
    apiBase: "/api",
    theme: {},
    setStatus: vi.fn(),
    openFileBrowser: vi.fn(),
    setGeometryFile: vi.fn((path) => {
      activeGeometry = path;
    }),
    clearGeometryFile: vi.fn(() => {
      activeGeometry = "";
    }),
    getActiveGeometryFile: () => activeGeometry,
    getSourceGeometry: () => ({ centerX: 1077, centerY: 1107, distanceMm: 110 }),
    getRingParams: () => ({ energyEv: 12398.419843320026 / 3.35093, markerX: 480.5, markerY: 165.95, distanceMm: 39.82 }),
    getResolvedGeometry: () => ({ values: { pixelSizeXUm: 75, pixelSizeYUm: 75 } }),
    showRings: vi.fn(),
  };
  const core = { overlayRender: { schedulePeakOverlay: vi.fn() }, framePlayback: { requestFrame: vi.fn() }, overviewViewport: { setViewCenter: vi.fn() } };
  const controller = createXdsController({
    core,
    state,
    analysisState,
    elements: {
      xdsToggle: byId("toggle"),
      xdsStateEl: byId("state"),
      xdsSummaryEl: byId("summary"),
      xdsPath: byId("path"),
      xdsBrowse: byId("browse"),
      xdsClear: byId("clear"),
      xdsRun: byId("run"),
      xdsFacts: byId("facts"),
      xdsUseGeometry: byId("use"),
      xdsGeometryHint: byId("geometry-hint"),
      xdsSpread: byId("spread"),
      xdsFind: byId("find"),
      xdsFindNext: byId("find-next"),
      xdsReflectionHint: byId("reflection-hint"),
      xdsCountStrong: byId("strong"),
      xdsCountMedium: byId("medium"),
      xdsCountWeak: byId("weak"),
      xdsSeries: byId("series"),
      xdsCopyInp: byId("copy"),
      xdsStatsBtn: byId("stats"),
    },
    callbacks,
  });
  return { controller, state, analysisState, callbacks, core, byId };
}

beforeEach(() => {
  localStorage.clear();
  serve([
    ["/xds/run?", () => SUMMARY],
    ["/xds/reflections?", (url) => {
      const query = new URL(url, "http://x").searchParams;
      return reflections(Number(query.get("first")), Number(query.get("last")));
    }],
    ["/xds/find?", () => ({ ...reflections(10, 11), h: [0], k: [0], l: [6], x: [435], y: [122.9], z: [10.4], i_sigma: [23], d: [28.5], intensity: [1], sigma: [1], total: 1 })],
  ]);
});

describe("XDS Results", () => {
  it("shows the run, and the file's beam centre beside XDS's when it is off the detector", async () => {
    const { controller, byId } = setup();
    await controller.loadRun("xds/CORRECT.LP");
    expect(requests[0]).toContain("/xds/run?path=xds");
    expect(byId("run").hidden).toBe(false);
    const facts = byId("facts").textContent;
    expect(facts).toContain("P622 (177)");
    expect(facts).toContain("480.5, 166.0 px");
    expect(facts).toContain("off the detector");
    expect(byId("state").textContent).toBe("Run in xds");
    expect(byId("geometry-hint").textContent).toContain("GXPARM.XDS");
  });

  it("uses the run's geometry file for the rings, and stops when unticked", async () => {
    const { controller, callbacks, byId } = setup();
    await controller.loadRun("xds");
    byId("use").checked = true;
    byId("use").dispatchEvent(new Event("change"));
    expect(callbacks.setGeometryFile).toHaveBeenCalledWith("xds/GXPARM.XDS");
    byId("use").checked = false;
    byId("use").dispatchEvent(new Event("change"));
    expect(callbacks.clearGeometryFile).toHaveBeenCalled();
  });

  it("draws the frame's reflections once switched on, and counts them by I/σ", async () => {
    const { controller, analysisState, byId } = setup();
    await controller.loadRun("xds");
    byId("toggle").checked = true;
    byId("toggle").dispatchEvent(new Event("change"));
    await flush();
    await flush();
    expect(requests.some((url) => url.includes("/xds/reflections?") && url.includes("first="))).toBe(true);
    // Frame 10 shows ZD 10.4 as its own and ZD 11.2 one frame on.
    expect(analysisState.xdsMarkers.map((item) => [item.l, item.away])).toEqual([[6, 0], [0, 1]]);
    expect(byId("strong").textContent).toBe("1");
    expect(byId("summary").textContent).toBe("1 on frame");
    expect(controller.cursorNote(122 * 1030 + 435)).toContain("hkl 0 0 6");
    expect(controller.cursorNote(0)).toBe("");
  });

  it("does not ask again while stepping inside what it fetched", async () => {
    const { controller, state, byId } = setup();
    await controller.loadRun("xds");
    byId("toggle").checked = true;
    byId("toggle").dispatchEvent(new Event("change"));
    await flush();
    const asked = requests.filter((url) => url.includes("/xds/reflections?")).length;
    state.frameIndex = 12;
    controller.onFrameChange();
    await flush();
    expect(requests.filter((url) => url.includes("/xds/reflections?")).length).toBe(asked);
  });

  it("goes to each observation Find hkl finds", async () => {
    const { controller, core, byId, analysisState } = setup();
    await controller.loadRun("xds");
    byId("find").value = "0 0 6";
    byId("find-next").click();
    await flush();
    await flush();
    expect(core.framePlayback.requestFrame).not.toHaveBeenCalled(); // already on frame 10
    expect(core.overviewViewport.setViewCenter).toHaveBeenCalledWith(435.5, 123.4);
    expect(analysisState.xdsFound).toMatchObject({ h: 0, k: 0, l: 6 });
    expect(byId("reflection-hint").textContent).toBe("0 0 6: observation 1 of 1, on frame 11");
  });

  it("remembers the run for the file, and brings it back", async () => {
    const first = setup();
    first.controller.onFrameChange();
    await first.controller.loadRun("xds");
    expect(JSON.parse(localStorage.getItem(XDS_RUNS_STORAGE_KEY))).toEqual({ "file:data/collect_master.h5": "xds" });
    const second = setup();
    second.controller.onFrameChange();
    await flush();
    await flush();
    expect(second.controller.getFolder()).toBe("xds");
  });

  it("says when the folder holds no XDS run", async () => {
    serve([]);
    const { controller, byId } = setup();
    await controller.loadRun("empty");
    expect(byId("state").classList.contains("is-warning")).toBe(true);
    expect(byId("run").hidden).toBe(true);
  });
});
