import { describe, expect, it, vi } from "vitest";

vi.mock("../modules/i18n.js", () => ({
  t: (key, vars = {}) =>
    key === "cursor.measured"
      ? ` (measured ${vars.value})`
      : `X ${vars.x} Y ${vars.y} Value ${vars.value}${vars.resolutionText || ""}`,
}));

import { createMaskCursorController } from "../modules/mask_cursor_controller.js";

describe("mask_cursor_controller", () => {
  it("returns off-image coordinates for circular ROI drags when explicitly allowed", () => {
    const canvasWrap = document.createElement("div");
    canvasWrap.getBoundingClientRect = () => ({ left: 20, top: 30, width: 100, height: 100 });

    const controller = createMaskCursorController({
      apiBase: "/api",
      state: {
        hasFrame: true,
        width: 100,
        height: 100,
        zoom: 1,
        renderOffsetX: 0,
        renderOffsetY: 0,
      },
      elements: {
        canvasWrap,
        canvasShell: document.createElement("div"),
        cursorOverlay: document.createElement("div"),
        histTooltip: document.createElement("div"),
        maskToggle: document.createElement("input"),
        maskSaturatedToggle: document.createElement("input"),
        simplonUrl: document.createElement("input"),
        simplonVersion: document.createElement("input"),
      },
      callbacks: {
        isHdfFile: vi.fn(),
        parseDtype: vi.fn(),
        parseShape: vi.fn(),
        typedArrayFrom: vi.fn(),
        getActiveSaturationMax: vi.fn(() => null),
        redraw: vi.fn(),
        getDtypeInfo: vi.fn(),
        formatValue: vi.fn(),
        isSaturatedValue: vi.fn(() => false),
        getResolutionAtPixel: vi.fn(() => null),
        getEffectiveScrollLeft: vi.fn(() => 0),
        getEffectiveScrollTop: vi.fn(() => 0),
      },
      core: {
        roiStats: { updateGlobalStats: vi.fn() },
        roiInteraction: { scheduleRoiUpdate: vi.fn() },
        autoloadStatus: { setAutoloadStatus: vi.fn() },
      },
    });

    const point = controller.getImagePointFromEvent(
      { clientX: 10, clientY: 25 },
      { allowOutside: true, allowOutsideViewport: true },
    );

    expect(point).toEqual({ x: -10, y: -5 });
  });

  it("renders whole-number float samples without trailing decimals in the cursor readout", () => {
    const canvasWrap = document.createElement("div");
    canvasWrap.getBoundingClientRect = () => ({ left: 20, top: 30, width: 100, height: 100 });
    const canvasShell = document.createElement("div");
    canvasShell.getBoundingClientRect = () => ({ left: 20, top: 30, width: 100, height: 100 });
    const cursorOverlay = document.createElement("div");
    const footerCursorEl = document.createElement("span");
    footerCursorEl.hidden = true;

    const controller = createMaskCursorController({
      apiBase: "/api",
      state: {
        hasFrame: true,
        width: 1,
        height: 1,
        zoom: 1,
        renderOffsetX: 0,
        renderOffsetY: 0,
        dataRaw: new Float32Array([24]),
        dtype: "<f4",
        maskEnabled: false,
        maskAvailable: false,
        maskRaw: null,
        maskShape: null,
        maskSaturatedEnabled: false,
      },
      elements: {
        canvasWrap,
        canvasShell,
        cursorOverlay,
        footerCursorEl,
        histTooltip: document.createElement("div"),
        maskToggle: document.createElement("input"),
        maskSaturatedToggle: document.createElement("input"),
        simplonUrl: document.createElement("input"),
        simplonVersion: document.createElement("input"),
      },
      callbacks: {
        isHdfFile: vi.fn(),
        parseDtype: vi.fn(),
        parseShape: vi.fn(),
        typedArrayFrom: vi.fn(),
        getActiveSaturationMax: vi.fn(() => null),
        redraw: vi.fn(),
        getDtypeInfo: vi.fn(() => ({ kind: "f", bits: 32 })),
        formatValue: vi.fn(() => "24.000"),
        isSaturatedValue: vi.fn(() => false),
        getResolutionAtPixel: vi.fn(() => null),
        getEffectiveScrollLeft: vi.fn(() => 0),
        getEffectiveScrollTop: vi.fn(() => 0),
      },
      core: {
        roiStats: { updateGlobalStats: vi.fn() },
        roiInteraction: { scheduleRoiUpdate: vi.fn() },
        autoloadStatus: { setAutoloadStatus: vi.fn() },
      },
    });

    controller.updateCursorOverlay({ clientX: 20.5, clientY: 30.5 });

    expect(cursorOverlay.textContent).toBe("X 0 Y 0 Value 24");
    // The status strip shows the same readout, and clears it off the image.
    expect(footerCursorEl.hidden).toBe(false);
    expect(footerCursorEl.textContent).toBe("X 0 Y 0 Value 24");
    controller.updateCursorOverlay({ clientX: 500, clientY: 500 });
    expect(footerCursorEl.hidden).toBe(true);
  });

  it("moves the readout clear of the magnifier's lens when the lens appears under a still mouse", () => {
    const canvasWrap = document.createElement("div");
    canvasWrap.getBoundingClientRect = () => ({ left: 0, top: 0, width: 400, height: 400 });
    const canvasShell = document.createElement("div");
    canvasShell.getBoundingClientRect = () => ({ left: 0, top: 0, width: 400, height: 400 });
    const cursorOverlay = document.createElement("div");
    let clearance = 0;

    const controller = createMaskCursorController({
      apiBase: "/api",
      state: {
        hasFrame: true,
        width: 4,
        height: 4,
        zoom: 100,
        renderOffsetX: 0,
        renderOffsetY: 0,
        dataRaw: new Uint32Array(16).fill(5),
        dtype: "<u4",
        maskEnabled: false,
        maskAvailable: false,
        maskRaw: null,
        maskShape: null,
        maskSaturatedEnabled: false,
      },
      elements: {
        canvasWrap,
        canvasShell,
        cursorOverlay,
        histTooltip: document.createElement("div"),
        maskToggle: document.createElement("input"),
        maskSaturatedToggle: document.createElement("input"),
        simplonUrl: document.createElement("input"),
        simplonVersion: document.createElement("input"),
      },
      callbacks: {
        isHdfFile: vi.fn(),
        parseDtype: vi.fn(),
        parseShape: vi.fn(),
        typedArrayFrom: vi.fn(),
        getActiveSaturationMax: vi.fn(() => null),
        redraw: vi.fn(),
        getDtypeInfo: vi.fn(() => ({ kind: "u", bits: 32 })),
        formatValue: vi.fn(() => "5"),
        isSaturatedValue: vi.fn(() => false),
        getCursorClearance: () => clearance,
        getResolutionAtPixel: vi.fn(() => null),
        getEffectiveScrollLeft: vi.fn(() => 0),
        getEffectiveScrollTop: vi.fn(() => 0),
      },
      core: {
        roiStats: { updateGlobalStats: vi.fn() },
        roiInteraction: { scheduleRoiUpdate: vi.fn() },
        autoloadStatus: { setAutoloadStatus: vi.fn() },
      },
    });

    controller.updateCursorOverlay({ clientX: 100, clientY: 100 });
    expect(cursorOverlay.style.left).toBe("112px");

    // Z pressed: the lens shows, the mouse has not moved.
    clearance = 78;
    controller.repositionCursorOverlay();
    expect(cursorOverlay.style.left).toBe("190px");
    expect(cursorOverlay.style.top).toBe("190px");

    // A hidden readout stays hidden and where it was.
    controller.hideCursorOverlay();
    clearance = 0;
    controller.repositionCursorOverlay();
    expect(cursorOverlay.classList.contains("is-visible")).toBe(false);
    expect(cursorOverlay.style.left).toBe("190px");
  });

  it("shows the corrected value with the measured one beside it, while flatfield correction is on", () => {
    const canvasWrap = document.createElement("div");
    canvasWrap.getBoundingClientRect = () => ({ left: 20, top: 30, width: 100, height: 100 });
    const canvasShell = document.createElement("div");
    canvasShell.getBoundingClientRect = () => ({ left: 20, top: 30, width: 100, height: 100 });
    const cursorOverlay = document.createElement("div");

    const controller = createMaskCursorController({
      apiBase: "/api",
      state: {
        hasFrame: true,
        width: 1,
        height: 1,
        zoom: 1,
        renderOffsetX: 0,
        renderOffsetY: 0,
        dataRaw: new Float32Array([24]),
        dtype: "<f4",
        maskEnabled: false,
        maskAvailable: false,
        maskRaw: null,
        maskShape: null,
        maskSaturatedEnabled: false,
      },
      elements: {
        canvasWrap,
        canvasShell,
        cursorOverlay,
        histTooltip: document.createElement("div"),
        maskToggle: document.createElement("input"),
        maskSaturatedToggle: document.createElement("input"),
        simplonUrl: document.createElement("input"),
        simplonVersion: document.createElement("input"),
      },
      callbacks: {
        isHdfFile: vi.fn(),
        parseDtype: vi.fn(),
        parseShape: vi.fn(),
        typedArrayFrom: vi.fn(),
        getActiveSaturationMax: vi.fn(() => null),
        redraw: vi.fn(),
        getDtypeInfo: vi.fn(() => ({ kind: "f", bits: 32 })),
        formatValue: vi.fn((v) => String(v)),
        isSaturatedValue: vi.fn(() => false),
        getResolutionAtPixel: vi.fn(() => null),
        getEffectiveScrollLeft: vi.fn(() => 0),
        getEffectiveScrollTop: vi.fn(() => 0),
        getInpaintedFrame: () => ({ data: new Float32Array([0.5]), holes: null }),
      },
      core: {
        roiStats: { updateGlobalStats: vi.fn() },
        roiInteraction: { scheduleRoiUpdate: vi.fn() },
        autoloadStatus: { setAutoloadStatus: vi.fn() },
      },
    });

    controller.updateCursorOverlay({ clientX: 20.5, clientY: 30.5 });

    // Value 0.5, then the measured 24 beside it.
    expect(cursorOverlay.textContent).toBe("X 0 Y 0 Value 0.5 (measured 24)");
  });
});

describe("mask_cursor_controller: the readout and an XDS reflection", () => {
  const REFLECTION = {
    full: "hkl \u22121 \u22121 10  I/σ 17.9, 81 % in view, centred on frame 2175",
    short: "I/σ 17.9",
    side: "right",
  };

  function setup({ cursorReadout = "short", reflection = REFLECTION } = {}) {
    const canvasWrap = document.createElement("div");
    canvasWrap.getBoundingClientRect = () => ({ left: 0, top: 0, width: 400, height: 400 });
    const canvasShell = document.createElement("div");
    canvasShell.getBoundingClientRect = () => ({ left: 0, top: 0, width: 400, height: 400 });
    const cursorOverlay = document.createElement("div");
    Object.defineProperty(cursorOverlay, "offsetWidth", { value: 80 });
    const footerCursorEl = document.createElement("span");
    const footerReflectionEl = document.createElement("span");
    footerReflectionEl.hidden = true;
    const controller = createMaskCursorController({
      apiBase: "/api",
      state: {
        hasFrame: true,
        width: 4,
        height: 4,
        zoom: 100,
        renderOffsetX: 0,
        renderOffsetY: 0,
        dataRaw: new Uint32Array(16).fill(5),
        dtype: "<u4",
        maskEnabled: false,
        maskAvailable: false,
        maskRaw: null,
        maskShape: null,
        maskSaturatedEnabled: false,
        cursorReadout,
      },
      elements: {
        canvasWrap,
        canvasShell,
        cursorOverlay,
        footerCursorEl,
        footerReflectionEl,
        histTooltip: document.createElement("div"),
        maskToggle: document.createElement("input"),
        maskSaturatedToggle: document.createElement("input"),
        simplonUrl: document.createElement("input"),
        simplonVersion: document.createElement("input"),
      },
      callbacks: {
        isHdfFile: vi.fn(),
        parseDtype: vi.fn(),
        parseShape: vi.fn(),
        typedArrayFrom: vi.fn(),
        getActiveSaturationMax: vi.fn(() => null),
        redraw: vi.fn(),
        getDtypeInfo: vi.fn(() => ({ kind: "u", bits: 32 })),
        formatValue: vi.fn(() => "5"),
        isSaturatedValue: vi.fn(() => false),
        getResolutionAtPixel: vi.fn(() => null),
        getEffectiveScrollLeft: vi.fn(() => 0),
        getEffectiveScrollTop: vi.fn(() => 0),
      },
      core: { xds: { cursorReflection: () => reflection } },
    });
    return { controller, cursorOverlay, footerCursorEl, footerReflectionEl };
  }

  it("keeps the box short and gives the status bar the whole reflection, in an entry of its own", () => {
    // The box repeated the bar's whole line, about 650 px, over the spots
    // beside the one pointed at; the label on the image names it already.
    const { controller, cursorOverlay, footerCursorEl, footerReflectionEl } = setup();
    controller.updateCursorOverlay({ clientX: 100, clientY: 100 });
    expect(cursorOverlay.textContent).toBe("X 1 Y 1 Value 5  I/σ 17.9");
    expect(footerCursorEl.textContent).toBe("X 1 Y 1 Value 5");
    expect(footerReflectionEl.hidden).toBe(false);
    expect(footerReflectionEl.textContent).toBe(REFLECTION.full);
    controller.hideCursorOverlay();
    expect(footerReflectionEl.hidden).toBe(true);
  });

  it("shows everything in the box with Full, and no box with Off", () => {
    const full = setup({ cursorReadout: "full" });
    full.controller.updateCursorOverlay({ clientX: 100, clientY: 100 });
    expect(full.cursorOverlay.textContent).toBe(`X 1 Y 1 Value 5  ${REFLECTION.full}`);
    const off = setup({ cursorReadout: "off" });
    off.controller.updateCursorOverlay({ clientX: 100, clientY: 100 });
    expect(off.cursorOverlay.classList.contains("is-visible")).toBe(false);
    expect(off.footerCursorEl.textContent).toBe("X 1 Y 1 Value 5");
    expect(off.footerReflectionEl.textContent).toBe(REFLECTION.full);
  });

  it("opens the box to the left when fewer reflections lie there", () => {
    const right = setup();
    right.controller.updateCursorOverlay({ clientX: 200, clientY: 100 });
    expect(right.cursorOverlay.style.left).toBe("212px");
    const left = setup({ reflection: { ...REFLECTION, side: "left" } });
    left.controller.updateCursorOverlay({ clientX: 200, clientY: 100 });
    expect(left.cursorOverlay.style.left).toBe(`${200 - 12 - 80}px`);
  });

  it("shows the pixel alone off a reflection", () => {
    const { controller, cursorOverlay, footerReflectionEl } = setup({ reflection: null });
    controller.updateCursorOverlay({ clientX: 100, clientY: 100 });
    expect(cursorOverlay.textContent).toBe("X 1 Y 1 Value 5");
    expect(footerReflectionEl.hidden).toBe(true);
  });
});

describe("mask_cursor_controller mask request races", () => {
  // Two files from the same detector produce same-shaped masks, so
  // alignMaskToFrame cannot tell them apart. Tag the contents to see which one
  // actually landed.
  function setup() {
    const state = {
      file: "A.h5",
      shape: [10, 64, 64],
      width: 64,
      height: 64,
      hasFrame: true,
      maskFile: "",
      maskRaw: null,
      maskShape: null,
      maskAvailable: false,
      maskEnabled: false,
      maskAuto: true,
      maskPath: "",
    };
    const release = {};
    const fetchMock = vi.fn((url) => {
      const file = decodeURIComponent(String(url).split("file=")[1].split("&")[0]);
      return new Promise((resolve) => {
        release[file] = () =>
          resolve({
            ok: true,
            arrayBuffer: async () => new Uint32Array(64 * 64).fill(file === "A.h5" ? 111 : 222).buffer,
            headers: {
              get: (name) =>
                name === "X-Dtype" ? "<u4" : name === "X-Shape" ? "64,64" : `${file}:/mask`,
            },
          });
      });
    });
    global.fetch = fetchMock;

    const input = () => document.createElement("input");
    const controller = createMaskCursorController({
      apiBase: "/api",
      state,
      elements: {
        canvasWrap: document.createElement("div"),
        canvasShell: document.createElement("div"),
        cursorOverlay: document.createElement("div"),
        histTooltip: document.createElement("div"),
        maskToggle: input(),
        maskSaturatedToggle: input(),
        simplonUrl: input(),
        simplonVersion: input(),
      },
      callbacks: {
        isHdfFile: () => true,
        parseDtype: () => "<u4",
        parseShape: (value) => String(value).split(",").map(Number),
        typedArrayFrom: (buffer) => new Uint32Array(buffer),
        getActiveSaturationMax: () => null,
        redraw: vi.fn(),
        getDtypeInfo: () => null,
        formatValue: String,
        isSaturatedValue: () => false,
        getResolutionAtPixel: () => null,
        getEffectiveScrollLeft: () => 0,
        getEffectiveScrollTop: () => 0,
      },
      core: {
        roiStats: { updateGlobalStats: vi.fn() },
        roiInteraction: { scheduleRoiUpdate: vi.fn() },
        autoloadStatus: { setAutoloadStatus: vi.fn() },
      },
    });
    return { state, controller, release, fetchMock };
  }

  it("switches the mask off for a file without one, and logs only a failure to ask", async () => {
    // A 404 is the server saying "no mask in this file", routine for many
    // files; logging it would fill the backend log (console.error goes there).
    const logged = vi.spyOn(console, "error").mockImplementation(() => {});
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const { state, controller } = setup();
    state.maskEnabled = true;
    global.fetch = vi.fn(async () => ({ ok: false, status: 404, json: async () => ({ detail: "no mask" }) }));
    await controller.loadMask();
    expect(state.maskEnabled).toBe(false);
    expect(state.maskAvailable).toBe(false);
    expect(logged).not.toHaveBeenCalled();

    state.maskFile = "";
    global.fetch = vi.fn(async () => {
      throw new TypeError("Failed to fetch");
    });
    await controller.loadMask();
    expect(state.maskAvailable).toBe(false);
    expect(logged).toHaveBeenCalled();
  });

  it("drops another file's mask on open without asking for the new one", () => {
    // The new file's mask is asked for once its metadata is in; asking here as
    // well meant two requests per HDF5 open, the first with the old file's shape.
    const { state, controller, fetchMock } = setup();
    state.maskFile = "A.h5";
    state.maskRaw = new Uint32Array(64 * 64);
    state.maskAvailable = true;

    controller.releaseMaskOfOtherFile("B.h5");

    expect(state.maskRaw).toBeNull();
    expect(state.maskFile).toBe("");
    expect(state.maskAvailable).toBe(false);
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it("keeps the mask of the file being reopened, for each threshold", () => {
    // Auto-load reopens a growing file; its mask has not changed.
    const { state, controller } = setup();
    const mask = new Uint32Array(64 * 64);
    for (const key of ["A.h5", "A.h5#1"]) {
      state.maskFile = key;
      state.maskRaw = mask;

      controller.releaseMaskOfOtherFile("A.h5");

      expect(state.maskFile).toBe(key);
      expect(state.maskRaw).toBe(mask);
    }
  });

  it("does not count a file whose name only starts the same as the mask's", () => {
    const { state, controller } = setup();
    state.maskFile = "A.h5";
    state.maskRaw = new Uint32Array(64 * 64);

    controller.releaseMaskOfOtherFile("A.h");

    expect(state.maskRaw).toBeNull();
  });

  it("ignores a mask that arrives after the file has changed", async () => {
    const { state, controller, release } = setup();

    const pendingA = controller.loadMask();
    state.file = "B.h5";
    const pendingB = controller.loadMask();

    release["B.h5"]();
    await pendingB;
    expect(state.maskRaw[0]).toBe(222);

    release["A.h5"]();
    await pendingA;

    // The stale response must not overwrite the mask that belongs to B, and
    // must not leave B's cache key describing A's data.
    expect(state.maskRaw[0]).toBe(222);
    expect(state.maskPath).toBe("B.h5:/mask");
  });

  it("does not leave a stale mask cached against the new file", async () => {
    const { state, controller, release, fetchMock } = setup();

    const pendingA = controller.loadMask();
    state.file = "B.h5";
    const pendingB = controller.loadMask();
    release["B.h5"]();
    await pendingB;
    release["A.h5"]();
    await pendingA;

    // Reloading must not serve A's mask from B's cache entry, which is how the
    // wrong mask used to survive for the rest of the session.
    await controller.loadMask();
    expect(state.maskRaw[0]).toBe(222);
    expect(fetchMock.mock.calls.length).toBe(2);
  });

  it("drops a mask still in flight when the session is cleared", async () => {
    const { state, controller, release } = setup();

    const pendingA = controller.loadMask();
    controller.clearMaskState();
    release["A.h5"]();
    await pendingA;

    expect(state.maskRaw).toBeNull();
    expect(state.maskAvailable).toBe(false);
  });
});

describe("mask_cursor_controller with a pinned mask (Data -> Pixel Mask)", () => {
  function build(state, pinned, extraElements = {}) {
    const callbacks = {
      isHdfFile: vi.fn(() => true),
      parseDtype: vi.fn(),
      parseShape: vi.fn(),
      typedArrayFrom: vi.fn(),
      getActiveSaturationMax: vi.fn(() => null),
      redraw: vi.fn(),
      getDtypeInfo: vi.fn(),
      formatValue: vi.fn(),
      isSaturatedValue: vi.fn(() => false),
      getResolutionAtPixel: vi.fn(() => null),
      getEffectiveScrollLeft: vi.fn(() => 0),
      getEffectiveScrollTop: vi.fn(() => 0),
      getPinnedMask: vi.fn(() => pinned.current),
      onMaskChanged: vi.fn(),
    };
    const controller = createMaskCursorController({
      apiBase: "/api",
      state,
      elements: { maskToggle: document.createElement("input"), ...extraElements },
      callbacks,
      core: {
        autoloadStatus: { setAutoloadStatus: vi.fn() },
        roiStats: { updateGlobalStats: vi.fn() },
        roiInteraction: { scheduleRoiUpdate: vi.fn() },
      },
    });
    return { controller, callbacks };
  }

  it("uses the pinned mask instead of fetching the file's", async () => {
    const fetchMock = vi.fn();
    vi.stubGlobal("fetch", fetchMock);
    const pinned = { current: { data: new Uint32Array([0, 1, 0, 2]), shape: [2, 2], name: "beamstop" } };
    const state = { file: "run_master.h5", width: 2, height: 2, hasFrame: true, maskAuto: true };
    const { controller, callbacks } = build(state, pinned);

    await controller.loadMask(true);
    expect(fetchMock).not.toHaveBeenCalled();
    expect(Array.from(state.maskRaw)).toEqual([0, 1, 0, 2]);
    expect(state.maskAvailable).toBe(true);
    expect(state.maskEnabled).toBe(true);
    expect(controller.isPinnedMaskInUse()).toBe(true);
    expect(callbacks.onMaskChanged).toHaveBeenCalled();
    vi.unstubAllGlobals();
  });

  it("keeps a pinned mask when another file opens", () => {
    const pinned = { current: { data: new Uint32Array([1, 0, 0, 0]), shape: [2, 2], name: "m" } };
    const state = { file: "a.h5", width: 2, height: 2, hasFrame: true, maskAuto: true };
    const { controller } = build(state, pinned);
    controller.alignMaskToFrame();
    expect(controller.isPinnedMaskInUse()).toBe(true);

    controller.releaseMaskOfOtherFile("b.h5");

    expect(controller.isPinnedMaskInUse()).toBe(true);
    expect(Array.from(state.maskRaw)).toEqual([1, 0, 0, 0]);
  });

  it("puts the pinned mask back when a new file or live frame cleared it", () => {
    const pinned = { current: { data: new Uint32Array([1, 0, 0, 0]), shape: [2, 2], name: "m" } };
    const state = { file: "a.h5", width: 2, height: 2 };
    const { controller } = build(state, pinned);
    controller.clearMaskState();
    expect(state.maskRaw).toBeNull();
    // What every frame goes through:
    controller.alignMaskToFrame();
    expect(Array.from(state.maskRaw)).toEqual([1, 0, 0, 0]);
  });

  it("goes back to the file's own mask once unpinned", async () => {
    const fetchMock = vi.fn(async () => ({
      ok: true,
      headers: { get: (name) => ({ "X-Dtype": "<u4", "X-Shape": "2,2" })[name] ?? null },
      arrayBuffer: async () => new Uint32Array([0, 0, 0, 8]).buffer,
    }));
    vi.stubGlobal("fetch", fetchMock);
    const pinned = { current: { data: new Uint32Array([1, 1, 1, 1]), shape: [2, 2], name: "m" } };
    const state = { file: "run_master.h5", width: 2, height: 2, hasFrame: true };
    const { controller, callbacks } = build(state, pinned);
    callbacks.parseDtype.mockImplementation((value) => value);
    callbacks.parseShape.mockImplementation((value) => value.split(",").map(Number));
    callbacks.typedArrayFrom.mockImplementation((buffer) => new Uint32Array(buffer));
    await controller.refreshPinnedMask();
    expect(Array.from(state.maskRaw)).toEqual([1, 1, 1, 1]);

    pinned.current = null;
    await controller.refreshPinnedMask();
    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(Array.from(state.maskRaw)).toEqual([0, 0, 0, 8]);
    expect(controller.isPinnedMaskInUse()).toBe(false);
    vi.unstubAllGlobals();
  });

  it("redoes the auto contrast when a mask is pinned, since masked pixels do not count", async () => {
    const pinned = { current: { data: new Uint32Array([0, 1, 0, 2]), shape: [2, 2], name: "m" } };
    const state = { file: "a.h5", width: 2, height: 2, hasFrame: true, autoScale: true, histogram: [1] };
    const refreshDisplayContrast = vi.fn();
    const drawHistogram = vi.fn();
    const controller = createMaskCursorController({
      apiBase: "/api",
      state,
      elements: { maskToggle: document.createElement("input") },
      callbacks: { getPinnedMask: () => pinned.current, redraw: vi.fn() },
      core: {
        roiStats: { updateGlobalStats: vi.fn() },
        roiInteraction: { scheduleRoiUpdate: vi.fn() },
        fileSession: { refreshDisplayContrast },
        histogramRender: { drawHistogram },
      },
    });
    await controller.refreshPinnedMask();
    expect(refreshDisplayContrast).toHaveBeenCalledWith(true);
    expect(drawHistogram).toHaveBeenCalledWith([1]);

    // Levels set by hand stay as they are.
    refreshDisplayContrast.mockClear();
    state.autoScale = false;
    await controller.refreshPinnedMask();
    expect(refreshDisplayContrast).not.toHaveBeenCalled();
  });

  it("does not fetch a live detector's mask over a pinned one", async () => {
    const fetchMock = vi.fn();
    vi.stubGlobal("fetch", fetchMock);
    const simplonUrl = document.createElement("input");
    simplonUrl.value = "192.168.1.10";
    const pinned = { current: { data: new Uint32Array([1]), shape: [1, 1], name: "m" } };
    const { controller } = build({ width: 1, height: 1, autoload: {} }, pinned, { simplonUrl });
    await controller.fetchSimplonMask();
    expect(fetchMock).not.toHaveBeenCalled();
    // Unpinned, the same call does ask the detector.
    pinned.current = null;
    fetchMock.mockResolvedValue({ status: 204, ok: true });
    await controller.fetchSimplonMask();
    expect(fetchMock).toHaveBeenCalledTimes(1);
    vi.unstubAllGlobals();
  });
});
