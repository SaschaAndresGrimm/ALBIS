import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("../modules/i18n.js", () => ({
  t: (key, vars) => (vars ? `${key} ${JSON.stringify(vars)}` : key),
  applyI18nToDom: () => {},
  getLanguage: () => "en",
}));

const renderer = vi.hoisted(() => ({ current: null }));
vi.mock("../modules/roi_surface_renderer.js", () => ({
  createSurfaceRenderer: () => renderer.current,
}));

const toast = vi.hoisted(() => ({ notifyWarning: vi.fn() }));
vi.mock("../modules/toast.js", () => toast);

import { createRoiSurfaceController } from "../modules/roi_surface_controller.js";

function fakeRenderer() {
  return { setGeometry: vi.fn(), setColors: vi.fn(), draw: vi.fn() };
}

/** A stand-in for surface_window_link.js: opens when told, records what it was sent. */
function fakeLink() {
  const link = { opened: false, ready: false, scenes: [], hooks: null };
  link.open = vi.fn(() => {
    link.opened = true;
    return true;
  });
  link.close = vi.fn(() => {
    link.opened = false;
    link.ready = false;
    link.hooks.onChange(false);
  });
  link.isOpen = () => link.ready;
  link.sendScene = vi.fn((scene) => link.scenes.push(scene));
  // The window loaded and said so.
  link.becomeReady = () => {
    link.ready = true;
    link.hooks.onChange(true);
    link.hooks.onReady();
  };
  link.windowClosed = () => {
    link.ready = false;
    link.hooks.onChange(false);
  };
  return link;
}

function setup({ roi = {}, frame = {}, link = null } = {}) {
  document.body.innerHTML = `<div class="roi-plots"><div id="hist"></div></div>`;
  const anchor = document.getElementById("hist");
  const width = 8;
  const height = 6;
  const state = {
    hasFrame: true,
    dataRaw: new Float64Array(width * height).map((_, i) => i),
    width,
    height,
    colormap: "gray",
    maskEnabled: false,
    maskAvailable: false,
    ...frame,
  };
  const roiState = { enabled: true, mode: "box", active: true, start: { x: 1, y: 1 }, end: { x: 4, y: 3 }, ...roi };
  const callbacks = {
    buildPalette: () => new Uint8Array(256 * 4).fill(200),
    getPaletteColorCount: () => 256,
    mapValueToNorm: vi.fn(() => 0.5),
    getActiveSaturationMax: () => Number.NaN,
    isSaturatedValue: () => false,
    formatStat: (value) => `v${value}`,
    showTooltip: vi.fn(),
    hideTooltip: vi.fn(),
    exportPng: vi.fn(),
  };
  const createWindowLink = (hooks) => {
    if (link) link.hooks = hooks;
    return link;
  };
  const controller = createRoiSurfaceController({ state, roiState, elements: { anchor }, callbacks, createWindowLink });
  return { controller, state, roiState, callbacks, card: controller.card };
}

const flush = () => new Promise((resolve) => setTimeout(resolve, 0));

describe("ROI 3D view", () => {
  beforeEach(() => {
    localStorage.clear();
    renderer.current = fakeRenderer();
    vi.stubGlobal("requestAnimationFrame", (cb) => setTimeout(cb, 0));
  });
  afterEach(() => vi.unstubAllGlobals());

  it("is a card above the histogram's, shown for a box ROI only, folded until switched on", () => {
    const { controller, roiState, card } = setup();
    expect(card.nextElementSibling?.id).toBe("hist");
    controller.update();
    expect(card.classList.contains("is-hidden")).toBe(false);
    expect(card.classList.contains("is-collapsed")).toBe(true);
    roiState.mode = "line";
    controller.update();
    expect(card.classList.contains("is-hidden")).toBe(true);
  });

  it("measures nothing while folded", () => {
    const { controller } = setup();
    controller.update();
    expect(controller.grid).toBeNull();
  });

  it("switched on, draws the box's pixels and remembers that it is on", async () => {
    const { controller, card } = setup();
    const toggle = card.querySelector("[data-surface-toggle]");
    toggle.checked = true;
    toggle.dispatchEvent(new Event("change"));
    await flush();
    expect(controller.grid).toMatchObject({ cols: 4, rows: 3, step: 1, min: 9, max: 28 });
    expect(renderer.current.setGeometry).toHaveBeenCalledTimes(1);
    expect(renderer.current.draw).toHaveBeenLastCalledWith(expect.objectContaining({ wire: false, grid: true }));
    expect(JSON.parse(localStorage.getItem("albis.roiSurface")).open).toBe(true);
    expect(card.querySelector("canvas")._roiPlotMeta).toBeTruthy();
  });

  it("draws the wire mesh, and the log heights as a new mesh", async () => {
    localStorage.setItem("albis.roiSurface", JSON.stringify({ open: true }));
    const { controller, card } = setup();
    controller.update();
    await flush();
    const wire = card.querySelector("[data-surface-wire]");
    wire.checked = true;
    wire.dispatchEvent(new Event("change"));
    await flush();
    expect(renderer.current.draw).toHaveBeenLastCalledWith(expect.objectContaining({ wire: true }));
    expect(renderer.current.setGeometry).toHaveBeenCalledTimes(1);
    const log = card.querySelector("[data-surface-log]");
    log.checked = true;
    log.dispatchEvent(new Event("change"));
    await flush();
    expect(renderer.current.setGeometry).toHaveBeenCalledTimes(2);
  });

  it("recolours for a new contrast without measuring again", async () => {
    localStorage.setItem("albis.roiSurface", JSON.stringify({ open: true }));
    const { controller, callbacks } = setup();
    controller.update();
    await flush();
    const grid = controller.grid;
    callbacks.mapValueToNorm.mockClear();
    controller.refresh();
    await flush();
    expect(controller.grid).toBe(grid);
    expect(callbacks.mapValueToNorm).toHaveBeenCalled();
    expect(renderer.current.setColors).toHaveBeenCalledTimes(2);
    expect(renderer.current.setGeometry).toHaveBeenCalledTimes(1);
  });

  it("measures again for a new frame", async () => {
    localStorage.setItem("albis.roiSurface", JSON.stringify({ open: true }));
    const { controller, state } = setup();
    controller.update();
    const first = controller.grid;
    state.dataRaw = new Float64Array(state.width * state.height).fill(2);
    controller.update();
    expect(controller.grid).not.toBe(first);
    expect(controller.grid.max).toBe(2);
  });

  it("applies the pixel mask as the image does: only while it is on", () => {
    localStorage.setItem("albis.roiSurface", JSON.stringify({ open: true }));
    const maskRaw = new Uint32Array(48);
    maskRaw[1 * 8 + 1] = 1;
    const { controller, state } = setup({ frame: { maskRaw, maskShape: [6, 8], maskAvailable: true, maskEnabled: true } });
    controller.update();
    expect(controller.grid.kinds[0]).toBe(1);
    state.maskEnabled = false;
    controller.update();
    expect(controller.grid.kinds[0]).toBe(0);
  });

  it("says what to do when there is no box, or it is too small", async () => {
    localStorage.setItem("albis.roiSurface", JSON.stringify({ open: true }));
    const { controller, roiState, card } = setup({ roi: { active: false } });
    const message = card.querySelector(".roi-surface-message");
    controller.update();
    await flush();
    expect(message.textContent).toBe("roi.surface.draw_box");
    expect(message.parentElement.classList.contains("has-message")).toBe(true);
    roiState.active = true;
    roiState.end = { x: 1, y: 5 };
    controller.update();
    await flush();
    expect(message.textContent).toBe("roi.surface.too_small");
    expect(renderer.current.draw).toHaveBeenLastCalledWith(expect.objectContaining({ empty: true }));
  });

  it("says so where the browser has no WebGL2", async () => {
    renderer.current = null;
    localStorage.setItem("albis.roiSurface", JSON.stringify({ open: true }));
    const { controller, card } = setup();
    controller.update();
    await flush();
    expect(card.querySelector(".roi-surface-message").textContent).toBe("roi.surface.no_webgl");
  });

  it("says when a large box is shown in blocks", async () => {
    localStorage.setItem("albis.roiSurface", JSON.stringify({ open: true }));
    const width = 600;
    const height = 20;
    const { controller, card } = setup({
      frame: { width, height, dataRaw: new Uint16Array(width * height) },
      roi: { start: { x: 0, y: 0 }, end: { x: width - 1, y: height - 1 } },
    });
    controller.update();
    await flush();
    expect(controller.grid.step).toBe(3);
    expect(card.querySelector(".roi-surface-note").textContent).toBe('roi.surface.blocks {"size":3}');
    // Too many cells for grid lines over the surface.
    expect(renderer.current.draw).toHaveBeenLastCalledWith(expect.objectContaining({ grid: false }));
  });

  it("turns with the arrow keys, which then do not reach the frame stepping", async () => {
    localStorage.setItem("albis.roiSurface", JSON.stringify({ open: true }));
    const { controller, card } = setup();
    controller.update();
    await flush();
    const canvas = card.querySelector("canvas");
    const before = controller.camera.yaw;
    const onWindow = vi.fn();
    window.addEventListener("keydown", onWindow);
    canvas.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowLeft", bubbles: true, cancelable: true }));
    window.removeEventListener("keydown", onWindow);
    expect(controller.camera.yaw).toBeGreaterThan(before);
    expect(onWindow).not.toHaveBeenCalled();
    canvas.dispatchEvent(new KeyboardEvent("keydown", { key: "r", bubbles: true }));
    expect(controller.camera.yaw).toBe(before);
  });

  it("exports through the ROI plots' PNG export", () => {
    const { card, callbacks } = setup();
    card.querySelector("[data-surface-png]").click();
    expect(callbacks.exportPng).toHaveBeenCalled();
  });

  describe("in its own window", () => {
    async function popOut() {
      localStorage.setItem("albis.roiSurface", JSON.stringify({ open: true }));
      const link = fakeLink();
      const ctx = setup({ link });
      ctx.controller.update();
      await flush();
      ctx.card.querySelector("[data-surface-window]").click();
      link.becomeReady();
      return { ...ctx, link };
    }

    it("sends the window the box's grid and colours, with what it was measured on", async () => {
      const { link, controller, card } = await popOut();
      expect(link.open).toHaveBeenCalled();
      expect(controller.inWindow).toBe(true);
      const scene = link.scenes.at(-1);
      expect(scene.grid).toBe(controller.grid);
      expect(scene.colors).toHaveLength(4 * 3 * 4);
      expect(scene.filename).toMatch(/_3d_view\.png$/);
      expect(scene.language).toBe("en");
      // The card folds to the line that says where the view went.
      expect(card.classList.contains("is-in-window")).toBe(true);
      expect(card.classList.contains("is-collapsed")).toBe(false);
    });

    it("stops drawing on the card while the window shows it", async () => {
      const { controller, roiState } = await popOut();
      renderer.current.draw.mockClear();
      roiState.end = { x: 5, y: 4 };
      controller.update();
      await flush();
      expect(renderer.current.draw).not.toHaveBeenCalled();
    });

    it("sends again when the box moves or the contrast changes, and not when nothing did", async () => {
      const { link, controller, roiState } = await popOut();
      const count = link.scenes.length;
      controller.update();
      expect(link.scenes).toHaveLength(count);
      roiState.end = { x: 5, y: 4 };
      controller.update();
      expect(link.scenes).toHaveLength(count + 1);
      controller.refresh();
      expect(link.scenes).toHaveLength(count + 2);
    });

    it("keeps measuring for the window while the card is folded", async () => {
      localStorage.setItem("albis.roiSurface", JSON.stringify({ open: false }));
      const link = fakeLink();
      const { controller } = setup({ link });
      controller.openWindow();
      link.becomeReady();
      expect(controller.grid).toBeTruthy();
      expect(link.scenes.at(-1).grid).toBe(controller.grid);
    });

    it("tells the window to show nothing when the ROI is no longer a box", async () => {
      const { link, controller, roiState, card } = await popOut();
      roiState.mode = "line";
      controller.update();
      expect(link.scenes.at(-1).grid).toBeNull();
      expect(card.classList.contains("is-hidden")).toBe(true);
    });

    it("comes back to the card when the window closes, with the window's options", async () => {
      const { link, controller, card } = await popOut();
      localStorage.setItem("albis.roiSurface", JSON.stringify({ open: true, wire: true }));
      link.windowClosed();
      await flush();
      expect(controller.inWindow).toBe(false);
      expect(card.classList.contains("is-in-window")).toBe(false);
      expect(card.querySelector("[data-surface-wire]").checked).toBe(true);
      expect(renderer.current.draw).toHaveBeenLastCalledWith(expect.objectContaining({ wire: true }));
    });

    it("closes the window from the card: Bring back, or the card switched off", async () => {
      const first = await popOut();
      first.card.querySelector("[data-surface-back]").click();
      expect(first.link.close).toHaveBeenCalled();
      expect(first.controller.inWindow).toBe(false);

      const second = await popOut();
      const toggle = second.card.querySelector("[data-surface-toggle]");
      toggle.checked = false;
      toggle.dispatchEvent(new Event("change"));
      expect(second.link.close).toHaveBeenCalled();
      expect(second.card.classList.contains("is-collapsed")).toBe(true);
    });

    it("says so when the browser blocks the window", async () => {
      const link = fakeLink();
      link.open = vi.fn(() => false);
      const { controller } = setup({ link });
      controller.openWindow();
      expect(toast.notifyWarning).toHaveBeenCalledWith("roi.surface.window_blocked");
    });
  });
});
