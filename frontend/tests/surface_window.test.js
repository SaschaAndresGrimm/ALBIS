import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import fs from "node:fs";
import path from "node:path";

const i18n = vi.hoisted(() => ({ language: "en" }));
vi.mock("../modules/i18n.js", () => ({
  t: (key, vars) => (vars ? `${key} ${JSON.stringify(vars)}` : key),
  applyI18nToDom: () => {},
  initializeI18n: async () => {},
  getLanguage: () => i18n.language,
  setLanguage: vi.fn((language) => (i18n.language = language)),
}));

const renderer = vi.hoisted(() => ({ current: null }));
vi.mock("../modules/roi_surface_renderer.js", () => ({
  createSurfaceRenderer: () => renderer.current,
}));

import { setLanguage } from "../modules/i18n.js";
import { startSurfaceWindow } from "../modules/surface_window.js";

/** The page's markup, from surface.html itself. */
function loadPage() {
  const html = fs.readFileSync(path.join(process.cwd(), "frontend", "surface.html"), "utf8");
  const doc = new DOMParser().parseFromString(html, "text/html");
  doc.querySelectorAll("script").forEach((script) => script.remove());
  document.body.innerHTML = doc.body.innerHTML;
}

function grid() {
  return {
    cols: 3,
    rows: 2,
    step: 1,
    left: 0,
    top: 0,
    width: 3,
    height: 2,
    values: new Float64Array([1, 2, 3, 4, 5, 6]),
    kinds: new Uint8Array(6),
    min: 1,
    max: 6,
  };
}

async function start(search = "?id=w1") {
  const channel = { posted: [], onmessage: null, postMessage: (data) => channel.posted.push(data) };
  const listeners = {};
  const windowObj = {
    location: { search },
    devicePixelRatio: 1,
    getComputedStyle: (el) => window.getComputedStyle(el),
    addEventListener: (type, fn) => (listeners[type] = fn),
  };
  const page = await startSurfaceWindow({ windowObj, createChannel: () => channel });
  const receive = (data) => channel.onmessage?.({ data });
  return { page, channel, listeners, receive };
}

const flush = () => new Promise((resolve) => setTimeout(resolve, 0));

describe("the 3D view's own window", () => {
  beforeEach(() => {
    localStorage.clear();
    i18n.language = "en";
    renderer.current = { setGeometry: vi.fn(), setColors: vi.fn(), draw: vi.fn() };
    vi.stubGlobal("requestAnimationFrame", (cb) => setTimeout(cb, 0));
    loadPage();
  });
  afterEach(() => vi.unstubAllGlobals());

  it("tells the main window it is ready, and waits for it", async () => {
    const { channel } = await start();
    await flush();
    expect(channel.posted).toEqual([{ type: "ready", id: "w1" }]);
    expect(document.querySelector(".roi-surface-message").textContent).toBe("roi.surface.window_waiting");
  });

  it("draws what the main window sends, titled with what it was measured on", async () => {
    const { receive } = await start();
    receive({
      type: "scene",
      id: "w1",
      scene: { grid: grid(), colors: new Uint8Array(24), caption: "x.h5 · frame 3", filename: "x_3d_view.png", language: "en" },
    });
    await flush();
    expect(renderer.current.setGeometry).toHaveBeenCalled();
    expect(renderer.current.draw).toHaveBeenLastCalledWith(expect.objectContaining({ wire: false }));
    expect(document.title).toBe("analysis.roi.plot.surface · x.h5 · frame 3");
    expect(document.querySelector("[data-surface-caption]").textContent).toBe("x.h5 · frame 3");
  });

  it("ignores messages for another 3D window", async () => {
    const { receive } = await start();
    receive({ type: "scene", id: "w2", scene: { grid: grid(), colors: new Uint8Array(24) } });
    await flush();
    expect(renderer.current.setGeometry).not.toHaveBeenCalled();
  });

  it("follows the main window's language", async () => {
    const { receive } = await start();
    receive({ type: "scene", id: "w1", scene: { language: "de" } });
    expect(setLanguage).toHaveBeenCalledWith("de", expect.objectContaining({ persist: false }));
  });

  it("says so when the main window has gone", async () => {
    const { receive } = await start();
    receive({ type: "scene", id: "w1", scene: { grid: grid(), colors: new Uint8Array(24) } });
    receive({ type: "detached", id: "w1" });
    await flush();
    expect(document.querySelector(".roi-surface-message").textContent).toBe("roi.surface.window_detached");
  });

  it("tells the main window when it closes", async () => {
    const { channel, listeners } = await start();
    listeners.pagehide();
    expect(channel.posted.at(-1)).toEqual({ type: "closed", id: "w1" });
  });

  it("stores Wire mesh and Log height where the card reads them, keeping the card's own state", async () => {
    localStorage.setItem("albis.roiSurface", JSON.stringify({ open: true, log: true }));
    await start();
    const wire = document.querySelector("[data-surface-wire]");
    expect(document.querySelector("[data-surface-log]").checked).toBe(true);
    wire.checked = true;
    wire.dispatchEvent(new Event("change"));
    expect(JSON.parse(localStorage.getItem("albis.roiSurface"))).toEqual({ open: true, wire: true, log: true });
  });

  it("opened by hand, without an id, says where to open it from", async () => {
    const { channel } = await start("");
    await flush();
    expect(channel.posted).toEqual([]);
    expect(document.querySelector(".roi-surface-message").textContent).toBe("roi.surface.window_no_link");
  });
});
