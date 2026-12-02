import { describe, expect, it } from "vitest";

import {
  isSurfaceWindowId,
  normalizeSurfaceGrid,
  normalizeSurfaceScene,
  readSurfaceWindowId,
  readSurfaceWindowMessage,
  surfaceWindowUrl,
} from "../modules/surface_window_utils.js";

function grid(cols = 3, rows = 2) {
  return {
    cols,
    rows,
    step: 1,
    left: 4,
    top: 5,
    width: cols,
    height: rows,
    values: new Float64Array(cols * rows).fill(2),
    kinds: new Uint8Array(cols * rows),
    min: 2,
    max: 2,
  };
}

describe("3D window messages", () => {
  it("carries the window's id in its address, and reads back only a valid one", () => {
    expect(surfaceWindowUrl("abc-1")).toBe("surface.html?id=abc-1");
    expect(readSurfaceWindowId("?id=abc-1")).toBe("abc-1");
    expect(readSurfaceWindowId("?id=../x")).toBe("");
    expect(readSurfaceWindowId("")).toBe("");
    expect(isSurfaceWindowId("a".repeat(65))).toBe(false);
  });

  it("keeps a grid whose arrays fit its size", () => {
    expect(normalizeSurfaceGrid(grid())).toMatchObject({ cols: 3, rows: 2, left: 4 });
  });

  it("drops a grid whose arrays are too short, or not typed arrays", () => {
    expect(normalizeSurfaceGrid({ ...grid(), values: new Float64Array(5) })).toBeNull();
    expect(normalizeSurfaceGrid({ ...grid(), kinds: [0, 0, 0, 0, 0, 0] })).toBeNull();
    expect(normalizeSurfaceGrid({ ...grid(), cols: 2.5 })).toBeNull();
    expect(normalizeSurfaceGrid({ ...grid(), min: 3, max: 1 })).toBeNull();
    expect(normalizeSurfaceGrid(null)).toBeNull();
  });

  it("takes grid and colours together or neither", () => {
    const g = grid();
    const ok = normalizeSurfaceScene({ grid: g, colors: new Uint8Array(24), pixelAspect: 2, caption: "f.h5" });
    expect(ok.grid).toBeTruthy();
    expect(ok.colors).toHaveLength(24);
    expect(ok).toMatchObject({ pixelAspect: 2, caption: "f.h5", filename: "" });
    const short = normalizeSurfaceScene({ grid: g, colors: new Uint8Array(4) });
    expect(short.grid).toBeNull();
    expect(short.colors).toBeNull();
    expect(normalizeSurfaceScene({ pixelAspect: -1 }).pixelAspect).toBe(1);
  });

  it("reads only the messages for this window", () => {
    expect(readSurfaceWindowMessage({ type: "ready", id: "a" }, "a")).toEqual({ type: "ready" });
    expect(readSurfaceWindowMessage({ type: "ready", id: "b" }, "a")).toBeNull();
    expect(readSurfaceWindowMessage({ type: "other", id: "a" }, "a")).toBeNull();
    expect(readSurfaceWindowMessage({ type: "ready", id: "" }, "")).toBeNull();
    const scene = readSurfaceWindowMessage({ type: "scene", id: "a", scene: { grid: grid(), colors: new Uint8Array(24) } }, "a");
    expect(scene.scene.grid.cols).toBe(3);
  });
});
