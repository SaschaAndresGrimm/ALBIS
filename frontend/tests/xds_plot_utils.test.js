import { describe, expect, it } from "vitest";

import {
  frameDomain,
  frameRange,
  frameToPx,
  plotLayout,
  pxToFrame,
  seriesCsvRows,
  visibleValueRange,
} from "../modules/xds_plot_utils.js";

const points = [
  { frame: 0, value: 1 },
  { frame: 1, value: 5 },
  { frame: 2, value: 2 },
  { frame: 3, value: 100 },
];

describe("xds plot arithmetic", () => {
  it("maps frames to pixels and back across the data area", () => {
    const layout = plotLayout(300, 120);
    const range = { min: 0, max: 100 };
    expect(frameToPx(0, layout, range)).toBe(layout.padL);
    expect(frameToPx(100, layout, range)).toBe(300 - layout.padR);
    expect(pxToFrame(frameToPx(42, layout, range), layout, range)).toBe(42);
    expect(pxToFrame(-50, layout, range)).toBe(0);
  });

  it("makes room on the right for a second axis", () => {
    expect(plotLayout(300, 120, { dual: true }).padR).toBeGreaterThan(plotLayout(300, 120).padR);
  });

  it("shows all frames until zoomed, and keeps a zoom inside them", () => {
    const domain = frameDomain(points, 3600);
    expect(domain).toEqual({ min: 0, max: 3599 });
    expect(frameRange(null, domain)).toEqual(domain);
    expect(frameRange({ min: -10, max: 50 }, domain)).toEqual({ min: 0, max: 50 });
  });

  it("fits the value axis to the frames on screen", () => {
    const zoomed = visibleValueRange(points, { min: 0, max: 2 });
    expect(zoomed.max).toBeLessThan(10);
    expect(visibleValueRange(points, { min: 0, max: 3 }).max).toBeGreaterThan(99);
  });

  it("counts a block that reaches into the frames on screen", () => {
    const blocks = [
      { frame: 0, value: 0.3 },
      { frame: 49, value: 0.3 },
      { frame: 50, value: 0.9 },
      { frame: 99, value: 0.9 },
    ];
    const range = visibleValueRange(blocks, { min: 60, max: 70 }, { step: true });
    expect(range.min).toBeLessThan(0.9);
    expect(range.max).toBeGreaterThan(0.9);
    expect(range.min).toBeGreaterThan(0.3);
  });

  it("writes CSV rows with frames as ALBIS counts them, from 1", () => {
    expect(seriesCsvRows({ points: points.slice(0, 2) })).toEqual([
      [1, 1],
      [2, 5],
    ]);
    expect(seriesCsvRows({ points: points.slice(0, 1) }, { points: [{ frame: 1, value: 7 }] })).toEqual([
      [1, 1, ""],
      [2, "", 7],
    ]);
  });
});
