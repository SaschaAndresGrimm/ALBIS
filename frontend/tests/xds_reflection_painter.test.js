import { describe, expect, it } from "vitest";

import { XDS_LABEL_ZOOM, XDS_MARKER_COLORS, paintXdsReflections } from "../modules/xds_reflection_painter.js";

/** A context that records what was drawn, in order. */
function recorder() {
  const calls = [];
  const ctx = {
    globalAlpha: 1,
    save() {},
    restore() {},
    setLineDash() {},
    beginPath() {},
    closePath() {},
    lineTo() {},
    moveTo(x, y) {
      calls.push({ op: "moveTo", x, y });
    },
    stroke() {
      calls.push({ op: "stroke", style: this.strokeStyle, alpha: this.globalAlpha });
    },
    strokeText() {},
    fillText(text) {
      calls.push({ op: "text", text });
    },
  };
  return { ctx, calls };
}

const item = (overrides) => ({ h: 1, k: 2, l: 3, x: 10, y: 20, away: 0, band: "strong", ...overrides });
const view = (zoom) => ({ scaleX: zoom, scaleY: zoom, offsetX: 0, offsetY: 0 });

describe("paintXdsReflections", () => {
  it("centres the diamond on the reflection's pixel, as the other markers are", () => {
    const { ctx, calls } = recorder();
    paintXdsReflections(ctx, { items: [item()], view: view(2), width: 500, height: 500 });
    // The top corner sits above the centre of pixel (10, 20): (10.5, 20.5) * 2.
    expect(calls[0]).toMatchObject({ op: "moveTo", x: 21 });
    expect(calls[0].y).toBeLessThan(41);
  });

  it("colours by I/σ and draws a neighbouring frame's fainter, under the frame's own", () => {
    const { ctx, calls } = recorder();
    paintXdsReflections(ctx, {
      items: [item({ band: "strong" }), item({ x: 50, band: "weak", away: 2 })],
      view: view(1),
      width: 500,
      height: 500,
    });
    const inks = calls.filter((call) => call.op === "stroke" && call.style !== XDS_MARKER_COLORS.halo);
    expect(inks.map((call) => call.style)).toEqual([XDS_MARKER_COLORS.weak, XDS_MARKER_COLORS.strong]);
    expect(inks[0].alpha).toBeLessThan(inks[1].alpha);
  });

  it("writes the hkl only when zoomed in", () => {
    const far = recorder();
    paintXdsReflections(far.ctx, { items: [item()], view: view(1), width: 500, height: 500 });
    expect(far.calls.some((call) => call.op === "text")).toBe(false);
    const near = recorder();
    paintXdsReflections(near.ctx, { items: [item()], view: view(XDS_LABEL_ZOOM), width: 5000, height: 5000 });
    expect(near.calls.filter((call) => call.op === "text").map((call) => call.text)).toEqual(["1 2 3"]);
  });

  it("marks the reflection Find hkl went to", () => {
    const { ctx, calls } = recorder();
    paintXdsReflections(ctx, { items: [item()], found: { h: 1, k: 2, l: 3 }, view: view(1), width: 500, height: 500 });
    expect(calls.some((call) => call.op === "stroke" && call.style === XDS_MARKER_COLORS.found)).toBe(true);
  });

  it("skips what is off the canvas", () => {
    const { ctx, calls } = recorder();
    paintXdsReflections(ctx, { items: [item({ x: 900 })], view: view(1), width: 100, height: 100 });
    expect(calls).toEqual([]);
  });
});
