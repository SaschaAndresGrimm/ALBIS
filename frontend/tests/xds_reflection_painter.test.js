import { describe, expect, it } from "vitest";

import {
  SPOT_HALF_PX,
  XDS_LABEL_ZOOM,
  XDS_MARKER_COLORS,
  markerHalf,
  paintXdsReflections,
} from "../modules/xds_reflection_painter.js";

const LABEL_COLORS = { labelBox: "box", labelHalo: "halo", labelText: "text" };

/** A context that records what was drawn, in order. */
function recorder() {
  const calls = [];
  const ctx = {
    globalAlpha: 1,
    font: "",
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
    fillRect(x, y, w, h) {
      calls.push({ op: "box", x, y, w, h, style: this.fillStyle });
    },
    measureText(text) {
      return { width: text.length * 6 };
    },
    strokeText() {},
    fillText(text) {
      calls.push({ op: "text", text });
    },
  };
  return { ctx, calls };
}

const item = (overrides) => ({ h: 1, k: 2, l: 3, x: 10, y: 20, away: 0, relative: 1, band: "strong", ...overrides });
const view = (zoom) => ({ scaleX: zoom, scaleY: zoom, offsetX: 0, offsetY: 0 });
const texts = (calls) => calls.filter((call) => call.op === "text").map((call) => call.text);

describe("paintXdsReflections", () => {
  it("centres the diamond on the reflection's pixel, as the other markers are", () => {
    const { ctx, calls } = recorder();
    paintXdsReflections(ctx, { items: [item()], view: view(2), width: 500, height: 500 });
    // The top corner sits above the centre of pixel (10, 20): (10.5, 20.5) * 2.
    expect(calls[0]).toMatchObject({ op: "moveTo", x: 21 });
    expect(calls[0].y).toBeLessThan(41);
  });

  it("encloses the spot when zoomed in, instead of drawing through its pixels", () => {
    // At 13x the diamond was 1.6 pixels either side and its outline crossed
    // the spot's brightest pixels; it reaches SPOT_HALF_PX now.
    expect(markerHalf(item(), 13)).toBeCloseTo(13 * SPOT_HALF_PX);
    expect(markerHalf(item(), 0.5)).toBeGreaterThanOrEqual(6);
  });

  it("colours by I/σ and draws a reflection the frame holds less of fainter, first", () => {
    const { ctx, calls } = recorder();
    paintXdsReflections(ctx, {
      items: [item({ band: "strong" }), item({ x: 50, band: "weak", away: 2, relative: 0.2 })],
      view: view(1),
      width: 500,
      height: 500,
    });
    const inks = calls.filter((call) => call.op === "stroke" && call.style !== XDS_MARKER_COLORS.halo);
    expect(inks.map((call) => call.style)).toEqual([XDS_MARKER_COLORS.weak, XDS_MARKER_COLORS.strong]);
    expect(inks[0].alpha).toBeLessThan(inks[1].alpha);
  });

  it("labels every marked reflection when zoomed in, faint ones too, with a true minus", () => {
    // A very strong reflection centred past the summed frames is faint by
    // its share and still the brightest spot on screen: it needs its hkl.
    const far = recorder();
    paintXdsReflections(far.ctx, { items: [item()], view: view(1), width: 500, height: 500, labelColors: LABEL_COLORS });
    expect(texts(far.calls)).toEqual([]);
    const near = recorder();
    paintXdsReflections(near.ctx, {
      items: [item({ h: 12, k: 4, l: -26 }), item({ x: 60, h: 7, away: 3, share: 0.1, relative: 0.15 })],
      view: view(XDS_LABEL_ZOOM),
      width: 5000,
      height: 5000,
      labelColors: LABEL_COLORS,
    });
    expect(texts(near.calls).sort()).toEqual(["12\u20024\u2002\u221226", "7\u20022\u20023"]);
    expect(near.calls.some((call) => call.op === "box" && call.style === "box")).toBe(true);
  });

  it("labels the reflection under the pointer at any zoom, unless labels are off", () => {
    const hovered = item({ h: 3 });
    const shown = recorder();
    paintXdsReflections(shown.ctx, { items: [hovered], hovered, view: view(1), width: 500, height: 500, labelColors: LABEL_COLORS });
    expect(texts(shown.calls)).toEqual(["3\u20022\u20023"]);
    const off = recorder();
    paintXdsReflections(off.ctx, {
      items: [hovered],
      hovered,
      labelMode: "off",
      view: view(XDS_LABEL_ZOOM),
      width: 5000,
      height: 5000,
      labelColors: LABEL_COLORS,
    });
    expect(texts(off.calls)).toEqual([]);
  });

  it("labels at any zoom with All", () => {
    const { ctx, calls } = recorder();
    paintXdsReflections(ctx, { items: [item()], labelMode: "all", view: view(1), width: 500, height: 500, labelColors: LABEL_COLORS });
    expect(texts(calls)).toHaveLength(1);
  });

  it("leaves out a label with no room, the strong reflection's placed first", () => {
    const { ctx, calls } = recorder();
    paintXdsReflections(ctx, {
      items: [item({ band: "weak", h: 7 }), item({ band: "weak", h: 8 }), item({ band: "weak", h: 9 }), item({ band: "strong", h: 1 })],
      view: view(XDS_LABEL_ZOOM),
      width: 5000,
      height: 5000,
      labelColors: LABEL_COLORS,
    });
    // Three places beside one diamond; four labels want them.
    expect(texts(calls)).toHaveLength(3);
    expect(texts(calls)[0].startsWith("1")).toBe(true);
  });

  it("marks the reflection Find hkl went to, or a click pinned", () => {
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
