import { describe, expect, it, vi } from "vitest";

import { createXdsFramePlot, XDS_PLOT_HEIGHT_KEY } from "../modules/xds_frame_plot.js";

const THEME = new Proxy({}, { get: () => "#000" });

/** A canvas 300 x 120 at the page's top left, with a 2D context that draws nothing. */
function setup() {
  document.body.innerHTML = `
    <div id="card"><canvas id="plot"></canvas><div id="tip"></div><button id="back" class="is-hidden"></button><div id="handle"></div></div>`;
  const canvas = document.getElementById("plot");
  Object.defineProperty(canvas, "clientWidth", { value: 300 });
  Object.defineProperty(canvas, "clientHeight", { value: 120 });
  canvas.getBoundingClientRect = () => ({ left: 0, top: 0, width: 300, height: 120 });
  const noop = () => {};
  canvas.getContext = () =>
    new Proxy({ measureText: (text) => ({ width: text.length * 5 }) }, { get: (target, key) => (key in target ? target[key] : noop), set: () => true });
  canvas.setPointerCapture = noop;
  const onPickFrame = vi.fn();
  const plot = createXdsFramePlot({
    container: document.getElementById("card"),
    canvas,
    tooltip: document.getElementById("tip"),
    backButton: document.getElementById("back"),
    resizeHandle: document.getElementById("handle"),
    theme: THEME,
    onPickFrame,
  });
  const points = Array.from({ length: 101 }, (_, frame) => ({ frame, value: Math.sin(frame / 10) }));
  plot.setData({ first: { key: "scale", label: "Scale", points, step: false }, frameCount: 101 });
  plot.setShown({ first: 0, last: 0 });
  return { plot, canvas, onPickFrame, back: document.getElementById("back"), tip: document.getElementById("tip") };
}

const pointer = (type, x, extra = {}) => new MouseEvent(type, { clientX: x, clientY: 60, button: 0, bubbles: true, ...extra });

describe("the XDS per-image plot", () => {
  it("goes to the frame clicked", () => {
    const { canvas, onPickFrame } = setup();
    canvas.dispatchEvent(pointer("pointerdown", 150));
    canvas.dispatchEvent(pointer("pointerup", 151));
    expect(onPickFrame).toHaveBeenCalledTimes(1);
    const frame = onPickFrame.mock.calls[0][0];
    expect(frame).toBeGreaterThan(30);
    expect(frame).toBeLessThan(70);
  });

  it("pans on a drag instead of jumping, and can go back", () => {
    const { plot, canvas, onPickFrame, back } = setup();
    canvas.dispatchEvent(new WheelEvent("wheel", { clientX: 150, clientY: 60, deltaY: -400, bubbles: true, cancelable: true }));
    const zoomed = plot.getRange();
    expect(zoomed.max - zoomed.min).toBeLessThan(100);
    expect(back.classList.contains("is-hidden")).toBe(false);
    canvas.dispatchEvent(pointer("pointerdown", 150));
    canvas.dispatchEvent(pointer("pointermove", 200));
    canvas.dispatchEvent(pointer("pointerup", 200));
    expect(onPickFrame).not.toHaveBeenCalled();
    expect(plot.getRange().min).toBeLessThan(zoomed.min);
    back.click();
    back.click();
    expect(plot.getRange()).toEqual({ min: 0, max: 100 });
  });

  it("shows all frames again on a double-click", () => {
    const { plot, canvas } = setup();
    canvas.dispatchEvent(new WheelEvent("wheel", { clientX: 150, clientY: 60, deltaY: -400, bubbles: true, cancelable: true }));
    canvas.dispatchEvent(new MouseEvent("dblclick", { bubbles: true }));
    expect(plot.getRange()).toEqual({ min: 0, max: 100 });
  });

  it("names the frame and the value under the pointer", () => {
    const { canvas, tip } = setup();
    canvas.dispatchEvent(pointer("pointermove", 150));
    expect(tip.classList.contains("is-visible")).toBe(true);
    expect(tip.textContent).toMatch(/^\d+ · Scale /);
  });

  it("remembers the height it was dragged to", () => {
    localStorage.clear();
    setup();
    const card = document.getElementById("card");
    card.getBoundingClientRect = () => ({ height: 150 });
    document.getElementById("handle").dispatchEvent(new MouseEvent("pointerdown", { button: 0, clientY: 100, bubbles: true }));
    card.getBoundingClientRect = () => ({ height: 210 });
    document.dispatchEvent(new MouseEvent("pointermove", { clientY: 160 }));
    document.dispatchEvent(new MouseEvent("pointerup", {}));
    expect(card.style.height).toBe("210px");
    expect(localStorage.getItem(XDS_PLOT_HEIGHT_KEY)).toBe("210");
  });
});
