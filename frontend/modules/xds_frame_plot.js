/**
 * The XDS Results section's plot of one value per image -- scale, strong
 * reflections, mosaicity, ... -- against the frame, with the frame on screen
 * marked, so a drop in scale or a jump in mosaicity can be found and looked
 * at. A click or a drag on the plot goes to that frame; the arrow keys step
 * through it when the plot has focus.
 *
 * A self-contained widget, like mask_legend.js: it owns its canvas and its
 * listeners, and reports a chosen frame through `onPickFrame`. Values per
 * block of images (mosaicity, distance ...) are drawn as steps. Frames XDS
 * could not read are ticked along the bottom in the plot's highlight colour.
 * Colours come from PLOT_THEME, so the plot follows the theme.
 */

import { canvasFont } from "./canvas_fonts.js";
import { pickLinearTicks } from "./plot_tick_utils.js";
import { valueAtFrame, valueRange } from "./xds_run_utils.js";

const PAD = { left: 46, right: 10, top: 8, bottom: 20 };

export function createXdsFramePlot({ canvas, theme, onPickFrame = () => {}, describe = () => "" }) {
  let points = [];
  let step = false;
  let failed = [];
  let frameCount = 1;
  let current = 0;
  let hoverFrame = null;

  function size() {
    const ratio = globalThis.devicePixelRatio || 1;
    const width = Math.max(120, Math.round(canvas.clientWidth || 300));
    const height = Math.max(80, Math.round(canvas.clientHeight || 120));
    if (canvas.width !== Math.round(width * ratio) || canvas.height !== Math.round(height * ratio)) {
      canvas.width = Math.round(width * ratio);
      canvas.height = Math.round(height * ratio);
    }
    return { width, height, ratio };
  }

  function frameSpan() {
    const last = points.length ? points[points.length - 1].frame : 0;
    return { min: 0, max: Math.max(1, frameCount - 1, last) };
  }

  function xOf(frame, width, span) {
    return PAD.left + ((frame - span.min) / (span.max - span.min || 1)) * (width - PAD.left - PAD.right);
  }

  function frameAt(clientX) {
    const rect = canvas.getBoundingClientRect();
    const width = rect.width || canvas.clientWidth || 300;
    const span = frameSpan();
    const fraction = (clientX - rect.left - PAD.left) / Math.max(1, width - PAD.left - PAD.right);
    const frame = Math.round(span.min + fraction * (span.max - span.min));
    return Math.min(span.max, Math.max(span.min, frame));
  }

  function draw() {
    const ctx = canvas.getContext?.("2d");
    if (!ctx) return;
    const { width, height, ratio } = size();
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
    ctx.clearRect(0, 0, width, height);
    ctx.fillStyle = theme.bg;
    ctx.fillRect(0, 0, width, height);
    const plotTop = PAD.top;
    const plotBottom = height - PAD.bottom;
    ctx.strokeStyle = theme.frame;
    ctx.lineWidth = 1;
    ctx.strokeRect(PAD.left + 0.5, plotTop + 0.5, width - PAD.left - PAD.right - 1, plotBottom - plotTop - 1);
    if (!points.length) return;

    const span = frameSpan();
    const range = valueRange(points);
    const yOf = (value) => plotBottom - ((value - range.min) / (range.max - range.min)) * (plotBottom - plotTop);
    ctx.font = canvasFont(10);
    const measure = (label) => ctx.measureText(label).width;

    const yTicks = pickLinearTicks({ min: range.min, max: range.max, lengthPx: plotBottom - plotTop, minGapPx: 14 });
    ctx.fillStyle = theme.text;
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
    yTicks.values.forEach((value, index) => {
      const y = yOf(value);
      ctx.strokeStyle = theme.grid;
      ctx.beginPath();
      ctx.moveTo(PAD.left, y);
      ctx.lineTo(width - PAD.right, y);
      ctx.stroke();
      ctx.fillText(yTicks.labels[index], PAD.left - 4, y);
    });
    // Frames as the user counts them, from 1.
    const xTicks = pickLinearTicks({
      min: span.min + 1,
      max: span.max + 1,
      lengthPx: width - PAD.left - PAD.right,
      minGapPx: 12,
      measure,
      integer: true,
    });
    ctx.textAlign = "center";
    ctx.textBaseline = "top";
    xTicks.values.forEach((value, index) => {
      ctx.fillText(xTicks.labels[index], xOf(value - 1, width, span), plotBottom + 4);
    });

    ctx.strokeStyle = theme.line;
    ctx.lineWidth = 1.4;
    ctx.beginPath();
    points.forEach((point, index) => {
      const x = xOf(point.frame, width, span);
      const y = yOf(point.value);
      if (index === 0 || (step && index % 2 === 0)) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    ctx.stroke();

    if (failed.length) {
      ctx.strokeStyle = theme.peak;
      ctx.lineWidth = 1;
      ctx.beginPath();
      failed.forEach((frame) => {
        const x = Math.round(xOf(frame, width, span)) + 0.5;
        ctx.moveTo(x, plotBottom - 6);
        ctx.lineTo(x, plotBottom);
      });
      ctx.stroke();
    }

    const cursorX = Math.round(xOf(current, width, span)) + 0.5;
    ctx.strokeStyle = theme.peak;
    ctx.lineWidth = 1.5;
    ctx.beginPath();
    ctx.moveTo(cursorX, plotTop);
    ctx.lineTo(cursorX, plotBottom);
    ctx.stroke();

    if (hoverFrame !== null) {
      const value = valueAtFrame(points, hoverFrame, { step });
      const hx = Math.round(xOf(hoverFrame, width, span)) + 0.5;
      ctx.strokeStyle = theme.axis;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(hx, plotTop);
      ctx.lineTo(hx, plotBottom);
      ctx.stroke();
      const text = `${hoverFrame + 1}: ${value === null ? "–" : Number(value.toPrecision(4))}`;
      ctx.font = canvasFont(10, 600);
      const textWidth = measure(text) + 8;
      const left = Math.min(width - PAD.right - textWidth, Math.max(PAD.left, hx + 4));
      ctx.fillStyle = theme.labelBg;
      ctx.fillRect(left, plotTop + 2, textWidth, 16);
      ctx.fillStyle = theme.text;
      ctx.textAlign = "left";
      ctx.textBaseline = "middle";
      ctx.fillText(text, left + 4, plotTop + 10);
    }
  }

  function setData({ points: nextPoints = [], step: isStep = false, failed: nextFailed = [], frameCount: count = 1 }) {
    points = nextPoints;
    step = isStep;
    failed = nextFailed;
    frameCount = Math.max(1, Number(count) || 1);
    canvas.setAttribute("aria-label", describe());
    draw();
  }

  function setCurrent(frame) {
    current = Number.isFinite(frame) ? frame : 0;
    draw();
  }

  let dragging = false;
  canvas.addEventListener("pointerdown", (event) => {
    if (!points.length) return;
    dragging = true;
    canvas.setPointerCapture?.(event.pointerId);
    onPickFrame(frameAt(event.clientX));
  });
  canvas.addEventListener("pointermove", (event) => {
    if (!points.length) return;
    hoverFrame = frameAt(event.clientX);
    if (dragging) onPickFrame(hoverFrame);
    draw();
  });
  const stop = () => {
    dragging = false;
  };
  canvas.addEventListener("pointerup", stop);
  canvas.addEventListener("pointercancel", stop);
  canvas.addEventListener("pointerleave", () => {
    hoverFrame = null;
    draw();
  });
  canvas.addEventListener("keydown", (event) => {
    if (!points.length) return;
    const delta = { ArrowLeft: -1, ArrowRight: 1, PageDown: 10, PageUp: -10 }[event.key];
    if (!delta) return;
    event.preventDefault();
    const span = frameSpan();
    onPickFrame(Math.min(span.max, Math.max(span.min, current + delta)));
  });

  return { setData, setCurrent, draw };
}
