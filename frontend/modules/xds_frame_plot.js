/**
 * The XDS Results section's plot of values per image -- scale, strong
 * reflections, mosaicity, ... -- against the frame, with the frames on screen
 * shaded, so a drop in scale or a jump in mosaicity can be found and looked
 * at. It handles like the ROI plots:
 *
 * - a click goes to that frame; the arrow keys step when the plot has focus;
 * - drag pans along the frames, the wheel or a pinch zooms about the pointer,
 *   Shift-drag zooms into a box, a double-click shows all frames again, and
 *   ↶ goes back to the view before (roi_plot_pan_utils.js,
 *   roi_plot_view_history.js);
 * - the handle in the corner makes it taller, remembered per browser.
 *
 * The value axis fits the frames on screen. A second value, if chosen, gets
 * its own axis on the right, in its own colour. Values per block of images
 * (mosaicity, distance ...) are drawn as steps. Frames XDS could not read are
 * ticked along the bottom. Colours come from PLOT_THEME.
 *
 * A self-contained widget, like mask_legend.js: it owns its canvas, its
 * listeners and its view, and reports a chosen frame through `onPickFrame`.
 */

import { canvasFont } from "./canvas_fonts.js";
import { pickLinearTicks } from "./plot_tick_utils.js";
import { panAxisRange, roiPlotBoxLimits, roiPlotHitZone, roiPlotWheelAction, zoomAxisRange } from "./roi_plot_pan_utils.js";
import { createRoiPlotViewHistory } from "./roi_plot_view_history.js";
import { valueAtFrame } from "./xds_run_utils.js";
import {
  XDS_PLOT_MIN_SPAN,
  frameDomain,
  frameRange,
  frameToPx,
  plotLayout,
  pxToFrame,
  visibleValueRange,
} from "./xds_plot_utils.js";

export const XDS_PLOT_HEIGHT_KEY = "albis.xdsPlotHeight";
const MIN_HEIGHT = 90;
const DEFAULT_HEIGHT = 150;
const CLICK_SLOP_PX = 4;

function readHeight() {
  try {
    const value = Number(globalThis.localStorage?.getItem(XDS_PLOT_HEIGHT_KEY));
    return value >= MIN_HEIGHT ? value : DEFAULT_HEIGHT;
  } catch {
    return DEFAULT_HEIGHT;
  }
}

function saveHeight(value) {
  try {
    globalThis.localStorage?.setItem(XDS_PLOT_HEIGHT_KEY, String(Math.round(value)));
  } catch {
    // Not remembered; the plot keeps its height for this session.
  }
}

export function createXdsFramePlot({
  container,
  canvas,
  tooltip = null,
  backButton = null,
  resizeHandle = null,
  theme,
  onPickFrame = () => {},
  describe = () => "",
}) {
  let first = { points: [], step: false, label: "" };
  let second = null;
  let failed = [];
  let frameCount = 1;
  let shown = { first: 0, last: 0 };
  let view = null;
  let hoverFrame = null;
  let layout = null;
  let range = { min: 0, max: 1 };
  const history = createRoiPlotViewHistory();

  if (container) container.style.height = `${readHeight()}px`;

  function domain() {
    return frameDomain(first.points, frameCount);
  }

  function setView(next, { remember = true } = {}) {
    if (remember) history.push("xds", { xMin: view?.min ?? null, xMax: view?.max ?? null, yMin: null, yMax: null });
    view = next;
    backButton?.classList.toggle("is-hidden", history.size("xds") === 0);
    draw();
  }

  function size() {
    const ratio = globalThis.devicePixelRatio || 1;
    const width = Math.max(120, Math.round(canvas.clientWidth || 300));
    const height = Math.max(60, Math.round(canvas.clientHeight || 110));
    if (canvas.width !== Math.round(width * ratio) || canvas.height !== Math.round(height * ratio)) {
      canvas.width = Math.round(width * ratio);
      canvas.height = Math.round(height * ratio);
    }
    return { width, height, ratio };
  }

  function drawSeries(ctx, series, yOf, color) {
    ctx.strokeStyle = color;
    ctx.lineWidth = 1.4;
    ctx.beginPath();
    let started = false;
    series.points.forEach((point, index) => {
      const x = frameToPx(point.frame, layout, range);
      const y = yOf(point.value);
      if (!started || (series.step && index % 2 === 0)) {
        ctx.moveTo(x, y);
        started = true;
      } else ctx.lineTo(x, y);
    });
    ctx.stroke();
  }

  function axisTicks(ctx, values, yOf, x, align) {
    ctx.textAlign = align;
    values.values.forEach((value, index) => ctx.fillText(values.labels[index], x, yOf(value)));
  }

  function draw() {
    const ctx = canvas.getContext?.("2d");
    if (!ctx) return;
    const { width, height, ratio } = size();
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
    ctx.clearRect(0, 0, width, height);
    ctx.fillStyle = theme.bg;
    ctx.fillRect(0, 0, width, height);
    layout = plotLayout(width, height, { dual: Boolean(second?.points.length) });
    const top = layout.padT;
    const bottom = height - layout.padB;
    const left = layout.padL;
    const right = width - layout.padR;
    ctx.strokeStyle = theme.frame;
    ctx.lineWidth = 1;
    ctx.strokeRect(left + 0.5, top + 0.5, right - left - 1, bottom - top - 1);
    if (!first.points.length) return;

    range = frameRange(view, domain());
    ctx.font = canvasFont(10);
    const measure = (label) => ctx.measureText(label).width;

    // The frames on screen, shaded, under everything else.
    const shadeLeft = Math.max(left, frameToPx(shown.first - 0.5, layout, range));
    const shadeRight = Math.min(right, frameToPx(shown.last + 0.5, layout, range));
    if (shadeRight > left && shadeLeft < right) {
      ctx.fillStyle = theme.axisHover;
      ctx.fillRect(shadeLeft, top, Math.max(1, shadeRight - shadeLeft), bottom - top);
    }

    const values = visibleValueRange(first.points, range, { step: first.step });
    const yOf = (value) => bottom - ((value - values.min) / (values.max - values.min)) * (bottom - top);
    const yTicks = pickLinearTicks({ min: values.min, max: values.max, lengthPx: bottom - top, minGapPx: 14 });
    ctx.textBaseline = "middle";
    yTicks.values.forEach((value) => {
      ctx.strokeStyle = theme.grid;
      ctx.beginPath();
      ctx.moveTo(left, yOf(value));
      ctx.lineTo(right, yOf(value));
      ctx.stroke();
    });
    ctx.fillStyle = theme.text;
    axisTicks(ctx, yTicks, yOf, left - 4, "right");

    let yOf2 = null;
    if (second?.points.length) {
      const values2 = visibleValueRange(second.points, range, { step: second.step });
      yOf2 = (value) => bottom - ((value - values2.min) / (values2.max - values2.min)) * (bottom - top);
      const ticks2 = pickLinearTicks({ min: values2.min, max: values2.max, lengthPx: bottom - top, minGapPx: 14 });
      ctx.fillStyle = theme.lineAlt;
      axisTicks(ctx, ticks2, yOf2, right + 4, "left");
    }

    // Frames as the user counts them, from 1.
    const xTicks = pickLinearTicks({
      min: range.min + 1,
      max: range.max + 1,
      lengthPx: right - left,
      minGapPx: 12,
      measure,
      integer: true,
    });
    ctx.fillStyle = theme.text;
    ctx.textAlign = "center";
    ctx.textBaseline = "top";
    xTicks.values.forEach((value, index) => ctx.fillText(xTicks.labels[index], frameToPx(value - 1, layout, range), bottom + 4));

    ctx.save();
    ctx.beginPath();
    ctx.rect(left, top, right - left, bottom - top);
    ctx.clip();
    drawSeries(ctx, first, yOf, theme.line);
    if (yOf2) drawSeries(ctx, second, yOf2, theme.lineAlt);
    if (failed.length) {
      ctx.strokeStyle = theme.peak;
      ctx.lineWidth = 1;
      ctx.beginPath();
      failed.forEach((frame) => {
        const x = Math.round(frameToPx(frame, layout, range)) + 0.5;
        ctx.moveTo(x, bottom - 6);
        ctx.lineTo(x, bottom);
      });
      ctx.stroke();
    }
    const cursorX = Math.round(frameToPx(shown.first, layout, range)) + 0.5;
    ctx.strokeStyle = theme.peak;
    ctx.lineWidth = 1.5;
    ctx.beginPath();
    ctx.moveTo(cursorX, top);
    ctx.lineTo(cursorX, bottom);
    ctx.stroke();
    if (hoverFrame !== null) {
      const hx = Math.round(frameToPx(hoverFrame, layout, range)) + 0.5;
      ctx.strokeStyle = theme.axis;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(hx, top);
      ctx.lineTo(hx, bottom);
      ctx.stroke();
    }
    ctx.restore();
    if (box) {
      ctx.strokeStyle = theme.axis;
      ctx.setLineDash([4, 3]);
      ctx.strokeRect(Math.min(box.x0, box.x1), top, Math.abs(box.x1 - box.x0), bottom - top);
      ctx.setLineDash([]);
    }
  }

  function format(value) {
    return value === null || value === undefined ? "–" : String(Number(Number(value).toPrecision(4)));
  }

  function showTooltip(px) {
    if (!tooltip) return;
    if (hoverFrame === null || !first.points.length) {
      tooltip.classList.remove("is-visible");
      return;
    }
    const a = valueAtFrame(first.points, hoverFrame, { step: first.step });
    const parts = [`${hoverFrame + 1}`, `${first.label} ${format(a)}`];
    if (second?.points.length) parts.push(`${second.label} ${format(valueAtFrame(second.points, hoverFrame, { step: second.step }))}`);
    tooltip.textContent = parts.join(" · ");
    tooltip.classList.add("is-visible");
    const canvasLeft = canvas.offsetLeft || 0;
    const maxLeft = (container?.clientWidth || 300) - (tooltip.offsetWidth || 120) - 6;
    tooltip.style.left = `${Math.max(6, Math.min(maxLeft, canvasLeft + px + 10))}px`;
    tooltip.style.top = `${(canvas.offsetTop || 0) + 6}px`;
  }

  function setData({ first: nextFirst, second: nextSecond = null, failed: nextFailed = [], frameCount: count = 1 }) {
    const changedSeries = first.key !== nextFirst?.key;
    first = nextFirst || { points: [], step: false, label: "" };
    second = nextSecond?.points?.length ? nextSecond : null;
    failed = nextFailed;
    frameCount = Math.max(1, Number(count) || 1);
    if (changedSeries && !first.points.length) view = null;
    canvas.setAttribute("aria-label", describe());
    draw();
  }

  function setShown(next) {
    shown = next && Number.isFinite(next.first) ? next : { first: 0, last: 0 };
    draw();
  }

  // ---- pointer -----------------------------------------------------------

  let drag = null;
  let box = null;

  function local(event) {
    const rect = canvas.getBoundingClientRect();
    return { x: event.clientX - rect.left, y: event.clientY - rect.top };
  }

  canvas.addEventListener("pointerdown", (event) => {
    if (!first.points.length || event.button !== 0 || !layout) return;
    const at = local(event);
    const zone = roiPlotHitZone(layout, at.x, at.y);
    if (!zone) return;
    canvas.setPointerCapture?.(event.pointerId);
    drag = { x0: at.x, y0: at.y, moved: false, box: event.shiftKey, start: { ...range } };
    if (event.shiftKey) box = { x0: at.x, x1: at.x };
  });

  canvas.addEventListener("pointermove", (event) => {
    if (!first.points.length || !layout) return;
    const at = local(event);
    const zone = roiPlotHitZone(layout, at.x, at.y);
    canvas.dataset.panZone = zone === "plot" || zone === "x-axis" ? "x" : "";
    hoverFrame = zone === "plot" ? pxToFrame(at.x, layout, range) : null;
    if (drag) {
      if (Math.abs(at.x - drag.x0) > CLICK_SLOP_PX) drag.moved = true;
      if (drag.box) {
        box = { x0: drag.x0, x1: at.x };
      } else if (drag.moved) {
        const inner = Math.max(1, layout.width - layout.padL - layout.padR);
        const panned = panAxisRange(
          { min: drag.start.min, max: drag.start.max, domainMin: domain().min, domainMax: domain().max },
          (at.x - drag.x0) / inner,
        );
        if (panned) {
          if (!drag.remembered) {
            history.push("xds", { xMin: view?.min ?? null, xMax: view?.max ?? null, yMin: null, yMax: null });
            drag.remembered = true;
            backButton?.classList.remove("is-hidden");
          }
          view = panned;
        }
      }
    }
    draw();
    showTooltip(at.x);
  });

  function endDrag(event) {
    if (!drag) return;
    const at = local(event);
    if (drag.box && box) {
      const limits = roiPlotBoxLimits(
        { ...layout, xMin: range.min, xMax: range.max, yMin: 0, yMax: 1 },
        { x0: box.x0, y0: layout.padT, x1: box.x1, y1: layout.height - layout.padB },
        { minXSpan: XDS_PLOT_MIN_SPAN },
      );
      box = null;
      if (limits.x) setView({ min: limits.x.min, max: limits.x.max });
    } else if (!drag.moved) {
      onPickFrame(pxToFrame(at.x, layout, range));
    }
    drag = null;
    draw();
  }

  canvas.addEventListener("pointerup", endDrag);
  canvas.addEventListener("pointercancel", () => {
    drag = null;
    box = null;
    draw();
  });
  canvas.addEventListener("pointerleave", () => {
    hoverFrame = null;
    tooltip?.classList.remove("is-visible");
    draw();
  });

  canvas.addEventListener(
    "wheel",
    (event) => {
      if (!first.points.length || !layout) return;
      const action = roiPlotWheelAction(event);
      if (!action) return;
      event.preventDefault();
      const at = local(event);
      const inner = Math.max(1, layout.width - layout.padL - layout.padR);
      const bounds = { min: range.min, max: range.max, domainMin: domain().min, domainMax: domain().max };
      const next =
        action.kind === "zoom"
          ? zoomAxisRange({ ...bounds, minSpan: XDS_PLOT_MIN_SPAN }, (at.x - layout.padL) / inner, action.factor)
          : panAxisRange(bounds, -action.px / inner);
      if (next) setView(next);
    },
    { passive: false },
  );

  canvas.addEventListener("dblclick", () => {
    if (view) setView(null);
  });

  canvas.addEventListener("keydown", (event) => {
    if (!first.points.length) return;
    const delta = { ArrowLeft: -1, ArrowRight: 1, PageUp: -10, PageDown: 10 }[event.key];
    if (!delta) return;
    event.preventDefault();
    const all = domain();
    onPickFrame(Math.min(all.max, Math.max(all.min, shown.first + delta)));
  });

  backButton?.addEventListener("click", () => {
    const previous = history.pop("xds");
    if (!previous) return;
    view = previous.xMin === null ? null : { min: previous.xMin, max: previous.xMax };
    backButton.classList.toggle("is-hidden", history.size("xds") === 0);
    draw();
  });

  // ---- height ------------------------------------------------------------

  let resizing = null;
  function onResizeMove(event) {
    if (!resizing || !container) return;
    container.style.height = `${Math.max(MIN_HEIGHT, resizing.height + event.clientY - resizing.y)}px`;
    draw();
  }
  function onResizeEnd() {
    if (resizing && container) saveHeight(container.getBoundingClientRect().height);
    resizing = null;
    document.removeEventListener("pointermove", onResizeMove);
    document.removeEventListener("pointerup", onResizeEnd);
  }
  resizeHandle?.addEventListener("pointerdown", (event) => {
    if (event.button !== 0 || !container) return;
    event.preventDefault();
    resizing = { y: event.clientY, height: container.getBoundingClientRect().height };
    document.addEventListener("pointermove", onResizeMove);
    document.addEventListener("pointerup", onResizeEnd);
  });
  if (typeof globalThis.ResizeObserver === "function") new globalThis.ResizeObserver(() => draw()).observe(canvas);

  return {
    setData,
    setShown,
    draw,
    resetView: () => setView(null, { remember: false }),
    getRange: () => ({ ...range }),
  };
}
