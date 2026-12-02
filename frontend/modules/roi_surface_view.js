/**
 * The 3D view's canvas: the camera, the mouse and keys that turn it, and
 * drawing a grid of cells (roi_surface_engine.js) with its vertex colours
 * through the WebGL2 renderer.
 *
 * Shared by the card in the panel (roi_surface_controller.js), which measures
 * the box on the frame, and the 3D view's own window (surface_window.js),
 * which is sent what the card measured. Neither knows how the other gets its
 * grid: they hand it over with setScene().
 */

import { t } from "./i18n.js";
import {
  DEFAULT_SURFACE_CAMERA,
  SURFACE_KIND,
  buildSurfaceGeometry,
  clampSurfaceCamera,
  orbitSurfaceCamera,
  panSurfaceCamera,
  parseCssRgb,
  pickSurfaceVertex,
  surfaceCellPixel,
  surfaceViewMatrix,
} from "./roi_surface_engine.js";
import { createSurfaceRenderer } from "./roi_surface_renderer.js";

// Grid lines over the surface while a cell is still a few screen pixels wide.
const GRID_LINES_MAX_CELLS = 96;
const KEY_TURN_PX = 12;
const ZOOM_PER_WHEEL_PIXEL = 0.0015;

const SETTINGS_KEY = "albis.roiSurface";

/** Card open, wire mesh, log height: one set for the card and the 3D window, per browser. */
export function readSurfaceSettings() {
  try {
    const stored = JSON.parse(window.localStorage?.getItem(SETTINGS_KEY) || "{}") || {};
    return { open: stored.open === true, wire: stored.wire === true, log: stored.log === true };
  } catch {
    return { open: false, wire: false, log: false };
  }
}

/** Store `patch` over what is stored, so the 3D window can set its two options without the card's `open`. */
export function saveSurfaceSettings(patch) {
  try {
    window.localStorage?.setItem(SETTINGS_KEY, JSON.stringify({ ...readSurfaceSettings(), ...patch }));
  } catch {
    // Remembered for this session only.
  }
}

function sameKey(a, b) {
  return Boolean(a && b && a.length === b.length && a.every((value, i) => Object.is(value, b[i])));
}

/** The tooltip in the canvas's container (.roi-tooltip), kept inside it. */
export function showSurfaceTooltip(canvasEl, text, clientX, clientY) {
  const container = canvasEl?.parentElement;
  const tooltip = container?.querySelector(".roi-tooltip");
  if (!tooltip) return;
  tooltip.textContent = text;
  tooltip.classList.add("is-visible");
  tooltip.setAttribute("aria-hidden", "false");
  const rect = container.getBoundingClientRect();
  const maxLeft = rect.width - tooltip.offsetWidth - 6;
  const maxTop = rect.height - tooltip.offsetHeight - 6;
  tooltip.style.left = `${Math.min(maxLeft, Math.max(6, clientX - rect.left + 8))}px`;
  tooltip.style.top = `${Math.min(maxTop, Math.max(6, clientY - rect.top + 8))}px`;
}

export function hideSurfaceTooltip(canvasEl) {
  const tooltip = canvasEl?.parentElement?.querySelector(".roi-tooltip");
  if (!tooltip) return;
  tooltip.classList.remove("is-visible");
  tooltip.setAttribute("aria-hidden", "true");
}

/**
 * `isActive()` says whether the canvas is on screen (no drawing otherwise);
 * `getWire()` and `getLog()` the two options; `getNotice()` a message to show
 * instead of the view (the 3D window's "not connected").
 */
export function createSurfaceView({ canvas, message, note, callbacks = {} }) {
  const {
    isActive = () => true,
    getWire = () => false,
    getLog = () => false,
    getNotice = () => "",
    formatStat = (value) => String(value),
    showTooltip = showSurfaceTooltip,
    hideTooltip = hideSurfaceTooltip,
  } = callbacks;

  let camera = { ...DEFAULT_SURFACE_CAMERA };
  let scene = { grid: null, colors: null, pixelAspect: 1 };
  let renderer = null;
  let rendererTried = false;
  let geometry = null;
  let geometryKey = null;
  let uploadedGeometry = null;
  let uploadedColors = null;
  let matrix = null;
  let frameRequest = 0;
  let drag = null;

  function setMessage(text) {
    if (!message) return;
    message.textContent = text || "";
    message.classList.toggle("is-visible", Boolean(text));
    message.parentElement?.classList.toggle("has-message", Boolean(text));
  }

  function refreshGeometry() {
    const { grid, pixelAspect } = scene;
    const log = getLog();
    const key = [grid, log, pixelAspect, camera.heightScale];
    if (geometry && sameKey(key, geometryKey)) return;
    geometry = buildSurfaceGeometry(grid, { log, pixelAspect, heightScale: camera.heightScale });
    geometryKey = key;
  }

  function sizeCanvas() {
    const dpr = Math.max(1, Math.min(2, window.devicePixelRatio || 1));
    const width = Math.max(1, Math.round((canvas.clientWidth || 1) * dpr));
    const height = Math.max(1, Math.round((canvas.clientHeight || 1) * dpr));
    if (canvas.width !== width) canvas.width = width;
    if (canvas.height !== height) canvas.height = height;
  }

  function background() {
    return parseCssRgb(window.getComputedStyle?.(canvas)?.backgroundColor) || [0, 0, 0];
  }

  function draw() {
    if (!isActive() || !canvas) return;
    if (!rendererTried) {
      rendererTried = true;
      renderer = createSurfaceRenderer(canvas);
    }
    const { grid, colors } = scene;
    if (note) note.textContent = grid && grid.step > 1 ? t("roi.surface.blocks", { size: grid.step }) : "";
    canvas._roiPlotMeta = null;
    matrix = null;
    if (!renderer) {
      setMessage(t("roi.surface.no_webgl"));
      return;
    }
    sizeCanvas();
    let problem = getNotice() || "";
    if (!problem && (!grid || !colors)) problem = t("roi.surface.draw_box");
    else if (!problem && (grid.cols < 2 || grid.rows < 2)) problem = t("roi.surface.too_small");
    setMessage(problem);
    if (problem) {
      renderer.draw({ empty: true, background: background() });
      return;
    }
    refreshGeometry();
    if (uploadedGeometry !== geometry) {
      renderer.setGeometry(geometry);
      uploadedGeometry = geometry;
    }
    if (uploadedColors !== colors) {
      renderer.setColors(colors);
      uploadedColors = colors;
    }
    matrix = surfaceViewMatrix(camera, canvas.width / canvas.height, geometry.zTop);
    renderer.draw({
      matrix,
      wire: getWire(),
      grid: grid.cols <= GRID_LINES_MAX_CELLS && grid.rows <= GRID_LINES_MAX_CELLS,
      background: background(),
    });
    // What the PNG export looks for (roi_plot_controller.js).
    canvas._roiPlotMeta = { kind: "surface" };
  }

  function schedule() {
    if (frameRequest || !isActive()) return;
    frameRequest = window.requestAnimationFrame(() => {
      frameRequest = 0;
      draw();
    });
  }

  /** A new grid or new colours; the same objects again draw nothing new. */
  function setScene(next) {
    scene = {
      grid: next?.grid || null,
      colors: next?.colors || null,
      pixelAspect: next?.pixelAspect > 0 ? next.pixelAspect : 1,
    };
    if (!scene.grid) geometry = null;
    schedule();
  }

  function setCamera(next) {
    camera = clampSurfaceCamera(next);
    schedule();
  }

  function resetView() {
    setCamera({ ...DEFAULT_SURFACE_CAMERA });
  }

  function hoverText(index) {
    const { grid } = scene;
    const cell = surfaceCellPixel(grid, index);
    const kind = grid.kinds[index];
    let value = "–";
    if (kind === SURFACE_KIND.value) value = formatStat(grid.values[index]);
    else if (kind === SURFACE_KIND.saturated) value = t("legend.mask.saturated");
    else if (kind === SURFACE_KIND.gap) value = t("legend.mask.gap");
    else if (kind === SURFACE_KIND.defective) value = t("legend.mask.defective");
    if (grid.step === 1) return t("roi.surface.tooltip_pixel", { x: cell.x, y: cell.y, value });
    return t("roi.surface.tooltip_block", { x: cell.x, y: cell.y, columns: cell.columns, rows: cell.rows, value });
  }

  function hover(event) {
    if (!matrix || !geometry) {
      hideTooltip(canvas);
      return;
    }
    const rect = canvas.getBoundingClientRect();
    if (!(rect.width > 0) || !(rect.height > 0)) return;
    const index = pickSurfaceVertex(
      geometry.positions,
      matrix,
      event.clientX - rect.left,
      event.clientY - rect.top,
      rect.width,
      rect.height,
    );
    if (index < 0) {
      hideTooltip(canvas);
      return;
    }
    showTooltip(canvas, hoverText(index), event.clientX, event.clientY);
  }

  canvas?.addEventListener("pointerdown", (event) => {
    if (!matrix || (event.button !== 0 && event.button !== 2)) return;
    event.preventDefault();
    // For the arrow keys; the ring is for keyboard focus only.
    canvas.focus({ preventScroll: true, focusVisible: false });
    drag = { x: event.clientX, y: event.clientY, pan: event.button === 2 || event.shiftKey };
    canvas.setPointerCapture?.(event.pointerId);
    hideTooltip(canvas);
  });
  canvas?.addEventListener("pointermove", (event) => {
    if (!drag) {
      hover(event);
      return;
    }
    const dx = event.clientX - drag.x;
    const dy = event.clientY - drag.y;
    drag.x = event.clientX;
    drag.y = event.clientY;
    if (drag.pan) setCamera(panSurfaceCamera(camera, dx, dy, canvas.clientWidth, canvas.clientHeight));
    else setCamera(orbitSurfaceCamera(camera, dx, dy));
  });
  const endDrag = () => {
    drag = null;
  };
  canvas?.addEventListener("pointerup", endDrag);
  canvas?.addEventListener("pointercancel", endDrag);
  canvas?.addEventListener("pointerleave", () => hideTooltip(canvas));
  canvas?.addEventListener("contextmenu", (event) => event.preventDefault());
  canvas?.addEventListener("dblclick", resetView);
  canvas?.addEventListener(
    "wheel",
    (event) => {
      if (!matrix) return;
      event.preventDefault();
      // Shift turns a vertical wheel into a horizontal one on macOS.
      const delta = event.deltaY || event.deltaX;
      const factor = Math.exp(-delta * ZOOM_PER_WHEEL_PIXEL);
      if (event.shiftKey || event.altKey) setCamera({ ...camera, heightScale: camera.heightScale * factor });
      else setCamera({ ...camera, zoom: camera.zoom * factor });
    },
    { passive: false },
  );
  canvas?.addEventListener("keydown", (event) => {
    if (event.metaKey || event.ctrlKey || event.altKey) return;
    let next = null;
    if (event.key === "ArrowLeft") next = orbitSurfaceCamera(camera, -KEY_TURN_PX, 0);
    else if (event.key === "ArrowRight") next = orbitSurfaceCamera(camera, KEY_TURN_PX, 0);
    else if (event.key === "ArrowUp") next = orbitSurfaceCamera(camera, 0, -KEY_TURN_PX);
    else if (event.key === "ArrowDown") next = orbitSurfaceCamera(camera, 0, KEY_TURN_PX);
    else if (event.key === "+" || event.key === "=") next = { ...camera, zoom: camera.zoom * 1.2 };
    else if (event.key === "-") next = { ...camera, zoom: camera.zoom / 1.2 };
    else if (event.key === "r" || event.key === "R" || event.key === "0") next = { ...DEFAULT_SURFACE_CAMERA };
    if (!next) return;
    // The arrows step through frames on the image; here they turn the view.
    event.preventDefault();
    event.stopPropagation();
    setCamera(next);
  });

  if (canvas && typeof window.ResizeObserver === "function") {
    new window.ResizeObserver(() => schedule()).observe(canvas);
  }
  canvas?.addEventListener("webglcontextlost", (event) => {
    event.preventDefault();
    uploadedGeometry = null;
    uploadedColors = null;
  });
  canvas?.addEventListener("webglcontextrestored", () => {
    rendererTried = false;
    renderer = null;
    schedule();
  });

  return {
    setScene,
    schedule,
    setCamera,
    resetView,
    get camera() {
      return { ...camera };
    },
  };
}
