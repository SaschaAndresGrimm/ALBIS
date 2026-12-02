/**
 * The messages between the main window and the 3D view's own window
 * (surface.html), over one BroadcastChannel.
 *
 * The main window measures the box and sends the grid with its colours, so
 * the 3D window loads no file and decodes no frame: it shows exactly what the
 * card would, also for a live stream that only the main window receives.
 * Each 3D window has an id, given in its address, and only listens to the
 * main window that opened it.
 *
 *   3D window   -> main  "ready"     on load; the main window answers with "scene"
 *   main        -> 3D    "scene"     the grid, colours, caption, title, language
 *   3D window   -> main  "closed"    the window is closing; the card opens again
 *   main        -> 3D    "detached"  the main window closed or reloaded
 */

export const SURFACE_WINDOW_CHANNEL = "albis.surfaceWindow";
export const SURFACE_WINDOW_PAGE = "surface.html";
export const SURFACE_WINDOW_MESSAGE = Object.freeze({
  ready: "ready",
  scene: "scene",
  closed: "closed",
  detached: "detached",
});

const ID_PATTERN = /^[A-Za-z0-9-]{1,64}$/;
const TYPES = new Set(Object.values(SURFACE_WINDOW_MESSAGE));
const TEXT_MAX = 2000;

export function isSurfaceWindowId(id) {
  return typeof id === "string" && ID_PATTERN.test(id);
}

/** `surface.html?id=…`, relative to the page that opens it. */
export function surfaceWindowUrl(id) {
  return `${SURFACE_WINDOW_PAGE}?id=${encodeURIComponent(id)}`;
}

/** The id in the 3D window's address (`location.search`), or "" if it has none that is valid. */
export function readSurfaceWindowId(search) {
  try {
    const id = new URLSearchParams(search || "").get("id") || "";
    return isSurfaceWindowId(id) ? id : "";
  } catch {
    return "";
  }
}

function wholeAtLeast(value, min) {
  return Number.isInteger(value) && value >= min;
}

/**
 * A grid from roi_surface_engine.js buildSurfaceGrid() as it arrived, or null
 * when its arrays do not match its size: a wrong length would read past an
 * array while the mesh is built.
 */
export function normalizeSurfaceGrid(grid) {
  if (!grid || typeof grid !== "object") return null;
  const { cols, rows, step, left, top, width, height, values, kinds, min, max } = grid;
  if (!wholeAtLeast(cols, 1) || !wholeAtLeast(rows, 1) || !wholeAtLeast(step, 1)) return null;
  if (!wholeAtLeast(left, 0) || !wholeAtLeast(top, 0) || !wholeAtLeast(width, 1) || !wholeAtLeast(height, 1)) return null;
  const count = cols * rows;
  if (!(values instanceof Float64Array) || values.length !== count) return null;
  if (!(kinds instanceof Uint8Array) || kinds.length !== count) return null;
  if (!Number.isFinite(min) || !Number.isFinite(max) || max < min) return null;
  return { cols, rows, step, left, top, width, height, values, kinds, min, max };
}

function text(value) {
  return typeof value === "string" ? value.slice(0, TEXT_MAX) : "";
}

/** The scene part of a "scene" message: grid and colours that belong together, or none. */
export function normalizeSurfaceScene(payload) {
  const grid = normalizeSurfaceGrid(payload?.grid);
  const colors = payload?.colors;
  const fits = grid && colors instanceof Uint8Array && colors.length === grid.cols * grid.rows * 4;
  const pixelAspect = Number(payload?.pixelAspect);
  return {
    grid: fits ? grid : null,
    colors: fits ? colors : null,
    pixelAspect: Number.isFinite(pixelAspect) && pixelAspect > 0 ? pixelAspect : 1,
    caption: text(payload?.caption),
    filename: text(payload?.filename),
    language: text(payload?.language),
  };
}

/** A message for the window with `id`, or null when it is for another one or not one of ours. */
export function readSurfaceWindowMessage(data, id) {
  if (!data || typeof data !== "object" || !TYPES.has(data.type)) return null;
  if (!isSurfaceWindowId(id) || data.id !== id) return null;
  if (data.type !== SURFACE_WINDOW_MESSAGE.scene) return { type: data.type };
  return { type: data.type, scene: normalizeSurfaceScene(data.scene) };
}
