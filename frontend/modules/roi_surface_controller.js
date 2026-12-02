/**
 * The box ROI's 3D view: a card under the box's profiles that shows the
 * pixels of the box as a surface whose height is their value, like adxv's
 * 3-D magnify window. For a single peak it shows its shape; for a box over
 * the whole frame, the detector at a glance, in blocks (roi_surface_engine.js).
 *
 * Same colour map, contrast and mask colours as the image, and the frame as
 * shown (flatfield-corrected, inpainted). Drag turns it, Shift-drag or
 * right-drag moves it, the wheel zooms and Shift+wheel stretches the
 * heights; a double-click puts the view back (roi_surface_view.js). The
 * card's title is its on/off box, like the histogram's; what it shows, wire
 * mesh and log height are remembered.
 *
 * The view can also go into a window of its own, as large as the screen
 * (surface_window.js): this controller still measures the box and sends the
 * window what to show, and the card folds to a line that says where it went.
 *
 * The card is built here rather than in index.html, which is at its line
 * baseline (tests/code_size_guard.test.js).
 */

import { applyI18nToDom, getLanguage, t } from "./i18n.js";
import { currentMaskColors } from "./mask_colors.js";
import { roiPlotPngCaption, roiPlotPngFilename } from "./roi_plot_png_utils.js";
import { usesInDataPixelFlags } from "./roi_stats_engine.js";
import { SURFACE_KIND, buildSurfaceGrid, surfaceBoxBounds, surfaceVertexColors } from "./roi_surface_engine.js";
import { createSurfaceView, readSurfaceSettings, saveSurfaceSettings } from "./roi_surface_view.js";
import { createSurfaceWindowLink } from "./surface_window_link.js";
import { notifyWarning } from "./toast.js";

const MIN_CARD_HEIGHT = 120;

const CARD_HTML = `
  <div class="roi-plot-header">
    <label class="checkbox roi-histogram-toggle roi-plot-title"><input type="checkbox" data-surface-toggle /><span data-i18n="analysis.roi.plot.surface">3D View</span></label>
    <div class="roi-plot-actions">
      <button type="button" class="roi-plot-icon-btn" data-surface-reset title="Reset the view" aria-label="Reset the view" data-i18n-title="roi.surface.reset" data-i18n-aria-label="roi.surface.reset">↺</button><button type="button" class="roi-plot-icon-btn" data-surface-window title="Open in its own window" aria-label="Open in its own window" data-i18n-title="roi.surface.open_window" data-i18n-aria-label="roi.surface.open_window"><svg class="roi-plot-png-icon" viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M7 2.75H3.25a1 1 0 0 0-1 1v9a1 1 0 0 0 1 1h9a1 1 0 0 0 1-1V9M9.5 2.25h4.25V6.5M13.5 2.5 7.5 8.5" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round" /></svg></button><button type="button" class="roi-plot-icon-btn" data-surface-png title="Export plot as PNG" aria-label="Export plot as PNG" data-i18n-title="roi.plot.export_png" data-i18n-aria-label="roi.plot.export_png"><svg class="roi-plot-png-icon" viewBox="0 0 16 16" aria-hidden="true" focusable="false"><path d="M8 1.75v9M4 7l4 4 4-4M2.5 14h11" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round" /></svg></button>
    </div>
  </div>
  <div class="roi-surface-elsewhere">
    <span data-i18n="roi.surface.in_window">Shown in its own window.</span>
    <button type="button" class="btn btn-secondary" data-surface-back data-i18n="roi.surface.bring_back">Bring back</button>
  </div>
  <div class="roi-surface-options">
    <label class="checkbox"><input type="checkbox" data-surface-wire /><span data-i18n="roi.surface.wire">Wire mesh</span></label>
    <label class="checkbox"><input type="checkbox" data-surface-log /><span data-i18n="roi.surface.log">Log height</span></label>
    <button type="button" class="info-tip" data-info-key="info.roi.surface" aria-label="More information" data-i18n-aria-label="info.button_label"></button>
  </div>
  <div class="roi-surface-stage">
    <canvas class="roi-surface-canvas" tabindex="0" role="img" aria-label="3D view of the box ROI" data-i18n-aria-label="roi.surface.canvas_label"></canvas>
    <div class="roi-surface-message" aria-live="polite"></div>
    <div class="roi-tooltip" aria-hidden="true"></div>
  </div>
  <div class="roi-surface-note" aria-live="polite"></div>
  <div class="roi-resize-handle"></div>
`;

export function createRoiSurfaceController({
  state,
  roiState,
  elements = {},
  callbacks = {},
  createWindowLink = createSurfaceWindowLink,
}) {
  const { anchor } = elements;
  const {
    buildPalette,
    getPaletteColorCount,
    mapValueToNorm,
    getActiveSaturationMax = () => Number.NaN,
    isSaturatedValue = () => false,
    getInpaintedFrame = () => null,
    formatStat = (value) => String(value),
    showTooltip,
    hideTooltip,
    exportPng = () => {},
  } = callbacks;

  const card = document.createElement("div");
  card.className = "roi-plot roi-surface-plot is-hidden is-collapsed";
  card.id = "roi-surface-plot";
  card.innerHTML = CARD_HTML;
  if (anchor?.parentElement) anchor.parentElement.insertBefore(card, anchor);
  applyI18nToDom(card);

  const toggle = card.querySelector("[data-surface-toggle]");
  const wireBox = card.querySelector("[data-surface-wire]");
  const logBox = card.querySelector("[data-surface-log]");
  const resetBtn = card.querySelector("[data-surface-reset]");
  const windowBtn = card.querySelector("[data-surface-window]");
  const backBtn = card.querySelector("[data-surface-back]");
  const pngBtn = card.querySelector("[data-surface-png]");
  const canvas = card.querySelector("canvas");
  const resizeHandle = card.querySelector(".roi-resize-handle");

  let settings = readSurfaceSettings();
  let grid = null;
  let gridKey = null;
  let colors = null;
  let link = null;
  let linkTried = false;
  let sent = null;

  function saveSettings() {
    saveSurfaceSettings(settings);
  }

  function visible() {
    return Boolean(roiState.enabled && roiState.mode === "box");
  }

  function inWindow() {
    return Boolean(link?.isOpen());
  }

  /** The card draws itself: a box ROI, switched on, and not in its own window. */
  function showing() {
    return visible() && settings.open && !inWindow();
  }

  /** Measured for the card or for the window. */
  function measuring() {
    return (visible() && settings.open) || inWindow();
  }

  const view = createSurfaceView({
    canvas,
    message: card.querySelector(".roi-surface-message"),
    note: card.querySelector(".roi-surface-note"),
    callbacks: {
      isActive: showing,
      getWire: () => settings.wire,
      getLog: () => settings.log,
      formatStat,
      ...(showTooltip ? { showTooltip } : {}),
      ...(hideTooltip ? { hideTooltip } : {}),
    },
  });

  function syncCard() {
    const elsewhere = inWindow();
    card.classList.toggle("is-hidden", !visible());
    card.classList.toggle("is-collapsed", !settings.open && !elsewhere);
    card.classList.toggle("is-in-window", elsewhere);
    // A height dragged with the corner handle would hold the folded card open.
    if (!settings.open || elsewhere) card.style.removeProperty("height");
    if (toggle) toggle.checked = settings.open || elsewhere;
    if (wireBox) wireBox.checked = settings.wire;
    if (logBox) logBox.checked = settings.log;
  }

  /** The grid for the box on the frame as shown; rebuilt only when one of them changed. */
  function refreshGrid() {
    const hasBox = Boolean(visible() && state.hasFrame && state.dataRaw && roiState.active);
    const bounds = hasBox ? surfaceBoxBounds(roiState, state.width, state.height) : null;
    if (!bounds) {
      grid = null;
      gridKey = null;
      colors = null;
      return;
    }
    const fill = getInpaintedFrame();
    const shown = fill?.data || null;
    const holes = shown ? fill.holes || null : null;
    const maskApplied =
      state.maskEnabled &&
      state.maskAvailable &&
      state.maskRaw &&
      state.maskShape?.[0] === state.height &&
      state.maskShape?.[1] === state.width;
    const mask = maskApplied ? state.maskRaw : null;
    const inDataFlags = !state.maskAvailable && usesInDataPixelFlags(state.dataRaw);
    const satMax = getActiveSaturationMax();
    const markSaturated = Boolean(state.maskSaturatedEnabled && Number.isFinite(satMax));
    const key = [
      state.dataRaw, shown, holes, mask, inDataFlags, markSaturated ? satMax : null,
      bounds.left, bounds.top, bounds.width, bounds.height,
    ];
    if (gridKey && key.length === gridKey.length && key.every((value, i) => Object.is(value, gridKey[i]))) return;
    grid = buildSurfaceGrid({
      data: state.dataRaw,
      shown,
      holes,
      mask,
      inDataFlags,
      isSaturated: markSaturated ? (raw) => isSaturatedValue(raw, satMax) : null,
      frameWidth: state.width,
      ...bounds,
    });
    gridKey = key;
    colors = null;
  }

  /** Vertex colours as the image paints its pixels: the colour map at the contrast, mask colours for the rest. */
  function refreshColors() {
    if (!grid) {
      colors = null;
      return;
    }
    const palette = buildPalette(state.colormap);
    const maxIndex = Math.max(0, getPaletteColorCount(palette) - 1);
    const maskColors = currentMaskColors(state);
    const paletteColor = (value) => {
      const norm = Math.min(1, Math.max(0, Number(mapValueToNorm(value)) || 0));
      const p = Math.floor(norm * maxIndex) * 4;
      return [palette[p], palette[p + 1], palette[p + 2]];
    };
    const floor = paletteColor(grid.min);
    colors = surfaceVertexColors(grid, (i) => {
      switch (grid.kinds[i]) {
        case SURFACE_KIND.value:
          return paletteColor(grid.values[i]);
        case SURFACE_KIND.saturated:
          return maskColors.saturated;
        case SURFACE_KIND.gap:
          return maskColors.gap;
        case SURFACE_KIND.defective:
          return maskColors.defective;
        default:
          return floor;
      }
    });
  }

  /** Hand the grid to the card, or to the window when it changed since the last time (or `force`). */
  function present(force = false) {
    const pixelAspect = state.pixelAspect || 1;
    if (!inWindow()) {
      sent = null;
      view.setScene({ grid, colors, pixelAspect });
      return;
    }
    const caption = grid ? roiPlotPngCaption(state, roiState) : "";
    const language = getLanguage?.() || "";
    const next = [grid, colors, pixelAspect, caption, language];
    if (!force && sent && next.every((value, i) => Object.is(value, sent[i]))) return;
    sent = next;
    link.sendScene({
      grid,
      colors,
      pixelAspect,
      caption,
      filename: grid ? roiPlotPngFilename(state, roiState, "surface") : "",
      language,
    });
  }

  /** After the ROI or the frame changed (updateRoiStats). */
  function update() {
    syncCard();
    if (!measuring()) return;
    refreshGrid();
    if (!colors) refreshColors();
    present();
  }

  /** After the contrast or colour map changed: the same mesh, new colours. */
  function refresh() {
    if (!measuring()) return;
    refreshGrid();
    refreshColors();
    present();
  }

  function onWindowChange(open) {
    if (!open) {
      // The window had its own Wire mesh and Log height, stored like the card's.
      settings = { ...readSurfaceSettings(), open: settings.open };
    }
    update();
  }

  function getLink() {
    if (!linkTried) {
      linkTried = true;
      link = createWindowLink({ onReady: () => present(true), onChange: onWindowChange });
    }
    return link;
  }

  function openWindow() {
    const target = getLink();
    if (!target) return;
    if (!target.open()) notifyWarning(t("roi.surface.window_blocked"));
  }

  if (windowBtn && typeof window.BroadcastChannel !== "function" && createWindowLink === createSurfaceWindowLink) {
    windowBtn.hidden = true;
  }

  toggle?.addEventListener("change", () => {
    settings = { ...settings, open: Boolean(toggle.checked) };
    saveSettings();
    if (!settings.open && inWindow()) link.close();
    update();
  });
  wireBox?.addEventListener("change", () => {
    settings = { ...settings, wire: Boolean(wireBox.checked) };
    saveSettings();
    view.schedule();
  });
  logBox?.addEventListener("change", () => {
    settings = { ...settings, log: Boolean(logBox.checked) };
    saveSettings();
    view.schedule();
  });
  resetBtn?.addEventListener("click", () => view.resetView());
  windowBtn?.addEventListener("click", openWindow);
  backBtn?.addEventListener("click", () => link?.close());
  pngBtn?.addEventListener("click", () => exportPng());

  resizeHandle?.addEventListener("pointerdown", (event) => {
    if (event.button !== 0) return;
    event.preventDefault();
    const startY = event.clientY;
    const startHeight = card.getBoundingClientRect().height;
    const move = (moveEvent) => {
      card.style.height = `${Math.max(MIN_CARD_HEIGHT, startHeight + moveEvent.clientY - startY)}px`;
      view.schedule();
    };
    const end = () => {
      document.removeEventListener("pointermove", move);
      document.removeEventListener("pointerup", end);
    };
    document.addEventListener("pointermove", move);
    document.addEventListener("pointerup", end);
  });

  syncCard();

  return {
    update,
    refresh,
    resetView: () => view.resetView(),
    openWindow,
    card,
    get settings() {
      return { ...settings };
    },
    get camera() {
      return view.camera;
    },
    get grid() {
      return grid;
    },
    get inWindow() {
      return inWindow();
    },
  };
}
