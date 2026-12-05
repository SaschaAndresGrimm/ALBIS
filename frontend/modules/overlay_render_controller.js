/**
 * Overlay rendering for pixel labels, peak markers, and resolution rings.
 */

import {
  buildGeometryRingCache,
  paintPeakMarkers,
  paintPixelLabels,
  pixelLabelsAreFloat,
  paintResolutionRings,
  screenView,
} from "./overlay_painters.js";
import { minmaxColorsFor, paintMinMaxMarkers } from "./minmax_finder_painter.js";
import { imageToneFor, overlayColorsFor } from "./overlay_tone_utils.js";
import { paintXdsReflections, xdsColorsFor } from "./xds_reflection_painter.js";

export function createOverlayRenderController({
  state,
  analysisState,
  elements,
  constants,
  callbacks,
}) {
  const {
    canvasWrap,
    pixelOverlay,
    pixelCtx,
    peakOverlay,
    peakCtx,
    resolutionOverlay,
    resolutionCtx,
  } = elements;

  const {
    pixelLabelDefaultMinCellPx,
    pixelLabelDefaultMaxLabels,
    pixelLabelDenseZoomPx,
    pixelLabelInteractionIdleMs,
    pixelLabelHaloMaxLabels,
  } = constants;

  const {
    syncOverlayCanvas,
    getActiveSaturationMax,
    getEffectiveScrollLeft,
    getEffectiveScrollTop,
    formatPixelLabelValue,
    isSaturatedValue,
    getInpaintedFrame = () => null,
    getRingParams,
    updateRingsSectionState,
    getRingInteractionState,
    getRoiImageBounds,
  } = callbacks;

  let pixelOverlayScheduled = false;
  let pixelOverlayInteractionUntil = 0;
  let pixelOverlayResumeTimer = null;
  let peakOverlayScheduled = false;
  let resolutionOverlayScheduled = false;
  let geometryRingCacheKey = "";
  let geometryRingCache = new Map();

  function clearPixelOverlay() {
    if (!pixelOverlay || !pixelCtx) return;
    pixelCtx.clearRect(0, 0, pixelOverlay.width, pixelOverlay.height);
  }

  function isPixelOverlayInteractionActive() {
    if (state.pixelLabelShowDuringDrag) return false;
    return Date.now() < pixelOverlayInteractionUntil;
  }

  function deferPixelOverlayRedraw(delayMs = pixelLabelInteractionIdleMs) {
    if (state.pixelLabelShowDuringDrag) return;
    const delay = Math.max(0, Number(delayMs) || pixelLabelInteractionIdleMs);
    pixelOverlayInteractionUntil = Date.now() + delay;
    clearPixelOverlay();
    if (pixelOverlayResumeTimer) {
      window.clearTimeout(pixelOverlayResumeTimer);
    }
    pixelOverlayResumeTimer = window.setTimeout(() => {
      pixelOverlayResumeTimer = null;
      schedulePixelOverlay();
    }, delay + 10);
  }

  function drawPixelOverlay() {
    if (!pixelOverlay || !pixelCtx || !canvasWrap) return;
    const metrics = syncOverlayCanvas(pixelOverlay, pixelCtx);
    if (!metrics) return;
    const { width, height } = metrics;
    pixelCtx.clearRect(0, 0, width, height);

    if (!state.hasFrame || !state.dataRaw || !state.pixelLabels) return;
    if (isPixelOverlayInteractionActive()) return;
    const zoom = state.zoom || 1;
    const zoomY = zoom * (state.pixelAspect || 1);
    const minCellPx = Math.max(8, Number(state.pixelLabelMinCellPx) || pixelLabelDefaultMinCellPx);
    // Gate on the smaller cell dimension so labels only appear once each pixel
    // is large enough on both axes (matters for anisotropic pixels).
    if (Math.min(zoom, zoomY) < minCellPx) return;
    const satMax = getActiveSaturationMax();
    const offsetX = state.renderOffsetX || 0;
    const offsetY = state.renderOffsetY || 0;
    const maskReady =
      state.maskEnabled &&
      state.maskAvailable &&
      state.maskRaw &&
      state.maskShape &&
      state.maskShape[0] === state.height &&
      state.maskShape[1] === state.width;

    const viewX = getEffectiveScrollLeft() / zoom;
    const viewY = getEffectiveScrollTop() / zoomY;
    const viewW = canvasWrap.clientWidth / zoom;
    const viewH = canvasWrap.clientHeight / zoomY;
    let startX = Math.floor(viewX);
    let startY = Math.floor(viewY);
    let endX = Math.ceil(viewX + viewW);
    let endY = Math.ceil(viewY + viewH);
    startX = Math.max(0, startX);
    startY = Math.max(0, startY);
    endX = Math.min(state.width, endX);
    endY = Math.min(state.height, endY);

    const cols = Math.max(0, endX - startX);
    const rows = Math.max(0, endY - startY);
    const cells = cols * rows;
    if (cells === 0) {
      return;
    }
    const formatMode = String(state.pixelLabelFormat || "auto").toLowerCase();
    // The values as shown: flatfield-corrected and inpainted when those are on.
    const shownFrame = getInpaintedFrame() || null;
    const shown = shownFrame?.data || null;
    const filledHoles = shownFrame?.holes || null;
    const isFloatLabelMode = pixelLabelsAreFloat(shown ? "<f4" : state.dtype, formatMode);
    const maxLabels = Math.max(
      100,
      Number.isFinite(state.pixelLabelMaxLabels) ? Number(state.pixelLabelMaxLabels) : pixelLabelDefaultMaxLabels,
    );
    const denseZoomPx = Math.max(minCellPx + 4, pixelLabelDenseZoomPx);
    const denseLabelBudget = Math.max(maxLabels, 16000);
    const canRenderDense = zoom >= denseZoomPx && cells <= denseLabelBudget;
    if (!canRenderDense && cells > maxLabels) {
      return;
    }

    function resolvePixelLabelText(idx) {
      // A pixel inpainting filled shows its value, as it does in the image.
      if (filledHoles && filledHoles[idx]) return formatPixelLabelValue(shown[idx], zoom, formatMode, "<f4");
      let text = shown
        ? formatPixelLabelValue(shown[idx], zoom, formatMode, "<f4")
        : formatPixelLabelValue(state.dataRaw[idx], zoom, formatMode);
      if (maskReady && state.maskRaw) {
        const maskValue = state.maskRaw[idx];
        if (maskValue & 1) {
          text = "G";
        } else if (maskValue & 0x1e) {
          text = "D";
        }
      }
      if (state.maskSaturatedEnabled && text !== "G" && text !== "D" && isSaturatedValue(state.dataRaw[idx], satMax)) {
        text = "S";
      }
      return text;
    }

    paintPixelLabels(pixelCtx, {
      view: screenView({
        zoom,
        zoomY,
        scrollX: getEffectiveScrollLeft(),
        scrollY: getEffectiveScrollTop(),
        offsetX,
        offsetY,
      }),
      x0: startX,
      y0: startY,
      x1: endX,
      y1: endY,
      frameWidth: state.width,
      labelAt: resolvePixelLabelText,
      float: isFloatLabelMode,
      halo: cells <= pixelLabelHaloMaxLabels,
    });
  }

  function schedulePixelOverlay() {
    if (isPixelOverlayInteractionActive()) {
      deferPixelOverlayRedraw();
      return;
    }
    if (pixelOverlayScheduled) return;
    pixelOverlayScheduled = true;
    window.requestAnimationFrame(() => {
      pixelOverlayScheduled = false;
      drawPixelOverlay();
    });
  }

  function schedulePeakOverlay() {
    if (!peakOverlay || !peakCtx) return;
    if (peakOverlayScheduled) return;
    peakOverlayScheduled = true;
    window.requestAnimationFrame(() => {
      peakOverlayScheduled = false;
      drawPeakOverlay();
    });
  }

  // The image->screen map the painters take: zoom, the anisotropic-pixel
  // stretch, the scroll position and the centring offset, in one affine map.
  function currentView() {
    const zoom = state.zoom || 1;
    return screenView({
      zoom,
      zoomY: zoom * (state.pixelAspect || 1),
      scrollX: getEffectiveScrollLeft(),
      scrollY: getEffectiveScrollTop(),
      offsetX: state.renderOffsetX || 0,
      offsetY: state.renderOffsetY || 0,
    });
  }

  // The overlays' halos follow the image's background (overlay_tone_utils.js).
  // The resolution overlay is not redrawn with the image, so a change of
  // colour map or Invert is noticed here and passed on.
  let lastTone = null;
  function currentTone() {
    const tone = imageToneFor(state.colormap, state.invert);
    if (lastTone !== null && tone !== lastTone) scheduleResolutionOverlay();
    lastTone = tone;
    return tone;
  }

  function drawPeakOverlay() {
    const tone = currentTone();
    if (!peakOverlay || !peakCtx || !canvasWrap) return;
    const metrics = syncOverlayCanvas(peakOverlay, peakCtx);
    if (!metrics) return;
    const { width, height } = metrics;
    peakCtx.clearRect(0, 0, width, height);
    if (!state.hasFrame) return;

    const externalPeakSets = Array.isArray(analysisState.externalPeakSets)
      ? analysisState.externalPeakSets
      : [];
    const peaks =
      analysisState.peaksEnabled && Array.isArray(analysisState.peaks) ? analysisState.peaks : [];
    const extremes = analysisState.minmaxEnabled ? analysisState.minmaxFound || [] : [];
    const reflections = Array.isArray(analysisState.xdsMarkers) ? analysisState.xdsMarkers : [];
    if (!peaks.length && !externalPeakSets.length && !extremes.length && !reflections.length) return;

    const view = currentView();
    // Under the other markers: XDS's reflections are the background the
    // Peak Finder's spots and the extremes are read against.
    paintXdsReflections(peakCtx, {
      items: reflections,
      found: analysisState.xdsFound || null,
      hovered: analysisState.xdsHovered || null,
      labelMode: analysisState.xdsLabelMode || "auto",
      view,
      width,
      height,
      colors: xdsColorsFor(tone),
      labelColors: overlayColorsFor(tone),
    });
    paintPeakMarkers(peakCtx, {
      peaks,
      selectedPeaks: analysisState.selectedPeaks || [],
      externalPeakSets,
      view,
      width,
      height,
      colors: overlayColorsFor(tone),
    });
    paintMinMaxMarkers(peakCtx, {
      pixels: extremes,
      selected: analysisState.minmaxSelected || [],
      view,
      width,
      height,
      colors: minmaxColorsFor(tone),
    });
  }

  function scheduleResolutionOverlay() {
    if (!resolutionOverlay || !resolutionCtx) return;
    if (resolutionOverlayScheduled) return;
    resolutionOverlayScheduled = true;
    window.requestAnimationFrame(() => {
      resolutionOverlayScheduled = false;
      drawResolutionOverlay();
    });
  }

  function getGeometryCacheKey(params) {
    if (!params || params.mode !== "geometry" || !params.geometry) return "";
    return [
      String(params.geometrySource || params.geometry?.source || ""),
      String(params.energyEv || ""),
      // A hand-entered 2θ builds its panel from the pixel size too.
      String(params.pixelSizeUm || ""),
      String(params.twoThetaDeg ?? ""),
      Number.isFinite(params.distanceMm) ? Number(params.distanceMm).toFixed(4) : "",
      Number.isFinite(params.centerX) ? Number(params.centerX).toFixed(4) : "",
      Number.isFinite(params.centerY) ? Number(params.centerY).toFixed(4) : "",
      params.rings.map((value) => Number(value).toFixed(6)).join(","),
      (params.reference?.lines || []).map((line) => Number(line.d).toFixed(6)).join(","),
    ].join("|");
  }

  function getGeometryRingCache(params) {
    const cacheKey = getGeometryCacheKey(params);
    if (!cacheKey) {
      geometryRingCacheKey = "";
      geometryRingCache = new Map();
      return geometryRingCache;
    }
    if (cacheKey === geometryRingCacheKey) {
      return geometryRingCache;
    }
    geometryRingCacheKey = cacheKey;
    geometryRingCache = buildGeometryRingCache(params);
    return geometryRingCache;
  }

  function drawResolutionOverlay() {
    if (!resolutionOverlay || !resolutionCtx || !canvasWrap) return;
    const metrics = syncOverlayCanvas(resolutionOverlay, resolutionCtx);
    if (!metrics) return;
    const { width, height } = metrics;
    resolutionCtx.clearRect(0, 0, width, height);
    updateRingsSectionState();
    if (!analysisState.ringsEnabled || !state.hasFrame) return;
    const params = getRingParams();
    // The ROI is drawn on its own canvas but shares the screen, so the ring
    // labels are told where it is and place themselves off it.
    const roiBounds = getRoiImageBounds?.() || null;
    paintResolutionRings(resolutionCtx, {
      params,
      view: currentView(),
      geometryCache: getGeometryRingCache(params),
      pixelAspect: state.pixelAspect || 1,
      activeHandle: getRingInteractionState?.().handle || null,
      avoidImageRects: roiBounds ? [roiBounds] : [],
      colors: overlayColorsFor(imageToneFor(state.colormap, state.invert)),
    });
  }

  return {
    schedulePixelOverlay,
    drawPixelOverlay,
    clearPixelOverlay,
    deferPixelOverlayRedraw,
    schedulePeakOverlay,
    drawPeakOverlay,
    scheduleResolutionOverlay,
    drawResolutionOverlay,
  };
}
