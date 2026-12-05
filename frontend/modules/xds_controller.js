/**
 * Analysis -> XDS Results: an XDS processing run next to the data it came
 * from.
 *
 * Load the folder XDS wrote to and the section shows the crystal and how the
 * data set went, and offers:
 *
 * - XDS geometry for the rings and d: the refined detector geometry
 *   (GXPARM.XDS, ...), on by default when the run is refined and fits the
 *   data, so the resolution rings and the d readout are right even when the
 *   data's own beam centre and distance are not -- which is how this came
 *   about: a beamline whose files all said (1077, 1107) and 110 mm, off the
 *   detector, where XDS refined (483, 165) and 39.8 mm. It is its own source
 *   of geometry (geometry_params_controller.js `setRunGeometryFile`), not the
 *   manual override: ticking it used to switch the override on and mark
 *   values nobody typed as manual.
 * - Reflections on the image: the switch in the section's title draws the
 *   reflections of XDS_ASCII.HKL (xds_reflection_painter.js). In Auto, each
 *   one that has part of its intensity on the frames in view, by its width
 *   along the rotation (XDS's reflecting range), so a spot on the image has a
 *   marker even when its reflection is centred a few frames away. Pointing at
 *   one adds hkl, I/σ, d and its share of the frame to the cursor readout; a
 *   click pins it, and Find hkl goes to each observation of one.
 * - Per image: values of INTEGRATE.LP plotted against the frame, two at a
 *   time, zoomable, and a click goes there (xds_frame_plot.js).
 * - Statistics…: CORRECT.LP and IDXREF.LP in a dialog (xds_stats_dialog.js).
 *
 * The run stays when another file is opened, and is checked against it:
 * the detector, pixel, wavelength and the run's template. When they disagree
 * the run is kept but its geometry and reflections are set aside, with the
 * reason and Use anyway; picking a run by mistake is easy, since every
 * collection of a session can share a template name. A file that had a run
 * of its own gets that one back.
 */

import { failureDetail, fetchJSON } from "./http.js";
import { formatNumber, onLanguageChange, t } from "./i18n.js";
import { chooseNativePath } from "./native_picker.js";
import { copyText } from "./clipboard_copy.js";
import { setControlAvailability } from "./control_availability.js";
import { setSectionBadgeState, setSummaryChip } from "./section_badges.js";
import { getGeometryScopeKey } from "./geometry_override_utils.js";
import { createXdsFramePlot } from "./xds_frame_plot.js";
import { createXdsStatsDialog } from "./xds_stats_dialog.js";
import { exportPlotCsv, exportPlotPng } from "./xds_plot_export.js";
import { XDS_LABEL_MODES } from "./xds_reflection_painter.js";
import { buildFacts } from "./xds_facts.js";
import {
  XDS_SPREAD_DEFAULT,
  alignmentCheck,
  PER_IMAGE_SERIES,
  clampSpread,
  covers,
  failedFrames,
  fetchFrames,
  hklText,
  nearestReflection,
  parseHklQuery,
  perImageOptions,
  reachFrames,
  reflectionsToShow,
  runFile,
  runFolder,
  runMismatches,
  seriesPoints,
  templateMatchesFile,
  viewFrames,
  withRecent,
} from "./xds_run_utils.js";

export const XDS_RUNS_STORAGE_KEY = "albis.xdsRuns";
export const XDS_PREFS_STORAGE_KEY = "albis.xds";
const MAX_REMEMBERED_RUNS = 50;

function readStorage(key, fallback) {
  try {
    const raw = globalThis.localStorage?.getItem(key);
    const value = raw ? JSON.parse(raw) : null;
    return value && typeof value === "object" ? value : fallback;
  } catch {
    return fallback;
  }
}

function writeStorage(key, value) {
  try {
    globalThis.localStorage?.setItem(key, JSON.stringify(value));
  } catch {
    // Private mode or a full store: simply not remembered.
  }
}

const basename = (path) => String(path || "").split(/[\\/]/).filter(Boolean).pop() || "";

export function createXdsController({ core, state, analysisState, elements, callbacks }) {
  const {
    xdsToggle,
    xdsStateEl,
    xdsSummaryEl,
    xdsRunRow,
    xdsRunName,
    xdsChange,
    xdsClear,
    xdsSource,
    xdsPath,
    xdsBrowse,
    xdsRecent,
    xdsRecentField,
    xdsRun,
    xdsFacts,
    xdsStatsBtn,
    xdsUseGeometry,
    xdsGeometryHint,
    xdsUseAnyway,
    xdsGeometry,
    xdsReflections,
    xdsSpreadAuto,
    xdsSpread,
    xdsLabels,
    xdsFind,
    xdsFindNext,
    xdsReflectionHint,
    xdsCountStrong,
    xdsCountMedium,
    xdsCountWeak,
    xdsPlotCard,
    xdsSeries,
    xdsSeries2,
    xdsPlot,
    xdsPlotTooltip,
    xdsPlotBack,
    xdsPlotCsv,
    xdsPlotPng,
    xdsPlotResize,
    canvasWrap,
  } = elements;
  const {
    apiBase,
    theme,
    setStatus,
    isBackendLocal = () => false,
    openFileBrowser,
    openModal,
    closeModal,
    setRunGeometryFile,
    getGeometryFileOrigin = () => "",
    getSourceGeometry = () => ({}),
    getRingParams = () => null,
    showRings,
  } = callbacks;

  const prefs = readStorage(XDS_PREFS_STORAGE_KEY, {});
  const runs = readStorage(XDS_RUNS_STORAGE_KEY, {});
  let enabled = Boolean(prefs.enabled);
  let spreadAuto = prefs.spreadAuto !== false;
  let spread = clampSpread(prefs.spread ?? XDS_SPREAD_DEFAULT);
  let seriesKey = typeof prefs.series === "string" ? prefs.series : "scale";
  let series2Key = typeof prefs.series2 === "string" ? prefs.series2 : "";
  let labelMode = XDS_LABEL_MODES.includes(prefs.labels) ? prefs.labels : "auto";
  let recent = withRecent(prefs.recent, "");
  // The runs whose geometry choice differs from the default, by folder: a
  // refined run's switched off ("folder"), a starting one's switched on
  // ("+folder"). Anything else follows the default.
  const geometryChoice = new Set(Array.isArray(prefs.geometryOff) ? prefs.geometryOff : []);

  let folder = "";
  let summary = null;
  let loading = false;
  let error = "";
  let editing = false;
  let scope = null;
  // A run checked against the open data and found to disagree is set aside
  // until Use anyway, which holds for that run and that file.
  let forced = "";
  let batch = null;
  let batchRequest = "";
  let found = { query: "", items: [], index: -1 };
  let pinned = null;
  let hovered = null;
  let loadToken = 0;
  // Whether the run's strong reflections sit on the open data's spots, per
  // file or series: the last frame that had enough of them to say.
  const alignment = new Map();

  analysisState.xdsMarkers = [];
  analysisState.xdsFound = null;
  analysisState.xdsHovered = null;
  analysisState.xdsLabelMode = labelMode;

  const plot =
    xdsPlot && xdsPlotCard
      ? createXdsFramePlot({
          container: xdsPlotCard,
          canvas: xdsPlot,
          tooltip: xdsPlotTooltip,
          backButton: xdsPlotBack,
          resizeHandle: xdsPlotResize,
          theme,
          onPickFrame: (frame) => core.framePlayback?.requestFrame(frame),
          describe: () => t("xds.plot.aria", { series: seriesLabel(seriesKey) }),
        })
      : null;

  const dialog = createXdsStatsDialog({
    elements: {
      modal: elements.xdsStatsModal,
      closeBtn: elements.xdsStatsClose,
      doneBtn: elements.xdsStatsDone,
      source: elements.xdsStatsSource,
      ringsBtn: elements.xdsStatsRings,
      copyBtn: elements.xdsStatsCopy,
    },
    callbacks: {
      openModal,
      closeModal,
      showRings: (values) => {
        showRings?.(values);
        setStatus?.(t("xds.stats.rings_shown", { count: values.length }));
      },
      copy: async (text) => {
        const copied = await copyText(text);
        setStatus?.(t(copied ? "xds.stats.copied" : "xds.copy.failed"), copied ? {} : { tone: "warning" });
      },
    },
  });

  function savePrefs() {
    writeStorage(XDS_PREFS_STORAGE_KEY, {
      enabled,
      spreadAuto,
      spread,
      series: seriesKey,
      series2: series2Key,
      labels: labelMode,
      recent,
      geometryOff: [...geometryChoice].slice(-MAX_REMEMBERED_RUNS),
    });
  }

  function rememberRun(path) {
    if (!scope) return;
    if (path) runs[scope] = path;
    else delete runs[scope];
    const keys = Object.keys(runs);
    keys.slice(0, Math.max(0, keys.length - MAX_REMEMBERED_RUNS)).forEach((key) => delete runs[key]);
    writeStorage(XDS_RUNS_STORAGE_KEY, runs);
  }

  function seriesLabel(key) {
    const meta = PER_IMAGE_SERIES.find((series) => series.key === key);
    return meta ? t(meta.label) : "";
  }

  function scheduleOverlay() {
    core.overlayRender?.schedulePeakOverlay();
  }

  // ---- the run and the open data ---------------------------------------------

  /**
   * How the run and the open data compare: `reasons` that say it may be
   * another data set's (the detector, pixel, wavelength, template), `frames`
   * when only the frame count differs -- a run of 3600 frames beside the
   * first data file of 100 is the same data -- and whether the template
   * names this file (`template`: true, false, or null without one).
   */
  function comparison() {
    if (!summary || !state.hasFrame) return { reasons: [], frames: null, template: null };
    const source = analysisState.geometrySource?.values || {};
    const issues = runMismatches(summary, {
      width: state.width,
      height: state.height,
      // The source's own values: with the run's geometry in use, the ones in
      // effect are the run's, and would always agree.
      pixelSizeUm: source.pixelSizeXUm ?? null,
      energyEv: source.energyEv ?? getRingParams()?.energyEv ?? null,
      frameCount: state.frameCount,
    });
    const reasons = issues
      .filter((issue) => issue.key !== "frames")
      .map((issue) => t(`xds.mismatch.${issue.key}`, { xds: issue.xds, data: issue.data }));
    const template = templateMatchesFile(summary.data?.template, state.file);
    if (template === false) {
      reasons.push(t("xds.mismatch.template", { template: summary.data.template, file: basename(state.file) }));
    }
    if (alignment.get(alignmentKey())?.aligned === false) reasons.push(t("xds.mismatch.spots"));
    return { reasons, frames: issues.find((issue) => issue.key === "frames") || null, template };
  }

  function alignmentKey() {
    return `${folder}|${scope}`;
  }

  function forcedKey() {
    return `${folder}|${scope}`;
  }

  /** Set aside: the run disagrees with the open data and Use anyway was not chosen. */
  function suspended() {
    return comparison().reasons.length > 0 && forced !== forcedKey();
  }

  async function loadRun(path, { remember = true } = {}) {
    const nextFolder = runFolder(path);
    if (!nextFolder) return;
    const token = (loadToken += 1);
    folder = nextFolder;
    loading = true;
    error = "";
    summary = null;
    editing = false;
    resetReflections();
    if (xdsPath) xdsPath.value = folder;
    render();
    try {
      const data = await fetchJSON(`${apiBase}/xds/run?path=${encodeURIComponent(folder)}`);
      if (token !== loadToken) return;
      summary = data;
      recent = withRecent(recent, folder);
      savePrefs();
      if (remember) rememberRun(folder);
    } catch (err) {
      if (token !== loadToken) return;
      console.error(err);
      error = failureDetail(err) || t("xds.state.failed");
      editing = true;
    } finally {
      if (token === loadToken) {
        loading = false;
        plot?.resetView();
        renderSeriesOptions();
        applyGeometry();
        render();
        updateReflections();
      }
    }
  }

  function resetReflections() {
    batch = null;
    batchRequest = "";
    found = { query: "", items: [], index: -1 };
    pinned = null;
    hovered = null;
    analysisState.xdsMarkers = [];
    analysisState.xdsFound = null;
  }

  function clearRun() {
    loadToken += 1;
    rememberRun("");
    folder = "";
    summary = null;
    loading = false;
    error = "";
    editing = false;
    forced = "";
    resetReflections();
    if (xdsPath) xdsPath.value = "";
    applyGeometry();
    scheduleOverlay();
    renderSeriesOptions();
    render();
  }

  /** A new file or series: its own run if it had one, else the run stays and is checked again. */
  function followScope() {
    const next = getGeometryScopeKey(state, state.file) || "";
    if (next === scope) return;
    scope = next;
    found = { query: "", items: [], index: -1 };
    pinned = null;
    analysisState.xdsFound = null;
    const remembered = typeof runs[scope] === "string" ? runs[scope] : "";
    if (remembered && remembered !== folder) {
      void loadRun(remembered, { remember: false });
      return;
    }
    applyGeometry();
  }

  /** Once the new file's metadata is in: a kept run that fits it becomes its run too. */
  function adoptIfFitting() {
    if (!summary || !state.hasFrame || !scope || runs[scope] === folder) return;
    if (!comparison().reasons.length) rememberRun(folder);
  }

  // ---- geometry -------------------------------------------------------------

  function runGeometryFile() {
    return summary?.geometry?.file && folder ? runFile(folder, summary.geometry.file) : "";
  }

  /** Whether the run's geometry is wanted: by default when XDS refined it. */
  function geometryWanted() {
    if (!summary?.geometry) return false;
    if (summary.geometry.kind === "refined") return !geometryChoice.has(folder);
    return geometryChoice.has(`+${folder}`);
  }

  function applyGeometry() {
    const use = Boolean(runGeometryFile()) && geometryWanted() && !suspended();
    setRunGeometryFile?.(use ? runGeometryFile() : "");
  }

  function setUseGeometry(use) {
    geometryChoice.delete(folder);
    geometryChoice.delete(`+${folder}`);
    const refined = summary?.geometry?.kind === "refined";
    if (!use && refined) geometryChoice.add(folder);
    if (use && !refined) geometryChoice.add(`+${folder}`);
    savePrefs();
    applyGeometry();
    render();
  }

  // ---- reflections ----------------------------------------------------------

  function view() {
    return viewFrames({ frameIndex: state.frameIndex, frameSum: state.frameSum, frameCount: state.frameCount });
  }

  /** Whether the view is several frames (Sum on): the counts and shares say "in view". */
  function summed() {
    const current = view();
    return current.last > current.first;
  }

  /** null for Auto, else the frames either side; Auto needs the widths a file may lack. */
  function spreadInUse() {
    if (!spreadAuto) return spread;
    return batch && !batch.width ? spread : null;
  }

  async function fetchBatch(frames) {
    const key = `${folder}|${frames.first}|${frames.last}`;
    if (batchRequest === key) return;
    batchRequest = key;
    try {
      const data = await fetchJSON(
        `${apiBase}/xds/reflections?path=${encodeURIComponent(folder)}&first=${frames.first}&last=${frames.last}`,
      );
      if (batchRequest !== key) return;
      batch = data;
      updateReflections();
    } catch (err) {
      if (batchRequest !== key) return;
      console.error(err);
      batchRequest = "";
      error = failureDetail(err) || t("xds.state.failed");
      render();
    }
  }

  /**
   * The reflections on screen, and the check that they sit on the frame's
   * spots. The reflections are fetched for the check even while the overlay
   * is off or the run is set aside: the check is what can set it aside.
   */
  function updateReflections() {
    if (!summary?.reflections || !state.hasFrame) {
      analysisState.xdsMarkers = [];
      scheduleOverlay();
      renderReflections();
      return;
    }
    const current = view();
    const reach = reachFrames(current, spreadInUse());
    if (!covers(batch, reach)) void fetchBatch(fetchFrames(reach));
    const items = batch ? reflectionsToShow(batch, current, spreadInUse()) : [];
    checkAlignment(items);
    analysisState.xdsMarkers = enabled && !suspended() ? items : [];
    scheduleOverlay();
    renderReflections();
  }

  function checkAlignment(items) {
    const result = alignmentCheck(state.dataRaw, state.width, state.height, items);
    if (!result) return;
    const key = alignmentKey();
    const before = alignment.get(key)?.aligned;
    alignment.set(key, result);
    if (before !== result.aligned) {
      applyGeometry();
      render();
    }
  }

  /** Called whenever the frame or the file changes (with the Peak Finder's schedule). */
  function onFrameChange() {
    followScope();
    adoptIfFitting();
    applyGeometry();
    plot?.setShown(view());
    updateReflections();
    render();
  }

  // ---- find, hover and pin --------------------------------------------------

  function goTo(item) {
    analysisState.xdsFound = item;
    const frame = Math.max(0, Math.floor(item.z));
    if (frame !== state.frameIndex) core.framePlayback?.requestFrame(frame);
    core.overviewViewport?.setViewCenter(item.x + 0.5, item.y + 0.5);
    scheduleOverlay();
  }

  async function findNext() {
    if (!summary?.reflections) return;
    const query = String(xdsFind?.value || "").trim();
    const hkl = parseHklQuery(query);
    if (!hkl) {
      found = { query: "", items: [], index: -1 };
      analysisState.xdsFound = pinned;
      writeHint(xdsReflectionHint, query ? t("xds.find.invalid") : "");
      scheduleOverlay();
      return;
    }
    if (!enabled) setEnabled(true);
    if (found.query !== hkl.join(" ")) {
      try {
        const data = await fetchJSON(
          `${apiBase}/xds/find?path=${encodeURIComponent(folder)}&h=${hkl[0]}&k=${hkl[1]}&l=${hkl[2]}`,
        );
        const items = reflectionsToShow(data, { first: 0, last: Number.MAX_SAFE_INTEGER }, 0);
        found = { query: hkl.join(" "), items, index: -1 };
      } catch (err) {
        console.error(err);
        setStatus?.(t("xds.find.failed"), { tone: "error", detail: failureDetail(err) });
        return;
      }
    }
    if (!found.items.length) {
      analysisState.xdsFound = null;
      writeHint(xdsReflectionHint, t("xds.find.none", { hkl: found.query }));
      scheduleOverlay();
      return;
    }
    found.index = (found.index + 1) % found.items.length;
    const item = found.items[found.index];
    // The open data can hold fewer frames than XDS read: say so, and stay.
    const beyond = Math.floor(item.z) >= state.frameCount;
    if (!beyond) goTo(item);
    pinned = null;
    writeHint(
      xdsReflectionHint,
      t(beyond ? "xds.find.beyond" : "xds.find.result", {
        hkl: hklText(item),
        index: found.index + 1,
        count: found.items.length,
        frame: Math.floor(item.z) + 1,
      }),
    );
  }

  function percent(share) {
    return Number.isFinite(share) ? Math.round(share * 100) : null;
  }

  /** hkl, I/σ, d and its share of this frame, for the cursor readout. */
  /** The reflection under the pointer: labelled on the image while it is there. */
  function setHovered(item) {
    if (item === hovered) return;
    hovered = item;
    analysisState.xdsHovered = item;
    scheduleOverlay();
  }

  /** Screen pixels the box beside the cursor takes, about, for choosing its side. */
  const READOUT_BOX = { width: 320, height: 28 };

  /**
   * The reflection under the cursor, for the readout (mask_cursor_controller):
   * `full` for the status bar (hkl, I/σ, its share of the view, the frame it
   * is centred on), `short` for the box beside the cursor (I/σ: the label on
   * the image names it), and `side`, where that box covers fewer of the
   * other reflections. null off a reflection.
   */
  function cursorReflection(index) {
    const markers = analysisState.xdsMarkers;
    if (!enabled || !markers?.length || !state.width) {
      setHovered(null);
      return null;
    }
    const ix = index % state.width;
    const iy = Math.floor(index / state.width);
    const zoom = state.zoom || 1;
    const item = nearestReflection(markers, ix, iy, Math.max(2, 8 / zoom));
    setHovered(item);
    if (!item) return null;
    const iSigma = Number.isFinite(item.iSigma) ? item.iSigma.toFixed(1) : "–";
    const share = percent(item.share);
    let full = t("xds.cursor_note", { hkl: hklText(item), i_sigma: iSigma }).trim();
    if (share !== null) full += t(summed() ? "xds.cursor_share_view" : "xds.cursor_share", { share });
    full += t("xds.cursor_centre", { frame: Math.floor(item.z) + 1 });
    return { full, short: t("xds.cursor_short", { i_sigma: iSigma }), side: readoutSide(markers, item, zoom) };
  }

  /** The side of the pointer with fewer reflections where the box would go. */
  function readoutSide(markers, item, zoom) {
    const reach = READOUT_BOX.width / zoom;
    const band = (3 * READOUT_BOX.height) / zoom;
    let right = 0;
    let left = 0;
    for (const other of markers) {
      if (other === item || Math.abs(other.y - item.y) > band) continue;
      const dx = other.x - item.x;
      if (dx > 0 && dx < reach) right += 1;
      else if (dx < 0 && -dx < reach) left += 1;
    }
    return left < right ? "left" : "right";
  }

  function pinnedText(item) {
    const share = percent(item.share);
    const text = t("xds.pinned", {
      hkl: hklText(item),
      intensity: Number.isFinite(item.intensity) ? formatNumber(Math.round(item.intensity)) : "–",
      sigma: Number.isFinite(item.sigma) ? formatNumber(Math.round(item.sigma)) : "–",
      i_sigma: Number.isFinite(item.iSigma) ? item.iSigma.toFixed(1) : "–",
      d: Number.isFinite(item.d) ? item.d.toFixed(2) : "–",
      frame: Math.floor(item.z) + 1,
    });
    return share === null ? text : text + t(summed() ? "xds.pinned_share_view" : "xds.pinned_share", { share });
  }

  /** A click on a reflection pins it: marked, and described under the legend. */
  function pin(item) {
    pinned = item;
    found = { query: "", items: [], index: -1 };
    analysisState.xdsFound = item;
    writeHint(xdsReflectionHint, item ? pinnedText(item) : "");
    scheduleOverlay();
    if (!item) renderReflections();
  }

  // ---- rendering ------------------------------------------------------------

  function writeHint(element, text) {
    if (!element) return;
    element.textContent = text || "";
    element.classList.toggle("is-hidden", !text);
  }

  function renderFacts() {
    if (!xdsFacts) return;
    xdsFacts.replaceChildren(...(summary ? buildFacts(summary, getSourceGeometry() || {}) : []));
  }

  function renderGeometry() {
    const file = runGeometryFile();
    const aside = suspended();
    if (xdsUseGeometry) {
      xdsUseGeometry.checked = Boolean(file) && geometryWanted();
      // A checkbox is plainly disabled; the hint under it says why.
      xdsUseGeometry.disabled = !file;
      xdsUseGeometry.closest("label")?.classList.toggle("is-disabled", !file);
    }
    let hint = "";
    if (!file) hint = t("xds.geometry.none");
    else if (aside && geometryWanted()) hint = t("xds.geometry.set_aside");
    else if (geometryWanted() && getGeometryFileOrigin() === "override") hint = t("xds.geometry.override_wins");
    else if (summary.geometry.kind === "starting") hint = t("xds.geometry.starting", { file: summary.geometry.file });
    else hint = t("xds.geometry.refined", { file: summary.geometry.file });
    writeHint(xdsGeometryHint, hint);
    if (xdsUseAnyway) xdsUseAnyway.hidden = !aside;
  }

  function renderReflections() {
    const markers = analysisState.xdsMarkers || [];
    const onView = markers.filter((item) => item.away === 0);
    const count = (band) => onView.filter((item) => item.band === band).length;
    if (xdsCountStrong) xdsCountStrong.textContent = String(count("strong"));
    if (xdsCountMedium) xdsCountMedium.textContent = String(count("medium"));
    if (xdsCountWeak) xdsCountWeak.textContent = String(count("weak"));
    if (xdsSpreadAuto) xdsSpreadAuto.checked = spreadAuto;
    if (xdsLabels && document.activeElement !== xdsLabels) xdsLabels.value = labelMode;
    if (xdsSpread) {
      xdsSpread.disabled = spreadAuto;
      if (document.activeElement !== xdsSpread) xdsSpread.value = String(spread);
    }
    if (!found.items.length && !pinned) {
      let hint = "";
      if (summary && !summary.reflections) hint = t("xds.reflections.none_in_run");
      else if (spreadAuto && batch && !batch.width) hint = t("xds.reflections.no_widths", { spread });
      else if (batch?.truncated) hint = t("xds.reflections.truncated", { shown: batch.h.length, total: batch.total });
      writeHint(xdsReflectionHint, hint);
    }
    renderChrome();
  }

  function fillSelect(select, options, value, { none = false } = {}) {
    if (!select) return;
    const entries = options.map((series) => {
      const option = document.createElement("option");
      option.value = series.key;
      option.textContent = t(series.label);
      return option;
    });
    if (none) {
      const option = document.createElement("option");
      option.value = "";
      option.textContent = t("xds.per_image.second_none");
      entries.unshift(option);
    }
    select.replaceChildren(...entries);
    select.value = value;
    select.disabled = !options.length;
  }

  function renderSeriesOptions() {
    const options = perImageOptions(summary);
    if (options.length && !options.some((series) => series.key === seriesKey)) seriesKey = options[0].key;
    if (series2Key && (series2Key === seriesKey || !options.some((series) => series.key === series2Key))) series2Key = "";
    fillSelect(xdsSeries, options, seriesKey);
    fillSelect(
      xdsSeries2,
      options.filter((series) => series.key !== seriesKey),
      series2Key,
      { none: true },
    );
    renderPlot();
  }

  function seriesData(key) {
    const meta = PER_IMAGE_SERIES.find((series) => series.key === key);
    return { key, label: seriesLabel(key), step: Boolean(meta?.step), points: summary ? seriesPoints(summary, key) : [] };
  }

  function renderPlot() {
    if (!plot) return;
    plot.setData({
      first: seriesData(seriesKey),
      second: series2Key ? seriesData(series2Key) : null,
      failed: summary ? failedFrames(summary) : [],
      frameCount: state.frameCount,
    });
    plot.setShown(view());
  }

  function renderRecent() {
    if (!xdsRecent || !xdsRecentField) return;
    const entries = recent.filter((entry) => entry !== folder);
    xdsRecentField.hidden = !entries.length;
    const placeholder = document.createElement("option");
    placeholder.value = "";
    placeholder.textContent = t("xds.recent");
    xdsRecent.replaceChildren(
      placeholder,
      ...entries.map((entry) => {
        const option = document.createElement("option");
        option.value = entry;
        option.textContent = basename(entry);
        option.title = entry;
        return option;
      }),
    );
    xdsRecent.value = "";
  }

  /** The badge, the summary chip, the switch and what can be pressed. */
  function renderChrome() {
    if (xdsToggle) xdsToggle.checked = enabled;
    const markers = analysisState.xdsMarkers || [];
    const onView = markers.filter((item) => item.away === 0).length;
    const nearby = markers.length - onView;
    if (loading) {
      setSectionBadgeState(xdsStateEl, "loading", t("xds.state.loading"));
      setSummaryChip(xdsSummaryEl, t("xds.summary.loading"));
    } else if (error) {
      setSectionBadgeState(xdsStateEl, "warning", t("xds.state.error", { reason: error }));
      setSummaryChip(xdsSummaryEl, t("xds.summary.error"), "warning");
    } else if (!summary) {
      setSectionBadgeState(xdsStateEl, "empty", t("xds.state.load_hint"));
      setSummaryChip(xdsSummaryEl, t("summary.off"), "off");
    } else {
      const { reasons, frames, template } = comparison();
      const name = summary.folder;
      const aside = reasons.length && forced !== forcedKey();
      if (aside) {
        setSectionBadgeState(xdsStateEl, "warning", t("xds.state.set_aside", { reasons: reasons.join(" ") }));
      } else if (reasons.length) {
        setSectionBadgeState(xdsStateEl, "warning", t("xds.state.mismatch", { reasons: reasons.join(" ") }));
      } else if (frames) {
        setSectionBadgeState(
          xdsStateEl,
          "active",
          t("xds.state.loaded_partial", { folder: name, xds: frames.xds, data: frames.data }),
        );
      } else if (template) {
        setSectionBadgeState(xdsStateEl, "active", t("xds.state.matched", { folder: name }));
      } else {
        setSectionBadgeState(xdsStateEl, "active", t("xds.state.loaded", { folder: name }));
      }
      if (aside) setSummaryChip(xdsSummaryEl, t("xds.summary.set_aside"), "warning");
      else if (!enabled) setSummaryChip(xdsSummaryEl, t("xds.summary.loaded"));
      else if (!state.hasFrame) setSummaryChip(xdsSummaryEl, t("summary.waiting_frame"));
      else {
        // With Sum on, "on frame" would be wrong: the view is several frames.
        const key = summed() ? "xds.summary.count_view" : "xds.summary.count";
        if (nearby) setSummaryChip(xdsSummaryEl, t(`${key}_nearby`, { count: onView, nearby }), "active");
        else setSummaryChip(xdsSummaryEl, t(key, { count: onView }), "active");
      }
    }
    setControlAvailability(xdsFindNext, summary?.reflections ? "" : t("xds.reflections.none_in_run"));
    if (xdsFind) xdsFind.disabled = !summary?.reflections;
  }

  function render() {
    const hasRun = Boolean(summary);
    if (xdsRunRow) xdsRunRow.hidden = !hasRun || editing;
    if (xdsRunName) {
      xdsRunName.textContent = hasRun ? summary.folder : "";
      xdsRunName.title = folder;
    }
    if (xdsSource) xdsSource.hidden = hasRun && !editing;
    if (xdsRun) xdsRun.hidden = !hasRun;
    if (xdsGeometry) xdsGeometry.hidden = !hasRun;
    if (xdsReflections) xdsReflections.hidden = !summary?.reflections;
    if (xdsPlotCard) xdsPlotCard.hidden = !perImageOptions(summary).length;
    renderFacts();
    renderGeometry();
    renderRecent();
    renderReflections();
    if (dialog.isOpen() && summary) dialog.render();
  }

  function setEnabled(next) {
    enabled = Boolean(next);
    savePrefs();
    updateReflections();
  }

  // ---- exports --------------------------------------------------------------

  function plotExport() {
    return {
      state,
      summary,
      first: seriesData(seriesKey),
      second: series2Key ? seriesData(series2Key) : null,
      canvas: xdsPlot,
      theme,
      setStatus,
    };
  }

  // ---- listeners ------------------------------------------------------------

  xdsToggle?.addEventListener("change", () => setEnabled(xdsToggle.checked));
  xdsPath?.addEventListener("change", () => {
    const value = String(xdsPath.value || "").trim();
    if (value) void loadRun(value);
  });
  xdsBrowse?.addEventListener("click", async () => {
    if (isBackendLocal()) {
      try {
        const path = await chooseNativePath(apiBase, { kind: "folder", purpose: "xds_run" });
        if (path) void loadRun(path);
        return;
      } catch (err) {
        // 409: no native dialog here; ALBIS's own browser instead.
        if (err?.status !== 409) console.error(err);
      }
    }
    openFileBrowser?.("xds", xdsPath);
  });
  xdsRecent?.addEventListener("change", () => {
    if (xdsRecent.value) void loadRun(xdsRecent.value);
  });
  xdsChange?.addEventListener("click", () => {
    editing = true;
    render();
    xdsPath?.focus();
  });
  xdsClear?.addEventListener("click", () => clearRun());
  xdsUseGeometry?.addEventListener("change", () => setUseGeometry(xdsUseGeometry.checked));
  xdsUseAnyway?.addEventListener("click", () => {
    forced = forcedKey();
    applyGeometry();
    updateReflections();
    render();
  });
  xdsSpreadAuto?.addEventListener("change", () => {
    spreadAuto = xdsSpreadAuto.checked;
    savePrefs();
    updateReflections();
  });
  xdsSpread?.addEventListener("change", () => {
    spread = clampSpread(xdsSpread.value);
    savePrefs();
    updateReflections();
  });
  xdsLabels?.addEventListener("change", () => {
    labelMode = XDS_LABEL_MODES.includes(xdsLabels.value) ? xdsLabels.value : "auto";
    analysisState.xdsLabelMode = labelMode;
    savePrefs();
    scheduleOverlay();
  });
  xdsFind?.addEventListener("keydown", (event) => {
    if (event.key !== "Enter") return;
    event.preventDefault();
    void findNext();
  });
  xdsFind?.addEventListener("input", () => {
    if (String(xdsFind.value || "").trim()) return;
    found = { query: "", items: [], index: -1 };
    analysisState.xdsFound = pinned;
    scheduleOverlay();
    renderReflections();
  });
  xdsFindNext?.addEventListener("click", () => void findNext());
  xdsSeries?.addEventListener("change", () => {
    seriesKey = xdsSeries.value;
    savePrefs();
    renderSeriesOptions();
  });
  xdsSeries2?.addEventListener("change", () => {
    series2Key = xdsSeries2.value;
    savePrefs();
    renderPlot();
  });
  xdsPlotCsv?.addEventListener("click", () => summary && exportPlotCsv(plotExport()));
  xdsPlotPng?.addEventListener("click", () => summary && exportPlotPng(plotExport()));
  xdsStatsBtn?.addEventListener("click", () => summary && dialog.open(summary));

  // A click on the image that does not move pins the reflection under the
  // cursor (cursorReflection found it), or lets a pinned one go.
  let press = null;
  canvasWrap?.addEventListener("pointerdown", (event) => {
    press = event.button === 0 ? { x: event.clientX, y: event.clientY } : null;
  });
  canvasWrap?.addEventListener("pointerleave", () => setHovered(null));
  canvasWrap?.addEventListener("pointerup", (event) => {
    if (!press || !enabled) return;
    const still = Math.hypot(event.clientX - press.x, event.clientY - press.y) < 4;
    press = null;
    if (!still) return;
    if (hovered) pin(hovered);
    else if (pinned) pin(null);
  });

  onLanguageChange(() => {
    renderSeriesOptions();
    render();
  });
  globalThis.addEventListener?.("resize", () => plot?.draw());

  render();

  return {
    loadRun,
    clearRun,
    onFrameChange,
    cursorReflection,
    render,
    isEnabled: () => enabled,
    getSummary: () => summary,
    getFolder: () => folder,
    isSetAside: suspended,
  };
}
