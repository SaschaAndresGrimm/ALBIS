/**
 * Analysis -> XDS Results: an XDS processing run next to the data it came
 * from.
 *
 * Load the folder XDS wrote to and the section shows the crystal and how the
 * data set went, and offers four things:
 *
 * - Use XDS geometry: the refined detector geometry (GXPARM.XDS, ...) as the
 *   geometry file, so the resolution rings and the d readout are right even
 *   when the data's own beam centre and distance are not -- which is how this
 *   came about: a beamline whose files all said (1077, 1107) and 110 mm, off
 *   the detector, where XDS refined (483, 165) and 39.8 mm.
 * - Reflections on the image: the switch in the section's title draws the
 *   reflections of XDS_ASCII.HKL on the frame they were recorded on
 *   (xds_reflection_painter.js), with hkl, I/σ and d in the cursor readout,
 *   and Find hkl to go to each observation of one.
 * - Per image: one value of INTEGRATE.LP (scale, mosaicity, ...) plotted
 *   against the frame; a click goes there (xds_frame_plot.js).
 * - Statistics…: CORRECT.LP and IDXREF.LP in a dialog (xds_stats_dialog.js).
 *
 * And, with or without a run, Copy for XDS.INP: the geometry ALBIS is using,
 * as the lines XDS.INP wants, for the next run of XDS.
 *
 * The run is remembered per file or series, as the geometry file is scoped,
 * so stepping between collections brings each one's run back. Whether a run
 * belongs to the open data cannot be told from its template -- every
 * collection of a session can share one -- so the detector, the wavelength
 * and the frame count are compared and a difference is said, not refused.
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
import {
  XDS_SPREAD_DEFAULT,
  cellText,
  centreOnDetector,
  clampSpread,
  covers,
  failedFrames,
  fetchFrames,
  hklText,
  isRunFile,
  nearestReflection,
  parseHklQuery,
  perImageOptions,
  PER_IMAGE_SERIES,
  reflectionsToShow,
  runFile,
  runFolder,
  runMismatches,
  seriesPoints,
  shownFrames,
  spaceGroupText,
  viewFrames,
  xdsInpLines,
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
    // Private mode or a full store: the run is simply not remembered.
  }
}

export function createXdsController({ core, state, analysisState, elements, callbacks }) {
  const {
    xdsToggle,
    xdsStateEl,
    xdsSummaryEl,
    xdsPath,
    xdsBrowse,
    xdsClear,
    xdsRun,
    xdsFacts,
    xdsUseGeometry,
    xdsGeometryHint,
    xdsSpread,
    xdsFind,
    xdsFindNext,
    xdsReflectionHint,
    xdsCountStrong,
    xdsCountMedium,
    xdsCountWeak,
    xdsSeries,
    xdsPlot,
    xdsCopyInp,
    xdsStatsBtn,
  } = elements;
  const {
    apiBase,
    theme,
    setStatus,
    isBackendLocal = () => false,
    openFileBrowser,
    openModal,
    closeModal,
    setGeometryFile,
    clearGeometryFile,
    getActiveGeometryFile = () => "",
    getSourceGeometry = () => ({}),
    getRingParams = () => null,
    getResolvedGeometry = () => null,
    showRings,
  } = callbacks;

  const prefs = readStorage(XDS_PREFS_STORAGE_KEY, {});
  const runs = readStorage(XDS_RUNS_STORAGE_KEY, {});
  let enabled = Boolean(prefs.enabled);
  let spread = clampSpread(prefs.spread ?? XDS_SPREAD_DEFAULT);
  let seriesKey = typeof prefs.series === "string" ? prefs.series : "scale";

  let folder = "";
  let summary = null;
  let loading = false;
  let error = "";
  let scope = null;
  let batch = null;
  let batchRequest = "";
  let found = { query: "", items: [], index: -1 };
  let loadToken = 0;

  analysisState.xdsMarkers = [];
  analysisState.xdsFound = null;

  const plot = xdsPlot
    ? createXdsFramePlot({
        canvas: xdsPlot,
        theme,
        onPickFrame: (frame) => core.framePlayback?.requestFrame(frame),
        describe: () => t("xds.plot.aria", { series: t(seriesMeta()?.label || "xds.series.scale") }),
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
    writeStorage(XDS_PREFS_STORAGE_KEY, { enabled, spread, series: seriesKey });
  }

  function rememberRun(path) {
    if (!scope) return;
    if (path) runs[scope] = path;
    else delete runs[scope];
    const keys = Object.keys(runs);
    keys.slice(0, Math.max(0, keys.length - MAX_REMEMBERED_RUNS)).forEach((key) => delete runs[key]);
    writeStorage(XDS_RUNS_STORAGE_KEY, runs);
  }

  function seriesMeta() {
    return PER_IMAGE_SERIES.find((series) => series.key === seriesKey) || null;
  }

  function scheduleOverlay() {
    core.overlayRender?.schedulePeakOverlay();
  }

  // ---- the run --------------------------------------------------------------

  async function loadRun(path, { remember = true } = {}) {
    const nextFolder = runFolder(path);
    if (!nextFolder) return;
    const token = (loadToken += 1);
    folder = nextFolder;
    loading = true;
    error = "";
    summary = null;
    batch = null;
    batchRequest = "";
    found = { query: "", items: [], index: -1 };
    analysisState.xdsMarkers = [];
    analysisState.xdsFound = null;
    if (xdsPath) xdsPath.value = folder;
    render();
    try {
      const data = await fetchJSON(`${apiBase}/xds/run?path=${encodeURIComponent(folder)}`);
      if (token !== loadToken) return;
      summary = data;
      if (remember) rememberRun(folder);
    } catch (err) {
      if (token !== loadToken) return;
      console.error(err);
      error = failureDetail(err) || t("xds.state.failed");
    } finally {
      if (token === loadToken) {
        loading = false;
        renderSeriesOptions();
        render();
        updateReflections();
      }
    }
  }

  function clearRun({ forget = true } = {}) {
    loadToken += 1;
    if (usingRunGeometry()) clearGeometryFile?.();
    if (forget) rememberRun("");
    folder = "";
    summary = null;
    loading = false;
    error = "";
    batch = null;
    batchRequest = "";
    found = { query: "", items: [], index: -1 };
    analysisState.xdsMarkers = [];
    analysisState.xdsFound = null;
    if (xdsPath) xdsPath.value = "";
    scheduleOverlay();
    render();
  }

  /** A new file or series: bring back its run, or put the last one away. */
  function followScope() {
    const next = getGeometryScopeKey(state, state.file) || "";
    if (next === scope) return;
    scope = next;
    const remembered = typeof runs[scope] === "string" ? runs[scope] : "";
    if (remembered && remembered !== folder) {
      void loadRun(remembered, { remember: false });
    } else if (!remembered && folder) {
      clearRun({ forget: false });
    }
  }

  // ---- reflections ----------------------------------------------------------

  function view() {
    return viewFrames({ frameIndex: state.frameIndex, frameSum: state.frameSum, frameCount: state.frameCount });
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

  function updateReflections() {
    if (!enabled || !summary?.reflections || !state.hasFrame) {
      analysisState.xdsMarkers = [];
      scheduleOverlay();
      renderReflections();
      return;
    }
    const current = view();
    const shown = shownFrames(current, spread);
    if (!covers(batch, shown)) {
      void fetchBatch(fetchFrames(shown));
    }
    analysisState.xdsMarkers = covers(batch, shown) ? reflectionsToShow(batch, current, spread) : [];
    scheduleOverlay();
    renderReflections();
  }

  /** Called whenever the frame or the file changes (with the Peak Finder's schedule). */
  function onFrameChange() {
    followScope();
    if (summary) {
      renderFacts();
      renderGeometry();
    }
    plot?.setCurrent(view().first);
    updateReflections();
  }

  // ---- geometry -------------------------------------------------------------

  function runGeometryFile() {
    return summary?.geometry?.file && folder ? runFile(folder, summary.geometry.file) : "";
  }

  function usingRunGeometry() {
    return Boolean(folder) && isRunFile(getActiveGeometryFile(), folder);
  }

  function setUseGeometry(use) {
    const file = runGeometryFile();
    if (use && file) setGeometryFile?.(file);
    else if (!use && usingRunGeometry()) clearGeometryFile?.();
    render();
  }

  async function copyInpLines() {
    if (!state.hasFrame) {
      setStatus?.(t("summary.waiting_frame"), { tone: "warning" });
      return;
    }
    const params = getRingParams() || {};
    const values = getResolvedGeometry()?.values || {};
    const text = xdsInpLines({
      centerX: params.markerX,
      centerY: params.markerY,
      distanceMm: params.distanceMm,
      energyEv: params.energyEv,
      pixelSizeXUm: values.pixelSizeXUm,
      pixelSizeYUm: values.pixelSizeYUm,
      width: state.width,
      height: state.height,
    });
    if (!text) {
      setStatus?.(t("xds.copy_inp.missing"), { tone: "warning" });
      return;
    }
    const copied = await copyText(text);
    setStatus?.(t(copied ? "xds.copy_inp.done" : "xds.copy.failed"), copied ? {} : { tone: "warning" });
  }

  // ---- find hkl -------------------------------------------------------------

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
      analysisState.xdsFound = null;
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

  // ---- cursor ---------------------------------------------------------------

  /** hkl, I/σ and d of the reflection under the cursor, for the cursor readout. */
  function cursorNote(index) {
    const markers = analysisState.xdsMarkers;
    if (!enabled || !markers?.length || !state.width) return "";
    const ix = index % state.width;
    const iy = Math.floor(index / state.width);
    const radius = Math.max(1.5, 8 / (state.zoom || 1));
    const item = nearestReflection(markers, ix, iy, radius);
    if (!item) return "";
    return t("xds.cursor_note", {
      hkl: hklText(item),
      i_sigma: Number.isFinite(item.iSigma) ? item.iSigma.toFixed(1) : "–",
      d: Number.isFinite(item.d) ? item.d.toFixed(2) : "–",
    });
  }

  // ---- rendering ------------------------------------------------------------

  function writeHint(element, text) {
    if (!element) return;
    element.textContent = text || "";
    element.classList.toggle("is-hidden", !text);
  }

  function fact(label, value, note = "") {
    const dt = document.createElement("dt");
    dt.textContent = label;
    const dd = document.createElement("dd");
    dd.textContent = value;
    if (note) {
      const span = document.createElement("span");
      span.className = "xds-fact-note";
      span.textContent = note;
      dd.append(" ", span);
    }
    return [dt, dd];
  }

  function renderFacts() {
    if (!xdsFacts) return;
    xdsFacts.replaceChildren();
    if (!summary) return;
    const crystal = summary.crystal || {};
    const geometry = summary.geometry;
    const shells = summary.statistics?.shells || [];
    const high = shells.length ? shells[shells.length - 1].d_min : null;
    const items = [];
    if (crystal.space_group) items.push(fact(t("xds.fact.space_group"), spaceGroupText(crystal.space_group)));
    if (crystal.cell) items.push(fact(t("xds.fact.cell"), cellText(crystal.cell)));
    if (Number.isFinite(high)) items.push(fact(t("xds.fact.resolution"), `${high.toFixed(2)} Å`));
    if (Number.isFinite(crystal.isa)) items.push(fact(t("xds.fact.isa"), crystal.isa.toFixed(1)));
    if (geometry) {
      const source = getSourceGeometry() || {};
      const onDetector = centreOnDetector(source.centerX, source.centerY, geometry.nx, geometry.ny);
      const fileCentre = Number.isFinite(source.centerX) && Number.isFinite(source.centerY)
        ? t(onDetector ? "xds.fact.file_value" : "xds.fact.file_value_off", {
            value: `${Math.round(source.centerX * 10) / 10}, ${Math.round(source.centerY * 10) / 10}`,
          })
        : "";
      if (Number.isFinite(geometry.center_x_px)) {
        items.push(
          fact(
            t("xds.fact.beam_centre"),
            `${geometry.center_x_px.toFixed(1)}, ${geometry.center_y_px.toFixed(1)} px`,
            fileCentre,
          ),
        );
      }
      const fileDistance = Number.isFinite(source.distanceMm)
        ? t("xds.fact.file_value", { value: `${Math.round(source.distanceMm * 100) / 100} mm` })
        : "";
      items.push(fact(t("xds.fact.distance"), `${geometry.distance_mm.toFixed(2)} mm`, fileDistance));
    }
    if (summary.reflections) {
      items.push(fact(t("xds.fact.reflections"), formatNumber(summary.reflections.count)));
    }
    items.forEach(([dt, dd]) => xdsFacts.append(dt, dd));
  }

  function renderGeometry() {
    const file = runGeometryFile();
    if (xdsUseGeometry) {
      xdsUseGeometry.checked = usingRunGeometry();
      // A checkbox is plainly disabled; the hint under it says why.
      xdsUseGeometry.disabled = !file;
      xdsUseGeometry.closest("label")?.classList.toggle("is-disabled", !file);
    }
    let hint = "";
    if (!file) hint = t("xds.geometry.none");
    else if (summary.geometry.kind === "starting") hint = t("xds.geometry.starting", { file: summary.geometry.file });
    else hint = t("xds.geometry.refined", { file: summary.geometry.file });
    writeHint(xdsGeometryHint, hint);
  }

  function renderReflections() {
    const markers = analysisState.xdsMarkers || [];
    const onView = markers.filter((item) => item.away === 0);
    const count = (band) => onView.filter((item) => item.band === band).length;
    if (xdsCountStrong) xdsCountStrong.textContent = String(count("strong"));
    if (xdsCountMedium) xdsCountMedium.textContent = String(count("medium"));
    if (xdsCountWeak) xdsCountWeak.textContent = String(count("weak"));
    if (!found.items.length) {
      let hint = "";
      if (summary && !summary.reflections) hint = t("xds.reflections.none_in_run");
      else if (batch?.truncated) hint = t("xds.reflections.truncated", { shown: batch.h.length, total: batch.total });
      writeHint(xdsReflectionHint, hint);
    }
    renderChrome();
  }

  function renderSeriesOptions() {
    if (!xdsSeries) return;
    const options = perImageOptions(summary);
    xdsSeries.replaceChildren(
      ...options.map((series) => {
        const option = document.createElement("option");
        option.value = series.key;
        option.textContent = t(series.label);
        return option;
      }),
    );
    if (options.length && !options.some((series) => series.key === seriesKey)) seriesKey = options[0].key;
    xdsSeries.value = seriesKey;
    xdsSeries.disabled = !options.length;
    renderPlot();
  }

  function renderPlot() {
    if (!plot) return;
    const meta = seriesMeta();
    plot.setData({
      points: summary ? seriesPoints(summary, seriesKey) : [],
      step: Boolean(meta?.step),
      failed: summary ? failedFrames(summary) : [],
      frameCount: state.frameCount,
    });
    plot.setCurrent(view().first);
  }

  /**
   * What differs between the run and the open data: `reasons` that say it
   * may be another data set's, and `frames` when only the frame count does --
   * a run of 3600 frames beside the first data file of 100 is the same data.
   */
  function mismatches() {
    const issues = runMismatches(summary, {
      width: state.width,
      height: state.height,
      // The source's own pixel size: with the run's geometry in use, the one
      // in effect is the run's, and would always agree.
      pixelSizeUm: analysisState.geometrySource?.values?.pixelSizeXUm ?? null,
      energyEv: getRingParams()?.energyEv ?? null,
      frameCount: state.frameCount,
    });
    const reasons = issues
      .filter((issue) => issue.key !== "frames")
      .map((issue) => t(`xds.mismatch.${issue.key}`, { xds: issue.xds, data: issue.data }))
      .join(" ");
    return { reasons, frames: issues.find((issue) => issue.key === "frames") || null };
  }

  /** The badge, the summary chip, the switch and what can be pressed. */
  function renderChrome() {
    if (xdsToggle) xdsToggle.checked = enabled;
    const onView = (analysisState.xdsMarkers || []).filter((item) => item.away === 0).length;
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
      const { reasons, frames } = state.hasFrame ? mismatches() : { reasons: "", frames: null };
      if (reasons) setSectionBadgeState(xdsStateEl, "warning", t("xds.state.mismatch", { reasons }));
      else if (frames) {
        setSectionBadgeState(
          xdsStateEl,
          "active",
          t("xds.state.loaded_partial", { folder: summary.folder, xds: frames.xds, data: frames.data }),
        );
      } else setSectionBadgeState(xdsStateEl, "active", t("xds.state.loaded", { folder: summary.folder }));
      if (!enabled) setSummaryChip(xdsSummaryEl, t("xds.summary.loaded"));
      else if (!state.hasFrame) setSummaryChip(xdsSummaryEl, t("summary.waiting_frame"));
      else setSummaryChip(xdsSummaryEl, t("xds.summary.count", { count: onView }), "active");
    }
    setControlAvailability(xdsStatsBtn, summary ? "" : t("xds.state.load_hint"));
    setControlAvailability(xdsCopyInp, state.hasFrame ? "" : t("summary.waiting_frame"));
    const noReflections = summary && !summary.reflections ? t("xds.reflections.none_in_run") : "";
    setControlAvailability(xdsFindNext, summary ? noReflections : t("xds.state.load_hint"));
    if (xdsFind) xdsFind.disabled = !summary?.reflections;
    if (xdsClear) xdsClear.disabled = !folder;
  }

  function render() {
    if (xdsRun) xdsRun.hidden = !summary;
    renderFacts();
    if (summary) renderGeometry();
    renderReflections();
    if (dialog.isOpen() && summary) dialog.render();
  }

  function setEnabled(next) {
    enabled = Boolean(next);
    savePrefs();
    updateReflections();
  }

  // ---- listeners ------------------------------------------------------------

  xdsToggle?.addEventListener("change", () => setEnabled(xdsToggle.checked));
  xdsPath?.addEventListener("change", () => {
    const value = String(xdsPath.value || "").trim();
    if (!value) clearRun();
    else void loadRun(value);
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
  xdsClear?.addEventListener("click", () => clearRun());
  xdsUseGeometry?.addEventListener("change", () => setUseGeometry(xdsUseGeometry.checked));
  if (xdsSpread) {
    xdsSpread.value = String(spread);
    xdsSpread.addEventListener("change", () => {
      spread = clampSpread(xdsSpread.value);
      xdsSpread.value = String(spread);
      savePrefs();
      updateReflections();
    });
  }
  xdsFind?.addEventListener("keydown", (event) => {
    if (event.key !== "Enter") return;
    event.preventDefault();
    void findNext();
  });
  xdsFind?.addEventListener("input", () => {
    if (String(xdsFind.value || "").trim()) return;
    found = { query: "", items: [], index: -1 };
    analysisState.xdsFound = null;
    scheduleOverlay();
    renderReflections();
  });
  xdsFindNext?.addEventListener("click", () => void findNext());
  xdsSeries?.addEventListener("change", () => {
    seriesKey = xdsSeries.value;
    savePrefs();
    renderPlot();
  });
  xdsCopyInp?.addEventListener("click", () => void copyInpLines());
  xdsStatsBtn?.addEventListener("click", () => summary && dialog.open(summary));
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
    cursorNote,
    render,
    isEnabled: () => enabled,
    getSummary: () => summary,
    getFolder: () => folder,
  };
}
