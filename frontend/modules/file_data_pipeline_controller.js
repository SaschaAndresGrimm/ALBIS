/**
 * File and frame loading pipeline.
 */

import { splitDatasets } from "./dataset_list_utils.js";
import { formatNumber, t } from "./i18n.js";
import { getGeometryScopeKey } from "./geometry_override_utils.js";
import { createFrameCache } from "./frame_cache.js";
import { createTransientFrameLoadState } from "./transient_frame_load_state.js";
import { failureDetail, fetchResponse } from "./http.js";
import { activeFrameSum, frameSumCacheSuffix, frameSumQuery } from "./frame_sum_utils.js";

// Generous ceiling for a single binary frame/image transfer. Long enough not to
// trip on large frames over a slow link, short enough that a hung connection no
// longer leaves the loading spinner up forever.
const FRAME_LOAD_TIMEOUT_MS = 120000;
// A summed frame reads every frame it adds: a second more for each.
const FRAME_SUM_TIMEOUT_PER_FRAME_MS = 1000;

// Parse the comma-separated X-Image-Bad-Channels header (strip-detector dead
// channels) into a list of column indices to mask.
export function parseBadChannels(headerValue) {
  if (!headerValue) return [];
  const out = [];
  for (const token of String(headerValue).split(",")) {
    const value = Number.parseInt(token.trim(), 10);
    if (Number.isInteger(value) && value >= 0) out.push(value);
  }
  return out;
}

export function createFileDataPipelineController({
  apiBase,
  state,
  elements,
  callbacks,
  core,
}) {
  const {
    fileSelect,
    datasetSelect,
    metaShape,
    metaDtype,
  } = elements;

  const {
    fetchJSON,
    option,
    fileLabel,
    isSeriesCapable,
    isHdfFile,
    setDataControlsForHdf5,
    setDataControlsForSeries,
    loadImageGeometry,
    updateFrameControls,
    updatePlayButtons,
    requestFrame,
    parseDtype,
    parseShape,
    typedArrayFrom,
    applyImageMeta,
    processPendingFrameRequest,
    currentFrameStatusText,
    setLoading,
    setStatus,
    showSplash,
    setSplashStatus,
    setDataSourceSectionState,
    showProcessingProgress,
    hideProcessingProgress,
  } = callbacks;

  const transientFrameLoadState = createTransientFrameLoadState(state);
  let activeFrameLoadController = null;

  // Before the first image the splash covers the viewer, and the "Loading
  // frame…" pill with it, so a first file used to load for seconds behind a
  // splash that looked idle. The splash says it is loading instead. The
  // splash lines this controller writes go through setSplash, so splashKey
  // tells whether a failure path has already said what went wrong.
  const LOADING_SPLASH = "splash.status.loading_file";
  let splashKey = "";
  let firstLoadGeneration = 0;

  function setSplash(key, vars, options) {
    splashKey = key;
    setSplashStatus(key, vars, options);
  }

  async function withFirstLoadSplash(hasTarget, load) {
    if (!hasTarget || state.hasFrame) return load();
    const generation = ++firstLoadGeneration;
    setSplash(LOADING_SPLASH);
    let loaded = false;
    try {
      loaded = await load();
      return loaded;
    } finally {
      // A load that ends without an image gives the splash back its Open file
      // line -- unless a failure path has put its own words there, or a newer
      // load has taken over the splash in the meantime.
      const stillOurs = generation === firstLoadGeneration && splashKey === LOADING_SPLASH;
      if (!loaded && !state.hasFrame && stillOurs) {
        setSplash("splash.status.ready_open_file");
      }
    }
  }

  const frameCache = createFrameCache({
    getMaxBytes: () => Math.max(0, Number(state.frameCacheMb) || 0) * 1024 * 1024,
  });

  // The key has to cover everything that changes the bytes. Omitting the
  // threshold would silently show the wrong channel of multi-threshold data, and
  // omitting the dataset would show a different image altogether — both would
  // look like corrupted data rather than a bug. NUL separates the parts because
  // file paths may legitimately contain almost anything else.
  //
  // Nothing is cached while autoload is active: the file may still be growing
  // under the filewriter, and a frame read before it was fully flushed would
  // otherwise be pinned in memory and shown for the rest of the session.
  function frameCacheKey(index) {
    if (!state.file || !state.dataset) return "";
    if (state.autoload?.watchEnabled || state.autoload?.running) return "";
    const threshold = state.thresholdCount > 1 ? state.thresholdIndex : 0;
    const sum = frameSumCacheSuffix(activeFrameSum(state), state.frameSumOp);
    return `${state.file}\u0000${state.dataset}\u0000${threshold}\u0000${index}${sum}`;
  }

  // Shared by the cache and network paths so the two cannot drift apart.
  function applyFramePayload({ data, shape, dtype }) {
    const height = shape[0];
    const width = shape[1];
    metaShape.textContent = `${width} × ${height}`;
    metaDtype.textContent = dtype;
    callbacks.applyFrame(data, width, height, dtype);
    setStatus(currentFrameStatusText(), { frameStatus: true });
    core.chromeToolbar?.updateToolbar();
  }

  function cancelActiveLoad() {
    if (!activeFrameLoadController) return;
    try {
      activeFrameLoadController.abort();
    } catch {
      // Ignore abort errors while a replacement request takes over.
    }
  }

  function resetFrameLoadState() {
    core.framePlayback?.stopPlayback();
    if (activeFrameLoadController) {
      try {
        activeFrameLoadController.abort();
      } catch {
        // Ignore abort errors when switching data sources.
      }
      activeFrameLoadController = null;
    }
    transientFrameLoadState.resetTransientFrameLoadState();
    frameCache.clear();
    setLoading(false);
  }

  function startFrameLoad() {
    return transientFrameLoadState.startFrameLoad();
  }

  function finishFrameLoad(requestController) {
    if (activeFrameLoadController !== requestController) {
      return false;
    }
    activeFrameLoadController = null;
    transientFrameLoadState.finishFrameLoad();
    setLoading(false);
    return true;
  }

  function resetSeriesState() {
    state.seriesFiles = [];
    state.seriesLabel = "";
  }

  async function loadAutoloadFile(file) {
    const lower = file.toLowerCase();
    if (lower.endsWith(".h5") || lower.endsWith(".hdf5")) {
      state.file = file;
      if (fileSelect) {
        const existing = Array.from(fileSelect.options).some((opt) => opt.value === file);
        if (!existing) {
          fileSelect.appendChild(option(fileLabel(file), file));
        }
        fileSelect.value = file;
      }
      setDataControlsForHdf5();
      const loaded = await loadDatasets();
      if (loaded && state.frameCount > 1) {
        requestFrame(state.frameCount - 1);
      }
      return loaded;
    }
    return loadImageSeries(file);
  }

  async function loadImageSeries(file, { skipSourceSwitchPrep = false } = {}) {
    if (!file) return false;
    if (!skipSourceSwitchPrep) {
      resetFrameLoadState();
    }
    if (!isSeriesCapable(file)) {
      resetSeriesState();
      return loadImageFile(file, { skipSourceSwitchPrep: true });
    }
    try {
      const data = await fetchJSON(`${apiBase}/series?file=${encodeURIComponent(file)}`, {
        timeoutMs: 60000,
      });
      const files = Array.isArray(data.files) ? data.files : [file];
      if (data.series && files.length > 1) {
        state.seriesFiles = files;
        state.seriesLabel = fileLabel(file);
        state.file = file;
        state.dataset = "";
        state.frameCount = files.length;
        state.frameIndex = Math.max(0, Math.min(files.length - 1, Number(data.index || 0)));
        state.hasFrame = false;
        updateFrameControls();
        updatePlayButtons();
        setDataControlsForSeries();
        return loadSeriesFrame();
      }
    } catch (err) {
      console.warn(err);
    }
    resetSeriesState();
    return loadImageFile(file, { skipSourceSwitchPrep: true });
  }

  async function loadImageFile(file, { skipSourceSwitchPrep = false } = {}) {
    if (!skipSourceSwitchPrep) {
      resetFrameLoadState();
    }
    let loaded = false;
    setLoading(true);
    setStatus(t("status.data.loading_image"));
    const geometryPromise = loadImageGeometry(file, getGeometryScopeKey(state, file));
    try {
      const res = await fetchResponse(`${apiBase}/image?file=${encodeURIComponent(file)}`);
      const buffer = await res.arrayBuffer();
      const dtype = parseDtype(res.headers.get("X-Dtype"));
      const shape = parseShape(res.headers.get("X-Shape"));
      const data = typedArrayFrom(buffer, dtype);
      applyImageMeta(res.headers);
      await geometryPromise;
      core.fileSession.applyExternalFrame(data, shape, dtype, file, true, false, {
        autoMask: true,
        maskKey: `auto:${file}`,
        maskColumns: parseBadChannels(res.headers.get("X-Image-Bad-Channels")),
      });
      loaded = true;
      setStatus(t("status.frame.position", { current: 1, total: 1 }), { frameStatus: true });
    } catch (err) {
      console.error(err);
      setStatus(t("status.data.failed_load_image"), { tone: "error", detail: failureDetail(err) });
    } finally {
      setLoading(false);
    }
    return loaded;
  }

  // Backend failure codes this controller can say in the user's own language.
  // An explicit map rather than `t("error." + code)`: `t` renders an unknown
  // key as the key itself, so a code added server-side would otherwise show
  // the user "error.something_new" instead of the English sentence the server
  // already wrote for exactly that case.
  const DATASET_SCAN_ERROR_KEYS = {
    master_data_missing: "error.master_data_missing",
    master_data_unreadable: "error.master_data_unreadable",
  };

  function datasetScanFailureText(err) {
    const data = err?.detailData;
    const key = DATASET_SCAN_ERROR_KEYS[String(data?.code || "")];
    if (key) {
      const name = String(data.example || "");
      return t(key, {
        count: formatNumber(data.count),
        // A translated fragment, appended only when there is a name to give:
        // a group of broken soft links reaches here with no filename at all.
        example: name ? t("error.master_data_example_suffix", { name }) : "",
        reason: String(data.reason || ""),
      });
    }
    return typeof err?.detail === "string" ? err.detail.trim() : "";
  }

  async function loadDatasets() {
    if (!state.file) return false;
    resetFrameLoadState();
    if (!isHdfFile(state.file)) {
      return loadImageSeries(state.file, { skipSourceSwitchPrep: true });
    }
    state.hasFrame = false;
    resetSeriesState();
    setDataControlsForHdf5();
    // The mask itself is asked for once the metadata is in (loadMetadata).
    core.maskCursor.releaseMaskOfOtherFile(state.file);
    showProcessingProgress(t("status.data.scanning_datasets"));
    setLoading(true);
    setStatus(t("status.data.scanning_datasets"));
    setDataSourceSectionState("loading", { key: "status.data.scanning_datasets" }, true);
    try {
      const data = await fetchJSON(`${apiBase}/datasets?file=${encodeURIComponent(state.file)}`, {
        timeoutMs: 60000,
      });
      const { data: pictures, calibration } = splitDatasets(data.datasets);
      const label = (d) => option(`${d.path} (${d.shape.join("x")})`, d.path);

      datasetSelect.innerHTML = "";
      pictures.forEach((d) => datasetSelect.appendChild(label(d)));
      if (calibration.length > 0) {
        const group = document.createElement("optgroup");
        group.label = t("data.dataset_group.calibration");
        calibration.forEach((d) => group.appendChild(label(d)));
        datasetSelect.appendChild(group);
      }
      await core.inspectorPanel.loadInspectorRoot();

      if (pictures.length > 0) {
        state.dataset = pictures[0].path;
        datasetSelect.value = state.dataset;
        const loaded = await core.frameMetadata?.loadMetadata();
        if (loaded) {
          setDataSourceSectionState("active", { key: "status.data.dataset_metadata_loaded" });
        }
        return loaded;
      }
      // Only the detector's own tables are left. They stay in the list for
      // anyone who wants one, but opening one unasked shows a black canvas
      // where the message belongs.
      const onlyCalibration = calibration.length > 0;
      const statusKey = onlyCalibration
        ? "status.data.only_calibration_datasets"
        : "status.data.no_image_datasets";
      if (onlyCalibration) {
        state.dataset = "";
        datasetSelect.selectedIndex = -1;
      }
      setStatus(t(statusKey));
      showSplash();
      if (onlyCalibration) {
        // Nothing is loading: the message waits for the user's pick.
        setSplash("splash.status.only_calibration_datasets", {}, { busy: false });
      } else {
        setSplash("splash.status.no_image_datasets");
      }
      setLoading(false);
      setDataSourceSectionState("warning", { key: statusKey });
      return false;
    } catch (err) {
      console.error(err);
      // When the backend can name the real cause -- a master file whose data
      // files are missing, say -- that is worth far more to the user than
      // "scan failed", which is what an incomplete download used to report.
      const detail = datasetScanFailureText(err);
      setStatus(detail || t("status.data.failed_scan_datasets"), { tone: "error" });
      showSplash();
      setSplash(detail || "splash.status.dataset_scan_failed", {}, { busy: false });
      setLoading(false);
      setDataSourceSectionState("warning", { key: "status.data.failed_scan_datasets" });
      return false;
    } finally {
      hideProcessingProgress();
    }
  }

  async function loadSeriesFrame() {
    const files = Array.isArray(state.seriesFiles) ? state.seriesFiles : [];
    if (!files.length) return false;
    const file = files[state.frameIndex];
    if (!file) return false;
    if (!startFrameLoad()) return false;
    const showLoading = !state.playing;
    if (showLoading) {
      setLoading(true);
      setStatus(t("status.data.loading_frame"));
    } else {
      setLoading(false);
    }
    let appliedFrame = false;
    let timedOut = false;
    const requestController = new AbortController();
    activeFrameLoadController = requestController;
    const loadTimer = setTimeout(() => {
      timedOut = true;
      requestController.abort();
    }, FRAME_LOAD_TIMEOUT_MS + FRAME_SUM_TIMEOUT_PER_FRAME_MS * (activeFrameSum(state) - 1));
    const geometryScopeKey = getGeometryScopeKey(state, file);
    const geometryPromise = loadImageGeometry(state.file || file, geometryScopeKey);
    try {
      const sum = frameSumQuery(activeFrameSum(state), state.frameSumOp);
      const res = await fetchResponse(`${apiBase}/image?file=${encodeURIComponent(file)}${sum}`, {
        signal: requestController.signal,
        cache: "no-store",
      });
      const buffer = await res.arrayBuffer();
      const dtype = parseDtype(res.headers.get("X-Dtype"));
      const shape = parseShape(res.headers.get("X-Shape"));
      const data = typedArrayFrom(buffer, dtype);
      applyImageMeta(res.headers);
      await geometryPromise;

      const height = shape[0];
      const width = shape[1];
      metaShape.textContent = `${width} × ${height}`;
      metaDtype.textContent = dtype;

      const seriesKey = state.seriesLabel || state.file || file;
      const reuseMask = Boolean(state.maskRaw && state.maskFile === `auto:${seriesKey}`);
      core.fileSession.applyExternalFrame(data, shape, dtype, state.file || file, false, reuseMask, {
        preserveSeries: true,
        keepPlaying: true,
        autoMask: !reuseMask,
        maskKey: `auto:${seriesKey}`,
      });
      appliedFrame = true;
      setStatus(currentFrameStatusText(), { frameStatus: true });
      core.chromeToolbar?.updateToolbar();
    } catch (err) {
      // A timeout aborts our own controller, so treat it as a surfaced failure
      // rather than the silent navigation-cancel case below.
      if (timedOut || err?.name !== "AbortError") {
        console.error(err);
        setStatus(t("status.data.failed_load_image"), {
          tone: "error",
          detail: timedOut ? t("http.error.timeout") : failureDetail(err),
        });
        if (!state.hasFrame) {
          showSplash();
        }
      }
    } finally {
      clearTimeout(loadTimer);
      finishFrameLoad(requestController);
    }
    processPendingFrameRequest(appliedFrame);
    return appliedFrame;
  }

  async function loadFrame() {
    if (Array.isArray(state.seriesFiles) && state.seriesFiles.length > 0) {
      return loadSeriesFrame();
    }
    if (!state.file || !state.dataset) return false;
    if (!startFrameLoad()) return false;

    // A hit applies within this same task: no request, no spinner, no flicker.
    const cacheKey = frameCacheKey(state.frameIndex);
    const cached = frameCache.get(cacheKey);
    if (cached) {
      applyFramePayload(cached);
      transientFrameLoadState.finishFrameLoad();
      setLoading(false);
      processPendingFrameRequest(true);
      return true;
    }

    if (!state.playing) {
      setLoading(true);
      setStatus(t("status.data.loading_frame"));
    } else {
      setLoading(false);
    }
    const url = `${apiBase}/frame?file=${encodeURIComponent(state.file)}&dataset=${encodeURIComponent(
      state.dataset
    )}&index=${state.frameIndex}${
      state.thresholdCount > 1 ? `&threshold=${state.thresholdIndex}` : ""
    }${frameSumQuery(activeFrameSum(state), state.frameSumOp)}`;
    let appliedFrame = false;
    let timedOut = false;
    const requestController = new AbortController();
    activeFrameLoadController = requestController;
    const loadTimer = setTimeout(() => {
      timedOut = true;
      requestController.abort();
    }, FRAME_LOAD_TIMEOUT_MS + FRAME_SUM_TIMEOUT_PER_FRAME_MS * (activeFrameSum(state) - 1));
    try {
      const res = await fetchResponse(url, {
        signal: requestController.signal,
        cache: "no-store",
      });
      const buffer = await res.arrayBuffer();
      const dtype = parseDtype(res.headers.get("X-Dtype"));
      const shape = parseShape(res.headers.get("X-Shape"));
      const data = typedArrayFrom(buffer, dtype);

      frameCache.set(cacheKey, { data, shape, dtype });
      applyFramePayload({ data, shape, dtype });
      appliedFrame = true;
    } catch (err) {
      // A timeout aborts our own controller, so treat it as a surfaced failure
      // rather than the silent navigation-cancel case below.
      if (timedOut || err?.name !== "AbortError") {
        console.error(err);
        // Which frame, and why; Retry asks for the frame shown now, which is
        // the one that failed unless the user has moved on.
        const reason = timedOut ? t("http.error.timeout") : failureDetail(err) || t("http.error.generic");
        setStatus(t("status.data.failed_load_frame"), {
          tone: "error",
          detail: t("status.data.failed_frame_detail", { frame: state.frameIndex + 1, reason }),
          action: { label: t("common.retry"), onClick: () => void loadFrame() },
        });
        if (!state.hasFrame) {
          showSplash();
        }
      }
    } finally {
      clearTimeout(loadTimer);
      finishFrameLoad(requestController);
    }
    processPendingFrameRequest(appliedFrame);
    return appliedFrame;
  }

  return {
    cancelActiveLoad,
    resetTransientLoadState: resetFrameLoadState,
    queuePendingFrame: transientFrameLoadState.queuePendingFrame,
    hasPendingFrameRequest: transientFrameLoadState.hasPendingFrameRequest,
    consumePendingFrameRequest: transientFrameLoadState.consumePendingFrameRequest,
    isFrameLoading: transientFrameLoadState.isFrameLoading,
    // Wrapped here, at the edge, so the calls between them do not stack.
    loadAutoloadFile: (file) => withFirstLoadSplash(Boolean(file), () => loadAutoloadFile(file)),
    loadImageSeries: (file, options) =>
      withFirstLoadSplash(Boolean(file), () => loadImageSeries(file, options)),
    loadImageFile: (file, options) =>
      withFirstLoadSplash(Boolean(file), () => loadImageFile(file, options)),
    loadDatasets: () => withFirstLoadSplash(Boolean(state.file), () => loadDatasets()),
    loadSeriesFrame,
    loadFrame,
  };
}
