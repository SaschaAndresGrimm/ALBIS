import { createGeometryOverride, emptyGeometryValues } from "./geometry_params.js";

export function createRoiState() {
  return {
    // Active ROI geometry and derived plot configuration.
    enabled: true,
    mode: "box",
    start: null,
    end: null,
    active: false,
    log: false,
    plotLog: {
      line: false,
      x: false,
      y: false,
      hist: true,
    },
    histogramEnabled: false,
    stats: null,
    lineProfile: null,
    xProjection: null,
    yProjection: null,
    histogramDistribution: null,
    histogramBins: { mode: "auto", count: 128 },
    innerRadius: 0,
    outerRadius: 0,
    plotLimits: {
      autoscale: true,
      line: { xMin: null, xMax: null, yMin: null, yMax: null },
      x: { xMin: null, xMax: null, yMin: null, yMax: null },
      y: { xMin: null, xMax: null, yMin: null, yMax: null },
      hist: { xMin: null, xMax: null, yMin: null, yMax: null },
    },
  };
}

export function createAnalysisState() {
  return {
    // Analysis overlays rendered on top of the current frame.
    ringsEnabled: false,
    // The geometry in effect. Written only by geometry_params_controller,
    // from geometrySource, geometryReference and geometryOverride below.
    distanceMm: null,
    pixelSizeUm: null,
    pixelSizeYUm: null,
    energyEv: null,
    centerX: null,
    centerY: null,
    // What the open file or live stream states, and which kind of source it was.
    geometrySource: { values: emptyGeometryValues(), origin: "" },
    // The pose of the detector geometry in use; null for a flat detector.
    geometryReference: null,
    // True when that geometry is a file the user chose, whose pose then wins.
    geometryPoseFromFile: false,
    // The user's values, kept across files and sessions until switched off.
    geometryOverride: createGeometryOverride(),
    ringMode: "planar",
    ringGeometry: null,
    ringGeometrySource: "",
    ringGeometryKey: "",
    geometryOverrideActive: false,
    geometryFileOrigin: "",
    rings: [1, 3.67, 11.01],
    ringCount: 3,
    // A reference material's id (calibrant_data.js) whose rings are drawn too, or "".
    ringReference: "",
    peaksEnabled: false,
    peakCount: 25,
    peakMinSnr: 5,
    peaks: [],
    externalPeakSets: [],
    selectedPeaks: [],
    peakSelectionAnchor: null,
    // Beta: Min/Max Finder (minmax_finder_controller.js).
    minmaxEnabled: false,
    minmaxMode: "max",
    minmaxCount: 20,
    minmaxIncludeMasked: false,
    minmaxLowCutoff: null,
    minmaxHighCutoff: null,
    minmaxFound: [],
    minmaxSelected: [],
    minmaxSelectionAnchor: null,
  };
}

function createSourceState() {
  return {
    file: "",
    dataset: "",
    shape: [],
    dtype: "",
    frameCount: 1,
    frameIndex: 0,
    thresholdCount: 1,
    thresholdIndex: 0,
    thresholdEnergies: [],
    seriesFiles: [],
    seriesLabel: "",
    imageHeaderFile: "",
    imageHeaderText: "",
  };
}

function createUiPreferencesState() {
  return {
    backendAlive: false,
    // Set once File -> Quit ALBIS has stopped the server.
    serverStopped: false,
    backendVersion: "",
    // The build behind backendVersion, empty when the server is unstamped.
    backendCommit: "",
    // The server's build as it was when this page loaded, and whether it has
    // changed since. A change means the server was upgraded or restarted on a
    // different build while this tab stayed open, so the code running here is
    // older than what it is talking to. `null` until the first health reply.
    buildStampAtLoad: null,
    serverBuildChanged: false,
    // Result of the startup update check, surfaced in the footer rather than
    // only in the modal that opens once and is then gone.
    updateStatus: "",
    updateLatestVersion: "",
    language: "en",
    autoCheckUpdates: true,
    detectorControl: false,
    pixelMask: false,
    pixelLabelMinCellPx: 18,
    pixelLabelMaxLabels: 4000,
    frameCacheMb: 256,
    pixelLabelFormat: "auto",
    cursorReadout: "short",
    pixelLabelShowDuringDrag: false,
    // Docked beside the image (styles/19-workspace.css), not over it: 640 left
    // a 1024px window 384px of image.
    panelWidth: 440,
    panelCollapsed: true,
  };
}

function createTransientFrameLoadState() {
  return {
    isLoading: false,
    pendingFrame: null,
    playing: false,
    playTimer: null,
    fps: 5,
    step: 1,
    // Frames shown as one (the toolbar's Sum control): 1 is a single frame.
    frameSum: 1,
    frameSumOp: "sum",
  };
}

function createViewportState() {
  return {
    autoScale: true,
    min: 0,
    max: 1,
    colormap: "albulaHdr",
    invert: false,
    zoom: 1,
    // Vertical display stretch for non-square ("strixel") pixels:
    //   pixelAspect = y_pixel_size / x_pixel_size
    // The data matrix is always pixelwise; X is the reference axis (screen
    // scale = zoom) and Y is stretched (screen scale = zoom * pixelAspect) so
    // each pixel occupies its true physical aspect ratio on screen. For square
    // detectors pixelAspect === 1, making every coordinate transform identical
    // to the isotropic case.
    pixelAspect: 1,
    renderOffsetX: 0,
    renderOffsetY: 0,
    // The image point at the middle of the visible area (null: the image's
    // centre). With the zoom, this is the whole view; see viewport_math.js.
    viewCenterX: null,
    viewCenterY: null,
  };
}

function createViewerSyncState() {
  return {
    enabled: false,
    group: "default",
    viewport: true,
    contrast: true,
    roi: true,
    frame: true,
  };
}

function createFrameDataState() {
  return {
    dataRaw: null,
    dataFloat: null,
    histogram: null,
    stats: null,
    histLogX: true,
    histLogY: true,
    pixelLabels: true,
    hasFrame: false,
    width: 0,
    height: 0,
    globalStats: null,
  };
}

function createMaskState() {
  return {
    maskRaw: null,
    maskShape: null,
    maskAvailable: false,
    maskEnabled: false,
    maskSaturatedEnabled: true,
    // Flatfield (Analysis tab): every frame divided by a flat, the image
    // file at flatPath (shape flatShape), on the "counts" or "transmission"
    // scale. The prepared flat lives in flatfield_controller.js.
    flatEnabled: false,
    flatScale: "counts",
    flatPath: "",
    flatShape: null,
    // The corrected frame's statistics, for the histogram (state.stats stays
    // the raw frame's).
    displayStats: null,
    // Inpainting (Analysis tab): gaps and defective pixels, and saturated
    // ones when asked, filled from their neighbours for display and export.
    inpaintEnabled: false,
    inpaintSaturated: true,
    // Pixels around each flagged one filled as well (0-5).
    inpaintMargin: 0,
    // How: "interpolate" from the neighbours, "edges" interpolated along the
    // edges crossing a gap, "nearest" the nearer neighbour's value, or "fixed"
    // to inpaintValue.
    inpaintMethod: "interpolate",
    // Poisson noise on the filled pixels, as noisy as measured ones: off.
    inpaintNoise: false,
    inpaintValue: 0,
    maskAuto: true,
    maskFile: "",
    maskPath: "",
  };
}

function createAutoloadState() {
  return {
    mode: "file",
    watchEnabled: false,
    dir: "",
    interval: 1000,
    types: {
      hdf5: true,
      tiff: true,
      cbf: true,
      edf: true,
    },
    pattern: "",
    simplonUrl: "",
    simplonVersion: "1.8.0",
    simplonTimeout: 500,
    simplonEnable: true,
    // Last classified poll failure code, so a repeating failure logs once.
    lastSimplonFailure: "",
    // Addresses that have answered, offered back as autocomplete suggestions.
    remoteSourceId: "default",
    jfjochEndpoint: "",
    jfjochSourceId: "jungfraujoch",
    jfjochTopic: "",
    jfjochChannel: "",
    jfjochInterval: 250,
    remoteSeq: 0,
    remoteMeta: {},
    jfjochMeta: {},
    jfjochStatus: {},
    autoStart: false,
    running: false,
    timer: null,
    busy: false,
    lastFile: "",
    lastMtime: 0,
    lastUpdate: 0,
    lastPoll: 0,
    lastMonitorSig: "",
    lastRemoteSeq: 0,
    lastJfjochSeq: 0,
    lastMaskAttempt: 0,
    // The SIMPLON address and series the live mask was last fetched for.
    maskSeriesKey: "",
    simplonMeta: {},
    historyEntries: [],
    historyCapacity: 8,
    historyCursor: 0,
    followingLatest: true,
    livePaused: false,
    pendingNewFrames: 0,
  };
}

function createSeriesSumState() {
  return {
    running: false,
    cancelling: false,
    jobId: "",
    progress: 0,
    message: "Idle",
    outputs: [],
    openTarget: "",
    autoOutputPath: "",
  };
}

function createDataExportState() {
  return {
    running: false,
    cancelling: false,
    jobId: "",
    progress: 0,
    message: "Idle",
    outputs: [],
    openTarget: "",
    sourceKey: "",
    autoOutputDir: "",
    autoOutputPrefix: "",
  };
}

function createAnimationExportState() {
  return {
    running: false,
    cancelling: false,
  };
}

export function createAppState() {
  return {
    // Global view/data state used across renderer + UI controls.
    ...createSourceState(),
    ...createUiPreferencesState(),
    ...createTransientFrameLoadState(),
    ...createViewportState(),
    ...createFrameDataState(),
    ...createMaskState(),
    viewerSync: createViewerSyncState(),
    autoload: createAutoloadState(),
    seriesSum: createSeriesSumState(),
    dataExport: createDataExportState(),
    animationExport: createAnimationExportState(),
  };
}
