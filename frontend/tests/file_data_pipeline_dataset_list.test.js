import { afterEach, describe, expect, it, vi } from "vitest";

// A master file's own tables used to be offered, and chosen, as the image:
// a master without frames opened its count-rate table as a black canvas.
async function scan(datasets) {
  vi.resetModules();
  global.fetch = vi.fn((url) => {
    if (/locales\/([^/]+)\.json/.test(String(url))) {
      return Promise.resolve({
        ok: true,
        json: async () => ({
          "data.dataset_group.calibration": "Detector calibration",
          "status.data.only_calibration_datasets": "Calibration data only",
          "status.data.no_image_datasets": "No image datasets found",
        }),
      });
    }
    throw new Error(`Unexpected fetch: ${url}`);
  });
  const i18n = await import("../modules/i18n.js");
  await i18n.initializeI18n({ backendLanguage: "en" });
  const { createFileDataPipelineController } = await import(
    "../modules/file_data_pipeline_controller.js"
  );

  const state = {
    file: "master.h5",
    dataset: "",
    seriesFiles: [],
    hasFrame: false,
    isLoading: false,
    playing: false,
    pendingFrame: null,
    maskRaw: null,
    maskFile: "",
  };
  const datasetSelect = document.createElement("select");
  const loadMetadata = vi.fn(async () => true);
  const setSplashStatus = vi.fn();
  const setStatus = vi.fn();
  const setDataSourceSectionState = vi.fn();
  const controller = createFileDataPipelineController({
    apiBase: "/api",
    state,
    elements: {
      fileSelect: document.createElement("select"),
      datasetSelect,
      metaShape: document.createElement("div"),
      metaDtype: document.createElement("div"),
    },
    callbacks: {
      fetchJSON: vi.fn(async () => ({ datasets })),
      option: (label, value) => {
        const opt = document.createElement("option");
        opt.textContent = label;
        opt.value = value;
        return opt;
      },
      fileLabel: (value) => String(value || ""),
      isSeriesCapable: () => false,
      isHdfFile: () => true,
      setDataControlsForHdf5: vi.fn(),
      setDataControlsForSeries: vi.fn(),
      loadImageGeometry: vi.fn(async () => {}),
      updateFrameControls: vi.fn(),
      updatePlayButtons: vi.fn(),
      requestFrame: vi.fn(),
      parseDtype: vi.fn(),
      parseShape: vi.fn(),
      typedArrayFrom: vi.fn(),
      applyImageMeta: vi.fn(),
      processPendingFrameRequest: vi.fn(),
      currentFrameStatusText: vi.fn(() => "Ready"),
      setLoading: vi.fn(),
      setStatus,
      showSplash: vi.fn(),
      setSplashStatus,
      setDataSourceSectionState,
      showProcessingProgress: vi.fn(),
      hideProcessingProgress: vi.fn(),
    },
    core: {
      inspectorPanel: { loadInspectorRoot: vi.fn(async () => {}) },
      chromeToolbar: { updateToolbar: vi.fn() },
      frameMetadata: { loadMetadata },
      maskCursor: { loadMask: vi.fn(async () => {}), releaseMaskOfOtherFile: vi.fn() },
      fileSession: { applyExternalFrame: vi.fn() },
      framePlayback: { stopPlayback: vi.fn() },
    },
  });
  const loaded = await controller.loadDatasets();
  return { loaded, state, datasetSelect, loadMetadata, setSplashStatus, setStatus, setDataSourceSectionState };
}

const FLAT = "/entry/instrument/detector/detectorSpecific/flatfield";
const MASK = "/entry/instrument/detector/detectorSpecific/pixel_mask";
const calibration = (path, size) => ({
  path,
  image: true,
  kind: "calibration",
  size,
  shape: [64, 64],
});
const frames = { path: "/entry/data/data", image: true, kind: "data", size: 12, shape: [3, 2, 2] };

describe("Dataset list", () => {
  afterEach(() => {
    vi.restoreAllMocks();
    delete global.fetch;
  });

  it("selects the frames and lists the calibration after them, in a group of its own", async () => {
    const { loaded, state, datasetSelect } = await scan([
      calibration(FLAT, 4096),
      calibration(MASK, 4096),
      frames,
    ]);

    expect(loaded).toBe(true);
    expect(state.dataset).toBe("/entry/data/data");
    expect(datasetSelect.value).toBe("/entry/data/data");
    const group = datasetSelect.querySelector("optgroup");
    expect(group.label).toBe("Detector calibration");
    expect([...group.querySelectorAll("option")].map((o) => o.value)).toEqual([FLAT, MASK]);
    expect(datasetSelect.options).toHaveLength(3);
  });

  it("shows no group when the file has no calibration", async () => {
    const { datasetSelect } = await scan([frames]);

    expect(datasetSelect.querySelector("optgroup")).toBeNull();
  });

  it("does not open a flatfield on its own when the file has no frames", async () => {
    const { loaded, state, datasetSelect, loadMetadata, setStatus, setSplashStatus } = await scan([
      calibration(FLAT, 4096),
    ]);

    expect(loaded).toBe(false);
    expect(loadMetadata).not.toHaveBeenCalled();
    expect(state.dataset).toBe("");
    // Still there to pick, but nothing selected.
    expect(datasetSelect.selectedIndex).toBe(-1);
    expect([...datasetSelect.options].map((o) => o.value)).toEqual([FLAT]);
    expect(setStatus).toHaveBeenCalledWith("Calibration data only");
    expect(setSplashStatus).toHaveBeenCalledWith(
      "splash.status.only_calibration_datasets",
      {},
      { busy: false },
    );
  });

  it("says no image datasets were found when nothing at all can be drawn", async () => {
    const { loaded, setStatus, setSplashStatus, setDataSourceSectionState } = await scan([
      { path: "/table", image: false, size: 0, shape: [0, 2] },
    ]);

    expect(loaded).toBe(false);
    expect(setStatus).toHaveBeenCalledWith("No image datasets found");
    expect(setSplashStatus).toHaveBeenCalledWith(
      "splash.status.no_image_datasets",
      undefined,
      undefined,
    );
    expect(setDataSourceSectionState).toHaveBeenCalledWith("warning", {
      key: "status.data.no_image_datasets",
    });
  });
});
