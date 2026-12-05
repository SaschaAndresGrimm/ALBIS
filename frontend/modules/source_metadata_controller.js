/**
 * Source metadata parsing and UI synchronization.
 */

import { t } from "./i18n.js";
import { readHeaderText } from "./http.js";
import {
  HC_EV_ANGSTROM,
  getGeometryReferencePose,
  prepareRingGeometry,
} from "./ring_geometry_utils.js";

export function createSourceMetadataController({
  state,
  analysisState,
  elements,
  callbacks,
  core,
}) {
  const {
    simplonMetaPanel,
    simplonSeriesEl,
    simplonImageEl,
    simplonTimeEl,
    simplonEnergyEl,
    simplonThresholdEl,
    simplonWavelengthEl,
    simplonDistanceEl,
    simplonCenterEl,
    remoteMetaPanel,
    remoteSourceEl,
    remoteSeqEl,
    remoteSeriesEl,
    remoteImageEl,
    remoteTimeEl,
    remoteEnergyEl,
    remoteWavelengthEl,
    remoteDistanceEl,
    remoteCenterEl,
    remotePeakSetsEl,
    jfjochMetaPanel,
    jfjochSourceEl,
    jfjochSeqEl,
    jfjochSeriesEl,
    jfjochImageEl,
    jfjochTimeEl,
    jfjochReflectionsEl,
    jfjochChannelMetaEl,
    jfjochBridgeStatusEl,
  } = elements;

  // What the values mean, and what overrides them, lives in
  // geometry_params_controller: this only reports what each source states.
  const { geometryParams } = callbacks;

  function parseHeaderFloat(headers, key) {
    if (!headers) return null;
    const raw = headers.get(key);
    if (raw === null || raw === undefined || raw === "") return null;
    const value = Number(raw);
    return Number.isFinite(value) ? value : null;
  }

  function cloneMetaObject(value) {
    return value && typeof value === "object" ? { ...value } : {};
  }

  function clonePeakSets(peakSets) {
    if (!Array.isArray(peakSets)) return [];
    return peakSets.map((set) => ({
      ...cloneMetaObject(set),
      points: Array.isArray(set?.points)
        ? set.points.map((point) => ({
            ...cloneMetaObject(point),
          }))
        : [],
    }));
  }

  function normalizeAnalysis(analysis) {
    const source = analysis && typeof analysis === "object" ? analysis : {};
    return {
      distanceMm: Number.isFinite(Number(source.distanceMm)) ? Number(source.distanceMm) : null,
      pixelSizeUm: Number.isFinite(Number(source.pixelSizeUm)) ? Number(source.pixelSizeUm) : null,
      energyEv: Number.isFinite(Number(source.energyEv)) ? Number(source.energyEv) : null,
      centerX: Number.isFinite(Number(source.centerX)) ? Number(source.centerX) : null,
      centerY: Number.isFinite(Number(source.centerY)) ? Number(source.centerY) : null,
    };
  }

  function parseSimplonTimestamp(raw) {
    if (!raw) return null;
    const cleaned = String(raw).replace(/\.(\d{3})\d+Z$/, ".$1Z");
    const parsed = new Date(cleaned);
    if (!Number.isNaN(parsed.valueOf())) return parsed;
    return null;
  }

  function formatSimplonTimestamp(raw) {
    const parsed = parseSimplonTimestamp(raw);
    if (parsed) {
      // Dates and times keep the computer's own format (undefined), not the
      // interface language's; numbers go through formatNumber() in i18n.js.
      return parsed.toLocaleString(undefined);
    }
    return raw ? String(raw) : "";
  }

  function formatSimplonValue(value, digits = 2) {
    if (value === null || value === undefined || value === "") return "-";
    if (typeof value === "number" && Number.isFinite(value)) {
      if (Number.isInteger(value)) return String(value);
      return value.toFixed(digits);
    }
    return String(value);
  }

  function updateGeometryUi() {
    geometryParams?.render();
  }

  function updateSimplonMetaUI(meta) {
    if (!simplonMetaPanel) return;
    if (state.autoload.mode !== "simplon") {
      simplonMetaPanel.classList.add("is-hidden");
      return;
    }
    simplonMetaPanel.classList.remove("is-hidden");
    if (simplonSeriesEl) simplonSeriesEl.textContent = formatSimplonValue(meta.series);
    if (simplonImageEl) simplonImageEl.textContent = formatSimplonValue(meta.image);
    if (simplonTimeEl) simplonTimeEl.textContent = formatSimplonTimestamp(meta.date) || "-";
    if (simplonEnergyEl) simplonEnergyEl.textContent = formatSimplonValue(meta.energyEv, 1);
    if (simplonThresholdEl) simplonThresholdEl.textContent = formatSimplonValue(meta.thresholdEv, 1);
    if (simplonWavelengthEl) simplonWavelengthEl.textContent = formatSimplonValue(meta.wavelengthA, 4);
    if (simplonDistanceEl) simplonDistanceEl.textContent = formatSimplonValue(meta.distanceMm, 2);
    if (simplonCenterEl) {
      if (Number.isFinite(meta.centerX) && Number.isFinite(meta.centerY)) {
        simplonCenterEl.textContent = `${Math.round(meta.centerX)}, ${Math.round(meta.centerY)}`;
      } else {
        simplonCenterEl.textContent = "-";
      }
    }
  }

  function updateRemoteMetaUI(meta) {
    if (!remoteMetaPanel) return;
    if (state.autoload.mode !== "remote") {
      remoteMetaPanel.classList.add("is-hidden");
      return;
    }
    remoteMetaPanel.classList.remove("is-hidden");
    if (remoteSourceEl) remoteSourceEl.textContent = formatSimplonValue(meta.source);
    if (remoteSeqEl) remoteSeqEl.textContent = formatSimplonValue(meta.seq);
    if (remoteSeriesEl) remoteSeriesEl.textContent = formatSimplonValue(meta.series);
    if (remoteImageEl) remoteImageEl.textContent = formatSimplonValue(meta.image);
    if (remoteTimeEl) remoteTimeEl.textContent = formatSimplonTimestamp(meta.date) || "-";
    if (remoteEnergyEl) remoteEnergyEl.textContent = formatSimplonValue(meta.energyEv, 1);
    if (remoteWavelengthEl) remoteWavelengthEl.textContent = formatSimplonValue(meta.wavelengthA, 4);
    if (remoteDistanceEl) remoteDistanceEl.textContent = formatSimplonValue(meta.distanceMm, 2);
    if (remoteCenterEl) {
      if (Number.isFinite(meta.centerX) && Number.isFinite(meta.centerY)) {
        remoteCenterEl.textContent = `${Math.round(meta.centerX)}, ${Math.round(meta.centerY)}`;
      } else {
        remoteCenterEl.textContent = "-";
      }
    }
    if (remotePeakSetsEl) {
      const count = Number(meta.peakSets || 0);
      remotePeakSetsEl.textContent = Number.isFinite(count) ? String(Math.max(0, Math.round(count))) : "-";
    }
  }

  function updateJfjochMetaUI(meta, status = {}) {
    if (!jfjochMetaPanel) return;
    if (state.autoload.mode !== "jungfraujoch") {
      jfjochMetaPanel.classList.add("is-hidden");
      return;
    }
    jfjochMetaPanel.classList.remove("is-hidden");
    if (jfjochSourceEl) jfjochSourceEl.textContent = formatSimplonValue(meta.source || state.autoload.jfjochSourceId);
    if (jfjochSeqEl) jfjochSeqEl.textContent = formatSimplonValue(meta.seq);
    if (jfjochSeriesEl) jfjochSeriesEl.textContent = formatSimplonValue(meta.series);
    if (jfjochImageEl) jfjochImageEl.textContent = formatSimplonValue(meta.image);
    if (jfjochTimeEl) jfjochTimeEl.textContent = formatSimplonTimestamp(meta.date) || "-";
    if (jfjochReflectionsEl) {
      const count = Number(meta.reflections ?? meta.peakSets ?? 0);
      jfjochReflectionsEl.textContent = Number.isFinite(count)
        ? String(Math.max(0, Math.round(count)))
        : "-";
    }
    if (jfjochChannelMetaEl) jfjochChannelMetaEl.textContent = formatSimplonValue(meta.channel || "-");
    if (jfjochBridgeStatusEl) {
      if (status?.last_error) {
        jfjochBridgeStatusEl.textContent = String(status.last_error);
      } else if (status?.running) {
        jfjochBridgeStatusEl.textContent = t("source.bridge.running");
      } else {
        jfjochBridgeStatusEl.textContent = t("source.bridge.stopped");
      }
    }
  }

  function applyAnalysisMeta({ distanceMm, pixelSizeUm, energyEv, centerX, centerY }, origin, { live = false } = {}) {
    // Image and live sources state one pixel size and are square; per-axis
    // ("strixel") sizes only come from HDF5 files.
    geometryParams?.setSource(
      { distanceMm, pixelSizeXUm: pixelSizeUm, pixelSizeYUm: pixelSizeUm, energyEv, centerX, centerY },
      origin,
      { live },
    );
  }

  function parseSimplonMeta(headers) {
    if (!headers) {
      return {
        analysis: normalizeAnalysis({}),
        meta: {},
      };
    }
    const distanceMm = parseHeaderFloat(headers, "X-Simplon-DetectorDistance-MM");
    const energyEv = parseHeaderFloat(headers, "X-Simplon-Energy-Ev");
    const thresholdEv = parseHeaderFloat(headers, "X-Simplon-Threshold-Ev");
    const wavelengthA = parseHeaderFloat(headers, "X-Simplon-Wavelength-A");
    const centerX = parseHeaderFloat(headers, "X-Simplon-BeamCenter-X");
    const centerY = parseHeaderFloat(headers, "X-Simplon-BeamCenter-Y");

    return {
      analysis: normalizeAnalysis({ distanceMm, pixelSizeUm: null, energyEv, centerX, centerY }),
      meta: {
        series: headers.get("X-Simplon-Series") || "",
        image: headers.get("X-Simplon-Image") || "",
        date: readHeaderText(headers, "X-Simplon-Date"),
        energyEv,
        thresholdEv,
        wavelengthA,
        distanceMm,
        centerX,
        centerY,
      },
    };
  }

  function parseRemoteMeta(headers) {
    if (!headers) {
      return {
        analysis: normalizeAnalysis({}),
        meta: {},
      };
    }
    const distanceMm = parseHeaderFloat(headers, "X-Remote-DetectorDistance-MM");
    const pixelSizeUm = parseHeaderFloat(headers, "X-Remote-PixelSize-UM");
    let energyEv = parseHeaderFloat(headers, "X-Remote-Energy-Ev");
    const wavelengthA = parseHeaderFloat(headers, "X-Remote-Wavelength-A");
    const centerX = parseHeaderFloat(headers, "X-Remote-BeamCenter-X");
    const centerY = parseHeaderFloat(headers, "X-Remote-BeamCenter-Y");
    if (!Number.isFinite(energyEv) && Number.isFinite(wavelengthA) && wavelengthA > 0) {
      energyEv = HC_EV_ANGSTROM / wavelengthA;
    }

    return {
      analysis: normalizeAnalysis({ distanceMm, pixelSizeUm, energyEv, centerX, centerY }),
      meta: {
        source: headers.get("X-Remote-Source") || state.autoload.remoteSourceId || "",
        seq: Number(headers.get("X-Remote-Seq") || 0),
        displayName: readHeaderText(headers, "X-Remote-Display"),
        series: headers.get("X-Remote-Series") || "",
        image: headers.get("X-Remote-Image") || "",
        date: readHeaderText(headers, "X-Remote-Date"),
        energyEv,
        wavelengthA,
        distanceMm,
        centerX,
        centerY,
        peakSets: Number(headers.get("X-Remote-PeakSets") || 0),
      },
    };
  }

  function createLiveSourceSnapshot({
    sourceKind,
    analysis = {},
    simplonMeta = {},
    remoteMeta = {},
    jfjochMeta = {},
    jfjochStatus = {},
    externalPeakSets = [],
  } = {}) {
    return {
      sourceKind: String(sourceKind || ""),
      analysis: normalizeAnalysis(analysis),
      simplonMeta: cloneMetaObject(simplonMeta),
      remoteMeta: cloneMetaObject(remoteMeta),
      jfjochMeta: cloneMetaObject(jfjochMeta),
      jfjochStatus: cloneMetaObject(jfjochStatus),
      externalPeakSets: clonePeakSets(externalPeakSets),
    };
  }

  function applyLiveSourceSnapshot(snapshot) {
    const source = snapshot && typeof snapshot === "object" ? snapshot : {};
    const sourceKind = String(source.sourceKind || "");
    applyAnalysisMeta(normalizeAnalysis(source.analysis), sourceKind, { live: true });

    if (sourceKind === "simplon") {
      const meta = cloneMetaObject(source.simplonMeta);
      state.autoload.simplonMeta = meta;
      updateSimplonMetaUI(meta);
    } else if (sourceKind === "remote") {
      const meta = cloneMetaObject(source.remoteMeta);
      state.autoload.remoteMeta = meta;
      if (Number.isFinite(Number(meta.seq))) {
        state.autoload.remoteSeq = Number(meta.seq);
      }
      updateRemoteMetaUI(meta);
    } else if (sourceKind === "jungfraujoch") {
      const meta = cloneMetaObject(source.jfjochMeta);
      const status = cloneMetaObject(source.jfjochStatus);
      state.autoload.jfjochMeta = meta;
      state.autoload.jfjochStatus = status;
      updateJfjochMetaUI(meta, status);
    }

    analysisState.externalPeakSets = clonePeakSets(source.externalPeakSets);
    core.overlayRender.schedulePeakOverlay();
  }

  function clearImageGeometry({ clearKey = true } = {}) {
    analysisState.ringMode = "planar";
    analysisState.ringGeometry = null;
    analysisState.ringGeometrySource = "";
    analysisState.geometryOverrideActive = false;
    if (clearKey) {
      analysisState.ringGeometryKey = "";
    }
    geometryParams?.setGeometryReference(null);
  }

  function applyImageGeometry(payload, cacheKey = "", { overrideActive = false, origin = "" } = {}) {
    analysisState.ringGeometryKey = cacheKey ? String(cacheKey) : "";
    const prepared = prepareRingGeometry(payload);
    if (!prepared) {
      analysisState.ringMode = "planar";
      analysisState.ringGeometry = null;
      analysisState.ringGeometrySource = "";
      analysisState.geometryOverrideActive = false;
      geometryParams?.setGeometryReference(null);
      return;
    }
    analysisState.ringMode = "geometry";
    analysisState.ringGeometry = prepared;
    analysisState.ringGeometrySource = String(prepared.source || "");
    analysisState.geometryOverrideActive = Boolean(overrideActive);
    // Whose file it is: the user's override, or an XDS run's ("xds").
    analysisState.geometryFileOrigin = overrideActive ? String(origin || "override") : "";
    // Where the file does not say, the geometry's own pose fills in. A
    // geometry the user chose is a calibration, so its pose wins outright.
    geometryParams?.setGeometryReference(getGeometryReferencePose(prepared), {
      poseFromGeometry: Boolean(overrideActive),
    });
  }

  function applyImageMeta(headers) {
    if (!headers) return;
    const distanceMm = parseHeaderFloat(headers, "X-Image-DetectorDistance-MM");
    const pixelSizeUm = parseHeaderFloat(headers, "X-Image-PixelSize-UM");
    let energyEv = parseHeaderFloat(headers, "X-Image-Energy-Ev");
    const wavelengthA = parseHeaderFloat(headers, "X-Image-Wavelength-A");
    const centerX = parseHeaderFloat(headers, "X-Image-BeamCenter-X");
    const centerY = parseHeaderFloat(headers, "X-Image-BeamCenter-Y");
    if (!Number.isFinite(energyEv) && Number.isFinite(wavelengthA) && wavelengthA > 0) {
      energyEv = HC_EV_ANGSTROM / wavelengthA;
    }
    applyAnalysisMeta({ distanceMm, pixelSizeUm, energyEv, centerX, centerY }, "image");
  }

  function applySimplonMeta(headers) {
    const parsed = parseSimplonMeta(headers);
    applyLiveSourceSnapshot(
      createLiveSourceSnapshot({
        sourceKind: "simplon",
        analysis: parsed.analysis,
        simplonMeta: parsed.meta,
      }),
    );
    return parsed.meta;
  }

  function applyRemoteMeta(headers) {
    const parsed = parseRemoteMeta(headers);
    applyLiveSourceSnapshot(
      createLiveSourceSnapshot({
        sourceKind: "remote",
        analysis: parsed.analysis,
        remoteMeta: parsed.meta,
        externalPeakSets: analysisState.externalPeakSets,
      }),
    );
    return parsed.meta;
  }

  return {
    parseHeaderFloat,
    formatSimplonTimestamp,
    updateSimplonMetaUI,
    updateRemoteMetaUI,
    updateJfjochMetaUI,
    updateGeometryUi,
    parseSimplonMeta,
    parseRemoteMeta,
    createLiveSourceSnapshot,
    applyLiveSourceSnapshot,
    applyImageGeometry,
    applyImageMeta,
    applySimplonMeta,
    applyRemoteMeta,
    clearImageGeometry,
  };
}
