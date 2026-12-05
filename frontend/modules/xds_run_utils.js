/**
 * Analysis -> XDS Results, the parts that are arithmetic: which reflections a
 * frame shows, whether a run belongs to the open data, the per-image series,
 * the space group's symbol, and the lines to paste into XDS.INP.
 *
 * Numbering. The backend gives reflections in ALBIS's pixels and frames (from
 * 0; frame i covers z in [i, i+1)) and the per-image series in XDS's image
 * numbers (from 1, as its logs print them). ALBIS shows frames from 1 too, so
 * image n is frame index n - 1 and the number the user sees is the same.
 *
 * Pure: no DOM, storage or network (xds_controller.js does those).
 */

import { frameSumWindow } from "./frame_sum_utils.js";

/** How many frames on each side of the view a reflection may be and still show, faded. */
export const XDS_SPREAD_MIN = 0;
export const XDS_SPREAD_MAX = 10;
export const XDS_SPREAD_DEFAULT = 1;

/** Frames fetched around the view at once, so stepping through them does not ask each time. */
export const XDS_FETCH_PAD = 24;

/** I/σ above which a reflection is strong, and below which it is weak. */
export const XDS_STRONG_I_SIGMA = 10;
export const XDS_WEAK_I_SIGMA = 1;

/** XDS writes ZD to a tenth of a frame; anything closer is on the frame. */
const Z_EPS = 1e-6;

export function clampSpread(value) {
  const number = Math.round(Number(value));
  if (!Number.isFinite(number)) return XDS_SPREAD_DEFAULT;
  return Math.min(XDS_SPREAD_MAX, Math.max(XDS_SPREAD_MIN, number));
}

/** The frames on screen, 0-based and inclusive, with the Sum control taken into account. */
export function viewFrames({ frameIndex = 0, frameSum = 1, frameCount = 1 } = {}) {
  const { start, end } = frameSumWindow(frameIndex, frameSum, Math.max(1, frameCount));
  return { first: start, last: end };
}

/** The frames whose reflections are drawn: the view, and `spread` either side. */
export function shownFrames(view, spread) {
  const pad = clampSpread(spread);
  return { first: Math.max(0, view.first - pad), last: view.last + pad };
}

/** What to fetch so that the shown frames, and some around them, are in hand. */
export function fetchFrames(shown) {
  return { first: Math.max(0, shown.first - XDS_FETCH_PAD), last: shown.last + XDS_FETCH_PAD };
}

export function covers(batch, frames) {
  return Boolean(batch) && batch.first <= frames.first && batch.last >= frames.last;
}

export function iSigmaBand(iSigma) {
  if (!Number.isFinite(iSigma) || iSigma < XDS_WEAK_I_SIGMA) return "weak";
  return iSigma >= XDS_STRONG_I_SIGMA ? "strong" : "medium";
}

/** How many frames outside the view a position along the rotation is: 0 inside it. */
export function framesAway(z, view) {
  if (!Number.isFinite(z)) return Infinity;
  if (z < view.first) return Math.ceil(view.first - z - Z_EPS);
  if (z >= view.last + 1) return Math.floor(z - (view.last + 1) + Z_EPS) + 1;
  return 0;
}

// ---- how much of a reflection a frame holds ----------------------------------

/**
 * Below this share of its intensity on the frames in view, a reflection is
 * not drawn in Auto: about where its tails meet the background.
 */
export const XDS_MIN_SHARE = 0.01;

/** How far Auto reaches past the view at most, in frames: the backend's width limit. */
export const XDS_AUTO_REACH = 30 * 2.6;

/** The standard normal distribution (Abramowitz and Stegun 7.1.26, to 1.5e-7). */
export function normalCdf(value) {
  const x = Math.abs(value) / Math.SQRT2;
  const t = 1 / (1 + 0.3275911 * x);
  const poly = t * (0.254829592 + t * (-0.284496736 + t * (1.421413741 + t * (-1.453152027 + t * 1.061405429))));
  const erf = 1 - poly * Math.exp(-x * x);
  return value >= 0 ? 0.5 * (1 + erf) : 0.5 * (1 - erf);
}

/**
 * The share of a reflection's intensity recorded on the frames in view: its
 * rocking curve, a Gaussian centred on z with `width` frames for one standard
 * deviation (XDS's reflecting range over the Lorentz factor), between the
 * view's first frame and the end of its last.
 */
export function shareOnView(z, width, view) {
  if (!Number.isFinite(z) || !(width > 0)) return null;
  return normalCdf((view.last + 1 - z) / width) - normalCdf((view.first - z) / width);
}

/** The most a view of this many frames can hold of a reflection this wide: centred on it. */
export function peakShare(width, frames = 1) {
  if (!(width > 0)) return 1;
  return 2 * normalCdf(frames / (2 * width)) - 1;
}

/**
 * The reflections of a fetched batch that the view shows, as objects.
 *
 * Auto (`spread` null) shows every reflection with at least XDS_MIN_SHARE of
 * its intensity on the frames in view, from its width along the rotation; a
 * reflection centred three frames away can be half as bright as one centred
 * here, and leaving it out left spots on the image with no marker. A number
 * shows the reflections centred within that many frames instead (the files
 * without a reflecting range have no widths, and use 1).
 *
 * Each item has `away` (frames from the view to its centre, 0 inside it),
 * `share` (of its intensity on the view, or null), `relative` (0 to 1: how
 * close to its best this view shows it, which the painter turns into
 * opacity) and `band` (strong, medium, weak by I/σ).
 */
export function reflectionsToShow(batch, view, spread = null) {
  if (!batch || !Array.isArray(batch.x)) return [];
  const auto = spread === null || spread === undefined;
  const pad = auto ? XDS_SPREAD_DEFAULT : clampSpread(spread);
  const frames = view.last - view.first + 1;
  const items = [];
  for (let index = 0; index < batch.x.length; index += 1) {
    const x = batch.x[index];
    const y = batch.y[index];
    const z = batch.z[index];
    if (!Number.isFinite(x) || !Number.isFinite(y)) continue;
    const away = framesAway(z, view);
    const width = batch.width?.[index];
    const share = shareOnView(z, width, view);
    let relative;
    if (auto && share !== null) {
      if (share < XDS_MIN_SHARE) continue;
      relative = Math.min(1, share / peakShare(width, frames));
    } else {
      if (away > pad) continue;
      relative = 1 / (1 + away);
    }
    const iSigma = batch.i_sigma?.[index];
    items.push({
      h: batch.h[index],
      k: batch.k[index],
      l: batch.l[index],
      x,
      y,
      z,
      intensity: batch.intensity?.[index] ?? null,
      sigma: batch.sigma?.[index] ?? null,
      iSigma: Number.isFinite(iSigma) ? iSigma : null,
      d: batch.d?.[index] ?? null,
      peak: batch.peak?.[index] ?? null,
      corr: batch.corr?.[index] ?? null,
      width: Number.isFinite(width) ? width : null,
      away,
      share,
      relative,
      band: iSigmaBand(iSigma),
    });
  }
  return items;
}

/** How far past the view to have reflections in hand: Auto reaches as far as the widest. */
export function reachFrames(view, spread) {
  if (spread === null || spread === undefined) {
    const reach = Math.ceil(XDS_AUTO_REACH);
    return { first: Math.max(0, view.first - reach), last: view.last + reach };
  }
  return shownFrames(view, spread);
}

/** The reflection nearest an image point, within `radius` image pixels; on-frame ones first. */
export function nearestReflection(items, x, y, radius) {
  let best = null;
  let bestScore = Infinity;
  for (const item of items || []) {
    const distance = Math.hypot(item.x - x, item.y - y);
    if (distance > radius) continue;
    const score = distance + item.away * radius;
    if (score < bestScore) {
      best = item;
      bestScore = score;
    }
  }
  return best;
}

/** "0 0 6", "0,0,6", "(0 0 -6)" -> [0, 0, -6]; anything else null. */
export function parseHklQuery(text) {
  const parts = String(text || "")
    .replace(/[(),;]/g, " ")
    .trim()
    .split(/\s+/)
    .filter(Boolean);
  if (parts.length !== 3) return null;
  const values = parts.map((part) => (/^[-+]?\d+$/.test(part) ? Number(part) : NaN));
  return values.every(Number.isInteger) ? values : null;
}

export function hklText(item) {
  return `${item.h} ${item.k} ${item.l}`;
}

/**
 * hkl as a label on the image: a true minus, and an en space between the
 * indices, so "12 4 -26" no longer reads as "124-26" at a glance.
 */
export function hklLabel(item) {
  const index = (value) => (value < 0 ? `\u2212${-value}` : String(value));
  return [item.h, item.k, item.l].map(index).join("\u2002");
}

/**
 * Whether a data file belongs to the run's NAME_TEMPLATE_OF_DATA_FRAMES:
 * the template itself (`img_?????.cbf` for `img_00001.cbf`), or for an EIGER
 * collection, the master file of the data files it names
 * (`collect_01_00001_??????.h5` for `collect_01_00001_master.h5` and its
 * `_data_000001.h5`). null when
 * the run names no template.
 */
export function templateMatchesFile(template, file) {
  const name = String(template || "").trim();
  if (!name) return null;
  const base = String(file || "").split(/[\\/]/).pop();
  if (!base) return false;
  const escaped = name.replace(/[.+^${}()|[\]\\]/g, "\\$&").replace(/\*/g, ".*").replace(/\?/g, "\\d");
  if (new RegExp(`^${escaped}$`, "i").test(base)) return true;
  // XDS reads an EIGER collection through its data files' template; the
  // master and the data files share what comes before the question marks.
  const prefix = name.split("?")[0].toLowerCase();
  const lower = base.toLowerCase();
  if (!prefix || !lower.startsWith(prefix)) return false;
  return /^(master|data_\d+)\.(h5|hdf5|nxs)$/.test(lower.slice(prefix.length));
}

/** The recent runs, most recent first, without repeats, at most `max`. */
export function withRecent(list, folder, max = 5) {
  const entry = String(folder || "").trim();
  const rest = (Array.isArray(list) ? list : []).filter((item) => typeof item === "string" && item && item !== entry);
  return (entry ? [entry, ...rest] : rest).slice(0, max);
}

// ---- the run and the open data --------------------------------------------------

const HC_EV_ANGSTROM = 12398.419843320026;

export function wavelengthFromEnergy(energyEv) {
  return Number.isFinite(energyEv) && energyEv > 0 ? HC_EV_ANGSTROM / energyEv : null;
}

/**
 * Whether an XDS run was made from the open data, as far as can be told: the
 * detector's size and pixel, the wavelength and the number of frames. The
 * template's name cannot tell -- every collection of a session can share it --
 * and the folder XDS read from is on another computer. Each entry is a reason
 * with what was found: { key, xds, data }.
 */
export function runMismatches(summary, data = {}) {
  const geometry = summary?.geometry;
  const issues = [];
  if (!geometry) return issues;
  if (
    Number.isFinite(data.width) &&
    Number.isFinite(data.height) &&
    (geometry.nx !== data.width || geometry.ny !== data.height)
  ) {
    issues.push({ key: "size", xds: `${geometry.nx} × ${geometry.ny}`, data: `${data.width} × ${data.height}` });
  }
  const pixelUm = geometry.qx * 1000;
  if (Number.isFinite(data.pixelSizeUm) && Math.abs(pixelUm / data.pixelSizeUm - 1) > 0.01) {
    issues.push({ key: "pixel", xds: `${round(pixelUm, 1)} µm`, data: `${round(data.pixelSizeUm, 1)} µm` });
  }
  const wavelength = wavelengthFromEnergy(data.energyEv);
  if (Number.isFinite(geometry.wavelength_a) && wavelength && Math.abs(geometry.wavelength_a / wavelength - 1) > 0.005) {
    issues.push({ key: "wavelength", xds: `${round(geometry.wavelength_a, 4)} Å`, data: `${round(wavelength, 4)} Å` });
  }
  const range = summary?.data?.data_range;
  if (Array.isArray(range) && Number.isFinite(data.frameCount) && data.frameCount > 1 && range[1] > data.frameCount) {
    issues.push({ key: "frames", xds: `${range[0]}–${range[1]}`, data: `1–${data.frameCount}` });
  }
  return issues;
}

function round(value, digits) {
  const factor = 10 ** digits;
  return Math.round(value * factor) / factor;
}

/** Whether a beam centre lies on a detector of width x height pixels. */
export function centreOnDetector(x, y, width, height) {
  return (
    Number.isFinite(x) &&
    Number.isFinite(y) &&
    Number.isFinite(width) &&
    Number.isFinite(height) &&
    x >= -0.5 &&
    y >= -0.5 &&
    x <= width - 0.5 &&
    y <= height - 0.5
  );
}

// ---- what to paste into XDS.INP --------------------------------------------------

function fixed(value, digits) {
  return Number(value).toFixed(digits);
}

/**
 * The detector as XDS.INP states it, from the geometry ALBIS calculates with:
 * the beam centre in XDS's pixels (ALBIS's plus one), the distance, the
 * wavelength and the detector's size. ORGX and ORGY are where the beam meets
 * a flat detector square on, which is what XDS's generate_XDS.INP writes too;
 * IDXREF refines the rest. Null without a centre and a distance.
 */
export function xdsInpLines({ centerX, centerY, distanceMm, energyEv, pixelSizeXUm, pixelSizeYUm, width, height } = {}) {
  if (!Number.isFinite(centerX) || !Number.isFinite(centerY) || !(distanceMm > 0)) return null;
  const lines = [
    `ORGX= ${fixed(centerX + 1, 2)} ORGY= ${fixed(centerY + 1, 2)}`,
    `DETECTOR_DISTANCE= ${fixed(distanceMm, 3)}`,
  ];
  const wavelength = wavelengthFromEnergy(energyEv);
  if (wavelength) lines.push(`X-RAY_WAVELENGTH= ${fixed(wavelength, 5)}`);
  const qx = pixelSizeXUm > 0 ? pixelSizeXUm / 1000 : null;
  const qy = pixelSizeYUm > 0 ? pixelSizeYUm / 1000 : qx;
  if (Number.isInteger(width) && Number.isInteger(height) && qx && qy) {
    lines.push(`NX= ${width} NY= ${height}  QX= ${Number(qx.toPrecision(6))}  QY= ${Number(qy.toPrecision(6))}`);
  }
  return `${lines.join("\n")}\n`;
}

// ---- per image -------------------------------------------------------------------

/**
 * The per-image series, in the order the dropdown offers them, with their
 * label key and whether the value holds for a block of images (a step).
 */
export const PER_IMAGE_SERIES = Object.freeze([
  { key: "scale", label: "xds.series.scale" },
  { key: "nstrong", label: "xds.series.nstrong" },
  { key: "novl", label: "xds.series.novl" },
  { key: "nrej", label: "xds.series.nrej" },
  { key: "sigmar", label: "xds.series.sigmar" },
  { key: "sigmab", label: "xds.series.sigmab" },
  { key: "nbkg", label: "xds.series.nbkg" },
  { key: "mosaicity_deg", label: "xds.series.mosaicity", step: true },
  { key: "spot_sd_px", label: "xds.series.spot_sd", step: true },
  { key: "spindle_sd_deg", label: "xds.series.spindle_sd", step: true },
  { key: "distance_mm", label: "xds.series.distance", step: true },
  { key: "beam_x_px", label: "xds.series.beam_x", step: true },
  { key: "beam_y_px", label: "xds.series.beam_y", step: true },
  { key: "colspot_nstrong", label: "xds.series.colspot" },
  { key: "init_background", label: "xds.series.background" },
]);

export function perImageOptions(summary) {
  const present = new Set(
    (summary?.per_image || []).filter((series) => series.images?.length).map((series) => series.key),
  );
  return PER_IMAGE_SERIES.filter((series) => present.has(series.key));
}

/** One series as points in ALBIS frames (image n is frame n - 1). */
export function seriesPoints(summary, key) {
  const series = (summary?.per_image || []).find((entry) => entry.key === key);
  if (!series) return [];
  return series.images.map((image, index) => ({ frame: image - 1, value: series.values[index] }));
}

/** The frames XDS could not read (INTEGRATE.LP's IER), as frame indices. */
export function failedFrames(summary) {
  return seriesPoints(summary, "ier").map((point) => point.frame);
}

/** The value a series has at a frame: the nearest image's, or the block it falls in. */
export function valueAtFrame(points, frame, { step = false } = {}) {
  if (!points.length) return null;
  if (step) {
    for (let index = 0; index + 1 < points.length; index += 2) {
      if (frame >= points[index].frame && frame <= points[index + 1].frame) return points[index].value;
    }
    return null;
  }
  let best = null;
  for (const point of points) {
    if (best === null || Math.abs(point.frame - frame) < Math.abs(best.frame - frame)) best = point;
  }
  return best && Math.abs(best.frame - frame) <= 0.5 ? best.value : null;
}

/** min and max of the values, a little apart when they are equal. */
export function valueRange(points) {
  let min = Infinity;
  let max = -Infinity;
  for (const point of points) {
    if (!Number.isFinite(point.value)) continue;
    min = Math.min(min, point.value);
    max = Math.max(max, point.value);
  }
  if (!Number.isFinite(min)) return { min: 0, max: 1 };
  if (max - min < 1e-12) {
    const pad = Math.abs(min) * 0.05 || 1;
    return { min: min - pad, max: max + pad };
  }
  const pad = (max - min) * 0.06;
  return { min: min - pad, max: max + pad };
}

// ---- the crystal -----------------------------------------------------------------

/**
 * The 65 space groups a chiral crystal can have -- the ones XDS reports for
 * macromolecules -- by number. Others are shown by number alone.
 */
const SOHNCKE_SYMBOLS = {
  1: "P1",
  3: "P2",
  4: "P2₁",
  5: "C2",
  16: "P222",
  17: "P222₁",
  18: "P2₁2₁2",
  19: "P2₁2₁2₁",
  20: "C222₁",
  21: "C222",
  22: "F222",
  23: "I222",
  24: "I2₁2₁2₁",
  75: "P4",
  76: "P4₁",
  77: "P4₂",
  78: "P4₃",
  79: "I4",
  80: "I4₁",
  89: "P422",
  90: "P42₁2",
  91: "P4₁22",
  92: "P4₁2₁2",
  93: "P4₂22",
  94: "P4₂2₁2",
  95: "P4₃22",
  96: "P4₃2₁2",
  97: "I422",
  98: "I4₁22",
  143: "P3",
  144: "P3₁",
  145: "P3₂",
  146: "R3",
  149: "P312",
  150: "P321",
  151: "P3₁12",
  152: "P3₁21",
  153: "P3₂12",
  154: "P3₂21",
  155: "R32",
  168: "P6",
  169: "P6₁",
  170: "P6₅",
  171: "P6₂",
  172: "P6₄",
  173: "P6₃",
  177: "P622",
  178: "P6₁22",
  179: "P6₅22",
  180: "P6₂22",
  181: "P6₄22",
  182: "P6₃22",
  195: "P23",
  196: "F23",
  197: "I23",
  198: "P2₁3",
  199: "I2₁3",
  207: "P432",
  208: "P4₂32",
  209: "F432",
  210: "F4₁32",
  211: "I432",
  212: "P4₃32",
  213: "P4₁32",
  214: "I4₁32",
};

export function spaceGroupText(number) {
  if (!Number.isInteger(number) || number <= 0) return "";
  const symbol = SOHNCKE_SYMBOLS[number];
  return symbol ? `${symbol} (${number})` : `#${number}`;
}

export function cellText(cell) {
  if (!Array.isArray(cell) || cell.length !== 6) return "";
  const lengths = cell.slice(0, 3).map((value) => Number(value).toFixed(2));
  const angles = cell.slice(3).map((value) => Number(Number(value).toFixed(2)).toString());
  return `${lengths.join(" ")}  ${angles.join(" ")}`;
}

/** The resolution range of the statistics: [low, high] in Å, or null. */
export function resolutionRange(statistics) {
  const shells = statistics?.shells;
  if (!Array.isArray(shells) || !shells.length) return null;
  const high = shells[shells.length - 1].d_min;
  return Number.isFinite(high) ? high : null;
}

// ---- paths -----------------------------------------------------------------------

const RUN_FILE_NAMES = new Set([
  "XDS.INP",
  "XPARM.XDS",
  "GXPARM.XDS",
  "XDS_ASCII.HKL",
  "INTEGRATE.LP",
  "CORRECT.LP",
  "COLSPOT.LP",
  "IDXREF.LP",
  "INIT.LP",
  "INTEGRATE.HKL",
  "SPOT.XDS",
]);

/** The run's folder: the path itself, or its folder when it names one of XDS's files. */
export function runFolder(path) {
  const text = String(path || "").trim().replace(/[\\/]+$/, "");
  const cut = Math.max(text.lastIndexOf("/"), text.lastIndexOf("\\"));
  const name = text.slice(cut + 1).toUpperCase();
  if (RUN_FILE_NAMES.has(name)) return cut >= 0 ? text.slice(0, cut) : "";
  return text;
}

/** A file of the run, with the folder's own separator. */
export function runFile(folder, name) {
  const base = String(folder || "").replace(/[\\/]+$/, "");
  if (!base) return name;
  const separator = base.includes("\\") && !base.includes("/") ? "\\" : "/";
  return `${base}${separator}${name}`;
}

/** Whether a geometry file path is one of a run's, so its switch shows on. */
export function isRunFile(path, folder) {
  const file = String(path || "").trim();
  return Boolean(file) && Boolean(folder) && runFolder(file) === runFolder(folder) && file !== runFolder(folder);
}

// ---- does the run fit the pixels? -------------------------------------------

/** The fewest strong reflections on a frame that say anything about the fit. */
export const XDS_ALIGN_MIN_COUNT = 6;
/** How much of its best a reflection must show on the frame to be checked. */
export const XDS_ALIGN_MIN_RELATIVE = 0.6;
/** How much brighter the spots must be than beside them to count as lined up. */
export const XDS_ALIGN_MIN_RATIO = 3;
// Beside a spot: this many pixels away diagonally, where no spot of its own is.
const ALIGN_OFFSET = 9;
// Above this a pixel is a gap or a flagged one, not a count.
const ALIGN_MAX_VALUE = 1e9;

/**
 * Whether XDS's strong reflections on this frame sit on its spots.
 *
 * Every collection of a session can share a template name, a detector and a
 * wavelength -- three runs of one customer's did -- so the files cannot tell
 * one collection's run from another's. The pixels can: on the run's own data
 * the brightest pixel within one of a strong reflection was 14 to 32 times
 * the one 9 pixels beside it (median over a frame), on the other runs' data
 * exactly 1. Returns { ratio, count, aligned }, or null with too few strong
 * reflections to say.
 */
export function alignmentCheck(data, width, height, items) {
  if (!data || !(width > 0) || !(height > 0)) return null;
  // The strong reflections the frame shows well: centred on it, or close
  // enough that it holds most of what it can of them -- the first frame of a
  // sweep has few centred on it.
  const strong = (items || []).filter(
    (item) => item.band === "strong" && (item.away === 0 || (item.relative ?? 0) >= XDS_ALIGN_MIN_RELATIVE),
  );
  if (strong.length < XDS_ALIGN_MIN_COUNT) return null;
  const peak = (x, y) => {
    const cx = Math.round(x);
    const cy = Math.round(y);
    let best = 0;
    for (let yy = cy - 1; yy <= cy + 1; yy += 1) {
      if (yy < 0 || yy >= height) continue;
      for (let xx = cx - 1; xx <= cx + 1; xx += 1) {
        if (xx < 0 || xx >= width) continue;
        const value = data[yy * width + xx];
        if (Number.isFinite(value) && value < ALIGN_MAX_VALUE && value > best) best = value;
      }
    }
    return best;
  };
  const median = (values) => {
    const sorted = [...values].sort((a, b) => a - b);
    return sorted[Math.floor(sorted.length / 2)];
  };
  const on = median(strong.map((item) => peak(item.x, item.y)));
  const beside = median(
    strong.flatMap((item) =>
      [
        [1, 1],
        [-1, 1],
        [1, -1],
        [-1, -1],
      ].map(([dx, dy]) => peak(item.x + dx * ALIGN_OFFSET, item.y + dy * ALIGN_OFFSET)),
    ),
  );
  const ratio = on / Math.max(1, beside);
  return { ratio, count: strong.length, aligned: ratio >= XDS_ALIGN_MIN_RATIO };
}
