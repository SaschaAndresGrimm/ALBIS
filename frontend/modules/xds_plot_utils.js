/**
 * The arithmetic of XDS Results' per-image plot: its layout, frames to pixels
 * and back, the frame range on screen, and the value range of what is in it.
 *
 * The plot pans and zooms along the frames like the ROI plots
 * (roi_plot_pan_utils.js does the pan and zoom itself); the value axis always
 * fits what is on screen, so zooming into frames 600 to 700 shows that
 * stretch's own ups and downs, not a flat line at the scale of the whole run.
 * Pure: no DOM.
 */

import { valueRange } from "./xds_run_utils.js";

const PAD = { left: 46, right: 10, rightDual: 46, top: 8, bottom: 20 };

/** The fewest frames the plot zooms in to. */
export const XDS_PLOT_MIN_SPAN = 5;

/** The data area of a plot `width` x `height`, wider on the right for a second axis. */
export function plotLayout(width, height, { dual = false } = {}) {
  return {
    width,
    height,
    padL: PAD.left,
    padR: dual ? PAD.rightDual : PAD.right,
    padT: PAD.top,
    padB: PAD.bottom,
  };
}

/** All the frames there are: the data set's, or as far as XDS's images go. */
export function frameDomain(points, frameCount) {
  const last = points.length ? points[points.length - 1].frame : 0;
  return { min: 0, max: Math.max(1, (frameCount || 1) - 1, last) };
}

/** The frames on screen: the view, or all of them. */
export function frameRange(view, domain) {
  if (view && Number.isFinite(view.min) && Number.isFinite(view.max) && view.max > view.min) {
    return { min: Math.max(domain.min, view.min), max: Math.min(domain.max, view.max) };
  }
  return { ...domain };
}

export function frameToPx(frame, layout, range) {
  const span = range.max - range.min || 1;
  return layout.padL + ((frame - range.min) / span) * (layout.width - layout.padL - layout.padR);
}

/** The frame under a pixel, rounded and kept on the axis. */
export function pxToFrame(px, layout, range) {
  const inner = Math.max(1, layout.width - layout.padL - layout.padR);
  const frame = range.min + ((px - layout.padL) / inner) * (range.max - range.min);
  return Math.min(range.max, Math.max(range.min, Math.round(frame)));
}

/**
 * The value range of the points on screen. A step series (one value per
 * block of images, as pairs of first and last image) counts a block that
 * reaches into the range even when neither end is in it.
 */
export function visibleValueRange(points, range, { step = false } = {}) {
  const inside = [];
  if (step) {
    for (let index = 0; index + 1 < points.length; index += 2) {
      if (points[index + 1].frame >= range.min && points[index].frame <= range.max) inside.push(points[index]);
    }
  } else {
    for (const point of points) if (point.frame >= range.min && point.frame <= range.max) inside.push(point);
  }
  return valueRange(inside.length ? inside : points);
}

/** The points as CSV rows: frame (from 1, as ALBIS shows it), then each series' value. */
export function seriesCsvRows(first, second = null) {
  const rows = new Map();
  for (const point of first.points) rows.set(point.frame, [point.value, ""]);
  if (second) {
    for (const point of second.points) {
      const row = rows.get(point.frame) || ["", ""];
      row[1] = point.value;
      rows.set(point.frame, row);
    }
  }
  return [...rows.entries()]
    .sort((a, b) => a[0] - b[0])
    .map(([frame, [a, b]]) => (second ? [frame + 1, a, b] : [frame + 1, a]));
}
