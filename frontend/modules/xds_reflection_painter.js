/**
 * XDS reflections on the image: a diamond at each reflection XDS integrated
 * on the frames in view, so they read apart from the Peak Finder's circles
 * and the Min/Max Finder's squares when those are on too.
 *
 * The colour is the reflection's I/σ: teal when strong (10 and up),
 * periwinkle in between, grey when weak (under 1). Hues none of the other
 * overlays use: the peaks are amber, the rings blue and magenta, the extremes
 * coral and cyan. The opacity is how much of the reflection the view holds
 * (`relative`, xds_run_utils.js): full where the frame is on its centre,
 * fading over its tails, so the reflections a frame shows best stand out.
 *
 * Zoomed in, the diamond encloses the spot -- SPOT_HALF_PX detector pixels
 * either side, a little more than XDS's beam divergence makes a spot -- so
 * its outline runs round the spot's pixels instead of through them. Zoomed in
 * far enough, each of the view's own reflections carries its hkl, in the
 * resolution rings' label box, placed clear of the labels already drawn; a
 * label that finds no room is left out, the strong reflections first.
 * Labels keep clear of each other and of the middle of every diamond.
 *
 * Overlay colours are data, the same in both themes, like the rings' and
 * peaks' (frontend/AGENTS.md); the image stays dark in both.
 */

import { canvasFont } from "./canvas_fonts.js";
import { markerInkScale, viewX, viewY } from "./overlay_painters.js";
import { hklLabel } from "./xds_run_utils.js";

export const XDS_MARKER_COLORS = Object.freeze({
  halo: "rgba(8, 10, 14, 0.72)",
  strong: "rgba(0, 226, 196, 0.98)",
  medium: "rgba(150, 168, 255, 0.95)",
  weak: "rgba(196, 198, 210, 0.8)",
  found: "rgba(255, 255, 255, 1)",
});

/** On a light image the halo is heavier, as the other markers' is. */
export const XDS_MARKER_COLORS_ON_LIGHT = Object.freeze({ ...XDS_MARKER_COLORS, halo: "rgba(8, 10, 14, 0.9)" });

export function xdsColorsFor(tone) {
  return tone === "light" ? XDS_MARKER_COLORS_ON_LIGHT : XDS_MARKER_COLORS;
}

const MIN_HALF_PX = 6;
/** Half the diamond, in detector pixels, once zoomed in: it encloses the spot. */
export const SPOT_HALF_PX = 3.2;
/** Screen pixels per image pixel from which the hkl is written beside each diamond. */
export const XDS_LABEL_ZOOM = 6;
const BAND_ORDER = { strong: 0, medium: 1, weak: 2 };

function diamond(ctx, x, y, half) {
  ctx.beginPath();
  ctx.moveTo(x, y - half);
  ctx.lineTo(x + half, y);
  ctx.lineTo(x, y + half);
  ctx.lineTo(x - half, y);
  ctx.closePath();
}

const sameHkl = (a, b) => Boolean(a && b) && a.h === b.h && a.k === b.k && a.l === b.l;

function overlaps(a, b) {
  return a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;
}

/** The diamond's half size on screen for a reflection, at this zoom. */
export function markerHalf(item, zoom, { found = false, uiScale = 1 } = {}) {
  const relative = Number.isFinite(item.relative) ? item.relative : 1;
  const base = Math.max(MIN_HALF_PX, zoom * SPOT_HALF_PX);
  return (base * (0.8 + 0.2 * relative) + (found ? 3 : 0)) * uiScale;
}

export function paintXdsReflections(
  ctx,
  { items = [], found = null, view, width, height, uiScale = 1, colors = XDS_MARKER_COLORS, labelColors = null } = {},
) {
  if (!ctx || !Array.isArray(items) || !items.length) return;
  const ink = markerInkScale(items.length);
  const zoom = view.scaleX;
  ctx.save();
  ctx.setLineDash([]);
  ctx.lineJoin = "round";
  // The faint ones first, so the view's own are drawn over them.
  const order = items.map((_, index) => index).sort((a, b) => (items[a].relative ?? 1) - (items[b].relative ?? 1));
  const placed = [];
  for (const index of order) {
    const item = items[index];
    const isFound = sameHkl(item, found);
    const relative = Number.isFinite(item.relative) ? item.relative : 1;
    const half = markerHalf(item, zoom, { found: isFound, uiScale });
    const sx = viewX(view, item.x + 0.5);
    const sy = viewY(view, item.y + 0.5);
    if (sx + half < 0 || sy + half < 0 || sx - half > width || sy - half > height) continue;
    ctx.globalAlpha = isFound ? 1 : 0.25 + 0.75 * relative;
    diamond(ctx, sx, sy, half);
    ctx.lineWidth = (isFound ? 4.6 : 1.7 * ink + 1.7) * uiScale;
    ctx.strokeStyle = colors.halo;
    ctx.stroke();
    ctx.lineWidth = (isFound ? 2.6 : 1.5 * ink) * uiScale;
    ctx.strokeStyle = isFound ? colors.found : colors[item.band] || colors.medium;
    ctx.stroke();
    placed.push({ x: sx - half, y: sy - half, w: 2 * half, h: 2 * half, item, sx, sy, half, isFound });
  }
  ctx.globalAlpha = 1;
  if (zoom >= XDS_LABEL_ZOOM && labelColors) paintLabels(ctx, placed, { uiScale, labelColors, width, height });
  ctx.restore();
}

/**
 * hkl labels for the view's own reflections and the one Find went to: the
 * found one first, then strong before weak, each beside its diamond, above
 * and right, else above and left, else below; left out when every place is
 * taken by a label or a diamond.
 */
function paintLabels(ctx, placed, { uiScale, labelColors, width, height }) {
  const fontSize = Math.round(11 * uiScale);
  ctx.font = canvasFont(fontSize);
  ctx.textAlign = "left";
  ctx.textBaseline = "middle";
  const padX = 4 * uiScale;
  const padY = 2 * uiScale;
  const boxH = fontSize + 2 * padY;
  // A label may cross another diamond's outline, but not its middle, where
  // the spot is.
  const centre = 4 * uiScale;
  const taken = placed.map(({ sx, sy }) => ({ x: sx - centre, y: sy - centre, w: 2 * centre, h: 2 * centre }));
  const wanted = placed
    .filter((entry) => entry.isFound || entry.item.away === 0)
    .sort(
      (a, b) =>
        Number(b.isFound) - Number(a.isFound) ||
        BAND_ORDER[a.item.band] - BAND_ORDER[b.item.band] ||
        (b.item.relative ?? 1) - (a.item.relative ?? 1),
    );
  const labels = [];
  for (const entry of wanted) {
    const text = hklLabel(entry.item);
    const boxW = ctx.measureText(text).width + 2 * padX;
    const gap = 2 * uiScale;
    const spots = [
      { x: entry.sx + entry.half * 0.5 + gap, y: entry.sy - entry.half * 0.5 - boxH - gap },
      { x: entry.sx - entry.half * 0.5 - gap - boxW, y: entry.sy - entry.half * 0.5 - boxH - gap },
      { x: entry.sx - boxW / 2, y: entry.sy + entry.half + gap },
    ];
    const others = (box) => taken.some((other) => overlaps(box, other)) || labels.some((other) => overlaps(box, other));
    const box = spots
      .map((spot) => ({ x: spot.x, y: spot.y, w: boxW, h: boxH }))
      .find((candidate) => candidate.x >= 0 && candidate.y >= 0 && candidate.x + candidate.w <= width && candidate.y + candidate.h <= height && (entry.isFound || !others(candidate)));
    if (!box) continue;
    labels.push(box);
    ctx.fillStyle = labelColors.labelBox;
    ctx.fillRect(box.x, box.y, box.w, box.h);
    ctx.lineWidth = 3 * uiScale;
    ctx.strokeStyle = labelColors.labelHalo;
    ctx.strokeText(text, box.x + padX, box.y + boxH / 2);
    ctx.fillStyle = labelColors.labelText;
    ctx.fillText(text, box.x + padX, box.y + boxH / 2);
  }
}
