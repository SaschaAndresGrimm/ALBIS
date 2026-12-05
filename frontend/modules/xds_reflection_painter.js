/**
 * XDS reflections on the image: a diamond at each reflection XDS integrated
 * on the frames in view, so they read apart from the Peak Finder's circles
 * and the Min/Max Finder's squares when those are on too.
 *
 * The colour is the reflection's I/σ: teal when strong (10 and up),
 * periwinkle in between, grey when weak (under 1). Hues none of the other
 * overlays use: the peaks are amber, the rings blue and magenta, the extremes
 * coral and cyan. A reflection centred on a frame next to the view is drawn
 * fainter and smaller the further away it is, so the frame's own stand out.
 * Zoomed in far enough, each diamond carries its hkl.
 *
 * Overlay colours are data, the same in both themes, like the rings' and
 * peaks' (frontend/AGENTS.md); the image stays dark in both.
 */

import { canvasFont } from "./canvas_fonts.js";
import { markerInkScale, viewX, viewY } from "./overlay_painters.js";

export const XDS_MARKER_COLORS = Object.freeze({
  halo: "rgba(8, 10, 14, 0.72)",
  strong: "rgba(0, 226, 196, 0.98)",
  medium: "rgba(150, 168, 255, 0.95)",
  weak: "rgba(196, 198, 210, 0.8)",
  found: "rgba(255, 255, 255, 1)",
  label: "rgba(236, 243, 255, 0.98)",
});

/** On a light image the halo is heavier, as the other markers' is. */
export const XDS_MARKER_COLORS_ON_LIGHT = Object.freeze({ ...XDS_MARKER_COLORS, halo: "rgba(8, 10, 14, 0.9)" });

export function xdsColorsFor(tone) {
  return tone === "light" ? XDS_MARKER_COLORS_ON_LIGHT : XDS_MARKER_COLORS;
}

const MIN_HALF_PX = 6;
/** Screen pixels per image pixel from which the hkl is written beside each diamond. */
export const XDS_LABEL_ZOOM = 6;

function diamond(ctx, x, y, half) {
  ctx.beginPath();
  ctx.moveTo(x, y - half);
  ctx.lineTo(x + half, y);
  ctx.lineTo(x, y + half);
  ctx.lineTo(x - half, y);
  ctx.closePath();
}

const sameHkl = (a, b) => Boolean(a && b) && a.h === b.h && a.k === b.k && a.l === b.l;

export function paintXdsReflections(
  ctx,
  { items = [], found = null, view, width, height, uiScale = 1, colors = XDS_MARKER_COLORS } = {},
) {
  if (!ctx || !Array.isArray(items) || !items.length) return;
  const ink = markerInkScale(items.length);
  const zoom = view.scaleX;
  const labels = zoom >= XDS_LABEL_ZOOM;
  ctx.save();
  ctx.setLineDash([]);
  ctx.lineJoin = "round";
  // The faint ones first, so the frame's own are drawn over them.
  const order = items.map((_, index) => index).sort((a, b) => items[b].away - items[a].away);
  for (const index of order) {
    const item = items[index];
    const isFound = sameHkl(item, found);
    const fade = 1 / (1 + item.away);
    const half = (Math.max(MIN_HALF_PX, zoom * 1.6) * (0.65 + 0.35 * fade) + (isFound ? 3 : 0)) * uiScale;
    const sx = viewX(view, item.x + 0.5);
    const sy = viewY(view, item.y + 0.5);
    if (sx + half < 0 || sy + half < 0 || sx - half > width || sy - half > height) continue;
    ctx.globalAlpha = isFound ? 1 : 0.35 + 0.65 * fade;
    diamond(ctx, sx, sy, half);
    ctx.lineWidth = (isFound ? 4.6 : 1.7 * ink + 1.7) * uiScale;
    ctx.strokeStyle = colors.halo;
    ctx.stroke();
    ctx.lineWidth = (isFound ? 2.6 : 1.5 * ink) * uiScale;
    ctx.strokeStyle = isFound ? colors.found : colors[item.band] || colors.medium;
    ctx.stroke();
    if (labels && (item.away === 0 || isFound)) {
      ctx.font = canvasFont(Math.round(11 * uiScale), 600);
      ctx.textAlign = "left";
      ctx.textBaseline = "bottom";
      const text = `${item.h} ${item.k} ${item.l}`;
      const tx = sx + half * 0.8;
      const ty = sy - half * 0.8;
      ctx.lineWidth = 3 * uiScale;
      ctx.strokeStyle = colors.halo;
      ctx.strokeText(text, tx, ty);
      ctx.fillStyle = colors.label;
      ctx.fillText(text, tx, ty);
    }
  }
  ctx.restore();
}
