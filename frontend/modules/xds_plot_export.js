/**
 * XDS Results' per-image plot, saved: the values as CSV (frame from 1, as
 * ALBIS shows it, then each value shown) and the plot as a PNG with its title
 * and the run it came from, made the way the ROI plots' are
 * (roi_plot_png_utils.js).
 */

import { t } from "./i18n.js";
import { buildCsvTable, csvProvenanceLines } from "./csv_export_utils.js";
import { composeRoiPlotPng } from "./roi_plot_png_utils.js";
import { seriesCsvRows } from "./xds_plot_utils.js";

function download(blob, filename) {
  const link = document.createElement("a");
  link.href = URL.createObjectURL(blob);
  link.download = filename;
  document.body.appendChild(link);
  link.click();
  link.remove();
  URL.revokeObjectURL(link.href);
}

function exportName({ summary, first, second }, extension) {
  return `${[summary?.folder || "xds", first.key, second?.key].filter(Boolean).join("_")}.${extension}`;
}

export function exportPlotCsv(plot) {
  const { state, summary, first, second, setStatus } = plot;
  const rows = seriesCsvRows(first, second);
  // Column names stay in English: a CSV is read by scripts, as the peak list's is.
  const columns = [
    { label: "frame", values: rows.map((row) => row[0]) },
    { label: first.key, values: rows.map((row) => row[1]) },
  ];
  if (second) columns.push({ label: second.key, values: rows.map((row) => row[2]) });
  const lines = [...csvProvenanceLines(state, [`XDS run: ${summary.folder}`]), ...buildCsvTable(columns)];
  const filename = exportName(plot, "csv");
  download(new Blob([lines.join("\n")], { type: "text/csv;charset=utf-8" }), filename);
  setStatus?.(t("xds.plot.exported", { filename }), { tone: "success" });
}

export function exportPlotPng(plot) {
  const { summary, first, second, canvas, theme, setStatus } = plot;
  if (!canvas) return;
  const rootStyle = globalThis.getComputedStyle?.(document.documentElement);
  const image = composeRoiPlotPng({
    source: canvas,
    title: [first.label, second?.label].filter(Boolean).join(" · "),
    caption: t("xds.stats.source", { folder: summary.folder }),
    dpr: globalThis.devicePixelRatio || 1,
    colors: {
      background: rootStyle?.getPropertyValue("--surface-0").trim() || theme.bg,
      plot: theme.bg,
      text: theme.text,
      muted: theme.axis,
    },
    createCanvas: (width, height) => Object.assign(document.createElement("canvas"), { width, height }),
  });
  if (!image) return;
  const filename = exportName(plot, "png");
  image.toBlob((blob) => {
    if (!blob) return;
    download(blob, filename);
    setStatus?.(t("xds.plot.exported", { filename }), { tone: "success" });
  }, "image/png");
}
