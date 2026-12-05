/**
 * XDS Results' facts about a run, as the `<dt>`/`<dd>` pairs of its list:
 * space group, cell, resolution with ISa, completeness and CC½ (and the
 * anomalous correlation, which is what a SAD experiment is judged by), XDS's
 * beam centre and distance beside the data's own, and how many reflections.
 *
 * The data's beam centre is marked when it lies off the detector, as it did
 * at the beamline this was written for. Text from the run is written with
 * textContent.
 */

import { formatNumber, t } from "./i18n.js";
import { cellText, centreOnDetector, spaceGroupText } from "./xds_run_utils.js";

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

/** Completeness and CC½, and the anomalous correlation when CORRECT.LP gives one. */
export function qualityText(total) {
  if (!total) return "";
  const text = t("xds.fact.quality_value", {
    completeness: Number(total.completeness).toFixed(1),
    cc: Number(total.cc_half).toFixed(1),
  });
  if (!Number.isFinite(total.anomalous_corr)) return text;
  return text + t("xds.fact.quality_anomalous", { anomalous: Math.round(total.anomalous_corr) });
}

/** The list's elements for a run, with `source` the data's own geometry values. */
export function buildFacts(summary, source = {}) {
  const crystal = summary.crystal || {};
  const geometry = summary.geometry;
  const shells = summary.statistics?.shells || [];
  const high = shells.length ? shells[shells.length - 1].d_min : null;
  const items = [];
  if (crystal.space_group) items.push(fact(t("xds.fact.space_group"), spaceGroupText(crystal.space_group)));
  if (crystal.cell) items.push(fact(t("xds.fact.cell"), cellText(crystal.cell)));
  if (Number.isFinite(high)) {
    const isa = Number.isFinite(crystal.isa) ? t("xds.fact.isa_note", { isa: crystal.isa.toFixed(1) }) : "";
    items.push(fact(t("xds.fact.resolution"), `${high.toFixed(2)} Å`, isa));
  }
  const quality = qualityText(summary.statistics?.total);
  if (quality) items.push(fact(t("xds.fact.quality"), quality));
  if (geometry) {
    const onDetector = centreOnDetector(source.centerX, source.centerY, geometry.nx, geometry.ny);
    const fileCentre =
      Number.isFinite(source.centerX) && Number.isFinite(source.centerY)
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
  if (summary.reflections) items.push(fact(t("xds.fact.reflections"), formatNumber(summary.reflections.count)));
  return items.flat();
}
