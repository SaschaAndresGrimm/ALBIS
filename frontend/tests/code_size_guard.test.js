import { describe, expect, it } from "vitest";
import fs from "node:fs";
import path from "node:path";

/**
 * Two checks on the shape of the frontend code. File length is a ratchet, in
 * the manner of style_guard.test.js: what is there may stay, but it may not
 * grow, and nothing new may start out the same way. Direct fetch is a rule.
 *
 * File length. frontend/AGENTS.md says not to copy app.js's size, and the
 * composition root kept growing anyway, to 5,659 lines by 0.38.1, with
 * style.css at 9,241 until it was split into frontend/styles/. A file that
 * size cannot be read whole -- by a person scrolling or by a coding agent
 * with a context window -- so changes land where the reader happened to
 * look, and the file grows again. A new file stays under MAX_LINES; one
 * already over it may not get longer.
 *
 * Direct fetch. http.js's helpers turn a failed request into a translated
 * message; a bare fetch() shows the user whatever the browser says, in
 * English. 24 modules called fetch() directly until they were moved onto
 * http.js, and new code copies its neighbours, so no module but http.js and
 * i18n.js may.
 *
 * When the line check fails because you made a file shorter, lower its
 * baseline to the new number in the same change, so the gain stays. A line
 * baseline may go up only when nothing smaller will do, with the reason in
 * the pull request.
 */

const ROOT = process.cwd();
const MAX_LINES = 1000;

// Files over MAX_LINES, at the length they may not exceed.
const LINE_BASELINE = {
  // +12 for the Min/Max Finder's wiring, after the 22 blank lines it was cut by;
  // +1 to hand the BG/FG count rows to the statistics; -5 for formatValue's
  // body, now formatLevelValue in format_utils.js; -1 for the Min/Max
  // Finder's beta note; -5 for the ring list's elements, now in app_elements.js.
  // +3 for the Find bad pixels "by value" rule: three element lookups.
  // +8 for XDS Results' wiring (12 lines, after -4 from writing the analysis
  // overlay's elements and constants on one line each): its callbacks reach
  // the geometry and ring controllers, which only app.js holds.
  "frontend/app.js": 3464,
  // +17 in the stylesheet split: one <link> per part in frontend/styles/.
  // +45 for the Min/Max Finder section and its opt-in: markup lives here.
  // +3 for the Below BG / BG to FG / Above FG rows of the statistics.
  // +4 for the update dialog's "Don't check for updates at startup".
  // +4 for the Resolution Rings section's Reference menu, whose options
  // ring_list_controller.js builds from calibrant_data.js; -5 for the Presets
  // row it replaced (Ice rings is now a reference, Clear sits by Add ring).
  // +5 for the Find bad pixels "by value" row.
  // +3 for Convert Dataset's Corrections and Output titles and the planned
  // file names under its prefix.
  // -3 for the ROI panel: the Histogram box moved into the histogram card's
  // title (+1 Whole frame button; the PNG buttons share the action rows).
  // -8 for the box's Start/End fields (+6) and Copy (+1), with the circle's
  // centre and radius fields written one label to a line (-15).
  // +116 for Analysis -> XDS Results: its section in four groups (the run,
  // geometry, reflections with the Auto toggle, Labels and Find, and the per-image
  // plot card with the ROI plots' controls), its Statistics dialog with four
  // tabs, and its Settings -> Tools entry. Markup lives here; the facts and
  // the dialog's tables are built by xds_facts.js and xds_stats_dialog.js.
  // +5 for Settings -> Viewer -> Readout beside the cursor (4) and the
  // status bar's entry for the XDS reflection under the cursor (1).
  "frontend/index.html": 2688,
};

// The only modules that call fetch() themselves: http.js, which every other
// call goes through, and i18n.js, which loads the locale files before any
// translated message exists to show.
const FETCH_ALLOWED = new Set(["frontend/modules/http.js", "frontend/modules/i18n.js"]);

function sourceFiles() {
  const modules = fs
    .readdirSync(path.join(ROOT, "frontend", "modules"))
    .filter((name) => name.endsWith(".js"))
    .map((name) => `frontend/modules/${name}`);
  const styles = fs
    .readdirSync(path.join(ROOT, "frontend", "styles"))
    .filter((name) => name.endsWith(".css"))
    .map((name) => `frontend/styles/${name}`);
  return ["frontend/app.js", "frontend/index.html", "frontend/style.css", ...styles, ...modules].sort();
}

function read(file) {
  return fs.readFileSync(path.join(ROOT, file), "utf8");
}

function lineCount(file) {
  const text = read(file);
  return text.split("\n").length - (text.endsWith("\n") ? 1 : 0);
}

function directFetchCount(file) {
  // Comments mention fetch() when explaining why; only calls count.
  const code = read(file)
    .replace(/\/\*[\s\S]*?\*\//g, "")
    .replace(/(^|[^:])\/\/.*$/gm, "$1");
  return (code.match(/(?<![\w.])fetch\(|\b(?:window|globalThis)\.fetch\(/g) || []).length;
}

describe("code size guard: no file grows past what it is", () => {
  it.each(sourceFiles())("%s stays within its line budget", (file) => {
    const lines = lineCount(file);
    const budget = LINE_BASELINE[file] ?? MAX_LINES;
    expect(
      lines,
      LINE_BASELINE[file]
        ? `${file} has ${lines} lines, baseline ${budget}. Move the new code into a module of its own and wire it in.`
        : `${file} has ${lines} lines, over ${MAX_LINES}. Split it by what each part owns (see frontend/AGENTS.md).`,
    ).toBeLessThanOrEqual(budget);
  });

  it("keeps the baselines current, so a file that shrank cannot grow back", () => {
    const stale = Object.entries(LINE_BASELINE)
      .map(([file, budget]) => ({ file, budget, lines: lineCount(file) }))
      .filter(({ budget, lines }) => lines < budget)
      .map(({ file, lines }) => `${file}: ${lines}`);
    expect(stale, "lower LINE_BASELINE to these (or drop the entry if under MAX_LINES)").toEqual([]);
  });
});

describe("code size guard: backend calls go through http.js", () => {
  it.each(sourceFiles().filter((file) => file.endsWith(".js") && !FETCH_ALLOWED.has(file)))(
    "%s calls fetch() only through http.js",
    (file) => {
      expect(
        directFetchCount(file),
        `${file} calls fetch() directly. Use fetchJSON / fetchJSONWithInit, or fetchResponse for bytes, headers ` +
          "or a 204, from modules/http.js.",
      ).toBe(0);
    },
  );
});
