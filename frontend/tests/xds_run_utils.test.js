import { describe, expect, it } from "vitest";

import {
  centreOnDetector,
  clampSpread,
  covers,
  failedFrames,
  fetchFrames,
  framesAway,
  alignmentCheck,
  hklLabel,
  normalCdf,
  peakShare,
  reachFrames,
  shareOnView,
  templateMatchesFile,
  withRecent,
  iSigmaBand,
  isRunFile,
  nearestReflection,
  parseHklQuery,
  perImageOptions,
  reflectionsToShow,
  runFile,
  runFolder,
  runMismatches,
  seriesPoints,
  shownFrames,
  spaceGroupText,
  valueAtFrame,
  viewFrames,
  xdsInpLines,
} from "../modules/xds_run_utils.js";

const batch = {
  first: 0,
  last: 20,
  h: [1, 2, 3, 4],
  k: [0, 0, 0, 0],
  l: [0, 0, 0, 0],
  x: [10, 20, 30, 40],
  y: [10, 20, 30, 40],
  z: [4.9, 5.0, 5.99, 7.2],
  i_sigma: [30, 5, 0.4, null],
  intensity: [1, 2, 3, 4],
  sigma: [1, 1, 1, 1],
  d: [3, 2, 1, 0.5],
};

describe("which reflections a frame shows", () => {
  it("puts a reflection on frame i when its z is in [i, i+1)", () => {
    // ZD 5.0 is the start of image 6, ALBIS frame 5; 4.9 is the end of frame 4.
    const view = { first: 5, last: 5 };
    expect(framesAway(5.0, view)).toBe(0);
    expect(framesAway(5.99, view)).toBe(0);
    expect(framesAway(4.9, view)).toBe(1);
    expect(framesAway(7.2, view)).toBe(2);
  });

  it("with a number, shows the view's own reflections and its neighbours within the spread", () => {
    const view = { first: 5, last: 5 };
    expect(reflectionsToShow(batch, view, 0).map((item) => item.h)).toEqual([2, 3]);
    const spread = reflectionsToShow(batch, view, 1);
    expect(spread.map((item) => [item.h, item.away])).toEqual([[1, 1], [2, 0], [3, 0]]);
    expect(spread.map((item) => item.band)).toEqual(["strong", "medium", "weak"]);
  });

  it("covers the summed frames when Sum is on", () => {
    expect(viewFrames({ frameIndex: 4, frameSum: 3, frameCount: 100 })).toEqual({ first: 4, last: 6 });
    expect(shownFrames({ first: 4, last: 6 }, 2)).toEqual({ first: 2, last: 8 });
    expect(shownFrames({ first: 0, last: 0 }, 2)).toEqual({ first: 0, last: 2 });
  });

  it("fetches around what is shown, and does not fetch again while it is covered", () => {
    const wanted = fetchFrames({ first: 50, last: 52 });
    expect(wanted.first).toBeLessThan(50);
    expect(wanted.last).toBeGreaterThan(52);
    expect(covers(wanted, { first: 51, last: 53 })).toBe(true);
    expect(covers(wanted, { first: 0, last: 1 })).toBe(false);
    expect(covers(null, { first: 0, last: 0 })).toBe(false);
  });

  it("keeps the spread within its bounds", () => {
    expect(clampSpread(-3)).toBe(0);
    expect(clampSpread(99)).toBe(10);
    expect(clampSpread("abc")).toBe(1);
  });

  it("bands I/σ: strong from 10, weak under 1 or unknown", () => {
    expect([iSigmaBand(10), iSigmaBand(9.9), iSigmaBand(1), iSigmaBand(0.99), iSigmaBand(null)]).toEqual([
      "strong",
      "medium",
      "medium",
      "weak",
      "weak",
    ]);
  });

  it("finds the reflection under the cursor, preferring the frame's own", () => {
    const items = [
      { h: 1, x: 10, y: 10, away: 1 },
      { h: 2, x: 11.5, y: 10, away: 0 },
    ];
    expect(nearestReflection(items, 10, 10, 3).h).toBe(2);
    expect(nearestReflection(items, 50, 50, 3)).toBeNull();
  });
});

describe("Find hkl", () => {
  it("reads three integers however they are separated", () => {
    expect(parseHklQuery("0 0 6")).toEqual([0, 0, 6]);
    expect(parseHklQuery("(1,-2, 3)")).toEqual([1, -2, 3]);
    expect(parseHklQuery("1 2")).toBeNull();
    expect(parseHklQuery("1 2 3.5")).toBeNull();
  });
});

describe("whether a run belongs to the open data", () => {
  const summary = {
    geometry: { nx: 1030, ny: 1064, qx: 0.075, wavelength_a: 3.35093 },
    data: { data_range: [1, 3600] },
  };

  it("finds nothing to say about the run made from it", () => {
    const energyEv = 12398.419843320026 / 3.35093;
    expect(
      runMismatches(summary, { width: 1030, height: 1064, pixelSizeUm: 75, energyEv, frameCount: 3600 }),
    ).toEqual([]);
  });

  it("names each difference with both values", () => {
    const issues = runMismatches(summary, { width: 4148, height: 4362, pixelSizeUm: 75, energyEv: 12400, frameCount: 100 });
    expect(issues.map((issue) => issue.key)).toEqual(["size", "wavelength", "frames"]);
    expect(issues[0]).toMatchObject({ xds: "1030 × 1064", data: "4148 × 4362" });
  });

  it("tells a beam centre off the detector, as the customer's files had", () => {
    expect(centreOnDetector(1077, 1107, 1030, 1064)).toBe(false);
    expect(centreOnDetector(480.5, 166, 1030, 1064)).toBe(true);
  });
});

describe("XDS.INP lines", () => {
  it("writes the beam centre in XDS's pixels, from 1", () => {
    const text = xdsInpLines({
      centerX: 481.96,
      centerY: 163.82,
      distanceMm: 39.824,
      energyEv: 12398.419843320026 / 3.35093,
      pixelSizeXUm: 75,
      pixelSizeYUm: 75,
      width: 1030,
      height: 1064,
    });
    expect(text).toBe(
      "ORGX= 482.96 ORGY= 164.82\nDETECTOR_DISTANCE= 39.824\nX-RAY_WAVELENGTH= 3.35093\nNX= 1030 NY= 1064  QX= 0.075  QY= 0.075\n",
    );
  });

  it("has nothing to copy without a centre and a distance", () => {
    expect(xdsInpLines({ centerX: 1, centerY: 2 })).toBeNull();
  });
});

describe("per image", () => {
  const summary = {
    per_image: [
      { key: "scale", images: [1, 2, 3], values: [1.0, 0.9, 0.8] },
      { key: "mosaicity_deg", images: [1, 50, 51, 100], values: [0.3, 0.3, 0.4, 0.4] },
      { key: "ier", images: [3], values: [1] },
      { key: "sigmab", images: [], values: [] },
    ],
  };

  it("offers the series the run has, in the dropdown's order", () => {
    expect(perImageOptions(summary).map((series) => series.key)).toEqual(["scale", "mosaicity_deg"]);
  });

  it("turns XDS's image numbers into ALBIS frames", () => {
    expect(seriesPoints(summary, "scale")[0]).toEqual({ frame: 0, value: 1.0 });
    expect(failedFrames(summary)).toEqual([2]);
  });

  it("reads a block's value anywhere in the block", () => {
    const points = seriesPoints(summary, "mosaicity_deg");
    expect(valueAtFrame(points, 20, { step: true })).toBe(0.3);
    expect(valueAtFrame(points, 75, { step: true })).toBe(0.4);
    expect(valueAtFrame(seriesPoints(summary, "scale"), 1)).toBe(0.9);
  });
});

describe("names and paths", () => {
  it("gives the symbol of a chiral space group, and the number otherwise", () => {
    expect(spaceGroupText(177)).toBe("P622 (177)");
    expect(spaceGroupText(19)).toBe("P2₁2₁2₁ (19)");
    expect(spaceGroupText(2)).toBe("#2");
    expect(spaceGroupText(0)).toBe("");
  });

  it("takes the folder from a path to one of XDS's files", () => {
    expect(runFolder("runs/xds/CORRECT.LP")).toBe("runs/xds");
    expect(runFolder("runs/xds/")).toBe("runs/xds");
    expect(runFolder("C:\\data\\xds\\GXPARM.XDS")).toBe("C:\\data\\xds");
    expect(runFile("C:\\data\\xds", "GXPARM.XDS")).toBe("C:\\data\\xds\\GXPARM.XDS");
    expect(runFile("runs/xds", "GXPARM.XDS")).toBe("runs/xds/GXPARM.XDS");
    expect(isRunFile("runs/xds/GXPARM.XDS", "runs/xds")).toBe(true);
    expect(isRunFile("other/GXPARM.XDS", "runs/xds")).toBe(false);
    expect(isRunFile("", "runs/xds")).toBe(false);
  });
});

describe("how much of a reflection a frame holds", () => {
  it("integrates the rocking curve over the frames in view", () => {
    expect(normalCdf(0)).toBeCloseTo(0.5, 6);
    expect(normalCdf(1.96)).toBeCloseTo(0.975, 3);
    // Centred on the frame, 3 frames wide: a little over a tenth of it.
    expect(shareOnView(10.5, 3, { first: 10, last: 10 })).toBeCloseTo(peakShare(3), 6);
    expect(peakShare(3)).toBeCloseTo(0.1324, 3);
    // Three frames away it still leaves a visible part on this one.
    expect(shareOnView(13.5, 3, { first: 10, last: 10 })).toBeGreaterThan(0.05);
    expect(shareOnView(10.5, null, { first: 10, last: 10 })).toBeNull();
  });

  it("in Auto, shows a reflection by its share, however far its centre is", () => {
    const batch = {
      h: [1, 2, 3],
      k: [0, 0, 0],
      l: [0, 0, 0],
      x: [1, 2, 3],
      y: [1, 2, 3],
      z: [10.5, 14.5, 30.5],
      width: [3, 3, 3],
      i_sigma: [20, 20, 20],
    };
    const items = reflectionsToShow(batch, { first: 10, last: 10 }, null);
    expect(items.map((item) => item.h)).toEqual([1, 2]);
    expect(items[0].relative).toBeCloseTo(1, 6);
    expect(items[1].relative).toBeLessThan(0.5);
    expect(items[1].away).toBe(4);
  });

  it("reaches far enough past the view for the widest reflections in Auto", () => {
    const reach = reachFrames({ first: 100, last: 100 }, null);
    expect(reach.first).toBeLessThan(100 - 60);
    expect(reachFrames({ first: 100, last: 100 }, 2)).toEqual({ first: 98, last: 102 });
  });
});

describe("labels, templates and recent runs", () => {
  it("writes hkl with a true minus and room between the indices", () => {
    expect(hklLabel({ h: 12, k: 4, l: -26 })).toBe("12\u20024\u2002\u221226");
  });

  it("matches the collection XDS read: the template, or the EIGER master and data files", () => {
    expect(templateMatchesFile("collect_01_00001_??????.h5", "data/collect_01_00001_master.h5")).toBe(true);
    expect(templateMatchesFile("collect_01_00001_??????.h5", "collect_01_00001_data_000012.h5")).toBe(true);
    expect(templateMatchesFile("collect_01_00001_??????.h5", "collect_01_00002_master.h5")).toBe(false);
    expect(templateMatchesFile("img_?????.cbf", "C:\\run\\img_00012.cbf")).toBe(true);
    expect(templateMatchesFile("img_?????.cbf", "img_0012.cbf")).toBe(false);
    expect(templateMatchesFile("", "anything.h5")).toBeNull();
  });

  it("keeps the recent runs newest first, without repeats", () => {
    expect(withRecent(["a", "b", "c"], "b")).toEqual(["b", "a", "c"]);
    expect(withRecent(["a", "b", "c", "d", "e"], "f")).toEqual(["f", "a", "b", "c", "d"]);
  });
});

describe("whether the run's reflections sit on the frame's spots", () => {
  const width = 100;
  const height = 100;
  const strong = Array.from({ length: 8 }, (_, index) => ({ x: 20 + index * 8, y: 50, away: 0, band: "strong" }));

  function frame(spots) {
    const data = new Uint32Array(width * height).fill(1);
    spots.forEach(({ x, y }) => {
      data[y * width + x] = 40;
    });
    return data;
  }

  it("says yes on the run's own data, where its strong reflections are spots", () => {
    const result = alignmentCheck(frame(strong), width, height, strong);
    expect(result.aligned).toBe(true);
    expect(result.ratio).toBeGreaterThan(10);
  });

  it("says no on another collection's data, as three runs with one template name needed", () => {
    const elsewhere = strong.map(({ x }) => ({ x, y: 20 }));
    expect(alignmentCheck(frame(elsewhere), width, height, strong).aligned).toBe(false);
  });

  it("says nothing with too few strong reflections, and ignores gap pixels", () => {
    expect(alignmentCheck(frame(strong), width, height, strong.slice(0, 3))).toBeNull();
    const gaps = frame([]);
    strong.forEach(({ x, y }) => {
      gaps[y * width + x] = 0xffffffff;
    });
    expect(alignmentCheck(gaps, width, height, strong).aligned).toBe(false);
  });
});
