import { readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import {
  PEAK_COUNT_DEFAULT,
  PEAK_COUNT_MAX,
  PEAK_COUNT_MIN,
  buildPeakIntegralImages,
  clampPeakCount,
  createPeakBackgroundIndex,
  createTopScorePool,
  nextPeakSelection,
  peakCandidateLimit,
} from "../modules/peak_finder_utils.js";

describe("clampPeakCount", () => {
  it("keeps a count inside the limits and rounds it", () => {
    expect(clampPeakCount(250.4)).toBe(250);
    expect(clampPeakCount(0)).toBe(PEAK_COUNT_MIN);
    expect(clampPeakCount(-5)).toBe(PEAK_COUNT_MIN);
    expect(clampPeakCount(2000)).toBe(2000);
    expect(clampPeakCount(5000)).toBe(PEAK_COUNT_MAX);
  });

  it("falls back to the default for anything that is not a number", () => {
    expect(clampPeakCount("abc")).toBe(PEAK_COUNT_DEFAULT);
    expect(clampPeakCount(undefined)).toBe(PEAK_COUNT_DEFAULT);
    expect(clampPeakCount(NaN, 7)).toBe(7);
  });

  it("matches the Peaks to find input in index.html", () => {
    const html = readFileSync(join(__dirname, "..", "index.html"), "utf8");
    const tag = html.match(/<input id="peaks-count"[^>]*>/)[0];
    expect(tag).toContain(`min="${PEAK_COUNT_MIN}"`);
    expect(tag).toContain(`max="${PEAK_COUNT_MAX}"`);
    expect(tag).toContain(`value="${PEAK_COUNT_DEFAULT}"`);
  });
});

describe("peakCandidateLimit", () => {
  it("weighs 24 candidates per peak, between 128 and 8192", () => {
    expect(peakCandidateLimit(1)).toBe(128);
    expect(peakCandidateLimit(100)).toBe(2400);
    expect(peakCandidateLimit(1000)).toBe(8192);
    expect(peakCandidateLimit(2000)).toBe(8192);
  });
});

describe("createTopScorePool", () => {
  it("keeps the best items, best first", () => {
    const pool = createTopScorePool(3);
    [5, 1, 9, 3, 7, 2, 8].forEach((score) => pool.push({ score }));
    expect(pool.size).toBe(3);
    expect(pool.items().map((i) => i.score)).toEqual([9, 8, 7]);
  });

  it("ignores an item that only ties the weakest kept one", () => {
    const pool = createTopScorePool(2);
    pool.push({ score: 4, id: "a" });
    pool.push({ score: 6, id: "b" });
    pool.push({ score: 4, id: "c" });
    expect(pool.items().map((i) => i.id)).toEqual(["b", "a"]);
  });

  it("returns everything when fewer items than the limit arrive", () => {
    const pool = createTopScorePool(10);
    pool.push({ score: 2 });
    pool.push({ score: 3 });
    expect(pool.items().map((i) => i.score)).toEqual([3, 2]);
  });

  it("keeps nothing for a limit below one", () => {
    const pool = createTopScorePool(0);
    pool.push({ score: 1 });
    expect(pool.size).toBe(0);
  });

  it("agrees with sorting everything, on many random scores", () => {
    let seed = 7;
    const next = () => {
      seed = (seed * 1664525 + 1013904223) >>> 0;
      return seed / 4294967296;
    };
    const scores = Array.from({ length: 5000 }, () => Math.floor(next() * 100000));
    const pool = createTopScorePool(300);
    scores.forEach((score) => pool.push({ score }));
    const expected = scores.slice().sort((a, b) => b - a).slice(0, 300);
    expect(pool.items().map((i) => i.score)).toEqual(expected);
  });
});

describe("nextPeakSelection", () => {
  const base = { selected: [], anchor: null, count: 10 };

  it("selects one row, and clears it when it is the only one selected", () => {
    expect(nextPeakSelection({ ...base, idx: 3 })).toEqual({ selected: [3], anchor: 3 });
    expect(nextPeakSelection({ ...base, selected: [3], anchor: 3, idx: 3 })).toEqual({ selected: [], anchor: null });
    expect(nextPeakSelection({ ...base, selected: [3, 4], anchor: 3, idx: 3 })).toEqual({ selected: [3], anchor: 3 });
  });

  it("toggles one row with Ctrl/Cmd and keeps the list sorted", () => {
    expect(nextPeakSelection({ ...base, selected: [5], anchor: 5, idx: 2, toggle: true })).toEqual({
      selected: [2, 5],
      anchor: 2,
    });
    expect(nextPeakSelection({ ...base, selected: [2, 5], anchor: 2, idx: 5, toggle: true })).toEqual({
      selected: [2],
      anchor: 5,
    });
  });

  it("extends from the anchor with Shift, in either direction, keeping the anchor", () => {
    expect(nextPeakSelection({ ...base, selected: [6], anchor: 6, idx: 3, shift: true })).toEqual({
      selected: [3, 4, 5, 6],
      anchor: 6,
    });
  });

  it("treats Shift without a usable anchor as a plain click", () => {
    expect(nextPeakSelection({ ...base, idx: 4, shift: true })).toEqual({ selected: [4], anchor: 4 });
    expect(nextPeakSelection({ ...base, anchor: 12, idx: 4, shift: true })).toEqual({ selected: [4], anchor: 4 });
  });
});

describe("createPeakBackgroundIndex", () => {
  const width = 40;
  const height = 30;
  const data = new Float32Array(width * height);
  for (let i = 0; i < data.length; i += 1) data[i] = (i * 7919) % 13;
  data[100] = Number.NaN;
  data[333] = Number.POSITIVE_INFINITY;
  const ignored = (i) => i % 17 === 0;
  const windows = [
    [5, 5, 12, 12],
    [-4, -4, 3, 3],
    [width - 3, height - 3, width + 5, height + 5],
    [0, 0, width - 1, height - 1],
    [20, 10, 20, 10],
    [-9, 4, -2, 9],
  ];

  it("answers like the summed-area tables, masked, non-finite and edge windows included", () => {
    const tables = buildPeakIntegralImages(data, width, height, ignored);
    const index = createPeakBackgroundIndex(data, width, height, ignored);
    for (const w of windows) {
      expect(index.valueSum(...w)).toBe(tables.valueSum(...w));
      expect(index.pixelCount(...w)).toBe(tables.pixelCount(...w));
    }
  });

  it("takes no ignore callback when nothing is masked, and still skips non-finite pixels", () => {
    const tables = buildPeakIntegralImages(data, width, height, () => false);
    const bare = buildPeakIntegralImages(data, width, height, null);
    const index = createPeakBackgroundIndex(data, width, height, null);
    for (const w of windows) {
      expect(bare.valueSum(...w)).toBe(tables.valueSum(...w));
      expect(index.valueSum(...w)).toBe(tables.valueSum(...w));
      expect(index.pixelCount(...w)).toBe(tables.pixelCount(...w));
    }
  });

  it("keeps answering the same after it has switched to the tables", () => {
    const tables = buildPeakIntegralImages(data, width, height, ignored);
    const index = createPeakBackgroundIndex(data, width, height, ignored);
    // Enough whole-frame windows to pass the direct-work budget.
    for (let i = 0; i < 4; i += 1) index.valueSum(0, 0, width - 1, height - 1);
    for (const w of windows) {
      expect(index.valueSum(...w)).toBe(tables.valueSum(...w));
      expect(index.pixelCount(...w)).toBe(tables.pixelCount(...w));
    }
  });

  it("does not touch the whole frame for a few small windows", () => {
    let visited = 0;
    const index = createPeakBackgroundIndex(data, width, height, () => {
      visited += 1;
      return false;
    });
    index.valueSum(5, 5, 12, 12);
    index.pixelCount(5, 5, 12, 12);
    expect(visited).toBe(64);
  });
});
