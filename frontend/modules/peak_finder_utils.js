/**
 * Pure helpers for the spot finder: the limits of "Peaks to find" and the
 * bounded pool the detector keeps its strongest candidates in.
 */

export const PEAK_COUNT_MIN = 1;
export const PEAK_COUNT_MAX = 2000;
export const PEAK_COUNT_DEFAULT = 1000;

/** A count typed by the user, as a whole number within the limits. */
export function clampPeakCount(value, fallback = PEAK_COUNT_DEFAULT) {
  const number = Math.round(Number(value));
  if (!Number.isFinite(number)) return fallback;
  return Math.max(PEAK_COUNT_MIN, Math.min(PEAK_COUNT_MAX, number));
}

/** How many candidates the detector weighs to pick `maxPeaks` from. */
export function peakCandidateLimit(maxPeaks) {
  return Math.min(8192, Math.max(128, maxPeaks * 24));
}

/**
 * The selection after a click on row `idx` of `count` peaks. Shift extends from
 * the anchor, Ctrl/Cmd toggles one row, a plain click selects one row or, if
 * it is the only one selected, clears it. Returns `{ selected, anchor }`.
 */
export function nextPeakSelection({ selected, anchor, idx, count, shift = false, toggle = false }) {
  if (shift && Number.isInteger(anchor) && anchor >= 0 && anchor < count) {
    const start = Math.min(anchor, idx);
    const end = Math.max(anchor, idx);
    const range = [];
    for (let i = start; i <= end; i += 1) range.push(i);
    return { selected: range, anchor };
  }
  if (toggle) {
    const next = selected.includes(idx)
      ? selected.filter((v) => v !== idx)
      : [...selected, idx].sort((a, b) => a - b);
    return { selected: next, anchor: idx };
  }
  if (selected.length === 1 && selected[0] === idx) return { selected: [], anchor: null };
  return { selected: [idx], anchor: idx };
}

/**
 * Keeps the `limit` highest-scoring items offered to `push`. A min-heap on
 * score: a new item is compared with the weakest kept one and, if better,
 * replaces it in O(log limit). `items()` gives them best first.
 */
export function createTopScorePool(limit) {
  const heap = [];

  function siftUp(i) {
    while (i > 0) {
      const parent = (i - 1) >> 1;
      if (heap[parent].score <= heap[i].score) break;
      [heap[parent], heap[i]] = [heap[i], heap[parent]];
      i = parent;
    }
  }

  function siftDown(i) {
    for (;;) {
      const left = 2 * i + 1;
      const right = left + 1;
      let smallest = i;
      if (left < heap.length && heap[left].score < heap[smallest].score) smallest = left;
      if (right < heap.length && heap[right].score < heap[smallest].score) smallest = right;
      if (smallest === i) return;
      [heap[smallest], heap[i]] = [heap[i], heap[smallest]];
      i = smallest;
    }
  }

  return {
    push(item) {
      if (limit < 1) return;
      if (heap.length < limit) {
        heap.push(item);
        siftUp(heap.length - 1);
        return;
      }
      if (item.score <= heap[0].score) return;
      heap[0] = item;
      siftDown(0);
    },
    items() {
      return heap.slice().sort((a, b) => b.score - a.score);
    },
    get size() {
      return heap.length;
    },
  };
}

/**
 * Padded summed-area tables over `data`, so the sum and the count of valid
 * pixels in any rectangle are four lookups. Masked, saturated and non-finite
 * pixels (`shouldIgnorePixel`, or null for none) contribute nothing to either. Returns null if
 * the tables cannot be allocated.
 */
export function buildPeakIntegralImages(data, width, height, shouldIgnorePixel) {
  const w1 = width + 1;
  const h1 = height + 1;
  let sum;
  let count;
  try {
    sum = new Float64Array(w1 * h1);
    count = new Uint32Array(w1 * h1);
  } catch {
    return null;
  }
  for (let y = 0; y < height; y += 1) {
    const rowOff = y * width;
    const prevRow = y * w1;
    const curRow = (y + 1) * w1;
    for (let x = 0; x < width; x += 1) {
      const v = data[rowOff + x];
      let value = 0;
      let valid = 0;
      if (Number.isFinite(v) && !(shouldIgnorePixel && shouldIgnorePixel(rowOff + x))) {
        value = v;
        valid = 1;
      }
      const col = x + 1;
      sum[curRow + col] = value + sum[curRow + x] + sum[prevRow + col] - sum[prevRow + x];
      count[curRow + col] = valid + count[curRow + x] + count[prevRow + col] - count[prevRow + x];
    }
  }
  // Inclusive rectangle [x0..x1] x [y0..y1], clamped to the image bounds.
  const rect = (table, x0, y0, x1, y1) => {
    const ax = x0 < 0 ? 0 : x0;
    const ay = y0 < 0 ? 0 : y0;
    const bx = (x1 >= width ? width - 1 : x1) + 1;
    const by = (y1 >= height ? height - 1 : y1) + 1;
    return table[by * w1 + bx] - table[ay * w1 + bx] - table[by * w1 + ax] + table[ay * w1 + ax];
  };
  return {
    valueSum: (x0, y0, x1, y1) => rect(sum, x0, y0, x1, y1),
    pixelCount: (x0, y0, x1, y1) => rect(count, x0, y0, x1, y1),
  };
}

// Visiting a pixel of a window costs about 4 ns and building the tables about
// 6.5 ns per frame pixel (measured on 4096 x 4096 frames). The windows may
// visit half the frame's pixels before the tables are built: a frame that
// needs more than that is a busy one, and the cap keeps what direct sums
// wasted on it small.
const DIRECT_WORK_PER_PIXEL = 0.5;

/**
 * The same `valueSum(x0, y0, x1, y1)` and `pixelCount(...)` as
 * `buildPeakIntegralImages`, without paying for the tables up front. A frame
 * with a few thousand candidates asks for a few thousand windows, which is far
 * cheaper to add up directly than to table 16 million pixels (and 200 MB);
 * once the windows asked for add up to more than the tables would cost, they
 * are built and answer from then on. Both ways give the same numbers.
 */
export function createPeakBackgroundIndex(data, width, height, shouldIgnorePixel) {
  let tables = null;
  let tablesFailed = false;
  let work = 0;
  const budget = width * height * DIRECT_WORK_PER_PIXEL;
  // valueSum and pixelCount of one window are asked for together, so one pass
  // answers both.
  let cx0 = NaN;
  let cy0 = NaN;
  let cx1 = NaN;
  let cy1 = NaN;
  let lastSum = 0;
  let lastCount = 0;

  function direct(x0, y0, x1, y1) {
    if (x0 === cx0 && y0 === cy0 && x1 === cx1 && y1 === cy1) return;
    const ax = x0 < 0 ? 0 : x0;
    const ay = y0 < 0 ? 0 : y0;
    const bx = x1 >= width ? width - 1 : x1;
    const by = y1 >= height ? height - 1 : y1;
    let total = 0;
    let valid = 0;
    for (let y = ay; y <= by; y += 1) {
      const row = y * width;
      for (let x = ax; x <= bx; x += 1) {
        const v = data[row + x];
        if (Number.isFinite(v) && !(shouldIgnorePixel && shouldIgnorePixel(row + x))) {
          total += v;
          valid += 1;
        }
      }
    }
    work += Math.max(0, bx - ax + 1) * Math.max(0, by - ay + 1);
    cx0 = x0;
    cy0 = y0;
    cx1 = x1;
    cy1 = y1;
    lastSum = total;
    lastCount = valid;
  }

  function ready() {
    if (tables) return true;
    if (!tablesFailed && work > budget) {
      tables = buildPeakIntegralImages(data, width, height, shouldIgnorePixel);
      tablesFailed = tables === null;
    }
    return Boolean(tables);
  }

  return {
    valueSum(x0, y0, x1, y1) {
      if (ready()) return tables.valueSum(x0, y0, x1, y1);
      direct(x0, y0, x1, y1);
      return lastSum;
    },
    pixelCount(x0, y0, x1, y1) {
      if (ready()) return tables.pixelCount(x0, y0, x1, y1);
      direct(x0, y0, x1, y1);
      return lastCount;
    },
  };
}
