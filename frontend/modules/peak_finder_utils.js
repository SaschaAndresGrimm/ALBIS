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
