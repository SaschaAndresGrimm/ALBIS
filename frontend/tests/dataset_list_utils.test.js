import { describe, expect, it } from "vitest";
import { preferPrimaryDataset, splitDatasets } from "../modules/dataset_list_utils.js";

const entry = (path, size, extra = {}) => ({ path, size, image: true, shape: [8, 8], ...extra });

describe("splitDatasets", () => {
  it("keeps the detector's calibration apart from the data and after it", () => {
    const { data, calibration } = splitDatasets([
      entry("/entry/instrument/detector/detectorSpecific/flatfield", 4_000_000, {
        kind: "calibration",
      }),
      entry("/entry/data/data", 100, { kind: "data" }),
    ]);

    expect(data.map((d) => d.path)).toEqual(["/entry/data/data"]);
    expect(calibration.map((d) => d.path)).toEqual([
      "/entry/instrument/detector/detectorSpecific/flatfield",
    ]);
  });

  it("drops what is not an image", () => {
    const { data, calibration } = splitDatasets([
      entry("/table", 0, { image: false }),
      entry("/entry/data/data", 10, { kind: "data" }),
    ]);

    expect(data).toHaveLength(1);
    expect(calibration).toEqual([]);
  });

  it("treats an entry with no kind as data, as an older backend sends it", () => {
    const { data, calibration } = splitDatasets([entry("/a", 1), entry("/b", 2)]);

    expect(data.map((d) => d.path)).toEqual(["/b", "/a"]);
    expect(calibration).toEqual([]);
  });

  it("puts a master's linked stack first however large the others are", () => {
    const { data } = splitDatasets([
      entry("/big", 1000, { kind: "data" }),
      entry("/entry/data", 10, { kind: "data" }),
    ]);

    expect(data[0].path).toBe("/entry/data");
  });

  it("sorts calibration largest first and copes with a missing list", () => {
    const { calibration } = splitDatasets([
      entry("/mask", 4, { kind: "calibration" }),
      entry("/flat", 9, { kind: "calibration" }),
    ]);

    expect(calibration.map((d) => d.path)).toEqual(["/flat", "/mask"]);
    expect(splitDatasets(undefined)).toEqual({ data: [], calibration: [] });
  });
});

describe("preferPrimaryDataset", () => {
  it("prefers /entry/data/data over a larger dataset", () => {
    const sorted = preferPrimaryDataset([entry("/other", 99), entry("/entry/data/data", 1)]);

    expect(sorted[0].path).toBe("/entry/data/data");
  });
});
