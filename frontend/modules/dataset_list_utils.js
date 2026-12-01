// Which datasets the Dataset list offers, and in what order. Pure: the
// controller owns the <select>.

/**
 * Sort so the dataset a detector's own writer calls its data comes first, the
 * rest by size: the linked stack of a master file, then `/entry/data/data`.
 */
export function preferPrimaryDataset(datasets) {
  const linkedStack = datasets.find((d) => d.path === "/entry/data");
  if (linkedStack) {
    return [linkedStack, ...datasets.filter((d) => d !== linkedStack)];
  }
  const primary = datasets.find((d) => d.path.includes("/entry/data/data"));
  if (primary) {
    return [primary, ...datasets.filter((d) => d !== primary)];
  }
  return datasets;
}

/**
 * Split the backend's dataset list into what a file is opened for (`data`) and
 * the detector's own flatfield, masks and tables (`calibration`), each largest
 * first. A dataset with no `kind` (an older backend) counts as data.
 *
 * Calibration is listed after the data and never chosen for the user: a master
 * without frames used to open its flatfield, or its count-rate table, as if
 * that were the image.
 */
export function splitDatasets(datasets) {
  const images = (datasets || []).filter((d) => d.image).sort((a, b) => b.size - a.size);
  return {
    data: preferPrimaryDataset(images.filter((d) => d.kind !== "calibration")),
    calibration: images.filter((d) => d.kind === "calibration"),
  };
}
