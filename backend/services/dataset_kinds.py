"""Which of a file's datasets are pictures, and which of those are data.

The Dataset list used to offer every 2D-4D numeric array. A DECTRIS master
carries several that are not what anyone opens a file to look at: the flatfield,
the pixel mask, and the count-rate correction table, a lookup table that is
2 columns wide (and empty when the detector writes none). One of them was then
selected on its own when a master had no frames, and showed a black canvas
instead of saying that the file holds no images.

Two separate questions, both answered from the dataset's path and shape alone,
so no data has to be read:

* `is_image_shaped`: could this array be drawn as an image at all? An empty
  array cannot, and neither can a lookup table, whose second dimension is 2.
* `dataset_kind`: `"data"` for the pictures a file is opened for, `"calibration"`
  for the detector's own flatfield, masks and tables. A calibration dataset is
  still listed (a saved mask is opened on purpose), but after the data, in a
  group of its own, and never chosen for the user.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from .pixel_mask import HDF5_MASK_PATH

MIN_IMAGE_SIDE = 4
"""The least either side of a 2D array may have to count as a picture.

Below this it is a table (the count-rate correction table is N x 2), not a
detector image. The smallest real detector module is far larger. Only 2D arrays
are held to it: a table is 2D, and a stack of tiny frames is what a test file
or a synthetic source writes.
"""

KIND_DATA = "data"
KIND_CALIBRATION = "calibration"

_CALIBRATION_NAMES = frozenset(
    {
        "flatfield",
        "countrate_correction_table",
        "pixel_mask",
        "bad_pixel_mask",
        "pixel_mask_applied",
    }
)
"""Dataset names that hold detector calibration wherever they sit in the file."""

_CALIBRATION_GROUPS = frozenset({"detectorSpecific"})
"""Groups that hold nothing but the detector's own settings and tables."""


def is_image_shaped(shape: Sequence[int], ndim: int) -> bool:
    """Whether an array of this shape can be drawn: 2 to 4 dimensions, no empty
    dimension, and, for a 2D array, both sides at least `MIN_IMAGE_SIDE`."""
    if ndim not in (2, 3, 4) or len(shape) != ndim:
        return False
    if any(int(extent) < 1 for extent in shape):
        return False
    return ndim > 2 or all(int(extent) >= MIN_IMAGE_SIDE for extent in shape)


def dataset_kind(path: str) -> str:
    """`"calibration"` for a flatfield, mask or table, `"data"` otherwise."""
    parts = [part for part in str(path).split("/") if part]
    if not parts:
        return KIND_DATA
    if parts[-1] in _CALIBRATION_NAMES:
        return KIND_CALIBRATION
    for group in parts[:-1]:
        if group in _CALIBRATION_GROUPS:
            return KIND_CALIBRATION
        # `threshold_1_channel` holds that threshold's own pixel mask.
        if group.startswith("threshold_") and group.endswith("_channel"):
            return KIND_CALIBRATION
    return KIND_DATA


def label_dataset_kinds(entries: list[dict[str, Any]]) -> None:
    """Set `kind` on each image entry, in place.

    A file whose only picture is the mask ALBIS itself writes (Pixel Mask >
    Save as HDF5) is a mask opened on purpose, so that mask is `"data"`: there
    is nothing else to prefer over it.
    """
    images = [entry for entry in entries if entry.get("image")]
    for entry in images:
        entry["kind"] = dataset_kind(str(entry.get("path", "")))
    if len(images) == 1 and str(images[0].get("path")) == HDF5_MASK_PATH:
        images[0]["kind"] = KIND_DATA
