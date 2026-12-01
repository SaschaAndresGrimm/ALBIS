"""The Dataset list offers pictures, and puts the detector's own tables apart.

A DECTRIS master holds, besides the frames, a flatfield, a pixel mask and a
count-rate correction table. The table is 2 columns wide (or empty when the
detector writes none), yet it passed the "2D float array" test, so a master
without frames opened it and showed a black canvas.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pytest
from fastapi.testclient import TestClient

h5py = pytest.importorskip("h5py")

from backend.app import app  # noqa: E402
from backend.services.dataset_kinds import (  # noqa: E402
    dataset_kind,
    is_image_shaped,
    label_dataset_kinds,
)

DETECTOR = "/entry/instrument/detector"
SPECIFIC = f"{DETECTOR}/detectorSpecific"


@pytest.fixture
def client() -> TestClient:
    return TestClient(app, base_url="http://localhost")


def _master(path: Path, *, frames: bool, table_shape: tuple[int, int]) -> Path:
    with h5py.File(path, "w") as handle:
        if frames:
            handle.create_dataset("/entry/data/data", data=np.zeros((3, 64, 64), dtype="u4"))
        handle.create_dataset(f"{SPECIFIC}/flatfield", data=np.ones((64, 64), dtype="f4"))
        handle.create_dataset(f"{SPECIFIC}/pixel_mask", data=np.zeros((64, 64), dtype="u4"))
        handle.create_dataset(
            f"{SPECIFIC}/countrate_correction_table", data=np.zeros(table_shape, dtype="f8")
        )
    return path


def _listed(client: TestClient, path: Path) -> dict[str, dict]:
    response = client.get("/api/datasets", params={"file": str(path)})
    assert response.status_code == 200, response.text
    return {item["path"]: item for item in response.json()["datasets"]}


@pytest.mark.parametrize(
    ("shape", "expected"),
    [
        ((0, 2), False),  # the empty count-rate table of the screenshot
        ((1000, 2), False),  # a filled one: a table, not a picture
        ((0, 64, 64), False),  # a stack with no frames
        ((64, 0), False),
        ((3, 64, 64), True),
        ((1, 2, 3, 4), True),  # a tiny stack is still a stack
        ((4, 4), True),
        ((64,), False),
        ((2, 2, 2, 2, 2), False),
        ((5, 3), False),
    ],
)
def test_only_an_array_that_can_be_drawn_is_image_shaped(
    shape: tuple[int, ...], expected: bool
) -> None:
    assert is_image_shaped(shape, len(shape)) is expected


@pytest.mark.parametrize(
    ("path", "kind"),
    [
        ("/entry/data/data", "data"),
        ("/entry/data/data_000001", "data"),
        ("/entry/data", "data"),
        ("/mask", "data"),
        (f"{SPECIFIC}/flatfield", "calibration"),
        (f"{SPECIFIC}/countrate_correction_table", "calibration"),
        (f"{SPECIFIC}/anything_else", "calibration"),
        (f"{DETECTOR}/pixel_mask", "calibration"),
        (f"{DETECTOR}/threshold_2_channel/pixel_mask", "calibration"),
    ],
)
def test_a_flatfield_mask_or_table_is_calibration(path: str, kind: str) -> None:
    assert dataset_kind(path) == kind


def test_the_one_mask_albis_writes_is_data_only_when_it_is_alone() -> None:
    mask = f"{DETECTOR}/pixel_mask"
    alone = [{"path": mask, "image": True}]
    beside_data = [{"path": mask, "image": True}, {"path": "/entry/data/data", "image": True}]

    label_dataset_kinds(alone)
    label_dataset_kinds(beside_data)

    assert alone[0]["kind"] == "data"
    assert beside_data[0]["kind"] == "calibration"
    assert beside_data[1]["kind"] == "data"


def test_a_master_lists_its_frames_as_data_and_its_tables_as_calibration(
    client: TestClient, tmp_path: Path
) -> None:
    master = _master(tmp_path / "master.h5", frames=True, table_shape=(2000, 2))

    listed = _listed(client, master)

    assert listed["/entry/data/data"]["image"] is True
    assert listed["/entry/data/data"]["kind"] == "data"
    assert listed[f"{SPECIFIC}/flatfield"]["kind"] == "calibration"
    assert listed[f"{SPECIFIC}/pixel_mask"]["kind"] == "calibration"
    # Still listed so it can be inspected, but not offered as a picture.
    assert listed[f"{SPECIFIC}/countrate_correction_table"]["image"] is False
    assert listed[f"{SPECIFIC}/countrate_correction_table"].get("kind") is None


def test_an_empty_correction_table_is_not_an_image_dataset(
    client: TestClient, tmp_path: Path
) -> None:
    """The screenshot: a (0 x 2) table was offered, and selected, as the image."""
    master = _master(tmp_path / "master.h5", frames=False, table_shape=(0, 2))

    listed = _listed(client, master)

    assert listed[f"{SPECIFIC}/countrate_correction_table"]["image"] is False
    images = [path for path, item in listed.items() if item["image"]]
    assert sorted(images) == [f"{SPECIFIC}/flatfield", f"{SPECIFIC}/pixel_mask"]
    assert {listed[path]["kind"] for path in images} == {"calibration"}
