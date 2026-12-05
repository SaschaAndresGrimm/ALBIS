"""XDS's geometry and reflection files: XPARM.XDS and GXPARM.XDS, XDS.INP, and
the header and records of XDS_ASCII.HKL.

Pure functions of the text, so they test without files. Two conventions of
XDS meet ALBIS's here, and both were measured on an EIGER2 data set against
the intensity centroids of 634 strong reflections:

- Pixels. XDS numbers them from 1 and puts the centre of the first at 1.0;
  ALBIS numbers them from 0 with the centre of the first at 0.0. So an XDS
  position is ALBIS's plus one (measured +1.17 in x, +0.92 in y; +0.5 would
  have been the other plausible reading). `XDS_PIXEL_OFFSET` is that one.
- Frames. ZD, the position of a reflection along the rotation, runs from 0 at
  the start of the first image: image n (counted from 1) covers [n-1, n), which
  is ALBIS's frame index n-1 covering [i, i+1).

The geometry is the one XDS writes:

    position of pixel (x, y) = (x - ORGX) QX ED1 + (y - ORGY) QY ED2 + F ED3

with ED1 and ED2 the detector's x and y axes in XDS's laboratory frame and F
the distance along its normal. ALBIS places a panel by the corner of its first
pixel, with the X-rays travelling along +z; `xds_panel` makes the one from the
other.
"""

from __future__ import annotations

import math
import re
from typing import Any

import numpy as np

# An XDS pixel or detector coordinate is ALBIS's plus this.
XDS_PIXEL_OFFSET = 1.0

# The files that state a geometry, most refined first: GXPARM.XDS is written by
# CORRECT after the final refinement, XPARM.XDS by IDXREF, XDS_ASCII.HKL's
# header repeats CORRECT's, and XDS.INP holds the starting values.
XDS_GEOMETRY_FILES = ("GXPARM.XDS", "XPARM.XDS", "XDS_ASCII.HKL", "XDS.INP")


class XdsFormatError(ValueError):
    """A file that is not what its name says, or a kind this reader does not handle.

    Raised with one of the messages below and nothing else: what reaches a
    user is chosen from them by `user_message`, never the exception's own
    text, so no path, value or traceback of the server's can leak through it.
    """


# What can be wrong with an XDS file, as a user is told it.
NO_DETECTOR = (
    "The file does not state the detector: NX, NY, QX, QY, ORGX, ORGY and"
    " DETECTOR_DISTANCE are all needed."
)
SEGMENTS = "Detectors of several segments are not supported."
OLD_XPARM = "Not an XPARM.XDS of XDS 2012 or later (its first line names XPARM.XDS)."
BAD_XPARM = "XPARM.XDS could not be read: its lines are not laid out as XDS writes them."
NO_DIRECTION = "A direction in the file has no length."
NOT_ASCII = "Not an XDS_ASCII.HKL file (no FORMAT=XDS_ASCII header)."
MERGED = "A merged XDS_ASCII.HKL has no reflection positions to show."
NO_COLUMNS = "The header of XDS_ASCII.HKL does not list its columns."
NOT_NUMBERS = "XDS_ASCII.HKL has a record that is not numbers."
TRUNCATED = "XDS_ASCII.HKL ends in the middle of a record."
TOO_LARGE = "Too large to be an XDS file."
NO_GEOMETRY = "Not an XDS file that states a geometry."
UNREADABLE = "The file could not be read."
NOT_XDS_LAYOUT = "The file is not laid out as XDS writes it."
_MESSAGES = (
    NO_DETECTOR,
    SEGMENTS,
    OLD_XPARM,
    BAD_XPARM,
    NO_DIRECTION,
    NOT_ASCII,
    MERGED,
    NO_COLUMNS,
    NOT_NUMBERS,
    TRUNCATED,
    TOO_LARGE,
    NO_GEOMETRY,
)


def user_message(exc: BaseException) -> str:
    """What to tell a user about a failure to read an XDS file.

    One of the messages above, picked by comparing, so the text sent is
    ALBIS's own: an OSError's text names the server's path, and a parser's
    can quote the file. Anything else is one of two plain sentences.
    """
    if isinstance(exc, XdsFormatError):
        for message in _MESSAGES:
            if exc.args and exc.args[0] == message:
                return message
    if isinstance(exc, OSError):
        return UNREADABLE
    return NOT_XDS_LAYOUT


def is_xds_geometry_name(name: str) -> bool:
    return str(name or "").strip().upper() in XDS_GEOMETRY_FILES


# ---- keywords -----------------------------------------------------------------


def parse_keywords(text: str, *, header: bool = False) -> dict[str, list[list[str]]]:
    """`NAME= value ...` pairs, every occurrence kept, in order.

    XDS.INP puts several on a line (`NX= 1030 NY= 1064`) and starts a comment
    with `!`. XDS_ASCII.HKL's header lines start with `!` themselves
    (`header=True`), and the header ends at `!END_OF_HEADER`.
    """
    found: dict[str, list[list[str]]] = {}
    for raw in str(text or "").splitlines():
        line = raw.strip()
        if header:
            if not line.startswith("!"):
                break
            line = line[1:]
            if line.startswith("END_OF_HEADER"):
                break
        else:
            line = line.split("!", 1)[0]
        name = ""
        values: list[str] = []
        for token in line.split():
            if "=" in token:
                if name:
                    found.setdefault(name, []).append(values)
                name, _, rest = token.partition("=")
                name = name.strip().upper()
                values = [rest] if rest else []
            elif name:
                values.append(token)
        if name:
            found.setdefault(name, []).append(values)
    return found


def last_value(keywords: dict[str, list[list[str]]], name: str) -> list[str] | None:
    occurrences = keywords.get(name)
    return occurrences[-1] if occurrences else None


def floats(values: list[str] | None, count: int) -> list[float] | None:
    if not values or len(values) < count:
        return None
    try:
        numbers = [float(value) for value in values[:count]]
    except ValueError:
        return None
    return numbers if all(math.isfinite(number) for number in numbers) else None


def float_value(keywords: dict[str, list[list[str]]], name: str) -> float | None:
    numbers = floats(last_value(keywords, name), 1)
    return numbers[0] if numbers else None


def int_value(keywords: dict[str, list[list[str]]], name: str) -> int | None:
    value = float_value(keywords, name)
    return int(value) if value is not None else None


def text_value(keywords: dict[str, list[list[str]]], name: str) -> str:
    values = last_value(keywords, name)
    return " ".join(values) if values else ""


# ---- geometry -----------------------------------------------------------------


def geometry_from_keywords(keywords: dict[str, list[list[str]]], kind: str) -> dict[str, Any]:
    """The geometry XDS.INP or the XDS_ASCII.HKL header states.

    XDS.INP's are starting values that IDXREF and CORRECT go on to refine;
    the HKL header's are CORRECT's refined ones. `kind` says which.
    """
    nx, ny = int_value(keywords, "NX"), int_value(keywords, "NY")
    qx, qy = float_value(keywords, "QX"), float_value(keywords, "QY")
    orgx, orgy = float_value(keywords, "ORGX"), float_value(keywords, "ORGY")
    distance = float_value(keywords, "DETECTOR_DISTANCE")
    if None in (nx, ny, qx, qy, orgx, orgy, distance):
        raise XdsFormatError(NO_DETECTOR)
    geometry: dict[str, Any] = {
        "kind": kind,
        "nx": nx,
        "ny": ny,
        "qx": qx,
        "qy": qy,
        "orgx": orgx,
        "orgy": orgy,
        "distance_mm": distance,
        "wavelength_a": float_value(keywords, "X-RAY_WAVELENGTH"),
        "fast_axis": floats(last_value(keywords, "DIRECTION_OF_DETECTOR_X-AXIS"), 3) or [1.0, 0, 0],
        "slow_axis": floats(last_value(keywords, "DIRECTION_OF_DETECTOR_Y-AXIS"), 3) or [0, 1.0, 0],
        "beam": floats(last_value(keywords, "INCIDENT_BEAM_DIRECTION"), 3) or [0, 0, 1.0],
        "rotation_axis": floats(last_value(keywords, "ROTATION_AXIS"), 3),
        "starting_frame": int_value(keywords, "STARTING_FRAME"),
        "starting_angle": float_value(keywords, "STARTING_ANGLE"),
        "oscillation_range": float_value(keywords, "OSCILLATION_RANGE"),
        "space_group": int_value(keywords, "SPACE_GROUP_NUMBER"),
        "cell": floats(last_value(keywords, "UNIT_CELL_CONSTANTS"), 6),
    }
    if (
        int_value(keywords, "NUMBER_OF_DETECTOR_SEGMENTS") not in (None, 1)
        or len(keywords.get("SEGMENT", [])) > 1
    ):
        raise XdsFormatError(SEGMENTS)
    return geometry


def parse_xparm(text: str) -> dict[str, Any]:
    """XPARM.XDS or GXPARM.XDS, in the format XDS writes since 2012.

    The older format had no `XPARM.XDS` first line and a different layout;
    reading it as this one would put the detector somewhere plausible and
    wrong, so it is refused instead.
    """
    lines = [line.split() for line in str(text or "").splitlines() if line.strip()]
    if not lines or lines[0][0].upper() != "XPARM.XDS":
        raise XdsFormatError(OLD_XPARM)
    try:
        rows = [[float(value) for value in row] for row in lines[1:12]]
        if len(rows) < 11 or [len(row) for row in rows] != [6, 4, 7, 3, 3, 3, 5, 3, 3, 3, 3]:
            raise ValueError("unexpected layout")
    except ValueError as exc:
        raise XdsFormatError(BAD_XPARM) from exc
    segments = int(rows[6][0])
    if segments != 1:
        raise XdsFormatError(SEGMENTS)
    return {
        "kind": "refined",
        "starting_frame": int(rows[0][0]),
        "starting_angle": rows[0][1],
        "oscillation_range": rows[0][2],
        "rotation_axis": rows[0][3:6],
        "wavelength_a": rows[1][0],
        "beam": rows[1][1:4],
        "space_group": int(rows[2][0]),
        "cell": rows[2][1:7],
        "cell_axes": [rows[3], rows[4], rows[5]],
        "nx": int(rows[6][1]),
        "ny": int(rows[6][2]),
        "qx": rows[6][3],
        "qy": rows[6][4],
        "orgx": rows[7][0],
        "orgy": rows[7][1],
        "distance_mm": rows[7][2],
        "fast_axis": rows[8],
        "slow_axis": rows[9],
    }


def _unit(vector: Any) -> np.ndarray:
    array = np.asarray(vector, dtype=float)
    norm = float(np.linalg.norm(array))
    if not math.isfinite(norm) or norm <= 0:
        raise XdsFormatError(NO_DIRECTION)
    return array / norm


def _rotation_beam_to_z(travel: np.ndarray) -> np.ndarray:
    """The shortest rotation taking the X-rays' direction of travel onto +z."""
    target = np.array([0.0, 0.0, 1.0])
    cos_angle = float(np.clip(travel @ target, -1.0, 1.0))
    if cos_angle > 1 - 1e-12:
        return np.eye(3)
    if cos_angle < -1 + 1e-12:
        return np.diag([-1.0, 1.0, -1.0])
    axis = np.cross(travel, target)
    axis /= np.linalg.norm(axis)
    k = np.array([[0, -axis[2], axis[1]], [axis[2], 0, -axis[0]], [-axis[1], axis[0], 0]])
    sin_angle = math.sqrt(1 - cos_angle**2)
    return np.eye(3) + sin_angle * k + (1 - cos_angle) * (k @ k)


def _detector_frame(geometry: dict[str, Any]) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    fast = _unit(geometry["fast_axis"])
    slow = _unit(geometry["slow_axis"])
    normal = np.cross(fast, slow)
    return fast, slow, _unit(normal)


def xds_panel(geometry: dict[str, Any]) -> dict[str, Any]:
    """The detector as an ALBIS panel: the corner of its first pixel, its axes
    and size, with the sample at the origin and the X-rays travelling along +z.

    That corner is XDS's pixel position (0.5, 0.5), since the centre of XDS's
    first pixel is 1.0.
    """
    fast, slow, normal = _detector_frame(geometry)
    qx, qy = float(geometry["qx"]), float(geometry["qy"])
    corner = -0.5 + XDS_PIXEL_OFFSET
    origin = (
        (corner - geometry["orgx"]) * qx * fast
        + (corner - geometry["orgy"]) * qy * slow
        + geometry["distance_mm"] * normal
    )
    rotation = _rotation_beam_to_z(_unit(geometry["beam"]))
    return {
        "name": "XDS",
        "origin_mm": (rotation @ origin).tolist(),
        "fast_axis": (rotation @ fast).tolist(),
        "slow_axis": (rotation @ slow).tolist(),
        "pixel_size_mm": [qx, qy],
        "image_size_px": [int(geometry["nx"]), int(geometry["ny"])],
        "raw_offset_px": [0, 0],
    }


def direct_beam_px(geometry: dict[str, Any]) -> tuple[float, float] | None:
    """Where the X-rays meet the detector, in ALBIS's pixels.

    Not ORGX, ORGY: those are the foot of the perpendicular from the sample,
    which is the beam centre only when the beam meets the detector square on.
    """
    fast, slow, normal = _detector_frame(geometry)
    beam = _unit(geometry["beam"])
    distance = float(geometry["distance_mm"])
    along = float(beam @ normal)
    if abs(along) < 1e-9 or distance / along <= 0:
        return None
    hit = beam * (distance / along)
    x = float(hit @ fast) / float(geometry["qx"]) + geometry["orgx"] - XDS_PIXEL_OFFSET
    y = float(hit @ slow) / float(geometry["qy"]) + geometry["orgy"] - XDS_PIXEL_OFFSET
    return x, y


# ---- XDS_ASCII.HKL ------------------------------------------------------------

_REQUIRED_ITEMS = ("H", "K", "L", "IOBS", "SIGMA(IOBS)", "XD", "YD", "ZD")


def split_xds_ascii(text: str) -> tuple[str, str]:
    """The header and the records of XDS_ASCII.HKL."""
    head, marker, body = str(text or "").partition("!END_OF_HEADER")
    if not marker or "FORMAT=XDS_ASCII" not in head:
        raise XdsFormatError(NOT_ASCII)
    body = body.split("!END_OF_DATA", 1)[0]
    return head + marker, body


def read_xds_ascii(text: str) -> tuple[dict[str, list[list[str]]], dict[str, np.ndarray]]:
    """The header's keywords and the records as one array per item.

    Unmerged files only: a merged one (MERGE=TRUE) has no positions on the
    detector to draw.
    """
    head, body = split_xds_ascii(text)
    keywords = parse_keywords(head, header=True)
    if text_value(keywords, "MERGE").upper().startswith("TRUE"):
        raise XdsFormatError(MERGED)
    width = int_value(keywords, "NUMBER_OF_ITEMS_IN_EACH_DATA_RECORD")
    items = {
        name[len("ITEM_") :]: int_value(keywords, name)
        for name in keywords
        if name.startswith("ITEM_")
    }
    if not width or any(items.get(name) is None for name in _REQUIRED_ITEMS):
        raise XdsFormatError(NO_COLUMNS)
    try:
        values = np.array(body.split(), dtype=np.float64)
    except ValueError as exc:
        raise XdsFormatError(NOT_NUMBERS) from exc
    if values.size % width:
        raise XdsFormatError(TRUNCATED)
    table = values.reshape(-1, width)
    columns = {
        name: table[:, index - 1]
        for name, index in items.items()
        if index is not None and 1 <= index <= width
    }
    return keywords, columns


def d_spacings(h: np.ndarray, k: np.ndarray, ell: np.ndarray, cell: list[float]) -> np.ndarray:
    """d in Å for each hkl, from the cell the indices refer to."""
    a, b, c, alpha, beta, gamma = cell
    ca, cb, cg = (math.cos(math.radians(angle)) for angle in (alpha, beta, gamma))
    metric = np.array(
        [
            [a * a, a * b * cg, a * c * cb],
            [a * b * cg, b * b, b * c * ca],
            [a * c * cb, b * c * ca, c * c],
        ]
    )
    reciprocal = np.linalg.inv(metric)
    hkl = np.stack([h, k, ell], axis=1)
    inverse_square = np.einsum("ni,ij,nj->n", hkl, reciprocal, hkl)
    with np.errstate(divide="ignore", invalid="ignore"):
        return np.where(inverse_square > 0, 1.0 / np.sqrt(inverse_square), np.inf)


def xds_ascii_geometry(text: str) -> dict[str, Any]:
    head, _body = split_xds_ascii(text)
    return geometry_from_keywords(parse_keywords(head, header=True), "refined")


def xds_inp_geometry(text: str) -> dict[str, Any]:
    return geometry_from_keywords(parse_keywords(text), "starting")


def xds_inp_settings(text: str) -> dict[str, Any]:
    """What XDS.INP says about the data set: the frames and how they were taken."""
    keywords = parse_keywords(text)
    data_range = floats(last_value(keywords, "DATA_RANGE"), 2)
    return {
        "template": text_value(keywords, "NAME_TEMPLATE_OF_DATA_FRAMES"),
        "data_range": [int(value) for value in data_range] if data_range else None,
        "friedels_law": text_value(keywords, "FRIEDEL'S_LAW").upper() or None,
    }


def template_name(template: str) -> str:
    """The file part of NAME_TEMPLATE_OF_DATA_FRAMES, without the folder XDS ran in."""
    words = str(template or "").split()
    return re.split(r"[/\\]", words[0])[-1] if words else ""


# A reflection whose diffracted beam lies almost along the rotation axis takes
# forever to pass the Ewald sphere: its width in frames would run off to
# infinity. Below this |zeta| it is drawn as wide as at the limit, and no
# reflection is drawn wider than MAX_WIDTH_FRAMES either side.
MIN_ZETA = 0.05
MAX_WIDTH_FRAMES = 30.0


def rocking_widths(
    geometry: dict[str, Any], xd: np.ndarray, yd: np.ndarray, reflecting_range_deg: float
) -> np.ndarray | None:
    """Each reflection's rocking width, one standard deviation, in frames.

    XDS's REFLECTING_RANGE_E.S.D. (sigma_M) is the width across the Ewald
    sphere; along the rotation it is sigma_M / |zeta|, with zeta = m2 . e1, the
    Lorentz factor's (Kabsch 1988; e1 = S x S0 / |S x S0|, m2 the rotation
    axis). Divided by the oscillation range, that is frames. `xd` and `yd` are
    XDS's pixel positions. None when the file does not give what it needs.
    """
    oscillation = geometry.get("oscillation_range")
    axis = geometry.get("rotation_axis")
    if not (oscillation and oscillation > 0 and axis and reflecting_range_deg > 0):
        return None
    fast, slow, normal = _detector_frame(geometry)
    points = (
        np.outer(xd - geometry["orgx"], fast) * float(geometry["qx"])
        + np.outer(yd - geometry["orgy"], slow) * float(geometry["qy"])
        + float(geometry["distance_mm"]) * normal
    )
    scattered = points / np.linalg.norm(points, axis=1)[:, None]
    incident = _unit(geometry["beam"])
    e1 = np.cross(scattered, incident)
    norms = np.linalg.norm(e1, axis=1)
    with np.errstate(divide="ignore", invalid="ignore"):
        zeta = np.abs(e1 @ _unit(axis)) / norms
    zeta = np.where(np.isfinite(zeta), np.maximum(zeta, MIN_ZETA), MIN_ZETA)
    return np.minimum(reflecting_range_deg / (zeta * oscillation), MAX_WIDTH_FRAMES)
