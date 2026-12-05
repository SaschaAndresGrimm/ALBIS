"""An XDS processing run, read from the folder XDS wrote it to.

What ALBIS shows of it: the refined detector geometry (for the resolution
rings and d readout), the reflections of XDS_ASCII.HKL on the frame they were
recorded on, how integration went image by image, and the final statistics.
Each file is optional: a run without CORRECT.LP still has its geometry, and
one without XDS_ASCII.HKL still has its logs. What is missing, or could not be
read, is listed rather than failing the rest.

Image numbers in the logs count from 1 and ALBIS's frames from 0: the summary
keeps XDS's image numbers (`images`), and the interface subtracts one. Reflection positions are converted here, once: see
xds_files.py for the conventions.
"""

from __future__ import annotations

import threading
from collections import OrderedDict
from pathlib import Path
from typing import Any

import numpy as np

from . import xds_files, xds_logs
from .xds_files import XDS_GEOMETRY_FILES, XDS_PIXEL_OFFSET, XdsFormatError

# Files the summary reads, and the ones worth asking for when they are absent.
RUN_FILES = (
    "XDS.INP",
    "XPARM.XDS",
    "GXPARM.XDS",
    "XDS_ASCII.HKL",
    "INTEGRATE.LP",
    "CORRECT.LP",
    "COLSPOT.LP",
    "IDXREF.LP",
    "INIT.LP",
)
EXPECTED_FILES = ("XDS.INP", "GXPARM.XDS", "XDS_ASCII.HKL", "INTEGRATE.LP", "CORRECT.LP")

# A log or header larger than this is not one XDS wrote.
MAX_TEXT_BYTES = 64 * 1024 * 1024
# The most reflections one request returns. A window wider than a few degrees
# of rotation would draw a crowd no one can read anyway; the answer says when
# it stopped short.
MAX_REFLECTIONS = 20000
# XDS_ASCII.HKL tables kept parsed, per file and version.
_CACHE_SIZE = 2


class XdsRunError(Exception):
    """Something about the run a user can act on: no XDS files in the folder.

    Raised with one of the messages below; `run_message` picks the one to
    send, as xds_files.user_message does for a file.
    """


NO_RUN = "No XDS files in this folder (XDS.INP, XDS_ASCII.HKL, CORRECT.LP …)."
NO_REFLECTIONS = "This XDS run has no XDS_ASCII.HKL."
FOLDER_UNREADABLE = "The folder cannot be read."


def run_message(exc: BaseException) -> str:
    for message in (NO_RUN, NO_REFLECTIONS, FOLDER_UNREADABLE):
        if isinstance(exc, XdsRunError) and exc.args and exc.args[0] == message:
            return message
    return xds_files.user_message(exc)


def run_folder(path: Path) -> Path:
    return path if path.is_dir() else path.parent


def find_run_files(folder: Path) -> dict[str, Path]:
    """The run's files by their XDS name, whatever case the file system kept."""
    wanted = set(RUN_FILES)
    found: dict[str, Path] = {}
    try:
        entries = list(folder.iterdir())
    except OSError as exc:
        raise XdsRunError(FOLDER_UNREADABLE) from exc
    for entry in entries:
        name = entry.name.upper()
        if name in wanted and entry.is_file():
            found[name] = entry
    return found


def read_text(path: Path) -> str:
    if path.stat().st_size > MAX_TEXT_BYTES:
        raise XdsFormatError(xds_files.TOO_LARGE)
    return path.read_text(encoding="latin-1")


def read_geometry_file(path: Path) -> dict[str, Any]:
    """The geometry one XDS file states, by what the file is called."""
    name = path.name.upper()
    text = read_text(path)
    if name in ("GXPARM.XDS", "XPARM.XDS"):
        return xds_files.parse_xparm(text)
    if name == "XDS_ASCII.HKL":
        return xds_files.xds_ascii_geometry(text)
    if name == "XDS.INP":
        return xds_files.xds_inp_geometry(text)
    raise XdsFormatError(xds_files.NO_GEOMETRY)


def geometry_payload(path: Path) -> dict[str, Any]:
    """`/api/image/geometry`'s answer for an XDS file: one flat panel."""
    geometry = read_geometry_file(path)
    return {
        "mode": "geometry",
        "detector": "",
        "source": str(path),
        "panels": [xds_files.xds_panel(geometry)],
    }


def _geometry_summary(name: str, geometry: dict[str, Any]) -> dict[str, Any]:
    beam = xds_files.direct_beam_px(geometry)
    return {
        "file": name,
        "kind": geometry["kind"],
        "orgx": geometry["orgx"],
        "orgy": geometry["orgy"],
        "distance_mm": geometry["distance_mm"],
        "wavelength_a": geometry.get("wavelength_a"),
        "nx": geometry["nx"],
        "ny": geometry["ny"],
        "qx": geometry["qx"],
        "qy": geometry["qy"],
        "center_x_px": beam[0] if beam else None,
        "center_y_px": beam[1] if beam else None,
    }


def _series(name: str, source: str, frames: list[float], values: list[float]) -> dict[str, Any]:
    return {
        "key": name,
        "source": source,
        "images": [int(frame) for frame in frames],
        "values": [float(value) for value in values],
    }


def _block_series(blocks: list[dict[str, Any]], key: str, index: int | None = None):
    images: list[int] = []
    values: list[float] = []
    for block in blocks:
        value = block.get(key)
        if value is None:
            continue
        number = value[index] if index is not None else value
        # A step: the block's value from its first image to its last.
        images.extend([block["first"], block["last"]])
        values.extend([number, number])
    return images, values


def _per_image(integrate, colspot, init) -> list[dict[str, Any]]:
    series: list[dict[str, Any]] = []
    if integrate:
        frames = integrate["frames"]
        for key in ("scale", "nstrong", "novl", "nrej", "sigmab", "sigmar", "nbkg", "newald"):
            series.append(_series(key, "INTEGRATE.LP", frames["frame"], frames[key]))
        failed = [
            image for image, ier in zip(frames["frame"], frames["ier"], strict=True) if ier != 0
        ]
        series.append(_series("ier", "INTEGRATE.LP", failed, [1.0] * len(failed)))
        for key, index in (
            ("spot_sd_px", None),
            ("spindle_sd_deg", None),
            ("mosaicity_deg", None),
            ("distance_mm", None),
            ("beam_px", 0),
            ("beam_px", 1),
        ):
            images, values = _block_series(integrate["blocks"], key, index)
            if images:
                name = key if index is None else ("beam_x_px", "beam_y_px")[index]
                if name in ("beam_x_px", "beam_y_px"):
                    values = [value - XDS_PIXEL_OFFSET for value in values]
                series.append(_series(name, "INTEGRATE.LP", images, values))
    if colspot:
        series.append(
            _series("colspot_nstrong", "COLSPOT.LP", colspot["frame"], colspot["nstrong"])
        )
    if init:
        series.append(_series("init_background", "INIT.LP", init["frame"], init["background"]))
    return series


def read_run_summary(path: Path) -> dict[str, Any]:
    """Everything the interface shows of a run, except the reflections themselves."""
    folder = run_folder(path)
    files = find_run_files(folder)
    if not files:
        raise XdsRunError(NO_RUN)
    problems: list[dict[str, str]] = []
    texts: dict[str, str] = {}

    def text_of(name: str) -> str | None:
        if name in texts:
            return texts[name]
        if name not in files:
            return None
        try:
            texts[name] = read_text(files[name])
        except (OSError, XdsFormatError) as exc:
            problems.append({"file": name, "message": xds_files.user_message(exc)})
            return None
        return texts[name]

    def parsed(name: str, parse):
        text = text_of(name)
        if text is None:
            return None
        try:
            result = parse(text)
        except (XdsFormatError, ValueError, IndexError) as exc:
            problems.append({"file": name, "message": xds_files.user_message(exc)})
            return None
        if result is None:
            problems.append({"file": name, "message": "Nothing in it could be read."})
        return result

    geometry = None
    for name in XDS_GEOMETRY_FILES:
        if name not in files or name == "XDS_ASCII.HKL":
            continue
        try:
            geometry = _geometry_summary(name, read_geometry_file(files[name]))
            break
        except (OSError, XdsFormatError) as exc:
            problems.append({"file": name, "message": xds_files.user_message(exc)})

    reflections = None
    ascii_keywords: dict[str, list[list[str]]] = {}
    if "XDS_ASCII.HKL" in files:
        try:
            table = reflection_table(files["XDS_ASCII.HKL"])
            ascii_keywords = table["keywords"]
            reflections = {"file": "XDS_ASCII.HKL", "count": int(table["x"].size)}
            if geometry is None:
                geometry = _geometry_summary(
                    "XDS_ASCII.HKL",
                    xds_files.geometry_from_keywords(ascii_keywords, "refined"),
                )
        except (OSError, XdsFormatError) as exc:
            problems.append({"file": "XDS_ASCII.HKL", "message": xds_files.user_message(exc)})

    inp_text = text_of("XDS.INP")
    settings = xds_files.xds_inp_settings(inp_text) if inp_text is not None else {}
    template = settings.get("template") or xds_files.text_value(
        ascii_keywords, "NAME_TEMPLATE_OF_DATA_FRAMES"
    )
    data_range = settings.get("data_range")
    if data_range is None:
        ascii_range = xds_files.floats(xds_files.last_value(ascii_keywords, "DATA_RANGE"), 2)
        data_range = [int(value) for value in ascii_range] if ascii_range else None

    correct = parsed("CORRECT.LP", xds_logs.parse_correct_lp)
    crystal: dict[str, Any] = {}
    if ascii_keywords:
        crystal["space_group"] = xds_files.int_value(ascii_keywords, "SPACE_GROUP_NUMBER")
        crystal["cell"] = xds_files.floats(
            xds_files.last_value(ascii_keywords, "UNIT_CELL_CONSTANTS"), 6
        )
    if correct:
        for key in ("space_group", "cell", "isa", "wilson_b"):
            if correct.get(key) is not None:
                crystal[key] = correct[key]

    integrate = parsed("INTEGRATE.LP", xds_logs.parse_integrate_lp)
    colspot = parsed("COLSPOT.LP", xds_logs.parse_colspot_lp)
    init = parsed("INIT.LP", xds_logs.parse_init_lp)
    idxref = parsed("IDXREF.LP", xds_logs.parse_idxref_lp)

    warnings: list[dict[str, str]] = []
    for name in ("IDXREF.LP", "INTEGRATE.LP", "CORRECT.LP", "COLSPOT.LP", "INIT.LP"):
        text = texts.get(name)
        if text:
            warnings.extend(
                {"file": name, "text": message} for message in xds_logs.warnings_in(text)
            )

    return {
        "folder": folder.name,
        "files": sorted(files),
        "missing": [name for name in EXPECTED_FILES if name not in files],
        "problems": problems,
        "geometry": geometry,
        "data": {
            "template": xds_files.template_name(template),
            "data_range": data_range,
            "oscillation_range": _first_present(ascii_keywords, "OSCILLATION_RANGE"),
            "friedels_law": settings.get("friedels_law"),
            "reflecting_range_deg": _first_present(ascii_keywords, "REFLECTING_RANGE_E.S.D."),
            "beam_divergence_deg": _first_present(ascii_keywords, "BEAM_DIVERGENCE_E.S.D."),
        },
        "crystal": crystal,
        "statistics": (
            {"shells": correct["shells"], "total": correct["total"]} if correct else None
        ),
        "indexing": idxref,
        "per_image": _per_image(integrate, colspot, init),
        "reflections": reflections,
        "warnings": warnings,
    }


def _first_present(keywords: dict[str, list[list[str]]], name: str) -> float | None:
    return xds_files.float_value(keywords, name) if keywords else None


# ---- reflections --------------------------------------------------------------

_cache: OrderedDict[tuple[str, int, int], dict[str, Any]] = OrderedDict()
_cache_lock = threading.Lock()


def reflection_table(path: Path) -> dict[str, Any]:
    """XDS_ASCII.HKL's reflections in ALBIS's pixels and frames, parsed once per version."""
    stat = path.stat()
    key = (str(path), stat.st_mtime_ns, stat.st_size)
    with _cache_lock:
        if key in _cache:
            _cache.move_to_end(key)
            return _cache[key]
    keywords, columns = xds_files.read_xds_ascii(read_text(path))
    cell = xds_files.floats(xds_files.last_value(keywords, "UNIT_CELL_CONSTANTS"), 6)
    h, k, ell = columns["H"], columns["K"], columns["L"]
    table = {
        "keywords": keywords,
        "h": h.astype(np.int32),
        "k": k.astype(np.int32),
        "l": ell.astype(np.int32),
        "i": columns["IOBS"],
        "sigma": columns["SIGMA(IOBS)"],
        "x": columns["XD"] - XDS_PIXEL_OFFSET,
        "y": columns["YD"] - XDS_PIXEL_OFFSET,
        "z": columns["ZD"],
        "peak": columns.get("PEAK"),
        "corr": columns.get("CORR"),
        "d": xds_files.d_spacings(h, k, ell, cell) if cell else None,
        "width": _widths(keywords, columns),
    }
    order = np.argsort(table["z"], kind="stable")
    for name, values in list(table.items()):
        if isinstance(values, np.ndarray):
            table[name] = values[order]
    with _cache_lock:
        _cache[key] = table
        while len(_cache) > _CACHE_SIZE:
            _cache.popitem(last=False)
    return table


def _widths(keywords: dict[str, list[list[str]]], columns: dict[str, np.ndarray]):
    """Each reflection's rocking width in frames, from the header; None without one."""
    sigma = xds_files.float_value(keywords, "REFLECTING_RANGE_E.S.D.")
    if not sigma:
        return None
    try:
        geometry = xds_files.geometry_from_keywords(keywords, "refined")
    except XdsFormatError:
        return None
    return xds_files.rocking_widths(geometry, columns["XD"], columns["YD"], sigma)


def _rounded(values: np.ndarray | None, digits: int) -> list[float] | None:
    if values is None:
        return None
    return [round(float(value), digits) if np.isfinite(value) else None for value in values]


def _answer(
    table: dict[str, Any], picked: np.ndarray, first: int, last: int, total: int
) -> dict[str, Any]:
    def take(name: str) -> np.ndarray | None:
        values = table.get(name)
        return values[picked] if isinstance(values, np.ndarray) else None

    with np.errstate(divide="ignore", invalid="ignore"):
        i_sigma = take("i") / take("sigma")
    return {
        "first": first,
        "last": last,
        "total": total,
        "truncated": total > int(picked.size),
        "h": take("h").tolist(),
        "k": take("k").tolist(),
        "l": take("l").tolist(),
        "x": _rounded(take("x"), 2),
        "y": _rounded(take("y"), 2),
        "z": _rounded(take("z"), 3),
        "intensity": _rounded(take("i"), 3),
        "sigma": _rounded(take("sigma"), 3),
        "i_sigma": _rounded(i_sigma, 2),
        "d": _rounded(take("d"), 4),
        "peak": _rounded(take("peak"), 1),
        "corr": _rounded(take("corr"), 1),
        "width": _rounded(take("width"), 2),
    }


def _run_table(path: Path) -> dict[str, Any]:
    files = find_run_files(run_folder(path))
    if "XDS_ASCII.HKL" not in files:
        raise XdsRunError(NO_REFLECTIONS)
    return reflection_table(files["XDS_ASCII.HKL"])


def find_reflection(path: Path, h: int, k: int, l_: int) -> dict[str, Any]:
    """Every observation of one hkl in the run, in the order of the rotation.

    The indices as XDS_ASCII.HKL has them; its symmetry mates are other
    reflections and are not included.
    """
    table = _run_table(path)
    picked = np.flatnonzero((table["h"] == h) & (table["k"] == k) & (table["l"] == l_))
    total = int(picked.size)
    picked = picked[:MAX_REFLECTIONS]
    z = table["z"][picked]
    first = int(np.floor(z.min())) if z.size else 0
    last = int(np.floor(z.max())) if z.size else 0
    return _answer(table, picked, first, last, total)


def reflections_between(path: Path, first: int, last: int) -> dict[str, Any]:
    """The reflections centred on ALBIS frames `first` to `last` (from 0), inclusive.

    A reflection is on frame i when its ZD is in [i, i+1). Those nearest the
    middle of the range come first when there are more than MAX_REFLECTIONS.
    """
    table = _run_table(path)
    z = table["z"]
    lo = int(np.searchsorted(z, first, side="left"))
    hi = int(np.searchsorted(z, last + 1, side="left"))
    picked = np.arange(lo, hi)
    total = int(picked.size)
    if total > MAX_REFLECTIONS:
        middle = (first + last + 1) / 2
        nearest = np.argsort(np.abs(z[picked] - middle), kind="stable")[:MAX_REFLECTIONS]
        picked = np.sort(picked[nearest])
    return _answer(table, picked, first, last, total)
