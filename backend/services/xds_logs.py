"""The tables in XDS's .LP log files that say how a data set went.

INTEGRATE.LP: one row per image (scale, overloads, strong reflections, beam
divergence and mosaicity) and, per block of images, the refined geometry.
COLSPOT.LP and INIT.LP: background and strong pixels per image. CORRECT.LP:
the final cell, ISa, Wilson B and the statistics per resolution shell.
IDXREF.LP: how many spots were indexed, and the lattices that fit.

Pure functions of the text. The logs are written for people, so the parsers
look for the headings XDS prints and skip what they do not recognise: a
missing table is None, not an error. Frame numbers are XDS's image numbers,
counted from 1, as in the logs.
"""

from __future__ import annotations

import math
import re
from typing import Any

_NUMBER = r"[-+]?(?:\d+\.?\d*|\.\d+)(?:[Ee][-+]?\d+)?"


def _number(text: str) -> float | None:
    cleaned = str(text).strip().rstrip("%*")
    try:
        value = float(cleaned)
    except ValueError:
        return None
    return value if math.isfinite(value) else None


def _numbers(line: str) -> list[float] | None:
    values = [_number(token) for token in line.split()]
    return None if not values or any(value is None for value in values) else values  # type: ignore[return-value]


def _table_after(lines: list[str], start: int, width: int) -> list[list[float]]:
    """The rows of numbers that follow line `start`, until the first line that is not one."""
    rows: list[list[float]] = []
    index = start + 1
    while index < len(lines) and not lines[index].strip():
        index += 1
    while index < len(lines):
        row = _numbers(lines[index])
        if row is None or len(row) != width:
            break
        rows.append(row)
        index += 1
    return rows


def _columns(rows: list[list[float]], names: tuple[str, ...]) -> dict[str, list[float]]:
    return {name: [row[i] for row in rows] for i, name in enumerate(names)}


def _after(line: str, label: str, count: int = 1) -> list[float] | None:
    """The first `count` numbers after `label` on a line."""
    if label not in line:
        return None
    found = re.findall(_NUMBER, line.split(label, 1)[1])
    if len(found) < count:
        return None
    return [float(value) for value in found[:count]]


# ---- INTEGRATE.LP -------------------------------------------------------------

_INTEGRATE_COLUMNS = (
    "frame",
    "ier",
    "scale",
    "nbkg",
    "novl",
    "newald",
    "nstrong",
    "nrej",
    "sigmab",
    "sigmar",
)
_BLOCK = re.compile(r"PROCESSING OF IMAGES\s+(\d+)\s*\.\.\.\s*(\d+)")
_BLOCK_VALUES = (
    ("STANDARD DEVIATION OF SPOT    POSITION (PIXELS)", "spot_sd_px", 1),
    ("STANDARD DEVIATION OF SPINDLE POSITION (DEGREES)", "spindle_sd_deg", 1),
    ("CRYSTAL MOSAICITY (DEGREES)", "mosaicity_deg", 1),
    ("CRYSTAL TO DETECTOR DISTANCE (mm)", "distance_mm", 1),
    ("DETECTOR COORDINATES (PIXELS) OF DIRECT BEAM", "beam_px", 2),
    ("UNIT CELL PARAMETERS", "cell", 6),
)


def parse_integrate_lp(text: str) -> dict[str, Any] | None:
    """Per image and per block of images, as INTEGRATE printed them."""
    lines = str(text or "").splitlines()
    rows: list[list[float]] = []
    blocks: list[dict[str, Any]] = []
    block: dict[str, Any] | None = None
    for index, line in enumerate(lines):
        found = _BLOCK.search(line)
        if found:
            block = {"first": int(found.group(1)), "last": int(found.group(2))}
            blocks.append(block)
            continue
        if line.split()[:2] == ["IMAGE", "IER"]:
            rows.extend(_table_after(lines, index, len(_INTEGRATE_COLUMNS)))
            continue
        if block is None:
            continue
        for label, key, count in _BLOCK_VALUES:
            values = _after(line, label, count)
            if values is not None and key not in block:
                block[key] = values[0] if count == 1 else values
    if not rows:
        return None
    rows.sort(key=lambda row: row[0])
    return {"frames": _columns(rows, _INTEGRATE_COLUMNS), "blocks": blocks}


# ---- COLSPOT.LP and INIT.LP ---------------------------------------------------


def parse_colspot_lp(text: str) -> dict[str, list[float]] | None:
    """Background and strong pixels per image, in the images COLSPOT searched."""
    lines = str(text or "").splitlines()
    for index, line in enumerate(lines):
        if line.split()[:4] == ["FRAME", "#", "NBKG", "NSTRONG"]:
            rows = _table_after(lines, index, 4)
            if rows:
                return _columns(rows, ("frame", "nbkg", "nstrong", "io_flag"))
    return None


def parse_init_lp(text: str) -> dict[str, list[float]] | None:
    """Scale, mean background and gain per image, in the images INIT used."""
    lines = str(text or "").splitlines()
    for index, line in enumerate(lines):
        if line.split()[:4] == ["FRAME#", "SCALE", "BACKGND", "GAIN"]:
            rows = _table_after(lines, index, 5)
            if rows:
                return _columns(rows, ("frame", "scale", "background", "gain", "pixels"))
    return None


# ---- CORRECT.LP ---------------------------------------------------------------

_SHELL_HEADING = "SUBSET OF INTENSITY DATA WITH SIGNAL/NOISE >= -3.0 AS FUNCTION OF RESOLUTION"
_SHELL_KEYS = (
    "observed",
    "unique",
    "possible",
    "completeness",
    "r_observed",
    "r_expected",
    "compared",
    "i_sigma",
    "r_meas",
    "cc_half",
    "anomalous_corr",
    "sig_ano",
    "n_ano",
)


def _shell_row(tokens: list[str]) -> dict[str, Any] | None:
    if len(tokens) < 11:
        return None
    row: dict[str, Any] = {}
    for key, token in zip(_SHELL_KEYS, tokens[1:], strict=False):
        value = _number(token)
        if value is None:
            return None
        row[key] = value
    # XDS marks with * the correlations significant at the 0.1% level.
    row["cc_half_significant"] = tokens[10].endswith("*")
    if len(tokens) > 11:
        row["anomalous_significant"] = tokens[11].endswith("*")
    return row


def _shells(lines: list[str]) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    start = max((i for i, line in enumerate(lines) if _SHELL_HEADING in line), default=None)
    if start is None:
        return [], None
    shells: list[dict[str, Any]] = []
    total = None
    for line in lines[start + 1 : start + 40]:
        tokens = line.split()
        if not tokens:
            if shells:
                break
            continue
        if tokens[0] == "total":
            total = _shell_row(tokens)
            break
        limit = _number(tokens[0])
        row = _shell_row(tokens) if limit is not None else None
        if row is not None:
            row["d_min"] = limit
            shells.append(row)
    for index, shell in enumerate(shells):
        shell["d_max"] = shells[index - 1]["d_min"] if index else None
    return shells, total


def parse_correct_lp(text: str) -> dict[str, Any] | None:
    """The final result: cell, space group, ISa, Wilson B, the shells and their total."""
    lines = str(text or "").splitlines()
    shells, total = _shells(lines)
    result: dict[str, Any] = {"shells": shells, "total": total}
    for index, line in enumerate(lines):
        if line.split()[:3] == ["a", "b", "ISa"] and index + 1 < len(lines):
            values = _numbers(lines[index + 1])
            if values and len(values) == 3:
                result["isa"] = values[2]
        group = _after(line, "SPACE GROUP NUMBER")
        if group is not None and line.strip().startswith("SPACE GROUP NUMBER"):
            result["space_group"] = int(group[0])
        cell = _after(line, "UNIT CELL PARAMETERS", 6)
        if cell is not None and line.strip().startswith("UNIT CELL PARAMETERS"):
            result["cell"] = cell
        wilson = _after(line, "WILSON LINE (using all data) : A=", 2)
        if wilson is not None:
            result["wilson_b"] = wilson[1]
    if not shells and "cell" not in result and "isa" not in result:
        return None
    return result


# ---- IDXREF.LP ----------------------------------------------------------------

_LATTICE = re.compile(
    rf"^\s*(\*)?\s*(\d+)\s+([a-zA-Z]{{2}})\s+({_NUMBER})" + rf"\s+({_NUMBER})" * 6 + r"\s*$"
)
_INDEXED = re.compile(r"(\d+)\s+OUT OF\s+(\d+)\s+SPOTS INDEXED")


def parse_idxref_lp(text: str) -> dict[str, Any] | None:
    """How many spots were indexed, and the table of lattices that might fit."""
    lines = str(text or "").splitlines()
    result: dict[str, Any] = {"lattices": []}
    in_table = False
    for line in lines:
        indexed = _INDEXED.search(line)
        if indexed:
            result["indexed"] = int(indexed.group(1))
            result["spots"] = int(indexed.group(2))
        if "LATTICE-" in line and "BRAVAIS-" in line:
            in_table = True
            result["lattices"] = []
            continue
        if not in_table:
            continue
        found = _LATTICE.match(line)
        if found:
            result["lattices"].append(
                {
                    "character": int(found.group(2)),
                    "lattice": found.group(3),
                    "quality": float(found.group(4)),
                    "cell": [float(found.group(i)) for i in range(5, 11)],
                    "plausible": bool(found.group(1)),
                }
            )
        elif result["lattices"] and not line.strip():
            in_table = False
    if "indexed" not in result and not result["lattices"]:
        return None
    return result


# ---- warnings -----------------------------------------------------------------


def warnings_in(text: str, limit: int = 10) -> list[str]:
    """XDS's own `!!! WARNING !!!` and `!!! ERROR !!!` messages, each with the
    lines that continue it, up to the next blank line."""
    lines = str(text or "").splitlines()
    found: list[str] = []
    index = 0
    while index < len(lines) and len(found) < limit:
        line = lines[index]
        if "!!!" in line and ("WARNING" in line or "ERROR" in line):
            parts = [line.strip()]
            follow = index + 1
            while follow < len(lines) and lines[follow].strip() and len(parts) < 4:
                parts.append(lines[follow].strip())
                follow += 1
            message = " ".join(parts)
            if message not in found:
                found.append(message)
            index = follow
            continue
        index += 1
    return found
