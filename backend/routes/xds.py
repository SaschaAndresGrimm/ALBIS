"""XDS processing results: a run's summary and its reflections, frame by frame.

Read only. The path names the folder XDS wrote to, or any file in it, and goes
through PathPolicy like every other. See services/xds_run.py for what is read
and how XDS's pixels and images become ALBIS's.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query

from ..api_models import XdsReflectionsResponse, XdsRunResponse
from ..services import xds_run
from ..services.log_safety import sanitize_log_value
from ..services.xds_files import XdsFormatError, user_message


@dataclass(frozen=True)
class XdsRouteDeps:
    logger: Any
    resolve_optional_path: Callable[[str], Path]


def register_xds_routes(app: FastAPI, deps: XdsRouteDeps) -> None:
    def resolve(path: str) -> Path:
        resolved = deps.resolve_optional_path(path)
        if not resolved.exists():
            raise HTTPException(status_code=404, detail="No such folder or file.")
        return resolved

    def answer(path: str, read):
        resolved = resolve(path)
        try:
            return read(resolved)
        except xds_run.XdsRunError as exc:
            raise HTTPException(status_code=404, detail=xds_run.run_message(exc)) from exc
        except XdsFormatError as exc:
            raise HTTPException(status_code=422, detail=user_message(exc)) from exc
        except OSError as exc:
            deps.logger.warning("XDS: cannot read %s: %s", sanitize_log_value(str(resolved)), exc)
            raise HTTPException(status_code=500, detail="The XDS files cannot be read.") from exc

    @app.get("/api/xds/run", response_model=XdsRunResponse, response_model_exclude_none=True)
    def xds_run_summary(path: str = Query(..., min_length=1, max_length=4096)) -> dict[str, Any]:
        """Summarise the XDS run in a folder (or the folder of the file given).

        The refined geometry, the data set XDS processed, cell and statistics
        from CORRECT.LP, indexing from IDXREF.LP, values per image from
        INTEGRATE.LP, COLSPOT.LP and INIT.LP, and XDS's own warnings. Files
        that are absent are listed in `missing`; files that could not be read,
        in `problems`. 404 when the folder holds no XDS files.
        """
        return answer(path, xds_run.read_run_summary)

    @app.get("/api/xds/reflections", response_model=XdsReflectionsResponse)
    def xds_reflections(
        path: str = Query(..., min_length=1, max_length=4096),
        first: int = Query(..., ge=0, le=10_000_000),
        last: int = Query(..., ge=0, le=10_000_000),
    ) -> dict[str, Any]:
        """The reflections of the run's XDS_ASCII.HKL centred on ALBIS frames
        `first` to `last` (counted from 0, inclusive), in ALBIS's pixels.

        At most 20,000, those nearest the middle of the range first, with
        `truncated` set when there were more. 404 when the run has no
        XDS_ASCII.HKL, 422 when it is not one ALBIS can read.
        """
        if last < first:
            raise HTTPException(status_code=400, detail="`last` comes before `first`.")
        return answer(path, lambda resolved: xds_run.reflections_between(resolved, first, last))

    @app.get("/api/xds/find", response_model=XdsReflectionsResponse)
    def xds_find(
        path: str = Query(..., min_length=1, max_length=4096),
        h: int = Query(..., ge=-10_000, le=10_000),
        k: int = Query(..., ge=-10_000, le=10_000),
        l: int = Query(..., ge=-10_000, le=10_000),  # noqa: E741 - the Miller index
    ) -> dict[str, Any]:
        """Every observation of reflection hkl in the run's XDS_ASCII.HKL, in the
        order of the rotation, with `first` and `last` the frames they span.

        The same lists as `/api/xds/reflections`. The indices as the file has
        them: symmetry mates are not included.
        """
        return answer(path, lambda resolved: xds_run.find_reflection(resolved, h, k, l))
