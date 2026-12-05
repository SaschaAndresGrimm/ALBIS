"""Pydantic request/response contracts for ALBIS HTTP APIs."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class HealthResponse(_StrictModel):
    status: str
    version: str
    # The build behind `version`, empty when unstamped. A version number cannot
    # distinguish two builds of the same release, which is what a bug report and
    # the interface's own upgrade detection both need.
    commit: str = ""
    # Response encodings this build can actually produce, best first. zstd needs a
    # native extension that a packaged build can silently fail to bundle, in which
    # case remote sessions quietly fall back to gzip — reporting it here makes that
    # visible to the packaged-binary smoke test and to support.
    compression_encodings: list[str] = []
    # Whether File -> Quit ALBIS may stop this server: one started by the
    # launcher, on this computer. Never a shared server or a container.
    can_quit: bool = False


class UpdateCheckResponse(_StrictModel):
    status: Literal["update_available", "up_to_date", "unavailable"]
    current_version: str
    latest_version: str
    release_url: str
    message: str = ""
    # How ALBIS was installed, so the interface can tell the user what to do
    # rather than only that something is available. One of the values in
    # `backend/install_kind.py`; an interface that does not recognise it falls
    # back to the releases page.
    install_kind: str = ""
    # The single release asset for this install, resolved from the release's
    # asset list. Empty when nothing matched, when the install updates by
    # command instead (Docker, a checkout), or when there is no update.
    download_url: str = ""
    download_name: str = ""
    # The copyable shell line for installs a download cannot update.
    update_command: str = ""
    # Whether this build will fetch the asset itself and verify it, or only
    # hand over the link. Follows `ui.allow_update_download`, and is false
    # whenever there is no asset to fetch in the first place.
    download_supported: bool = False
    # Whether this build could apply a verified download and close itself.
    # Says nothing about whether one is ready now -- only that the platform,
    # the setting and the launcher all allow it, so the interface knows
    # whether to offer the step at all.
    apply_supported: bool = False
    # Whether "Show in Folder" means anything: only when the server runs on the
    # user's own computer. On a shared or remote server the file manager would
    # open on a screen nobody is at, and the download goes through the browser.
    reveal_supported: bool = False
    # Whether the last step is "Quit and Open Disk Image" (macOS) or "Quit and
    # Show in Explorer" (Windows portable): installs whose files cannot be
    # replaced while ALBIS runs, on a server this computer can stop.
    handoff_supported: bool = False


class UpdateDownloadStartRequest(_StrictModel):
    # The interface echoes back the asset the check offered rather than naming
    # its own: both are validated again here, because a request body is not
    # evidence that the backend ever proposed this file.
    url: str
    name: str


class UpdateApplyStatusResponse(_StrictModel):
    status: Literal["idle", "applying", "applied", "failed"]
    message: str = ""
    # Why applying is not available right now, as a code the interface
    # translates: "disabled", "unsupported_install", "no_verified_download",
    # "unverified_download", "busy", "target_unknown", "shutdown_unavailable".
    # Empty when an apply would be accepted.
    refusal: str = ""


class UpdateApplyStartRequest(_StrictModel):
    # What the interface has in progress, so the backend can refuse over live
    # work. Sent rather than inferred because the session lives in the browser:
    # which file is open and whether a watch is running are not facts the
    # backend holds.
    busy: list[str] = Field(default_factory=list)


class UpdateDownloadStatusResponse(_StrictModel):
    status: Literal["idle", "downloading", "verifying", "ready", "failed", "cancelled"]
    name: str = ""
    # The file's location on this machine once it is ready, for display. The
    # interface never sends a path back; opening the file goes through the
    # backend's own record of what it downloaded.
    path: str = ""
    bytes_downloaded: int = 0
    bytes_total: int = 0
    sha256: str = ""
    checksum: Literal["pending", "verified", "mismatch", "unavailable"] = "pending"
    signature: Literal["pending", "verified", "invalid", "unavailable"] = "pending"
    message: str = ""


class SettingsPayloadResponse(_StrictModel):
    config: dict[str, Any]
    defaults: dict[str, Any]
    # The paths ALBIS is actually using, for the keys whose default is not a
    # value but a rule: leaving `data.root` or `logging.dir` empty means "work
    # it out at start", and what it works out depends on whether this is a
    # packaged build and where the config file sits. `defaults` cannot say --
    # it holds the empty string those keys really default to -- so the
    # interface had nothing to show and showed nothing.
    effective: dict[str, Any] = Field(default_factory=dict)
    path: str
    # Why the config file could not be read, when it could not: ALBIS then
    # started on defaults, which looks exactly like settings it forgot. Empty
    # when the file loaded, and again once Settings has saved over it.
    load_error: str = ""
    restart_required: bool
    # `section.key` names the environment is deciding. Saving the file cannot
    # change these, so the interface shows them as not editable instead of
    # accepting an edit the next start would ignore.
    env_overrides: list[str] = Field(default_factory=list)


class SettingsSaveRequest(_StrictModel):
    config: dict[str, Any]


class ClientLogRequest(_StrictModel):
    level: str = "info"
    message: str = ""
    context: Any | None = None
    url: str | None = None
    userAgent: str | None = None
    extra: Any | None = None


class StatusResponse(_StrictModel):
    status: str


class PathStatusResponse(StatusResponse):
    path: str
    opened: bool = True


class LogTailResponse(_StrictModel):
    path: str
    text: str = ""
    requested_lines: int
    returned_lines: int
    truncated: bool = False
    size_bytes: int = 0
    modified_at: float | None = None


class HandoffJobCreateRequest(_StrictModel):
    manifest_path: str


class HandoffJobResponse(_StrictModel):
    id: int
    manifest_path: str
    open_path: str = ""
    dataset: str = ""
    run_id: str = ""


class AnalysisParamsResponse(_StrictModel):
    distance_mm: float | None = None
    # pixel_size_um is the reference (fast / X-axis) pixel size, kept for
    # backwards compatibility. pixel_size_x_um / pixel_size_y_um carry the
    # per-axis sizes so anisotropic ("strixel") detectors render correctly.
    pixel_size_um: float | None = None
    pixel_size_x_um: float | None = None
    pixel_size_y_um: float | None = None
    energy_ev: float | None = None
    center_x_px: float | None = None
    center_y_px: float | None = None
    # The detector's 2θ setting (degrees) as the file records it, without the
    # direction its arm swings, which no file states.
    two_theta_deg: float | None = None
    shape: list[int] | None = None


class SeriesSumStartRequest(_StrictModel):
    file: str
    dataset: str = ""
    mode: str = "all"
    step: int = 10
    operation: str = "sum"
    # Deprecated since 0.33.0, to be removed in 1.0. Each divides every frame by
    # the same per-pixel value before combining, which gives what dividing the
    # result does: a scale (scalar) or a flatfield (frame, image), which the
    # Flatfield section applies to any image. Still honoured until then.
    normalize_method: str = Field("none", deprecated=True)
    normalize_frame: int | None = Field(None, deprecated=True)
    normalize_scalar: float | None = Field(None, deprecated=True)
    normalize_image: str | None = Field(None, deprecated=True)
    range_start: int | None = None
    range_end: int | None = None
    # Mode "frames" only: use every Nth frame of the range, and write one image
    # per `group_size` of those (omitted: one image of all of them).
    frame_step: int = 1
    group_size: int | None = None
    output_path: str | None = None
    format: str = "hdf5"
    apply_mask: bool = True
    geometry: ImageGeometryResponse | None = None
    distance_mm: float | None = None
    pixel_size_um: float | None = None
    energy_ev: float | None = None
    center_x_px: float | None = None
    center_y_px: float | None = None


class SeriesSumStartResponse(_StrictModel):
    job_id: str
    status: str


class SeriesSumCancelRequest(_StrictModel):
    job_id: str


class SeriesSumCancelResponse(_StrictModel):
    job_id: str
    status: str
    accepted: bool


class DataExportStartRequest(_StrictModel):
    file: str
    dataset: str = ""
    format: str = "tiff"
    output_dir: str | None = None
    output_prefix: str | None = None
    frame_mode: str = "all"
    frame_start: int | None = None
    frame_end: int | None = None
    threshold_mode: str = "current"
    threshold_index: int | None = None
    overwrite: bool = False
    # Fill pixels from their neighbours instead of writing -1/-2: "defects"
    # (gaps and defective pixels) or "saturated" (those and saturated ones).
    inpaint: Literal["off", "defects", "saturated"] = "off"
    # Pixels around each flagged one to fill as well (0-5).
    inpaint_margin: int = Field(0, ge=0, le=5)
    # How: interpolated from the neighbours, interpolated along the edges that
    # cross a gap ("edges"), the nearer neighbour's value ("nearest"), or every
    # pixel set to inpaint_value ("fixed").
    inpaint_method: Literal["interpolate", "edges", "nearest", "fixed"] = "interpolate"
    inpaint_value: float = Field(0.0, allow_inf_nan=False)
    # Poisson noise on the filled pixels, so they are as noisy as measured
    # ones; invented, and stated in each file's header.
    inpaint_noise: bool = False
    # Divide every frame by this flat (an image file) first; the scale says
    # whether the result stays in counts or becomes transmission (0 to 1).
    flatfield: str = Field("", max_length=4096)
    flatfield_scale: Literal["counts", "transmission"] = "counts"
    # "auto": signed 32-bit (float32 for a flatfielded TIFF), gaps -1 and bad
    # pixels -2. "uint16"/"uint32" (TIFF only) for software that needs them:
    # those pixels become the type's highest value, counts that do not fit
    # are clipped one below it.
    data_type: Literal["auto", "uint16", "uint32"] = "auto"
    # What the viewer's Sum shows: each window of `combine_count` frames written
    # as one image, its sum or mean. 1 writes the frames themselves.
    combine_count: int = Field(1, ge=1, le=1000)
    combine_op: Literal["sum", "mean"] = "sum"


class DataExportStartResponse(_StrictModel):
    job_id: str
    status: str


class DataExportFrameResponse(_StrictModel):
    path: str
    # Pixels clipped to fit the data type asked for.
    clipped: int = 0


class DataExportCancelRequest(_StrictModel):
    job_id: str


class DataExportCancelResponse(_StrictModel):
    job_id: str
    status: str
    accepted: bool


class ImageHeaderResponse(_StrictModel):
    header: str


class ImageGeometryPanelResponse(_StrictModel):
    name: str
    origin_mm: list[float] = Field(default_factory=list)
    fast_axis: list[float] = Field(default_factory=list)
    slow_axis: list[float] = Field(default_factory=list)
    pixel_size_mm: list[float] = Field(default_factory=list)
    image_size_px: list[int] = Field(default_factory=list)
    raw_offset_px: list[float] = Field(default_factory=list)


class ImageGeometryResponse(_StrictModel):
    mode: Literal["planar", "geometry"] = "planar"
    detector: str = ""
    source: str = ""
    panels: list[ImageGeometryPanelResponse] = Field(default_factory=list)
    # The pose the Detector Geometry fields are measured against, when the
    # panels say it: for a detector on a 2θ arm, the file's own beam centre and
    # distance are its 2θ = 0 values, not where the beam meets it. Without
    # these the interface takes the beam's hit as the reference, and the file's
    # own values would then shift the detector by the arm's offset.
    reference_center_x_px: float | None = None
    reference_center_y_px: float | None = None
    reference_distance_mm: float | None = None
    # The direction a change of distance moves the detector: along the arm.
    distance_axis: list[float] | None = None
    # The detector's 2θ arm as the file's chain states it: the angle (degrees)
    # and the axis it turns about, through the sample. A manual 2θ turns the
    # detector about this axis by the difference.
    two_theta_deg: float | None = None
    two_theta_axis: list[float] | None = None


class SimplonModeResponse(StatusResponse):
    mode: str


class SimplonProbeResponse(_StrictModel):
    """Result of a SIMPLON connection test — a diagnosis, not a transport error."""

    status: Literal["ok", "error"]
    code: str
    url: str = ""
    api_version: str = ""
    # Set only when api_version differs from what the caller asked for, i.e. the
    # configured version was absent and a known alternative answered.
    requested_version: str = ""
    message: str = ""
    detector: str = ""
    serial: str = ""
    port: int | None = None
    http_status: int | None = None
    timeout_s: float | None = None


class RemoteFrameIngestResponse(StatusResponse):
    source_id: str
    seq: int


class RemoteMetaResponse(_StrictModel):
    source_id: str
    seq: int
    updated_at: float | None = None
    display_name: str = ""
    series_number: int | None = None
    image_number: int | None = None
    image_datetime: str = ""
    resolution: dict[str, Any] = Field(default_factory=dict)
    peak_sets: list[dict[str, Any]] = Field(default_factory=list)
    extra: dict[str, Any] = Field(default_factory=dict)


class RemoteMetaConflictResponse(_StrictModel):
    detail: str
    current_seq: int


class JungfraujochPreviewStartRequest(_StrictModel):
    endpoint: str
    source_id: str = "jungfraujoch"
    topic: str = ""
    channel: str = ""


class JungfraujochPreviewControlResponse(StatusResponse):
    running: bool
    source_id: str


class JungfraujochProbeResponse(_StrictModel):
    """Reachability check for a preview endpoint — TCP only, not a protocol check."""

    status: Literal["ok", "error"]
    code: str
    endpoint: str = ""
    host: str = ""
    port: int | None = None
    message: str = ""
    timeout_s: float | None = None


class JungfraujochPreviewStatusResponse(_StrictModel):
    running: bool
    endpoint: str = ""
    source_id: str = "jungfraujoch"
    topic: str = ""
    channel: str = ""
    started_at: float | None = None
    last_message_at: float | None = None
    last_frame_at: float | None = None
    last_frame_seq: int = 0
    ingested_frames: int = 0
    series_number: int | None = None
    image_number: int | None = None
    display_name: str = ""
    last_error: str = ""


class FilesListResponse(_StrictModel):
    files: list[str]
    # True when the scan hit its entry or time budget and stopped early, so the
    # list is "what fitted", not "what is there". See data.max_scan_entries.
    truncated: bool = False


class SeriesInfoResponse(_StrictModel):
    files: list[str]
    index: int
    series: bool


class FoldersListResponse(_StrictModel):
    folders: list[str]
    truncated: bool = False


class PathSelectionResponse(_StrictModel):
    path: str


class BrowseFileItem(_StrictModel):
    name: str
    path: str
    ext: str
    mtime: float
    sizeBytes: int = 0
    isSeriesLead: bool = False
    seriesCount: int = 1


class BrowseResponse(_StrictModel):
    folders: list[str]
    files: list[str]
    fileItems: list[BrowseFileItem] = Field(default_factory=list)
    currentPath: str
    parentPath: str = ""
    root: str
    canGoUp: bool
    allowAbsolutePaths: bool
    requestedPathMissing: bool = False
    # True when this directory holds more entries than one listing may visit.
    truncated: bool = False


class AutoloadLatestResponse(_StrictModel):
    file: str
    ext: str
    mtime: float
    absolute: bool
    truncated: bool = False


class UploadResponse(_StrictModel):
    filename: str
    path: str


class UploadExistingResponse(_StrictModel):
    # The path to open, or None when the file has to be uploaded.
    path: str | None = None


class HDF5DatasetEntry(_StrictModel):
    path: str
    shape: list[int] = Field(default_factory=list)
    dtype: str
    ndim: int
    size: int | None = None
    chunks: Any | None = None
    maxshape: Any | None = None
    image: bool | None = None
    # "data" for the pictures a file is opened for, "calibration" for the
    # detector's flatfield, masks and tables; set on image datasets only.
    kind: Literal["data", "calibration"] | None = None
    linked_stack: bool | None = None
    members: list[str] | None = None


class HDF5DatasetsResponse(_StrictModel):
    datasets: list[HDF5DatasetEntry]


class HDF5TreeChild(_StrictModel):
    name: str
    path: str
    type: str
    hasChildren: bool | None = None
    shape: list[int] | None = None
    dtype: str | None = None
    link: str | None = None
    target: str | None = None
    # A one-element dataset's value and `units` attribute, so the listing can
    # show `NXmx` or `12.4 keV` without a request per row.
    value: str | int | float | bool | None = None
    units: str | None = None


class HDF5TreeResponse(_StrictModel):
    path: str
    children: list[HDF5TreeChild]
    # `children` is capped, so a group past the cap reports its real size here
    # and the inspector says the listing is partial instead of implying it is all.
    childCount: int | None = None
    truncated: bool | None = None


class HDF5AttrItem(_StrictModel):
    name: str
    value: Any


class HDF5NodeResponse(_StrictModel):
    path: str
    type: str
    attrs: list[HDF5AttrItem] = Field(default_factory=list)
    shape: list[int] | None = None
    dtype: str | None = None
    preview: Any | None = None


class HDF5ArrayStats(_StrictModel):
    count: int
    # NaN and infinities: counted here, left out of min, max and mean.
    non_finite: int
    min: int | float | None = None
    max: int | float | None = None
    mean: float | None = None


class HDF5ArrayOutline(_StrictModel):
    # Each point covers `step` consecutive values: their lowest and highest.
    step: int
    low: list[int | float | None]
    high: list[int | float | None]


class HDF5ValueResponse(_StrictModel):
    path: str
    type: str
    shape: list[int]
    dtype: str
    preview: Any | None = None
    preview_shape: list[int] | None = None
    truncated: bool
    slice: dict[str, Any] | None = None
    # Numeric datasets up to 2,000,000 values; `outline` for 1D ones only.
    stats: HDF5ArrayStats | None = None
    outline: HDF5ArrayOutline | None = None


class HDF5SearchResponse(_StrictModel):
    matches: list[HDF5TreeChild]


class FrameMetadataResponse(_StrictModel):
    path: str
    shape: list[int]
    dtype: str
    ndim: int
    chunks: Any | None = None
    maxshape: Any | None = None
    linked_stack: bool
    threshold_energies: list[float | None] | None = None
    # True when a writer still holds the file, so `shape` is the count so far
    # rather than the count. A client watching an acquisition asks again; one
    # looking at a finished file does not need to.
    writer_present: bool = False


class DetectorConfigRequest(_StrictModel):
    """Write one SIMPLON parameter (beta detector control)."""

    url: str
    version: str = "1.8.0"
    subsystem: str
    key: str
    value: bool | int | float | str


class PixelMaskDetectorCopyResponse(_StrictModel):
    """A detector's pixel mask, saved as a file to open (beta pixel masks)."""

    # The HDF5 file, relative to the data root.
    path: str
    masked: int


class PixelMaskDetectorWriteResponse(_StrictModel):
    """What sending a pixel mask to a detector did (beta pixel masks)."""

    # The key the mask went to: `pixel_mask`, or `threshold/1/pixel_mask` on a
    # detector that answers only that.
    key: str
    masked: int
    previous_masked: int
    # The detector's mask before, saved in the data root.
    backup: str
    # Read back after the write, it equals what was sent.
    verified: bool


class DetectorSeriesFetchRequest(_StrictModel):
    """Copy one series' files from the detector to open them (beta detector control)."""

    url: str
    version: str = "1.8.0"
    # The series' file name stem: the name pattern with $id replaced.
    prefix: str


class DetectorCommandRequest(_StrictModel):
    """Send one SIMPLON command (beta detector control)."""

    url: str
    version: str = "1.8.0"
    subsystem: str
    command: str
    value: bool | int | float | str | None = None


class KnownDetector(_StrictModel):
    """One detector this ALBIS server has talked to."""

    address: str
    name: str = ""
    model: str = ""
    serial: str = ""
    kept: bool = False
    lastUsed: int = 0


class KnownDetectorsResponse(_StrictModel):
    detectors: list[KnownDetector]


class KnownDetectorSeenRequest(_StrictModel):
    """A detector answered at `address` (a Connect, a Test, a started monitor)."""

    address: str = Field(..., min_length=1, max_length=512)
    model: str = Field("", max_length=512)
    serial: str = Field("", max_length=512)


class KnownDetectorUpdateRequest(_StrictModel):
    """Rename a known detector or change whether it is kept; omitted fields stay."""

    address: str = Field(..., min_length=1, max_length=512)
    name: str | None = Field(None, max_length=512)
    kept: bool | None = None


class KnownDetectorImportRequest(_StrictModel):
    """A list kept elsewhere before (a browser's), merged in once."""

    detectors: list[dict[str, Any]] = Field(default_factory=list, max_length=500)


class QuitRequest(_StrictModel):
    """Stop ALBIS. Without `force`, refused (409) while a job of the backend's
    own -- a series sum writing its output -- is still running."""

    force: bool = False


class QuitResponse(_StrictModel):
    status: Literal["stopping"]


class UpdateHandoffResponse(QuitResponse):
    # The download that was shown, so the stopped page can say where it is.
    path: str


# ---- XDS processing results (services/xds_run.py) ----------------------------


class XdsGeometryResponse(_StrictModel):
    # The file it came from, and whether XDS refined it ("refined") or it is
    # the starting value XDS.INP gave ("starting").
    file: str
    kind: Literal["refined", "starting"]
    # XDS's own numbers, as in its files: pixels counted from 1.
    orgx: float
    orgy: float
    distance_mm: float
    wavelength_a: float | None = None
    nx: int
    ny: int
    qx: float
    qy: float
    # Where the beam meets the detector, in ALBIS's pixels (from 0).
    center_x_px: float | None = None
    center_y_px: float | None = None


class XdsDataResponse(_StrictModel):
    template: str = ""
    data_range: list[int] | None = None
    oscillation_range: float | None = None
    friedels_law: str | None = None
    # XDS's REFLECTING_RANGE_E.S.D. and BEAM_DIVERGENCE_E.S.D. (degrees).
    reflecting_range_deg: float | None = None
    beam_divergence_deg: float | None = None


class XdsCrystalResponse(_StrictModel):
    space_group: int | None = None
    cell: list[float] | None = None
    isa: float | None = None
    wilson_b: float | None = None


class XdsShellResponse(_StrictModel):
    d_min: float | None = None
    d_max: float | None = None
    observed: float
    unique: float
    possible: float
    completeness: float
    r_observed: float
    r_expected: float
    compared: float
    i_sigma: float
    r_meas: float
    cc_half: float
    cc_half_significant: bool = False
    anomalous_corr: float | None = None
    anomalous_significant: bool | None = None
    sig_ano: float | None = None
    n_ano: float | None = None


class XdsStatisticsResponse(_StrictModel):
    shells: list[XdsShellResponse] = Field(default_factory=list)
    total: XdsShellResponse | None = None


class XdsLatticeResponse(_StrictModel):
    character: int
    lattice: str
    quality: float
    cell: list[float]
    plausible: bool


class XdsIndexingResponse(_StrictModel):
    indexed: int | None = None
    spots: int | None = None
    lattices: list[XdsLatticeResponse] = Field(default_factory=list)


class XdsSeriesResponse(_StrictModel):
    # scale, nstrong, novl, nrej, sigmab, sigmar, nbkg, newald, ier (images
    # INTEGRATE could not read), spot_sd_px, spindle_sd_deg, mosaicity_deg,
    # distance_mm, beam_x_px, beam_y_px (per block, as steps),
    # colspot_nstrong, init_background.
    key: str
    source: str
    # XDS's image numbers, counted from 1.
    images: list[int]
    values: list[float]


class XdsFileNoteResponse(_StrictModel):
    file: str
    message: str = ""
    text: str = ""


class XdsReflectionCountResponse(_StrictModel):
    file: str
    count: int


class XdsRunResponse(_StrictModel):
    folder: str
    files: list[str]
    missing: list[str]
    problems: list[XdsFileNoteResponse] = Field(default_factory=list)
    geometry: XdsGeometryResponse | None = None
    data: XdsDataResponse
    crystal: XdsCrystalResponse
    statistics: XdsStatisticsResponse | None = None
    indexing: XdsIndexingResponse | None = None
    per_image: list[XdsSeriesResponse] = Field(default_factory=list)
    reflections: XdsReflectionCountResponse | None = None
    warnings: list[XdsFileNoteResponse] = Field(default_factory=list)


class XdsReflectionsResponse(_StrictModel):
    # ALBIS frames (from 0) asked for, inclusive, and how many reflections
    # are centred on them; `truncated` when more than the lists hold.
    first: int
    last: int
    total: int
    truncated: bool
    h: list[int]
    k: list[int]
    l: list[int]  # noqa: E741 - the Miller index
    # Position in ALBIS's pixels (from 0) and along the rotation, where frame
    # i covers [i, i+1).
    x: list[float | None]
    y: list[float | None]
    z: list[float | None]
    intensity: list[float | None]
    sigma: list[float | None]
    i_sigma: list[float | None]
    d: list[float | None]
    peak: list[float | None] | None = None
    corr: list[float | None] | None = None
    # How wide each reflection is along the rotation: one standard deviation,
    # in frames (XDS's reflecting range over the Lorentz factor). Null without
    # a REFLECTING_RANGE_E.S.D. in the header.
    width: list[float | None] | None = None
