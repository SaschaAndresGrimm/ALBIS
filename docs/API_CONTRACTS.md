# ALBIS API Contracts

This document describes the HTTP contract for ALBIS clients and integrations: the
endpoints, their payloads and their headers.

How stable that contract is — which parts a version number promises not to break,
and how anything covered is deprecated before it is removed — is
[Compatibility Policy](COMPATIBILITY.md). Read that one before building against this one.

Related docs: [Compatibility Policy](COMPATIBILITY.md) · [Developer Guide](DEVELOPER_GUIDE.md) · [Architecture](ARCHITECTURE.md) · [Code Map](CODE_MAP.md)

OpenAPI source of truth:

- `GET /openapi.json`

Code source of truth:

- `backend/api_models.py`
- `backend/routes/*.py`

## Contract Principles

- Request bodies use strict Pydantic models (`extra = "forbid"`), so unknown JSON fields are rejected with `422`.
- JSON responses use explicit response models for typed schema generation.
- Binary endpoints explicitly document:
  - media type (`application/octet-stream`),
  - payload format (`string` with `binary` format in OpenAPI),
  - response headers required for decoding.
- `204 No Content` is used when "no current payload" is a valid non-error outcome.

## Binary Endpoints

### Frame and image payloads

- `GET /api/frame`
- `GET /api/mask`
- `GET /api/image`
- `GET /api/simplon/monitor`
- `GET /api/simplon/mask`
- `GET /api/remote/v1/latest`

Common headers:

- `X-Dtype`: NumPy dtype string used to decode raw bytes.
- `X-Shape`: comma-separated dimensions.
- `X-Frame`: frame index (where applicable).

Endpoint-specific headers are documented in OpenAPI for each route:

- `X-Mask-Path` for HDF5 pixel-mask source: the dataset path, or `file:path` when
  `GET /api/mask` took the mask from another file of the same collection (a data file
  opened on its own, whose `.nxs`, `_master.h5` or `_meta.h5` holds it).
- `X-Simplon-*` for SIMPLON metadata.
- `X-Remote-*` for remote stream metadata and sequence control.
- `X-Frame-Count` and `X-Frame-Op` for `GET /api/frame` and `GET /api/image` with
  `count` above 1.
- `X-Scan-Truncated` for a directory scan that stopped at its budget (see Directory Scans).

### Several frames as one

`GET /api/frame` takes `count` (1 to 1000, default 1) and `op` (`sum`, the
default, or `mean`). With `count` above 1 the payload is frames `index` to
`index + count - 1` combined into one frame; at the end of the series the
window holds the frames left, and `X-Frame-Count` says how many it holds.
`X-Frame` stays the first frame's index.

- A sum of integer frames comes in the smallest integer type that holds it, at
  least the source's width (ten `uint32` frames usually stay `<u4`).
- A pixel that holds the type's maximum (gap, defective) in any of the frames
  is not added: it holds the result type's maximum in a sum, NaN in a mean.
- A pixel with a negative value in signed data (a PILATUS CBF marks gaps -1 and
  defective pixels -2) in any of the frames is not added either: it holds the most
  negative value it had, so -2 wins over -1.
- A mean is `<f4`. A 2D dataset ignores `count`.
- A `count` outside 1-1000 or another `op` is a 422; an `index` past the last
  frame is a 416, as without `count`.

`GET /api/image` takes the same `count` and `op` for a series of one file per
frame (TIFF, CBF, CBF.GZ, EDF): `file` and the next files of its numbered
series, in the order `GET /api/series` lists them, combined the same way, with
the first file's `X-Image-*` headers. Symbolic links in the series are skipped,
as the listing skips them. A file that belongs to no series, and a MYTHEN
acquisition, ignore `count`.

### Transfer encoding

Frames are raw pixel bytes, so a single large frame runs to tens of megabytes.
These responses honor `Accept-Encoding` for remote clients, serving **zstd** when
the client offers it and **gzip** otherwise (see `server.compression` in
`albis.config.schema.json`; loopback clients are not compressed, since the transfer
was already local).

This is transport-level only and changes nothing about the payload contract:

- The decoded bytes are identical to the uncompressed response.
- `X-Dtype`, `X-Shape`, `X-Frame` and the endpoint-specific headers are unaffected.
- `Vary: Accept-Encoding` is set, so intermediate caches key on the encoding.
- Clients sending `Accept-Encoding: identity` receive uncompressed bytes.
- A client that accepts neither codec receives uncompressed bytes.

Standard content negotiation applies, so a client is never sent an encoding it did
not advertise. Browsers decode transparently, including for
`response.arrayBuffer()`, and HTTP libraries with automatic content decoding
(`requests`, `httpx`, `curl --compressed`) need no changes either.

`GET /api/health` reports `compression_encodings`: the encodings the running build
can produce, best first. zstd needs an optional native extension, so a build
without it reports `["gzip"]`.

### CSV export

- `GET /api/hdf5/csv`

Response:

- `text/csv`
- `Content-Disposition` attachment header

## Live Series

`GET /api/metadata` reports `writer_present`: `true` when a writer still holds
the file, which is how a client knows whether asking again is worthwhile.

- A series being written **grows**, so `shape[0]` is the count so far, not the
  count. Re-read it while `writer_present` is `true`.
- A finished file reports `false`, and its frame count will not change. There is
  nothing to poll.
- The flag comes from needing SWMR to open the file at all, so it costs no extra
  work. It says nothing about *who* is writing.

The interface uses exactly this: it re-reads the count about once a second while
the flag is set, updates the frame slider, and stops when the writer lets go.

## Converting Frames

`POST /api/export/data/start` takes `combine_count` (1 to 1000, default 1) and
`combine_op` (`sum` or `mean`), the viewer's Sum. Above 1, each image written is a
window of frames combined as `GET /api/frame?count=` combines them: with
`frame_mode: "current"`, the window from `frame_start` (to the end of the series at
most), and with `all` or `range`, consecutive windows inside the frames chosen, the
last one holding the frames left. A file series is combined file by file. File names
carry `_sum10` (`_mean10`) after the prefix, named after each window's first frame,
and the header states `Combined: sum of 10 frames 121-130` without the per-exposure
fields and without the count cutoff, which a sum exceeds without being saturated.

## Combining Frames

`POST /api/analysis/series-sum/start` starts a background job that combines
frames of the open series; `GET /api/analysis/series-sum/status?job_id=` reports
its progress and, when done, the files it wrote.

- `mode: "frames"` takes the choice in two parts, as the interface does: which
  frames (`range_start`/`range_end`, 1-based and inclusive, both optional, and
  `frame_step`, every Nth of them, default `1`), and how many images
  (`group_size` frames each, or one image of all of them when it is omitted).
- The older modes `all`, `chunks` (alias `step`), `nth` and `range` keep their
  meaning; each is one setting of `frames`.
- **Deprecated:** `normalize_method`, `normalize_frame`, `normalize_scalar` and
  `normalize_image`. Each divides every frame by the same per-pixel value before
  combining, which equals dividing the result: apply a flatfield to it instead.
  They keep working, log a warning, and may be removed in 1.0.0.

## Dataset List

`GET /api/datasets?file=` lists the datasets of an HDF5 file with a 2D to 4D
numeric array. Each entry has `image`, true when the array can be drawn: no
empty dimension, and a 2D array at least 4 pixels on each side, so an empty or
N x 2 lookup table such as the count-rate correction table is `image: false`.

An `image: true` entry also has `kind`: `data` for the pictures a file is
opened for, `calibration` for the detector's own flatfield, pixel masks and
tables (anything named `flatfield`, `pixel_mask`, `bad_pixel_mask`,
`pixel_mask_applied` or `countrate_correction_table`, or under `detectorSpecific`
or a `threshold_N_channel` group). A client should offer `data` first, may list
`calibration` apart from it, and should not select one on the user's behalf.
The one mask ALBIS writes (Pixel Mask > Save as HDF5) is `data` when it is the
file's only picture. `kind` is absent on entries that are not images; a client
that does not know it can treat every image as `data`, as before.

## Directory Scans

`GET /api/files`, `GET /api/folders`, `GET /api/browse` and
`GET /api/autoload/latest` walk a directory, and a walk is bounded by
`data.max_scan_entries` and `data.max_scan_seconds` (see the Power User Guide).
A scan that reaches either budget stops early, and every one of these endpoints
reports that rather than presenting a partial answer as a complete one:

- `truncated: true` in the JSON body of all four. `GET /api/browse` lists one
  directory rather than a tree, so only the entry budget applies to it — but a
  single detector data folder holding a hundred thousand frames is exactly the case
  it applies to.
- `X-Scan-Truncated: 1` on `GET /api/autoload/latest`, on the `200` and on the
  `204` alike — a bodyless response still has to be able to say "there is no
  newest file *because the walk ran out*", which is not the same answer as "this
  folder is empty". The header is absent when the scan completed.

Clients that poll should treat truncation as a standing condition to surface, not
an error: the newest file may be one the walk never reached.

`GET /api/hdf5/tree` bounds a single group the same way and reports it the same
way: `truncated: true` alongside `childCount`, the group's real number of
children, when the listing stopped at the cap. A filewriter told to write one
companion file per frame can put millions of external links in one group, and
modelling all of them is what a bounded listing exists to avoid.

A dataset row in `GET /api/hdf5/tree` and `GET /api/hdf5/search` carries
`value`, and `units` from its `units` attribute, when the dataset holds one
number or one string (shape `()` or `(1,)`); text is cut at 200 characters.
Datasets whose bytes live in another file (external raw storage, virtual
datasets) are left without a value, since a listing does not apply the
storage confinement. `dtype` in these rows, and in `GET /api/hdf5/node` and
`GET /api/hdf5/value`, is `string` for HDF5 text, which h5py reports as
`object`.

`GET /api/hdf5/value` adds `stats` (`count`, `non_finite`, and `min`, `max`
and `mean` over the finite values) for a numeric dataset of at most 2,000,000
values, and for a 1D one `outline`: `low` and `high`, the lowest and highest
value of each run of `step` consecutive values, at most 400 points. Both are
`null` for text, compounds, scalars, larger datasets, and when the read
fails; the rest of the response does not depend on them.

## Error Details

`detail` on an error response is usually a sentence, but some endpoints answer
with an object instead. Those always carry `code` — a stable, machine-readable
classification — and `message`, a human-readable English sentence for a client
that does not recognise the code. `GET /api/datasets` uses this for a master
file whose linked data files cannot be read (`master_data_missing`,
`master_data_unreadable`), and the SIMPLON endpoints for a connection that
failed (`refused`, `timeout`, `unreachable`). A client should switch on `code`
and fall back to `message`, never parse the sentence.

## Updating

`GET /api/update-check` names the release asset for this install and what
the interface may offer: `download_supported`, `apply_supported`,
`reveal_supported` and `handoff_supported`. The last is true when the
install cannot be updated while ALBIS runs (`install_kind` `macos_app` or
`windows_portable`) and this server, on the user's own computer, can stop
itself.

- `POST /api/update-download/open-and-quit` (body `QuitRequest`: `force`,
  default false): shows the verified download, then stops ALBIS as
  `POST /api/quit` does, answering first with `{"status": "stopping",
  "path": "<download>"}`. On macOS the disk image is opened (mounted, not
  run); otherwise the file is selected in the file manager.
  - `403` when the install does not need it or the server cannot be stopped
    from here, `404` without a verified download,
  - `409` with `{"code": "busy", "busy": [...]}` while the backend's own work
    runs and `force` is false; nothing is shown in that case,
  - `502` when the download could not be shown; ALBIS keeps running, and
    `detail` says where the file is.

## Remote Stream Semantics

- `POST /api/remote/v1/frame`: ingest a frame and metadata.
- `GET /api/remote/v1/latest`:
  - returns `200` with raw bytes when a frame is available,
  - returns `204` when no frame is available or no newer frame exists for `after_seq`.
- `GET /api/remote/v1/meta`:
  - returns `200` with `RemoteMetaResponse`,
  - returns `204` when no frame exists for source,
  - returns `409` with `RemoteMetaConflictResponse` when requested `seq` is no longer current.

## Handoff Semantics

- `POST /api/handoff/v1/jobs`: ingest one handoff manifest path and enqueue a typed job payload.
  - `manifest_path` is resolved under the same path policy as every other
    file-reading endpoint: an absolute path needs `data.allow_abs_paths`
    (`400` when it is off, as the Docker image ships it), and a relative one is
    taken as relative to `data.root` and must stay inside it.
  - returns `404` when the manifest does not exist or is not a file, and `400`
    when it is not a `.json` file.
- `GET /api/handoff/v1/jobs/latest`:
  - returns `200` with `HandoffJobResponse` when a newer job than `after_id` exists,
  - returns `204` when no newer handoff job exists.
- Queue behavior:
  - bounded in-memory queue (max 1024 jobs),
  - oldest entries are evicted when full,
  - job IDs remain monotonic.

## JUNGFRAUJOCH Preview Bridge

- `POST /api/jfjoch/preview/start`: start or reconfigure backend ZeroMQ preview subscription.
- `POST /api/jfjoch/preview/stop`: stop active subscription worker.
- `GET /api/jfjoch/preview/status`: return current worker state and latest ingest counters.
- Preview frames are exposed through existing Remote Stream endpoints under configured `source_id`.

## SIMPLON Diagnostics

- `GET /api/simplon/probe`: test whether a SIMPLON monitor API answers at an address.
- A dead or misconfigured detector is a **successful** probe: the route returns `200` with
  `status: "error"` plus a classified `code`. Only an unusable address returns `400`.
- `code` vocabulary: `ok`, `dns`, `refused`, `timeout`, `api_missing`, `http_error`, `unreachable`.
  Accompanying fields carry the specifics: `port` (refused), `http_status`, `api_version`, `timeout_s`.
- On success the payload also reports `detector` and `serial`, so a client can confirm the address
  points at the intended instrument.
- When the configured API version is absent but a known one answers, `code` is `ok_other_version`,
  `api_version` holds the version that worked and `requested_version` the one asked for.
- `502` responses from `/api/simplon/monitor`, `/api/simplon/mask`, and `/api/simplon/mode` carry the
  same classification as an object detail — `{"detail": {"summary", "code", ...}}` — so clients can
  localize the reason instead of showing a generic transport error.
- `url` accepts a bare hostname or IP; `http://` and port 80 are assumed when omitted, and a pasted
  `/monitor/api/<version>` path is normalized away.

## Detector Control (beta)

Not a contract: these endpoints exist for the beta Detector tab, a quick-test
tool, and may change or go away in any release (see
[Compatibility Policy](COMPATIBILITY.md#not-covered)). They answer `404` unless
`ui.detector_control` is on, and writes and commands pass the same cross-site
guard as the rest of the API.

- `GET /api/detector/describe`, `GET /api/detector/status`
- `PUT /api/detector/config`, `POST /api/detector/command`
- `GET /api/detector/files`, `GET /api/detector/files/download`
- `POST /api/detector/series/fetch`: copy one series into `detector/<address>/` in the data
  root and return its master file's path, to open like any file

## Pixel Masks (beta)

Not a contract either: these endpoints exist for the beta Data → Pixel Mask
section and may change or go away in any release. They answer `404` unless
`ui.pixel_mask` is on; the detector endpoints also need
`ui.detector_control`. A mask travels as raw little-endian uint32 in C order,
described by `X-Dtype` and `X-Shape`, with `X-Mask-Path` naming where it was
found; uploads are multipart, a `meta` JSON field beside the `pixels`.

- `GET /api/pixel-mask/file?file=&threshold=`: the mask in an HDF5 file or a TIFF; in a file
  with one mask per energy threshold, that of `threshold` (0-based), else the first
- `POST /api/pixel-mask/encode`: the uploaded mask as an `h5` or `tiff` file to download
- `GET /api/pixel-mask/detector?url=&version=`: the detector's mask over SIMPLON
- `POST /api/pixel-mask/detector/copy`: save it as an HDF5 file in `masks/` in the data root,
  answering its `path` there and how many pixels it masks, to open like any data
- `POST /api/pixel-mask/detector`: replace it, refused while the detector is busy or for a
  mask of another size; the previous one is kept in `masks/backups/` in the data root, and
  the answer says whether the detector read back what was sent

## XDS Results

Read only, for Analysis → XDS Results. `path` names the folder XDS wrote its
files to, or any file in it, relative to the data root (or absolute where
`data.allow_abs_paths` allows), and goes through the same path policy as every
other endpoint.

- `GET /api/xds/run?path=`: the run's summary (`XdsRunResponse`): which of its files are
  there (`files`) and which are worth asking for when absent (`missing`); files that could
  not be read (`problems`); the geometry from the most refined file there is (GXPARM.XDS,
  XPARM.XDS, XDS_ASCII.HKL, then XDS.INP, with `kind` `refined` or `starting`); the data
  set (`template` without the folder XDS ran in, `data_range`, and the header's
  `reflecting_range_deg` and `beam_divergence_deg`); `crystal` (space group,
  cell, ISa, Wilson B); `statistics` per resolution shell and in total from CORRECT.LP;
  `indexing` from IDXREF.LP; `per_image` series from INTEGRATE.LP, COLSPOT.LP and INIT.LP;
  the number of `reflections` in XDS_ASCII.HKL; and XDS's own `warnings`. `404` when the
  folder holds no XDS files.
- `GET /api/xds/reflections?path=&first=&last=`: the reflections of XDS_ASCII.HKL centred
  on ALBIS frames `first` to `last` (from 0, inclusive) as parallel lists: `h`, `k`, `l`,
  `x`, `y` (ALBIS pixels, the centre of the first pixel at 0), `z` (along the rotation:
  frame i covers [i, i+1)), `intensity`, `sigma`, `i_sigma`, `d` (Å, from the cell),
  `peak`, `corr`, and `width`: how far along the rotation the reflection reaches, one
  standard deviation in frames (the header's `REFLECTING_RANGE_E.S.D.` over each
  reflection's Lorentz factor, at most 30; null without that header line). At most 20,000, those nearest the middle of the range first; `total`
  counts them all and `truncated` says when the lists hold fewer. `400` when `last` comes
  before `first`, `404` without an XDS_ASCII.HKL, `422` for one that is merged or not
  readable.
- `GET /api/xds/find?path=&h=&k=&l=`: every observation of that hkl, as the file indexes it
  (symmetry mates are other reflections), in the same lists, with `first` and `last` the
  frames they span.
- Units and numbering: XDS counts pixels and images from 1, ALBIS from 0. Positions are
  converted (`x = XD − 1`, `y = YD − 1`); `per_image` keeps XDS's image numbers, as in its
  logs, and so does the summary's `geometry` (`orgx`, `orgy`), while its `center_x_px` and
  `center_y_px` are where the beam meets the detector in ALBIS's pixels.
- `GET /api/image/geometry` also takes one of these XDS files as `geometry_file`: one flat
  panel, with the beam along +z. `422` with the file's name when it cannot be read.

## JUNGFRAUJOCH Endpoint Diagnostics

- `GET /api/jfjoch/probe`: reachability check for a preview endpoint. `endpoint` accepts a bare
  `host:port` — `tcp://` is added — but a port is required, since JUNGFRAUJOCH has no default.
- **TCP reachability only.** A successful probe means the host resolves and the port accepts
  connections; it cannot confirm the peer is a JUNGFRAUJOCH publisher. Use
  `GET /api/jfjoch/preview/status` for whether frames actually arrive.
- `code` vocabulary: `ok`, `not_probed` (path transports such as `ipc://`), `dns`, `refused`,
  `timeout`, `unreachable`. An unusable endpoint returns `400` with wording that says what to enter.
- `POST /api/jfjoch/preview/start` validates the endpoint the same way, so a missing port now fails
  with an actionable `400` instead of an opaque ZeroMQ error later.

## Client Guidance

- Prefer schema-driven clients from `/openapi.json` for JSON endpoints.
- For binary endpoints, always decode payloads using `X-Dtype` + `X-Shape` rather than assumptions.
- Handle `204` as a normal polling outcome for stream-style endpoints, and read
  `X-Scan-Truncated` on it rather than assuming an empty directory.
- Treat `409` on `/api/remote/v1/meta` as a retry signal with current sequence from response body.
