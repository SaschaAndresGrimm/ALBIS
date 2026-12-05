# Power User Guide

For running the ALBIS server yourself: from source or in Docker, configured by
file, environment or command line, reached from other machines, and fed by
other programs through its APIs. For using the viewer, see the
[User Guide](USER_GUIDE.md).

## Run modes

- **Packaged app**: the installers and archives on the
  [Releases](https://github.com/SaschaAndresGrimm/ALBIS/releases) page bundle
  their own Python; nothing else is needed (see the [README](../README.md#install)).
- **From source**: needs **Python 3.13**.

  ```bash
  python -m venv .venv
  . .venv/bin/activate
  pip install -r backend/requirements.txt
  python albis_launcher.py
  ```

  The launcher starts the server and opens the browser. To run the backend
  alone, `python -m uvicorn backend.app:app`; it prints a startup URL (for
  example `http://127.0.0.1:51243`) to open yourself.
- **Docker**: see [Running via Docker](#running-via-docker).

By default `server.port` is `0`: ALBIS picks a free port on the first start and
reuses it on later starts while it is free. A stable port matters because the
browser keeps ALBIS's settings per address, port included — Open Recent, the
geometry override, the language and the panel layout would otherwise come back
empty after every restart. If another program holds the port, ALBIS takes a
free one and leaves that program alone.

## Configuration

A setting can come from three places. Later ones win:

1. the config file,
2. the environment,
3. the command line.

### Where the config file comes from

The file is `albis.config.json`. JSON allows no comments, so a commented
template is in `albis.config.example.jsonc`, and the schema is
`albis.config.schema.json`. ALBIS uses the first of:

1. `<cwd>/albis.config.json`
2. `<app-dir>/albis.config.json` (packaged app)
3. `<repo-root>/albis.config.json`
4. `~/.config/albis/config.json`

A packaged app that finds none writes the defaults to
`~/.config/albis/config.json`.

`ALBIS_CONFIG=/path/to/albis.json` (or `--config`) names the file outright. It
then replaces the search rather than joining it, so a named file that does not
exist yet is created where you asked for it — ALBIS never quietly reads a
different file than the one you named.

The file is checked strictly: an unknown section or key is rejected, values are
clamped where a range applies (the port, the UI limits), and missing keys take
their defaults. A file ALBIS cannot read — invalid JSON such as a trailing
comma, a file cut short by a crash while saving, or a key from a newer version
— does not stop it from starting. ALBIS starts on its defaults, leaves the file
untouched, and says so: a warning at startup, a note in **Settings** under the
file's path giving the reason, and a line in the backend log. Fix the file by
hand and restart, or press **Save** in **Settings**, which replaces the file
with the settings shown.

### Environment variables

Every key in the [Settings reference](#settings-reference) has a matching
variable, named `ALBIS_<SECTION>_<KEY>` in upper case. This is how a container
is configured. The most useful ones:

| Variable | Sets |
| --- | --- |
| `ALBIS_CONFIG` | which config file to read |
| `ALBIS_SERVER_HOST` | `server.host` — address to listen on |
| `ALBIS_SERVER_PORT` | `server.port` |
| `ALBIS_SERVER_ALLOWED_HOSTS` | `server.allowed_hosts` — comma-separated |
| `ALBIS_DATA_ROOT` | `data.root` |
| `ALBIS_DATA_ALLOW_ABS_PATHS` | `data.allow_abs_paths` |
| `ALBIS_LOGGING_LEVEL` | `logging.level` |
| `ALBIS_UI_LANGUAGE` | `ui.language` |

Values are strings and are coerced to the key's type: `false`, `0`, `no` and
`off` are false for a boolean key, and a list key takes a comma-separated value.
Setting a variable to an empty string still counts as a setting —
`ALBIS_DATA_ROOT=` means "use the default root", which is not the same as
leaving it unset.

A key the environment sets cannot be changed by saving the config file, so
**Settings** shows those fields as not editable and says which ones they are,
rather than accepting an edit the next start would ignore. `GET /api/settings`
reports them as `env_overrides`, and both logs name them at startup.

### Command line

```
albis [--config PATH] [--host ADDRESS] [--port PORT] [--allowed-hosts NAMES]
      [--data-root PATH] [--log-level LEVEL] [--language CODE] [--no-browser]
      [--version] [--help] [FILE]
```

Each flag sets the environment variable for the same key, so there is one
precedence order rather than two. `FILE` is an image or HDF5 file to open on
start, which is also how a double-clicked file reaches ALBIS (see
[Opening files from the desktop](#opening-files-from-the-desktop)). From source
the same flags apply:

```bash
python albis_launcher.py --port 9000 --data-root /data/experiments --no-browser
```

Arguments ALBIS does not recognise are logged and ignored rather than refused:
the operating system starts a desktop build with arguments of its own (macOS
sends `-psn_0_...`), and refusing to start over one of those would be worse.
Likewise a `FILE` that does not exist or is not a format ALBIS reads is logged,
and the viewer starts normally.

### Settings reference

#### `server`

- `host` (`string`, default `127.0.0.1`): Set to `"0.0.0.0"` to accept connections from other machines (see [Remote access and reverse proxies](#reverse-proxies-and-remote-access)).
- `port` (`integer`, default `0`, clamped `0..65535`): The one port for the server and the launcher. `0` reuses the last start's port if it is free, otherwise picks a free one.
- `reload` (`boolean`, default `false`): Reload the server when its source changes; source runs only, for development.
- `compression` (`auto|on|off`, default `auto`): Compress responses. `auto` compresses for every client except loopback; `on` always, which is what you want **behind a reverse proxy**, where every request comes from loopback; `off` never. See [Compression](#compression).
- `allowed_hosts` (`array of string`, default `[]`, also in **Settings -> Connection**): Extra `Host` names ALBIS answers to; `["*"]` turns the check off. See [Remote access and reverse proxies](#reverse-proxies-and-remote-access).

#### `launcher`

- `startup_timeout_sec` (`number`, default `10.0`, minimum `0.1`): How long the launcher waits for the server to start before warning.
- `startup_health_timeout_sec` (`number`, default `15.0`, minimum `0.1`): How long the launcher waits for `GET /api/health` to answer before reporting a failed start.
- `open_browser` (`boolean`, default `true`)
- `debug_macos_events` (`boolean`, default `false`): Verbose macOS Dock and app event traces in the launcher log.
- `idle_shutdown_min` (`integer`, default `15`, clamped `0..1440`): ALBIS stops itself once no ALBIS tab has been open for this many minutes, unless a series sum or a dataset conversion is still running; `0` keeps it running. Only a server the launcher started on loopback does this — a shared server, one bound to the network, and the Docker image never stop on their own. A tab counts as open while it holds its WebSocket to `/api/presence`, so a background tab, or one macOS App Nap has slowed, is never mistaken for a closed one. On macOS the app also leaves the Dock and the menu bar.

#### `data`

- `root` (`string`, default `""`): The data folder. Empty means the project root for source runs and `~/ALBIS-data` for the packaged app.
- `allow_abs_paths` (`boolean`, default `true`; `false` in the Docker image): Accept absolute paths, which can reach outside `root`; relative paths always stay inside it.
- `scan_cache_sec` (`number`, default `2.0`, minimum `0.0`): How long a directory scan is reused. This also throttles the live autoload poll, which asks for the newest file about once a second.
- `max_scan_depth` (`integer`, default `-1`, minimum `-1`): `-1` is unlimited. The two budgets below bound the cost of a scan, so depth stays unlimited rather than silently hiding deeper files.
- `max_scan_entries` (`integer`, default `200000`, minimum `0`): Directory entries one scan may visit. `0` is unlimited.
- `max_scan_seconds` (`number`, default `5.0`, minimum `0.0`): Wall-clock budget for one scan. `0` is unlimited.

  A scan that hits a budget stops and says so rather than presenting a partial listing as complete: the interface says the folder is too large to scan, and the API returns `truncated: true` (and `X-Scan-Truncated` on `GET /api/autoload/latest`). `GET /api/browse` lists one directory, so only the entry budget bounds it — which matters, because a detector folder is often flat, with a hundred thousand frames in one run. Raise the budgets if you would rather wait; a scan holds a worker thread while it runs.

- `max_upload_mb` (`integer`, default `0`, minimum `0`): Size limit for files dropped onto the page; `0` is unlimited.

#### `logging`

- `level` (`DEBUG|INFO|WARNING|ERROR|CRITICAL`, default `INFO`)
- `dir` (`string`, default `""`): Empty means `<data.root>/logs` for source runs and `~/.config/albis/logs` for the packaged app. See [Logging](#logging).

#### `ui`

- `auto_check_updates` (`boolean`, default `true`, also in **Settings -> Connection**): Ask GitHub once per interface start whether a newer release exists. This is the only network request ALBIS makes that you did not ask for; set `false` for offline or managed deployments. [Network Behaviour and Privacy](NETWORK_AND_PRIVACY.md) lists what the request contains.
- `allow_update_download` (`boolean`, default `true`, also in **Settings -> Connection**): Let the update dialog fetch the release file for this install and check it against the release's `SHA256SUMS.txt`, and on Linux its signature too. Nothing is fetched without a click or installed automatically, and a file that does not match is deleted. Set `false` where ALBIS should write no installer to disk; the dialog then offers the link only.
- `allow_update_apply` (`boolean`, default `false`, also in **Settings -> Connection**): Let the update dialog install a verified download and close ALBIS. Off by default, because an instrument workstation should not replace its viewer unasked. It only acts on a Linux AppImage (replaced in place, atomically) or the Windows installer (run silently); macOS, Docker and source checkouts keep offering the download. It refuses an unverified download, and refuses while a live watch, series sum or export is running. ALBIS closes and does not restart itself.
- `language` (`string`, default `en`, also in **Settings -> Viewer**): Interface language: `en`, `zh-CN`, `ja`, `fr`, `es`, `it`, `pt`, `rm`, `de`, `sv`, `da`, `mi`, `gsw`.
- `pixel_label_min_cell_px` (`integer`, default `18`, clamped `8..64`): How large a pixel must be on screen before its value is written in it.
- `pixel_label_max_labels` (`integer`, default `4000`, clamped `100..100000`): Most pixel values drawn at once.
- `pixel_label_format` (`auto|integer|scientific`, default `auto`)
- `pixel_label_show_during_drag` (`boolean`, default `false`)
- `cursor_readout` (`short|full|off`, default `short`, also in **Settings -> Viewer**): The box beside the mouse on the image. `short` shows the pixel's position, value and d, and over an XDS reflection its I/σ; `full` adds the reflection's hkl, its share of the frames in view and the frame it is centred on, as the status bar shows; `off` shows no box. The status bar shows all of it in every case.
- `frame_cache_mb` (`integer`, default `256`, clamped `0..4096`, also in **Settings -> Viewer**): Memory for recently viewed frames, so stepping back to one costs no transfer; `0` turns it off. It is a memory budget rather than a frame count because a frame is about 4 MB on an EIGER 1M and 18 MB on a 4M. HDF5 stacks only: frames are never cached while autoload or a watch runs (the file may still be growing), nor from live sources or multi-file series.
- `detector_control` (`boolean`, default `false`, beta): Shows the **Detector** tab, a quick-test tool for a DECTRIS detector over SIMPLON (see [Test a detector](USER_GUIDE.md#test-a-detector-beta)). It is not a control system. While off, `/api/detector/*` answers 404. Anyone who can open ALBIS can use it once it is on, so leave it off on a shared instance.
- `pixel_mask` (`boolean`, default `false`, beta, also in **Settings -> Tools**): Shows **Data → Pixel Mask**, to edit and save the mask in use, and, with `detector_control`, to open and replace a detector's mask (see [Pixel masks](USER_GUIDE.md#pixel-masks-beta)). A detector's mask is saved in `masks/` under `data.root`, and the one it replaces in `masks/backups/`. While off, `/api/pixel-mask/*` answers 404.
- `hidden_tools` (`array of strings`, default `[]`, also in **Settings -> Tools**): Analysis tools to leave out of the Analysis tab: any of `rings`, `peaks`, `xds`, `flatfield`, `inpainting`, `combine`, `minmax`. Unknown names are ignored. It lists the hidden tools rather than the shown ones, so a tool added in a later release appears unless someone hides it.
- `known_detectors_file` (`string`, default empty): Where the [known detectors](USER_GUIDE.md#known-detectors) are kept; empty means `~/.config/albis/known_detectors.json`. A relative path is taken from the config file's folder. Point several installations at one file, on a network drive say, to share a lab-wide list; each change re-reads the file first, so their changes add up.

The two beta keys and their endpoints may change in any release (see
[Compatibility Policy](COMPATIBILITY.md#not-covered)).

### Compression

Frames travel as raw pixel bytes: an EIGER 1M frame is 4.4 MB on the wire, a 4M
frame about 18 MB. Over a remote link that decides how responsive the viewer
feels; over loopback it costs nothing, which is why `auto` leaves local browsers
alone.

The codec follows the client's `Accept-Encoding`: **zstd** when offered,
**gzip** otherwise. On an EIGER 1M `uint32` frame zstd gives 2.3× in 18 ms,
gzip -1 2.1× in 47 ms. Clients need no changes: browsers and HTTP libraries
(`requests`, `httpx`, `curl --compressed`) decode either, and
`Accept-Encoding: identity` still gets raw bytes. Without the `zstandard`
package ALBIS serves gzip; `GET /api/health` reports `compression_encodings`.

## Reverse proxies and remote access

ALBIS has no authentication: it assumes the only person who can reach it is the
person sitting in front of it. Serving other machines needs `server.host`
`0.0.0.0` (**Settings → Connection → Allow external connections**), and then
anyone who can reach the port can use it. Treat it as a lab-network service.

What complicates even a local install is the browser: while ALBIS is running,
every page the user visits can send requests to it with the user's own local
access. Two checks close that off.

**Host header.** A page on `attacker.example` can point its own DNS at
`127.0.0.1`, at which point the browser treats it as same-origin with ALBIS. The
rebound request still names the attacker's domain in its `Host` header, so
ALBIS checks it:

- Bound to loopback (the desktop default): only `localhost` and loopback
  addresses are answered.
- Bound to `0.0.0.0`: any **IP address** is answered, plus this machine's own
  hostnames. Rebinding needs a *name* — only DNS can point one elsewhere — and a
  page still cannot read a cross-origin response fetched from an address.
- `server.allowed_hosts` adds names to either.

**If clients reach ALBIS under a name it cannot derive, add the name to
`server.allowed_hosts`**: a reverse proxy forwarding its own hostname to a
loopback bind, a LAN name from your own DNS, or a container reached by a
service alias. Behind a proxy, also set `compression` to `on`:

```jsonc
{
  "server": {
    "host": "127.0.0.1",
    "allowed_hosts": ["albis.lab"],
    "compression": "on"
  }
}
```

Both are also in **Settings -> Connection**. `allowed_hosts` takes effect when
you save; `compression` needs a restart, which the dialog marks. `localhost`
keeps working alongside. A refused request is logged and answers `403` naming
the setting, and a non-loopback bind logs at startup which names it answers to,
so you find out when you start ALBIS rather than when a colleague gets a `403`.
`["*"]` turns the check off; use it only where a proxy makes the name
unpredictable and you control who can reach the port.

**Cross-site requests.** CORS stops a page from *reading* a cross-origin
response, not from sending the request: `multipart/form-data` needs no
preflight, so any page could otherwise `POST /api/upload` a file into the data
directory. Requests that change state — and `/api/choose-file` and
`/api/choose-folder`, which put a native dialog on the user's screen — are
refused when the browser reports another site, via `Sec-Fetch-Site` or a
foreign `Origin`. Clients that are not browsers send neither header and are
unaffected; the [Remote Stream API](#remote-stream-api) exists to be called by
detector-side scripts, and a non-browser client can set any header it likes, so
requiring one would stop nobody.

Dropping a file onto the page uploads a copy into the data folder. In a browser
on the machine that runs ALBIS dropping is off, since **File → Open…** reads
the file where it is; read-only data mounts should likewise be opened, not
uploaded.

## Logging

Level and folder are `logging.level` and `logging.dir`, also in **Settings →
Logging**, where **Browse** opens the system's folder chooser (**Settings →
Data** has the same for the data root). ALBIS writes:

- `albis.log`: the backend log, including the browser's warnings and errors,
  forwarded through `/api/client-log`;
- `launcher.log`: rotated at about 1 MiB to `launcher.log.1`.

The launcher keeps the host and port of the last start in
`~/.config/albis/server.json`.

## Running via Docker

Images for `linux/amd64` and `linux/arm64` are published at
`ghcr.io/saschaandresgrimm/albis`, tagged `vX.Y.Z`, `vX.Y`, `vX`, `latest` and
`sha-<shortsha>`. They are for local and trusted lab networks; exposing ALBIS
to the public internet is not supported. To build your own from a checkout,
for instance to try a change: `docker build -t albis:latest .`

Mount the data at `/app/data`, the image's `data.root`:

```bash
docker run -d \
  --name albis \
  -p 127.0.0.1:8000:8000 \
  -v /path/to/your/data:/app/data:ro \
  -e ALBIS_LOGGING_LEVEL=DEBUG \
  ghcr.io/saschaandresgrimm/albis:latest
```

Settings go in with `-e` (see [Environment variables](#environment-variables)),
or in an `albis.config.json` you mount.

- **Paths outside `/app/data` are refused.** The image sets
  `data.allow_abs_paths` to `false`: on a workstation, whoever browses to an
  absolute path already owns the machine, but a container listens on `0.0.0.0`
  with no authentication. Mount everything you want to open under `/app/data`;
  several mounts side by side work. Turn it back on only where you control who
  can reach the port.
- **Reached under a name, not an address?** Another container's service alias,
  or a proxy's hostname, is refused with a `403` until it is in
  `allowed_hosts` (see [Remote access](#reverse-proxies-and-remote-access)).
  `--hostname albis` makes `albis` the container's own name, accepted without
  configuration.
- **Keep the known detectors** across container replacements by mounting their
  folder: `-v albis-config:/home/albis/.config/albis`.

## Opening files from the desktop

ALBIS registers itself for `.h5`, `.hdf5`, `.nxs`, `.cbf`, `.edf`, `.tif` and
`.tiff`, so a detector image opens by double-clicking it. If ALBIS is already
running, the file opens there rather than in a second server.

`.cfg` and `.cbf.gz` are not registered. Half the software on a workstation
uses `.cfg` for its own configuration, and desktop environments key
associations off the last extension, so `.cbf.gz` would mean claiming every
`.gz`. Both still open through **File → Open**.

**Windows.** The installer's checkbox *Add ALBIS to the "Open with" list for
detector image files* (on by default) adds ALBIS to **Open with** rather than
taking the extension over; Windows does not let an installer become the default
anyway. Choose *Open with → Choose another app → ALBIS → Always use this app*
once. On a detector workstation `.h5` usually belongs to HDFView or a Python
install, and this leaves that working. The entries are per user, under
`HKEY_CURRENT_USER`, and uninstalling removes only ALBIS's.

**Linux.** The AppImage carries a desktop entry declaring the types, and
`scripts/install_linux_appimage.sh` installs it, together with media types for
CBF and EDF, which have none registered anywhere. HDF5 and NeXus are
`application/x-hdf` (a phylogenetics NEXUS `.nxs` stays a text file). Running
the AppImage without installing registers nothing. To make ALBIS the default:

```bash
xdg-mime default ALBIS.desktop application/x-hdf
```

**macOS.** ALBIS appears under *Open With* once it is in `/Applications` and
has been started once; *Get Info → Open with → Change All…* makes it the
default. It claims `.h5`, `.hdf5`, `.nxs`, `.cbf` and `.edf` by extension as
well as by type, so it stays offered when another viewer, ALBULA for one,
declares its own type for them. If ALBIS is greyed out in the chooser, macOS has
not registered the copy in `/Applications` — typically after starting it from
the disk image, or right after an update. Eject the disk image and start ALBIS
from `/Applications` once, or register it by hand:

```bash
/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/lsregister -f /Applications/ALBIS.app
```

## Geometry Files

Most detectors are flat, and distance, pixel size and beam centre describe them
completely. A detector that is not flat — the half-cylinder PILATUS 12M at
Diamond I23, a detector made of tilted modules — needs a description of each
panel. ALBIS reads that from a DIALS experiment file (`.expt`), and a flat
detector's refined pose from XDS's files.

### Where ALBIS gets a geometry

In this order:

1. The file chosen as **Geometry file** in **Data → Detector Geometry**, while
   **Override manually** is on. It applies to every image until removed.
2. For the I23 PILATUS 12M (S/N 120-0100) only: an `imported.expt` next to the
   image, or in a `P12M_geometry/` folder beside it, and otherwise the
   detector's built-in geometry.
3. For an HDF5 sum written by ALBIS: the geometry it embedded when it was made.

Anything else is treated as a flat detector.

### Making one

```bash
dials.import /path/to/images_00001.cbf
```

writes `imported.expt` for the detector that recorded the images. Any later
DIALS file works too, such as `refined.expt` after indexing and refinement,
which carries the refined detector position.

### What ALBIS reads

From the first detector in the file:

- each entry of `panels`: `origin`, `fast_axis` and `slow_axis` (mm),
  `pixel_size` (mm, fast then slow), `image_size` (pixels, fast then slow) and
  `raw_image_offset` (where the panel's pixels start in the image);
- the `hierarchy`: panels are stated relative to the group they belong to, and
  ALBIS composes the groups the way dxtbx does;
- `beam[0].direction`, to know which way the X-rays travel.

Everything else is ignored: the wavelength (the photon energy comes from the
image metadata, or from the override), the goniometer, scan, crystal, masks,
trusted range, gain, and sensor thickness. ALBIS applies no parallax
correction.

### XDS files

A `GXPARM.XDS` or `XPARM.XDS` (the layout XDS writes since 2012, whose first
line names the file), the header of an unmerged `XDS_ASCII.HKL`, or an
`XDS.INP` also works as the geometry file; **Analysis → XDS Results** sets one
from a run. ALBIS reads one flat detector from it: `NX`, `NY`, `QX`, `QY`,
`ORGX`, `ORGY`, the distance, the detector's x and y axes and the incident beam
direction, and turns the laboratory frame so that the beam travels along +z.
A detector of several segments is refused. XDS counts pixels from 1, with the
centre of the first pixel at 1.0: XDS's `ORGX` 482.96 is ALBIS's 481.96. An
`XDS.INP` holds the values XDS started from, before refinement; prefer
`GXPARM.XDS`, written after CORRECT's final refinement.

The distance and beam centre from a file you choose are used as they are: that
file is a calibration. For the I23 detector's automatic geometry they come from
the image header instead, which states them per frame. Either can be
overridden in **Data → Detector Geometry**.

### A minimal file

A single flat panel of 1000 × 1000 pixels of 75 µm, 200 mm from the sample,
with the beam at its centre, in DIALS's convention (the beam `direction` points
from the sample back to the source):

```json
{
  "beam": [{"direction": [0.0, 0.0, 1.0]}],
  "detector": [
    {
      "hierarchy": {
        "fast_axis": [1.0, 0.0, 0.0],
        "slow_axis": [0.0, 1.0, 0.0],
        "origin": [0.0, 0.0, 0.0],
        "children": [{"panel": 0}]
      },
      "panels": [
        {
          "name": "Panel",
          "origin": [-37.5, 37.5, -200.0],
          "fast_axis": [1.0, 0.0, 0.0],
          "slow_axis": [0.0, -1.0, 0.0],
          "pixel_size": [0.075, 0.075],
          "image_size": [1000, 1000],
          "raw_image_offset": [0, 0]
        }
      ]
    }
  ]
}
```

A file without `beam` is taken to be in ALBIS's own frame already: sample at
the origin, X-rays travelling along +z, panel frames absolute.

## Exported files

**Convert Dataset**, **Export Animation** and what they write are described in
the User Guide's [Get data back out](USER_GUIDE.md#get-data-back-out). For
programs reading the files:

- Frames are signed integers; module gaps are `-1`, bad or saturated pixels
  `-2`.
- TIFF carries DECTRIS-style header metadata in private tag `0xC7F8`, CBF a
  miniCBF `_array_data.header_contents` block: detector, pixel size, exposure,
  energy or wavelength, distance, beam centre and rotation, as far as the
  source states them.
- Frames from a live source are sent by the browser to
  `POST /api/export/data/frame` (multipart: `pixels`, raw little-endian data,
  and `meta`, JSON with `dtype`, `shape`, `name`, `format`, `output_dir`,
  `overwrite` and `metadata`) and written as a converted file would be, by
  default to `live_export` in the data folder.

## Integration APIs

Three ways for another program to put images in front of ALBIS. Status codes
and response models are in [API_CONTRACTS.md](API_CONTRACTS.md).

### Remote Stream API

Push frames and metadata to ALBIS, and choose **Remote Stream** as the data
source in the viewer.

- `POST /api/remote/v1/frame?source_id=…&seq=…` (both optional; `source_id`
  defaults to `default`), multipart: `image` (required; raw or encoded frame
  bytes) and `meta` (optional JSON string).
- `GET /api/remote/v1/latest?source_id=…&after_seq=…`: the frame bytes, with
  `X-Remote-*` headers; `204` when nothing newer exists.
- `GET /api/remote/v1/meta?source_id=…&seq=…`: the parsed metadata, including
  `peak_sets`.

`meta` keys:

- Decoding: `format` (`raw`, `tiff`, `cbf`, `cbf.gz`, `edf`); `dtype` and
  `shape`, required for `raw`.
- Display: `display_name`, `series_number`, `image_number`, `image_datetime`.
- Resolution rings: `distance_mm`, `pixel_size_um`, `energy_ev`,
  `wavelength_a`, and `beam_center_x`, `beam_center_y` or
  `resolution.beam_center_px: [x, y]`.
- Overlays: `peak_sets`, a list of `{name, color, points}`, each point `[x, y]`
  or `[x, y, intensity]`.

A minimal sender. The default `server.port` is `0`, so either fix the port in
`albis.config.json` or use the one ALBIS prints at startup:

```python
import json
import requests
import numpy as np

PORT = 8000  # match albis.config.json server.port, or the port printed at startup
SOURCE_ID = "default"  # must match the source id in the viewer

frame = (np.random.rand(512, 512) * 1000).astype("<u2")
meta = {
    "format": "raw",
    "dtype": "<u2",
    "shape": [512, 512],
    "display_name": "Remote demo frame",
    "series_number": 1,
    "image_number": 42,
    "resolution": {
        "distance_mm": 150.0,
        "pixel_size_um": 75.0,
        "energy_ev": 12000.0,
        "beam_center_px": [256, 256]
    },
    "peak_sets": [
        {"name": "predicted", "color": "#00ff88", "points": [[240, 250], [270, 265]]}
    ]
}

requests.post(
    f"http://127.0.0.1:{PORT}/api/remote/v1/frame?source_id={SOURCE_ID}",
    data={"meta": json.dumps(meta)},
    files={"image": ("frame.raw", frame.tobytes(), "application/octet-stream")},
    timeout=5,
).raise_for_status()
```

From a checkout, `python test_scripts/stream_ingest.py` posts one synthetic
frame the same way.

### JUNGFRAUJOCH Preview

ALBIS subscribes to a JUNGFRAUJOCH ZeroMQ preview PUB stream, decodes its CBOR
image messages, turns `spots` into peak overlays, and serves the result through
the Remote Stream endpoints under its `source_id`. Choose it in the Data tab, or
drive it directly:

- `POST /api/jfjoch/preview/start`, JSON: `endpoint` (required, e.g.
  `tcp://host:5555`), `source_id` (default `jungfraujoch`), `topic` (SUB
  filter), `channel` (preview channel).
- `POST /api/jfjoch/preview/stop`
- `GET /api/jfjoch/preview/status`: worker state and ingest counters.

### Handoff API

A processing pipeline can hand ALBIS a finished run to open.

- `POST /api/handoff/v1/jobs`, JSON: `manifest_path`, a `.json` manifest the
  server can read (under `data.root`, or anywhere when `data.allow_abs_paths`
  is on).
- `GET /api/handoff/v1/jobs/latest?after_id=…`: the newest job with a higher id,
  or `204`.

ALBIS reads `run_id` and `outputs` from the manifest and opens the first output
with `kind == "master_h5"` (dataset `/entry/data/data` unless one is given), or
else the first output.
