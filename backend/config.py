"""Config loading helpers shared by backend and launcher.

The loader merges user config values onto `DEFAULT_CONFIG` and keeps strict,
predictable path resolution for both source and frozen (packaged) execution.
"""

from __future__ import annotations

import contextlib
import copy
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

CONFIG_FILE_NAME = "albis.config.json"

# Set when the config on disk could not be read, so the caller can say so
# instead of silently presenting defaults as if they were the user's settings.
# See `load_config`, which never raises. Read it through `config_load_error()`:
# `from config import CONFIG_LOAD_ERROR` copies the binding at import time,
# which for a module-level `load_config()` call is always before it is set.
CONFIG_LOAD_ERROR: str = ""


def config_load_error() -> str:
    """Return why the config on disk was unusable, or "" when it loaded."""
    return CONFIG_LOAD_ERROR


DEFAULT_CONFIG: dict[str, Any] = {
    "server": {
        "host": "127.0.0.1",
        "port": 0,
        "reload": False,
        "compression": "auto",
        "allowed_hosts": [],
    },
    "launcher": {
        "startup_timeout_sec": 10.0,
        "startup_health_timeout_sec": 15.0,
        "open_browser": True,
        "debug_macos_events": False,
        # Stop when no ALBIS tab has been open for this many minutes (0: never).
        # Only for a server on this computer, started by the launcher.
        "idle_shutdown_min": 15,
    },
    "data": {
        "root": "",
        "allow_abs_paths": True,
        "scan_cache_sec": 2.0,
        "max_scan_depth": -1,
        "max_scan_entries": 200000,
        "max_scan_seconds": 5.0,
        "max_upload_mb": 0,
    },
    "logging": {
        "level": "INFO",
        "dir": "",
    },
    "ui": {
        "auto_check_updates": True,
        "allow_update_download": True,
        "allow_update_apply": False,
        "pixel_label_min_cell_px": 18,
        "pixel_label_max_labels": 4000,
        "frame_cache_mb": 256,
        "pixel_label_format": "auto",
        "pixel_label_show_during_drag": False,
        # The box beside the cursor: "short" (the pixel, and an XDS
        # reflection's I/sigma), "full" (all the status bar says) or "off".
        "cursor_readout": "short",
        "language": "en",
        # Beta: the Detector tab, which drives a detector over SIMPLON. Off
        # unless switched on, so a default installation cannot control one.
        "detector_control": False,
        # Beta: Data -> Pixel Mask, to load, save and (with detector control)
        # send a detector's pixel mask. Off unless switched on.
        "pixel_mask": False,
        "hidden_tools": [],
        # The shared list of known detectors; empty means
        # ~/.config/albis/known_detectors.json. A relative path is taken from
        # this file's folder.
        "known_detectors_file": "",
    },
}

_LOG_LEVELS = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
_PIXEL_LABEL_FORMATS = {"auto", "integer", "scientific"}
_CURSOR_READOUTS = {"short", "full", "off"}
_COMPRESSION_MODES = {"auto", "on", "off"}
# Public: the routes need this to decide which locale catalogue may be read
# when titling a native chooser, and an unknown code must never reach a path.
UI_LANGUAGES = {"en", "zh-CN", "ja", "fr", "es", "it", "pt", "rm", "de", "sv", "da", "mi", "gsw"}
_ALLOWED_CONFIG_KEYS: dict[str, set[str]] = {
    section: set(values.keys()) for section, values in DEFAULT_CONFIG.items()
}
_CONFIG_VALUE_TYPES: dict[tuple[str, str], tuple[type, ...]] = {
    ("server", "host"): (str,),
    ("server", "port"): (int, float, str),
    ("server", "reload"): (bool, int, float, str),
    ("server", "compression"): (str,),
    ("server", "allowed_hosts"): (list, str),
    ("launcher", "startup_timeout_sec"): (int, float, str),
    ("launcher", "startup_health_timeout_sec"): (int, float, str),
    ("launcher", "open_browser"): (bool, int, float, str),
    ("launcher", "debug_macos_events"): (bool, int, float, str),
    ("launcher", "idle_shutdown_min"): (int, float, str),
    ("data", "root"): (str,),
    ("data", "allow_abs_paths"): (bool, int, float, str),
    ("data", "scan_cache_sec"): (int, float, str),
    ("data", "max_scan_depth"): (int, float, str),
    ("data", "max_scan_entries"): (int, float, str),
    ("data", "max_scan_seconds"): (int, float, str),
    ("data", "max_upload_mb"): (int, float, str),
    ("logging", "level"): (str,),
    ("logging", "dir"): (str,),
    ("ui", "auto_check_updates"): (bool, int, float, str),
    ("ui", "allow_update_download"): (bool, int, float, str),
    ("ui", "allow_update_apply"): (bool, int, float, str),
    ("ui", "pixel_label_min_cell_px"): (int, float, str),
    ("ui", "pixel_label_max_labels"): (int, float, str),
    ("ui", "frame_cache_mb"): (int, float, str),
    ("ui", "pixel_label_format"): (str,),
    ("ui", "cursor_readout"): (str,),
    ("ui", "pixel_label_show_during_drag"): (bool, int, float, str),
    ("ui", "language"): (str,),
    ("ui", "detector_control"): (bool, int, float, str),
    ("ui", "pixel_mask"): (bool, int, float, str),
    ("ui", "hidden_tools"): (list, str),
    ("ui", "known_detectors_file"): (str,),
}


def normalize_ui_language(value: Any) -> str:
    raw = str(value or "").strip()
    if not raw:
        return "en"
    lower = raw.lower()
    if lower.startswith("zh"):
        return "zh-CN"
    if lower.startswith("ja"):
        return "ja"
    if lower.startswith("fr"):
        return "fr"
    if lower.startswith("es"):
        return "es"
    if lower.startswith("it"):
        return "it"
    if lower.startswith("pt"):
        return "pt"
    if lower.startswith("rm"):
        return "rm"
    if lower.startswith("de"):
        return "de"
    if lower.startswith("sv"):
        return "sv"
    if lower.startswith("da"):
        return "da"
    if lower.startswith("mi"):
        return "mi"
    if lower.startswith("gsw"):
        return "gsw"
    if lower.startswith("en"):
        return "en"
    return "en"


def _normalize_allowed_hosts(value: Any) -> list[str]:
    """Coerce `server.allowed_hosts` to a de-duplicated list of lowercase names."""
    if isinstance(value, str):
        value = [value]
    if not isinstance(value, list | tuple):
        return []
    cleaned: list[str] = []
    for entry in value:
        token = str(entry or "").strip().lower()
        if token and token not in cleaned:
            cleaned.append(token)
    return cleaned


# The Analysis tab's tools a user may hide (`ui.hidden_tools`). Statistics and
# ROI is not among them: everyone uses it. A name not listed here is dropped,
# so a key written by a newer ALBIS, or a typo, hides nothing. Hidden rather
# than shown, so a tool added later appears unless someone hid it on purpose.
HIDEABLE_TOOLS: tuple[str, ...] = (
    "rings",
    "peaks",
    "xds",
    "flatfield",
    "inpainting",
    "combine",
    "minmax",
)


def _normalize_hidden_tools(value: Any) -> list[str]:
    """Coerce `ui.hidden_tools` to known tool names, in a stable order."""
    if isinstance(value, str):
        value = value.split(",")
    if not isinstance(value, list | tuple):
        return []
    wanted = {str(entry or "").strip().lower() for entry in value}
    return [tool for tool in HIDEABLE_TOOLS if tool in wanted]


# Configuration supplied through the environment, which is how a container is
# configured: `docker run -e ALBIS_DATA_ROOT=/data` rather than baking a JSON
# file into an image or mounting one to change a single value. One variable per
# config key, named from the key itself so the two cannot drift, and
# `ALBIS_CONFIG` to point at the file.
CONFIG_PATH_ENV_VAR = "ALBIS_CONFIG"
ENV_PREFIX = "ALBIS"

# Keys whose value is a list. The environment only carries strings, so these
# accept a comma-separated one.
_ENV_LIST_KEYS: frozenset[tuple[str, str]] = frozenset(
    {("server", "allowed_hosts"), ("ui", "hidden_tools")}
)

# Which keys the environment is currently deciding. Read it through
# `env_override_keys()`; the interface shows them as not editable, because a
# value the environment sets cannot be changed by saving the file.
ENV_OVERRIDE_KEYS: list[str] = []


def env_override_keys() -> list[str]:
    """Return the `section.key` names the environment is currently overriding."""
    return list(ENV_OVERRIDE_KEYS)


def env_var_name(section: str, key: str) -> str:
    """Return the environment variable that sets one config key."""
    return f"{ENV_PREFIX}_{section.upper()}_{key.upper()}"


def env_config_overrides(environ: Any | None = None) -> tuple[dict[str, Any], list[str]]:
    """Collect config values present in the environment.

    Presence is intent, including an empty value: `ALBIS_DATA_ROOT=` is a way of
    saying "use the default root", which is not the same as saying nothing.
    Values stay strings here and are coerced by `normalize_config`, which
    already accepts strings for every typed key.
    """
    env = os.environ if environ is None else environ
    overrides: dict[str, Any] = {}
    applied: list[str] = []
    for section, keys in DEFAULT_CONFIG.items():
        for key in keys:
            name = env_var_name(section, key)
            if name not in env:
                continue
            raw = str(env[name])
            value: Any = raw
            if (section, key) in _ENV_LIST_KEYS:
                value = [token.strip() for token in raw.split(",") if token.strip()]
            overrides.setdefault(section, {})[key] = value
            applied.append(f"{section}.{key}")
    return overrides, applied


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def _default_config_path() -> Path:
    if getattr(sys, "frozen", False):
        return Path(sys.executable).resolve().parent / CONFIG_FILE_NAME
    return _repo_root() / CONFIG_FILE_NAME


def _user_config_dir() -> Path:
    return Path.home() / ".config" / "albis"


def _user_config_path() -> Path:
    return _user_config_dir() / "config.json"


def _explicit_config_path() -> Path | None:
    """The config file named by `ALBIS_CONFIG`, if any."""
    raw = str(os.environ.get(CONFIG_PATH_ENV_VAR, "") or "").strip()
    if not raw:
        return None
    return Path(raw).expanduser()


def _candidate_paths() -> list[Path]:
    explicit = _explicit_config_path()
    if explicit is not None:
        # Named outright, so it is the only candidate. Searching on and quietly
        # reading a different file would be the worst outcome: the operator
        # edits the file they named and nothing they change takes effect.
        return [explicit]
    candidates = [Path.cwd() / CONFIG_FILE_NAME]
    if getattr(sys, "frozen", False):
        candidates.append(Path(sys.executable).resolve().parent / CONFIG_FILE_NAME)
    candidates.append(_repo_root() / CONFIG_FILE_NAME)
    candidates.append(_user_config_path())

    deduped: list[Path] = []
    seen: set[Path] = set()
    for path in candidates:
        resolved = path.resolve()
        if resolved in seen:
            continue
        deduped.append(resolved)
        seen.add(resolved)
    return deduped


def _deep_merge(target: dict[str, Any], source: dict[str, Any]) -> dict[str, Any]:
    for key, value in source.items():
        if isinstance(value, dict) and isinstance(target.get(key), dict):
            _deep_merge(target[key], value)
        else:
            target[key] = value
    return target


def _validate_raw_config(raw: dict[str, Any]) -> None:
    unknown_sections = sorted(set(raw.keys()) - set(DEFAULT_CONFIG.keys()))
    if unknown_sections:
        joined = ", ".join(unknown_sections)
        raise ValueError(f"Unknown config section(s): {joined}")

    for section, section_value in raw.items():
        if section_value is None:
            continue
        if not isinstance(section_value, dict):
            raise ValueError(f"Config section '{section}' must be an object")

        unknown_keys = sorted(set(section_value.keys()) - _ALLOWED_CONFIG_KEYS[section])
        if unknown_keys:
            joined = ", ".join(unknown_keys)
            raise ValueError(f"Unknown key(s) in section '{section}': {joined}")

        for key, value in section_value.items():
            if value is None:
                continue
            expected_types = _CONFIG_VALUE_TYPES.get((section, key))
            if expected_types is None:
                continue
            if not isinstance(value, expected_types):
                expected_names = ", ".join(t.__name__ for t in expected_types)
                raise ValueError(
                    f"Invalid type for '{section}.{key}': expected {expected_names}, "
                    f"got {type(value).__name__}"
                )


def _apply_legacy_config_compat(raw: dict[str, Any]) -> dict[str, Any]:
    """Migrate known legacy keys before strict validation."""
    migrated = copy.deepcopy(raw)
    launcher = migrated.get("launcher")
    if isinstance(launcher, dict) and "port" in launcher:
        legacy_port = launcher.pop("port")
        server = migrated.get("server")
        if server is None:
            server = {}
            migrated["server"] = server
        if isinstance(server, dict) and "port" not in server:
            server["port"] = legacy_port
    # ui.tool_hints switched the old hover hints on; the tooltip that replaced
    # them is always on. Dropped, so a config that still sets it keeps loading.
    ui = migrated.get("ui")
    if isinstance(ui, dict):
        ui.pop("tool_hints", None)
    return migrated


def _parse_config(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        raw = json.load(fh)
    if not isinstance(raw, dict):
        raise ValueError(f"Config root must be an object in {path}")
    return raw


def _write_default_config(path: Path) -> bool:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            with path.open("w", encoding="utf-8") as fh:
                json.dump(DEFAULT_CONFIG, fh, indent=2)
                fh.write("\n")
        return True
    except OSError:
        return False


def normalize_config(raw: dict[str, Any] | None) -> dict[str, Any]:
    """Return a fully-typed config payload merged with defaults."""
    merged = copy.deepcopy(DEFAULT_CONFIG)
    if isinstance(raw, dict):
        compatible_raw = _apply_legacy_config_compat(raw)
        _validate_raw_config(compatible_raw)
        _deep_merge(merged, compatible_raw)

    server_host = get_str(merged, ("server", "host"), "127.0.0.1").strip() or "127.0.0.1"
    server_port = max(0, min(65535, get_int(merged, ("server", "port"), 0)))
    startup_timeout = max(0.1, get_float(merged, ("launcher", "startup_timeout_sec"), 10.0))
    startup_health_timeout = max(
        0.1, get_float(merged, ("launcher", "startup_health_timeout_sec"), 15.0)
    )
    scan_cache = max(0.0, get_float(merged, ("data", "scan_cache_sec"), 2.0))
    max_scan_depth = get_int(merged, ("data", "max_scan_depth"), -1)
    if max_scan_depth < -1:
        max_scan_depth = -1
    max_scan_entries = max(0, get_int(merged, ("data", "max_scan_entries"), 200000))
    max_scan_seconds = max(0.0, get_float(merged, ("data", "max_scan_seconds"), 5.0))
    max_upload_mb = max(0, get_int(merged, ("data", "max_upload_mb"), 0))
    log_level = get_str(merged, ("logging", "level"), "INFO").upper()
    if log_level not in _LOG_LEVELS:
        log_level = "INFO"
    pixel_label_min_cell_px = max(
        8, min(64, get_int(merged, ("ui", "pixel_label_min_cell_px"), 18))
    )
    pixel_label_max_labels = max(
        100, min(100000, get_int(merged, ("ui", "pixel_label_max_labels"), 4000))
    )
    frame_cache_mb = max(0, min(4096, get_int(merged, ("ui", "frame_cache_mb"), 256)))
    pixel_label_format = (
        get_str(merged, ("ui", "pixel_label_format"), "auto").strip().lower() or "auto"
    )
    if pixel_label_format not in _PIXEL_LABEL_FORMATS:
        pixel_label_format = "auto"
    cursor_readout = get_str(merged, ("ui", "cursor_readout"), "short").strip().lower()
    if cursor_readout not in _CURSOR_READOUTS:
        cursor_readout = "short"
    ui_language = normalize_ui_language(get_str(merged, ("ui", "language"), "en"))
    if ui_language not in UI_LANGUAGES:
        ui_language = "en"
    compression = get_str(merged, ("server", "compression"), "auto").strip().lower() or "auto"
    if compression not in _COMPRESSION_MODES:
        compression = "auto"
    allowed_hosts = _normalize_allowed_hosts(get_nested(merged, ("server", "allowed_hosts"), []))

    return {
        "server": {
            "host": server_host,
            "port": server_port,
            "reload": get_bool(merged, ("server", "reload"), False),
            "compression": compression,
            "allowed_hosts": allowed_hosts,
        },
        "launcher": {
            "startup_timeout_sec": startup_timeout,
            "startup_health_timeout_sec": startup_health_timeout,
            "open_browser": get_bool(merged, ("launcher", "open_browser"), True),
            "debug_macos_events": get_bool(merged, ("launcher", "debug_macos_events"), False),
            "idle_shutdown_min": max(
                0, min(1440, get_int(merged, ("launcher", "idle_shutdown_min"), 15))
            ),
        },
        "data": {
            "root": get_str(merged, ("data", "root"), ""),
            "allow_abs_paths": get_bool(merged, ("data", "allow_abs_paths"), True),
            "scan_cache_sec": scan_cache,
            "max_scan_depth": max_scan_depth,
            "max_scan_entries": max_scan_entries,
            "max_scan_seconds": max_scan_seconds,
            "max_upload_mb": max_upload_mb,
        },
        "logging": {
            "level": log_level,
            "dir": get_str(merged, ("logging", "dir"), ""),
        },
        "ui": {
            "auto_check_updates": get_bool(merged, ("ui", "auto_check_updates"), True),
            "allow_update_download": get_bool(merged, ("ui", "allow_update_download"), True),
            "allow_update_apply": get_bool(merged, ("ui", "allow_update_apply"), False),
            "pixel_label_min_cell_px": pixel_label_min_cell_px,
            "pixel_label_max_labels": pixel_label_max_labels,
            "frame_cache_mb": frame_cache_mb,
            "pixel_label_format": pixel_label_format,
            "cursor_readout": cursor_readout,
            "pixel_label_show_during_drag": get_bool(
                merged, ("ui", "pixel_label_show_during_drag"), False
            ),
            "language": ui_language,
            "detector_control": get_bool(merged, ("ui", "detector_control"), False),
            "pixel_mask": get_bool(merged, ("ui", "pixel_mask"), False),
            "hidden_tools": _normalize_hidden_tools(get_nested(merged, ("ui", "hidden_tools"), [])),
            "known_detectors_file": get_str(merged, ("ui", "known_detectors_file"), "").strip(),
        },
    }


def save_config(config: dict[str, Any], path: Path) -> None:
    """Persist a normalized config to disk, replacing it atomically.

    Writing in place would leave a half-written file if the process died
    mid-save, and this file is on the startup path: a truncated one is a config
    ALBIS cannot parse, so a crash while saving settings could stop the app from
    starting again. Rendering to a sibling temp file and renaming means the
    config is only ever the old contents or the new ones, never neither.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(normalize_config(config), indent=2) + "\n"
    # Same directory as the target, because os.replace is only atomic within a
    # filesystem and the temp dir can be on another one.
    handle, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp_path.unlink()
        raise
    # The file on disk is now one ALBIS wrote, so whatever made the last load
    # fail is gone with it; the interface should stop saying so.
    global CONFIG_LOAD_ERROR
    CONFIG_LOAD_ERROR = ""


def load_config() -> tuple[dict[str, Any], Path]:
    """Load the effective config: the file on disk, then the environment on top.

    The environment wins, because it is the layer an operator controls when the
    file is baked into an image or shared between machines. Which keys it decided
    is recorded in `ENV_OVERRIDE_KEYS`, so the interface can show them as not
    editable instead of accepting a change that the next start would ignore.
    """
    global ENV_OVERRIDE_KEYS
    config, config_path = _load_config_from_disk()
    overrides, applied = env_config_overrides()
    ENV_OVERRIDE_KEYS = applied
    if overrides:
        merged = copy.deepcopy(config)
        _deep_merge(merged, overrides)
        config = normalize_config(merged)
    return config, config_path


def _load_config_from_disk() -> tuple[dict[str, Any], Path]:
    """Load the effective config, falling back to defaults rather than failing.

    This runs before anything else, including logging setup, so an exception
    here does not surface as an error -- it stops ALBIS from starting at all,
    and from a double-clicked desktop build that looks like nothing happened.
    Two ordinary situations reach it: a config truncated by a crash mid-save,
    and one written by a newer ALBIS whose keys this build rejects, which is
    what a downgrade looks like.

    Neither is worth refusing to start over, so a config that cannot be read is
    reported through `CONFIG_LOAD_ERROR` and defaults are used instead. The file
    itself is left untouched: it is the user's, it may be salvageable by hand,
    and overwriting it would destroy the evidence.
    """
    global CONFIG_LOAD_ERROR
    CONFIG_LOAD_ERROR = ""
    config = normalize_config(None)
    config_path: Path | None = None
    for path in _candidate_paths():
        if path.exists():
            config_path = path
            break
    if config_path is None:
        explicit = _explicit_config_path()
        if explicit is not None:
            # Asked for by name. Writing the defaults anywhere else would leave
            # the operator editing a file ALBIS does not read.
            _write_default_config(explicit)
            return config, explicit
        if getattr(sys, "frozen", False):
            user_path = _user_config_path()
            if _write_default_config(user_path):
                return config, user_path
        _write_default_config(_default_config_path())
        return config, _default_config_path()
    if getattr(sys, "frozen", False):
        user_path = _user_config_path()
        exe_dir = Path(sys.executable).resolve().parent
        if user_path.exists():
            config_path = user_path
        else:
            try:
                config_path.resolve().relative_to(exe_dir)
            except ValueError:
                pass
            else:
                try:
                    raw = _parse_config(config_path)
                except Exception:
                    raw = config
                try:
                    save_config(raw, user_path)
                    config_path = user_path
                except OSError:
                    pass
    try:
        return normalize_config(_parse_config(config_path)), config_path
    except Exception as exc:
        CONFIG_LOAD_ERROR = f"{config_path}: {exc}"
        print(
            f"WARNING: Could not read config {config_path} ({exc}); using defaults",
            file=sys.stderr,
        )
        return config, config_path


def resolve_data_dir(config: dict[str, Any], config_path: Path) -> Path:
    """Resolve runtime data directory for source and frozen execution."""
    data_root = get_str(config, ("data", "root"), "").strip()
    if data_root:
        return resolve_path(data_root, base_dir=config_path.parent)
    if getattr(sys, "frozen", False):
        return (Path.home() / "ALBIS-data").resolve()
    return _repo_root()


def resolve_log_dir(config: dict[str, Any], config_path: Path) -> Path:
    """Resolve runtime log directory for backend and launcher diagnostics."""
    log_dir_cfg = get_str(config, ("logging", "dir"), "").strip()
    if log_dir_cfg:
        return resolve_path(log_dir_cfg, base_dir=config_path.parent)
    if getattr(sys, "frozen", False):
        return (_user_config_dir() / "logs").resolve()
    return (resolve_data_dir(config, config_path) / "logs").resolve()


def get_nested(config: dict[str, Any], keys: tuple[str, ...], default: Any) -> Any:
    value: Any = config
    for key in keys:
        if not isinstance(value, dict) or key not in value:
            return default
        value = value[key]
    return value


def get_bool(config: dict[str, Any], keys: tuple[str, ...], default: bool) -> bool:
    value = get_nested(config, keys, default)
    if isinstance(value, bool):
        return value
    if isinstance(value, int | float):
        return bool(value)
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "on"}
    return default


def get_int(config: dict[str, Any], keys: tuple[str, ...], default: int) -> int:
    value = get_nested(config, keys, default)
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def get_float(config: dict[str, Any], keys: tuple[str, ...], default: float) -> float:
    value = get_nested(config, keys, default)
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def get_str(config: dict[str, Any], keys: tuple[str, ...], default: str) -> str:
    value = get_nested(config, keys, default)
    if value is None:
        return default
    return str(value)


def resolve_path(path_str: str, *, base_dir: Path) -> Path:
    path = Path(path_str).expanduser()
    path = (base_dir / path).resolve() if not path.is_absolute() else path.resolve()
    return path
