/**
 * Settings modal controller.
 */

import { onLanguageChange, t } from "./i18n.js";
import { showConfirmDialog } from "./dialogs.js";
import { ANALYSIS_TOOLS, TOOL_PRESETS, normalizeHiddenTools } from "./analysis_tools.js";
import { chooseNativePath } from "./native_picker.js";
import { failureDetail, fetchJSON, fetchJSONWithInit } from "./http.js";
import { notifyWarning } from "./toast.js";
import { getThemeController } from "./theme.js";
import { normalizeThemePreference } from "./theme_utils.js";

/** The box beside the cursor (`ui.cursor_readout`): short, full or off; short for anything else. */
function normalizeCursorReadout(value) {
  const mode = String(value || "").toLowerCase();
  return mode === "full" || mode === "off" ? mode : "short";
}

export function createSettingsController({
  apiBase,
  state,
  constants,
  elements,
  callbacks,
  core,
}) {
  const {
    pixelLabelDefaultMinCellPx,
    pixelLabelDefaultMaxLabels,
  } = constants;

  // Mirrors ui.frame_cache_mb in backend/config.py. Only a fallback: the value
  // shown and saved comes from the loaded config whenever there is one.
  const FRAME_CACHE_DEFAULT_MB = 256;

  const {
    settingsModal,
    settingsClose,
    settingsSave,
    settingsTabs,
    settingsRestartNote,
    settingsEnvNote,
    settingsConfigPath,
    settingsMessage,
    settingsServerExternal,
    settingsServerExternalWarning,
    settingsServerPort,
    settingsServerReload,
    settingsAllowedHosts,
    settingsCompression,
    settingsStartupTimeout,
    settingsStartupHealthTimeout,
    settingsOpenBrowser,
    settingsAutoCheckUpdates,
    settingsAllowUpdateDownload,
    settingsAllowUpdateApply,
    settingsDetectorControl,
    settingsPixelMask,
    settingsHiddenTools,
    settingsLanguage,
    settingsPixelLabelMin,
    settingsPixelLabelMax,
    settingsFrameCache,
    settingsPixelLabelFormat,
    settingsCursorReadout,
    settingsTheme,
    settingsPixelLabelDrag,
    settingsDataRoot,
    settingsAllowAbs,
    settingsScanCache,
    settingsMaxScanDepth,
    settingsMaxUpload,
    settingsLogLevel,
    settingsLogDir,
    settingsDataRootBrowse,
    settingsLogDirBrowse,
  } = elements;

  const {
    openModal,
    closeModal,
    closeMenu,
    setStatus,
    applyLanguagePreference,
    setDetectorControlEnabled,
    setPixelMaskEnabled,
    setHiddenTools,
  } = callbacks;

  // Settings -> Tools: a checkbox per hideable tool, ticked when it is shown.
  function toolCheckboxes() {
    return settingsHiddenTools
      ? Array.from(settingsHiddenTools.querySelectorAll("input[data-tool-visible]"))
      : [];
  }

  function fillHiddenTools(hidden) {
    const hiddenSet = new Set(normalizeHiddenTools(hidden));
    toolCheckboxes().forEach((box) => {
      box.checked = !hiddenSet.has(box.dataset.toolVisible);
    });
  }

  function collectHiddenTools() {
    const shown = new Set(toolCheckboxes().filter((box) => box.checked).map((box) => box.dataset.toolVisible));
    return ANALYSIS_TOOLS.map((tool) => tool.id).filter((id) => !shown.has(id));
  }

  // The config last loaded into the form. Saving rebuilds each section from the
  // form controls, so without this any key that has no control — server.compression
  // or ui.frame_cache_mb, say — would be dropped on save and silently reset to its
  // default by the backend's normalization.
  let loadedConfig = null;
  let settingsModalBusy = false;
  let settingsRequestId = 0;
  let envOverrides = [];
  let configLoadErrorAnnounced = false;
  // Made here rather than in index.html, which is past its line budget. The
  // file's path sits small in the footer; a file that failed to load is worth
  // more than that, so the note goes at the top of the body, above the tabs.
  const settingsConfigError = elements.settingsConfigError || createConfigErrorNote();

  function createConfigErrorNote() {
    if (!settingsTabs) return null;
    const note = document.createElement("div");
    note.id = "settings-config-error";
    note.className = "settings-env-note is-hidden";
    note.setAttribute("role", "alert");
    note.setAttribute("aria-hidden", "true");
    settingsTabs.before(note);
    return note;
  }
  let syncingExternalAccessUi = false;

  function setSettingsMessage(text, isError = false, isBusy = false) {
    if (!settingsMessage) return;
    settingsMessage.textContent = text || "";
    settingsMessage.classList.toggle("is-error", Boolean(isError));
    settingsMessage.classList.toggle("is-busy", Boolean(isBusy));
  }

  function setSettingsModalBusy(isBusy) {
    settingsModalBusy = Boolean(isBusy);
    settingsModal?.setAttribute("aria-busy", settingsModalBusy ? "true" : "false");
    if (settingsSave) {
      settingsSave.disabled = settingsModalBusy;
    }
    if (settingsLanguage) {
      settingsLanguage.disabled = settingsModalBusy;
    }
  }

  function isLocalOnlyHost(hostValue) {
    const host = String(hostValue || "")
      .trim()
      .toLowerCase();
    if (!host) return true;
    return host === "127.0.0.1" || host === "localhost" || host === "::1";
  }

  function updateExternalAccessUi() {
    const enabled = Boolean(settingsServerExternal?.checked);
    // The label stays constant. It used to become "external connections are
    // enabled" when ticked, which left the control no longer describing what it
    // does -- and unticking it unlabelled -- while duplicating the warning box
    // directly below. The box is the right place for the warning.
    if (settingsServerExternalWarning) {
      settingsServerExternalWarning.textContent = t("settings.server.external_warning");
      settingsServerExternalWarning.classList.toggle("is-hidden", !enabled);
      settingsServerExternalWarning.setAttribute("aria-hidden", enabled ? "false" : "true");
    }
  }

  function setExternalAccessChecked(checked) {
    if (!settingsServerExternal) return;
    syncingExternalAccessUi = true;
    settingsServerExternal.checked = Boolean(checked);
    syncingExternalAccessUi = false;
    updateExternalAccessUi();
  }

  async function handleExternalAccessToggle() {
    if (!settingsServerExternal) return;
    if (!syncingExternalAccessUi && settingsServerExternal.checked) {
      const confirmed = await showConfirmDialog({
        title: t("settings.server.external_access"),
        message: t("settings.server.external_confirm"),
        confirmLabel: t("common.confirm"),
        danger: true,
      });
      if (!confirmed) {
        setExternalAccessChecked(false);
        return;
      }
    }
    updateExternalAccessUi();
  }

  // `server.allowed_hosts` is a list in the config and a single field in the
  // dialog. Split on commas and whitespace so a pasted list works whichever way
  // it is separated, and drop blanks so a trailing comma is harmless.
  function parseAllowedHosts(value) {
    return String(value || "")
      .split(/[\s,]+/)
      .map((entry) => entry.trim())
      .filter(Boolean);
  }

  function formatAllowedHosts(value) {
    if (Array.isArray(value)) return value.join(", ");
    return String(value || "");
  }

  // Fields whose value only reaches the running process at the next start. The
  // dialog used to badge each of these; naming them in the footer once one has
  // actually changed says more and shows nothing until it is relevant.
  const RESTART_SCOPED_IDS = [
    "settings-server-external",
    "settings-server-port",
    "settings-compression",
    "settings-startup-timeout",
    "settings-startup-health-timeout",
    "settings-server-reload",
    "settings-open-browser",
    "settings-data-root",
    "settings-log-level",
    "settings-log-dir",
  ];

  // Values as last loaded or saved, so the note reflects unsaved edits only.
  let restartBaseline = new Map();

  function readFieldValue(el) {
    if (!el) return null;
    return el.type === "checkbox" ? String(el.checked) : String(el.value);
  }

  /** The field's own visible label, so the note needs no second set of names. */
  function fieldLabel(el) {
    const span = el?.closest("label")?.querySelector("span");
    return (span?.textContent || el?.id || "").trim();
  }

  // Which field edits which config key. Needed because a value coming from the
  // environment cannot be changed by saving the file, so the field for it is
  // disabled rather than left accepting an edit that the next start ignores.
  function envOverridableFields() {
    return {
      "server.host": settingsServerExternal,
      "server.port": settingsServerPort,
      "server.reload": settingsServerReload,
      "server.allowed_hosts": settingsAllowedHosts,
      "server.compression": settingsCompression,
      "launcher.startup_timeout_sec": settingsStartupTimeout,
      "launcher.startup_health_timeout_sec": settingsStartupHealthTimeout,
      "launcher.open_browser": settingsOpenBrowser,
      "data.root": settingsDataRoot,
      "data.allow_abs_paths": settingsAllowAbs,
      "data.scan_cache_sec": settingsScanCache,
      "data.max_scan_depth": settingsMaxScanDepth,
      "data.max_upload_mb": settingsMaxUpload,
      "logging.level": settingsLogLevel,
      "logging.dir": settingsLogDir,
      "ui.detector_control": settingsDetectorControl,
      "ui.pixel_mask": settingsPixelMask,
      "ui.hidden_tools": settingsHiddenTools,
      "ui.auto_check_updates": settingsAutoCheckUpdates,
      "ui.allow_update_download": settingsAllowUpdateDownload,
      "ui.allow_update_apply": settingsAllowUpdateApply,
      "ui.language": settingsLanguage,
      "ui.pixel_label_min_cell_px": settingsPixelLabelMin,
      "ui.pixel_label_max_labels": settingsPixelLabelMax,
      "ui.frame_cache_mb": settingsFrameCache,
      "ui.pixel_label_format": settingsPixelLabelFormat,
      "ui.cursor_readout": settingsCursorReadout,
      "ui.pixel_label_show_during_drag": settingsPixelLabelDrag,
    };
  }

  function applyEnvOverrides(keys) {
    envOverrides = Array.isArray(keys) ? keys.filter(Boolean).map(String) : [];
    const fields = envOverridableFields();
    const overridden = new Set(envOverrides);
    Object.entries(fields).forEach(([key, field]) => {
      if (!field) return;
      const locked = overridden.has(key);
      field.disabled = locked;
      field.closest(".field")?.classList.toggle("is-env-locked", locked);
      if (locked) {
        field.title = t("settings.env_override_field");
      } else if (field.title === t("settings.env_override_field")) {
        field.title = "";
      }
    });
    updateEnvOverrideNote();
  }

  /** Say, under the file's path, that the config could not be read and why.
   * ALBIS then runs on defaults, which otherwise looks exactly like settings
   * it forgot. Returns the reason, "" when the file loaded. The backend
   * starts the reason with the file's path, which is printed just above. */
  function applyConfigLoadError(reason, configPath = "") {
    let text = String(reason || "").trim();
    const prefix = configPath ? `${configPath}: ` : "";
    if (prefix && text.startsWith(prefix)) text = text.slice(prefix.length).trim();
    if (!settingsConfigError) return text;
    settingsConfigError.textContent = text
      ? t("settings.config_load_error_note", { reason: text })
      : "";
    settingsConfigError.classList.toggle("is-hidden", !text);
    settingsConfigError.setAttribute("aria-hidden", text ? "false" : "true");
    return text;
  }

  function updateEnvOverrideNote() {
    if (!settingsEnvNote) return;
    if (!envOverrides.length) {
      settingsEnvNote.textContent = "";
      settingsEnvNote.classList.add("is-hidden");
      settingsEnvNote.setAttribute("aria-hidden", "true");
      return;
    }
    settingsEnvNote.textContent = t("settings.env_override_note", {
      keys: envOverrides.join(", "),
    });
    settingsEnvNote.classList.remove("is-hidden");
    settingsEnvNote.setAttribute("aria-hidden", "false");
  }

  function captureRestartBaseline() {
    restartBaseline = new Map(
      RESTART_SCOPED_IDS.map((id) => [id, readFieldValue(document.getElementById(id))]),
    );
    updateRestartNote();
  }

  function updateRestartNote() {
    if (!settingsRestartNote) return;
    const changed = [];
    for (const [id, before] of restartBaseline) {
      const el = document.getElementById(id);
      if (!el) continue;
      if (readFieldValue(el) !== before) changed.push(fieldLabel(el));
    }
    if (!changed.length) {
      settingsRestartNote.textContent = "";
      settingsRestartNote.classList.add("is-hidden");
      settingsRestartNote.setAttribute("aria-hidden", "true");
      return;
    }
    settingsRestartNote.textContent = "";
    const icon = document.createElement("span");
    icon.textContent = "\u21bb";
    const text = document.createElement("span");
    text.textContent = t("settings.restart_note", { fields: changed.join(", ") });
    settingsRestartNote.append(icon, text);
    settingsRestartNote.classList.remove("is-hidden");
    settingsRestartNote.setAttribute("aria-hidden", "false");
  }

  function showSettingsTab(name) {
    if (!settingsModal) return;
    const target = String(name || "");
    settingsModal.querySelectorAll("[data-settings-tab]").forEach((el) => {
      const matches = el.dataset.settingsTab === target;
      if (el.classList.contains("panel-tab")) {
        el.classList.toggle("is-active", matches);
        el.setAttribute("aria-selected", matches ? "true" : "false");
      } else {
        el.classList.toggle("is-active", matches);
        el.hidden = !matches;
      }
    });
  }

  /**
   * Show where a path field actually points when it has been left blank.
   *
   * Blank is meaningful for these two: it means "work it out at start", and
   * what ALBIS works out depends on whether this is a packaged build and where
   * the config file sits. So the field looked empty while the paths plainly
   * existed, which is what a tester on Windows reported.
   *
   * The resolved path goes in the placeholder rather than the value. Filling
   * the value in would look identical and then quietly pin it on the next
   * save, freezing a location that is meant to follow the installation -- move
   * ALBIS, or open a different config, and the pinned path would still point
   * at the old one.
   */
  function showEffectivePath(field, resolved) {
    if (!field) return;
    const text = String(resolved || "").trim();
    if (text) {
      field.placeholder = text;
      field.title = t("settings.path.effective", { path: text });
    } else {
      field.removeAttribute("placeholder");
      field.removeAttribute("title");
    }
  }

  function fillSettingsForm(config, configPath = "", effective = null) {
    if (!config) return;
    loadedConfig = config;
    if (settingsServerExternal) {
      const host = String(config?.server?.host ?? "127.0.0.1");
      setExternalAccessChecked(!isLocalOnlyHost(host));
    }
    settingsServerPort.value = String(Number(config?.server?.port ?? 0));
    settingsServerReload.checked = Boolean(config?.server?.reload);
    if (settingsAllowedHosts) {
      settingsAllowedHosts.value = formatAllowedHosts(config?.server?.allowed_hosts);
    }
    if (settingsCompression) {
      settingsCompression.value = String(config?.server?.compression ?? "auto");
    }

    settingsStartupTimeout.value = String(Number(config?.launcher?.startup_timeout_sec ?? 5.0));
    if (settingsStartupHealthTimeout) {
      settingsStartupHealthTimeout.value = String(
        Number(config?.launcher?.startup_health_timeout_sec ?? 15.0)
      );
    }
    settingsOpenBrowser.checked = Boolean(config?.launcher?.open_browser ?? true);
    if (settingsAutoCheckUpdates) {
      settingsAutoCheckUpdates.checked = Boolean(config?.ui?.auto_check_updates ?? state.autoCheckUpdates ?? true);
    }
    if (settingsAllowUpdateDownload) {
      settingsAllowUpdateDownload.checked = Boolean(config?.ui?.allow_update_download ?? true);
    }
    if (settingsAllowUpdateApply) {
      // Defaults false, unlike its neighbours: a viewer that replaces itself
      // is not something a shared workstation should do unasked.
      settingsAllowUpdateApply.checked = Boolean(config?.ui?.allow_update_apply ?? false);
    }
    if (settingsDetectorControl) {
      settingsDetectorControl.checked = Boolean(config?.ui?.detector_control ?? state.detectorControl ?? false);
    }
    if (settingsPixelMask) {
      settingsPixelMask.checked = Boolean(config?.ui?.pixel_mask ?? state.pixelMask ?? false);
    }
    fillHiddenTools(config?.ui?.hidden_tools ?? state.hiddenTools ?? []);
    if (settingsLanguage) {
      settingsLanguage.value = String(config?.ui?.language ?? state.language ?? "en");
    }
    if (settingsPixelLabelMin) {
      settingsPixelLabelMin.value = String(
        Number(config?.ui?.pixel_label_min_cell_px ?? state.pixelLabelMinCellPx ?? pixelLabelDefaultMinCellPx)
      );
    }
    if (settingsPixelLabelMax) {
      settingsPixelLabelMax.value = String(
        Number(config?.ui?.pixel_label_max_labels ?? state.pixelLabelMaxLabels ?? pixelLabelDefaultMaxLabels)
      );
    }
    if (settingsFrameCache) {
      settingsFrameCache.value = String(
        Number(config?.ui?.frame_cache_mb ?? state.frameCacheMb ?? FRAME_CACHE_DEFAULT_MB)
      );
    }
    if (settingsPixelLabelFormat) {
      settingsPixelLabelFormat.value = String(config?.ui?.pixel_label_format ?? state.pixelLabelFormat ?? "auto");
    }
    if (settingsCursorReadout) {
      settingsCursorReadout.value = normalizeCursorReadout(config?.ui?.cursor_readout ?? state.cursorReadout);
    }
    // Not in the config: the theme is this browser's, as the panel width is,
    // so two people on one shared ALBIS server each keep their own.
    if (settingsTheme) {
      settingsTheme.value = getThemeController().getPreference();
    }
    if (settingsPixelLabelDrag) {
      settingsPixelLabelDrag.checked = Boolean(
        config?.ui?.pixel_label_show_during_drag ?? state.pixelLabelShowDuringDrag
      );
    }

    settingsDataRoot.value = String(config?.data?.root ?? "");
    showEffectivePath(settingsDataRoot, effective?.data?.root);
    settingsAllowAbs.checked = Boolean(config?.data?.allow_abs_paths ?? true);
    settingsScanCache.value = String(Number(config?.data?.scan_cache_sec ?? 2.0));
    settingsMaxScanDepth.value = String(Number(config?.data?.max_scan_depth ?? -1));
    settingsMaxUpload.value = String(Number(config?.data?.max_upload_mb ?? 0));

    settingsLogLevel.value = String(config?.logging?.level ?? "INFO").toUpperCase();
    settingsLogDir.value = String(config?.logging?.dir ?? "");
    showEffectivePath(settingsLogDir, effective?.logging?.dir);
    if (settingsConfigPath) {
      settingsConfigPath.textContent = configPath || "-";
    }
    updateExternalAccessUi();
    captureRestartBaseline();
  }

  function collectSettingsForm() {
    const asInt = (value, fallback) => {
      const num = Number(value);
      if (!Number.isFinite(num)) return fallback;
      return Math.round(num);
    };
    const asFloat = (value, fallback) => {
      const num = Number(value);
      if (!Number.isFinite(num)) return fallback;
      return num;
    };

    return {
      server: {
        ...(loadedConfig?.server || {}),
        host: settingsServerExternal?.checked ? "0.0.0.0" : "127.0.0.1",
        port: Math.max(0, Math.min(65535, asInt(settingsServerPort?.value, 0))),
        reload: Boolean(settingsServerReload?.checked),
        ...(settingsAllowedHosts
          ? { allowed_hosts: parseAllowedHosts(settingsAllowedHosts.value) }
          : {}),
        ...(settingsCompression ? { compression: String(settingsCompression.value || "auto") } : {}),
      },
      launcher: {
        ...(loadedConfig?.launcher || {}),
        startup_timeout_sec: Math.max(0.1, asFloat(settingsStartupTimeout?.value, 10.0)),
        ...(settingsStartupHealthTimeout
          ? {
              startup_health_timeout_sec: Math.max(
                0.1,
                asFloat(settingsStartupHealthTimeout.value, 15.0),
              ),
            }
          : {}),
        open_browser: Boolean(settingsOpenBrowser?.checked),
      },
      data: {
        ...(loadedConfig?.data || {}),
        root: (settingsDataRoot?.value || "").trim(),
        allow_abs_paths: Boolean(settingsAllowAbs?.checked),
        scan_cache_sec: Math.max(0, asFloat(settingsScanCache?.value, 2.0)),
        max_scan_depth: Math.max(-1, asInt(settingsMaxScanDepth?.value, -1)),
        max_upload_mb: Math.max(0, asInt(settingsMaxUpload?.value, 0)),
      },
      logging: {
        ...(loadedConfig?.logging || {}),
        level: (settingsLogLevel?.value || "INFO").toUpperCase(),
        dir: (settingsLogDir?.value || "").trim(),
      },
      ui: {
        ...(loadedConfig?.ui || {}),
        detector_control: Boolean(settingsDetectorControl?.checked),
        ...(settingsPixelMask ? { pixel_mask: Boolean(settingsPixelMask.checked) } : {}),
        ...(settingsHiddenTools ? { hidden_tools: collectHiddenTools() } : {}),
        auto_check_updates: Boolean(settingsAutoCheckUpdates?.checked),
        allow_update_download: Boolean(settingsAllowUpdateDownload?.checked),
        allow_update_apply: Boolean(settingsAllowUpdateApply?.checked),
        pixel_label_min_cell_px: Math.max(
          8,
          Math.min(64, asInt(settingsPixelLabelMin?.value, state.pixelLabelMinCellPx || pixelLabelDefaultMinCellPx))
        ),
        pixel_label_max_labels: Math.max(
          100,
          Math.min(100000, asInt(settingsPixelLabelMax?.value, state.pixelLabelMaxLabels || pixelLabelDefaultMaxLabels))
        ),
        frame_cache_mb: Math.max(
          0,
          Math.min(4096, asInt(settingsFrameCache?.value, state.frameCacheMb ?? FRAME_CACHE_DEFAULT_MB))
        ),
        pixel_label_format: (() => {
          const format = String(settingsPixelLabelFormat?.value || "auto").toLowerCase();
          return format === "integer" || format === "scientific" ? format : "auto";
        })(),
        pixel_label_show_during_drag: Boolean(settingsPixelLabelDrag?.checked),
        cursor_readout: normalizeCursorReadout(settingsCursorReadout?.value),
        language: String(settingsLanguage?.value || state.language || "en"),
      },
    };
  }

  function applyUiSettings(uiConfig, options = {}) {
    const { source = "config" } = options;
    const cfg = uiConfig && typeof uiConfig === "object" ? uiConfig : {};
    if (typeof cfg.auto_check_updates !== "undefined") {
      state.autoCheckUpdates = Boolean(cfg.auto_check_updates);
    }
    if (typeof cfg.detector_control !== "undefined") {
      state.detectorControl = Boolean(cfg.detector_control);
      setDetectorControlEnabled?.(state.detectorControl);
    }
    if (typeof cfg.pixel_mask !== "undefined") {
      state.pixelMask = Boolean(cfg.pixel_mask);
      setPixelMaskEnabled?.(state.pixelMask);
    }
    if (typeof cfg.hidden_tools !== "undefined") {
      setHiddenTools?.(normalizeHiddenTools(cfg.hidden_tools));
    }
    const minCell = Number(cfg.pixel_label_min_cell_px);
    if (Number.isFinite(minCell)) {
      state.pixelLabelMinCellPx = Math.max(8, Math.min(64, Math.round(minCell)));
    }
    const maxLabels = Number(cfg.pixel_label_max_labels);
    if (Number.isFinite(maxLabels)) {
      state.pixelLabelMaxLabels = Math.max(100, Math.min(100000, Math.round(maxLabels)));
    }
    const frameCacheMb = Number(cfg.frame_cache_mb);
    if (Number.isFinite(frameCacheMb)) {
      state.frameCacheMb = Math.max(0, Math.min(4096, Math.round(frameCacheMb)));
    }
    const format = String(cfg.pixel_label_format || "").toLowerCase();
    if (format === "auto" || format === "integer" || format === "scientific") {
      state.pixelLabelFormat = format;
    }
    if (typeof cfg.cursor_readout !== "undefined") {
      state.cursorReadout = normalizeCursorReadout(cfg.cursor_readout);
    }
    if (typeof cfg.pixel_label_show_during_drag !== "undefined") {
      state.pixelLabelShowDuringDrag = Boolean(cfg.pixel_label_show_during_drag);
    }
    if (typeof cfg.language !== "undefined") {
      const applied = applyLanguagePreference?.(String(cfg.language || "en"), { source });
      if (typeof applied === "string" && applied) {
        state.language = applied;
      }
    }
  }

  if (settingsTabs) {
    settingsTabs.addEventListener("click", (event) => {
      const button = event.target.closest("[data-settings-tab]");
      if (button) showSettingsTab(button.dataset.settingsTab);
    });
  }

  // The theme is this browser's, not the server's: it applies as it is picked,
  // so the choice can be seen before saving, and does not wait for (or depend
  // on) the config being written. Closing without saving puts back the theme
  // the dialog opened with.
  let themeAtOpen = null;
  settingsTheme?.addEventListener("change", () => {
    getThemeController().applyPreference(normalizeThemePreference(settingsTheme.value));
  });

  if (settingsModal) {
    // One delegated listener rather than ten: any edit re-evaluates the note.
    settingsModal.addEventListener("input", updateRestartNote);
    settingsModal.addEventListener("change", updateRestartNote);
  }

  function closeSettingsModal({ restoreFocus = true } = {}) {
    if (themeAtOpen !== null) {
      getThemeController().applyPreference(themeAtOpen);
      themeAtOpen = null;
    }
    settingsRequestId += 1;
    closeModal(settingsModal, { restoreFocus });
    setSettingsModalBusy(false);
    setSettingsMessage("");
  }

  async function openSettingsModal(tab = "viewer") {
    closeMenu();
    if (!settingsModal) return;
    const requestId = ++settingsRequestId;
    themeAtOpen = getThemeController().getPreference();
    showSettingsTab(typeof tab === "string" ? tab : "viewer");
    openModal(settingsModal, { focusTarget: settingsClose });
    setSettingsModalBusy(true);
    setSettingsMessage(t("settings.message.loading"), false, true);
    try {
      const payload = await fetchJSON(`${apiBase}/settings`);
      if (requestId !== settingsRequestId) return;
      const config = payload?.config || {};
      fillSettingsForm(config, payload?.path || "", payload?.effective || null);
      applyEnvOverrides(payload?.env_overrides);
      applyConfigLoadError(payload?.load_error, payload?.path);
      applyUiSettings(config?.ui, { source: "config" });
      updateExternalAccessUi();
      // Nothing to say until something happens: a standing "edit and save"
      // read as a status and hid the messages that are one.
      setSettingsMessage("");
    } catch (err) {
      if (requestId !== settingsRequestId) return;
      console.error(err);
      setSettingsMessage(t("settings.message.load_failed"), true);
    } finally {
      if (requestId === settingsRequestId) {
        setSettingsModalBusy(false);
      }
    }
  }

  async function saveSettingsFromModal(closeAfter = false) {
    if (!settingsSave || settingsModalBusy) return;
    const config = collectSettingsForm();
    // Kept, whatever the server answers: it is not part of the config.
    if (settingsTheme) {
      getThemeController().applyPreference(normalizeThemePreference(settingsTheme.value));
      themeAtOpen = null;
    }
    setSettingsModalBusy(true);
    setSettingsMessage(t("settings.message.saving"), false, true);
    try {
      const data = await fetchJSONWithInit(`${apiBase}/settings`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ config }),
      });
      fillSettingsForm(data?.config || config, data?.path || "", data?.effective || null);
      applyEnvOverrides(data?.env_overrides);
      applyConfigLoadError(data?.load_error, data?.path);
      applyUiSettings(data?.config?.ui || config?.ui, { source: "user" });
      core.overlayRender.schedulePixelOverlay();
      updateExternalAccessUi();
      setStatus(t("status.settings.saved"), { tone: "success" });
      if (closeAfter) {
        closeSettingsModal();
      }
    } catch (err) {
      console.error(err);
      // The server's own reason when it gave one ("server.port must be ..."),
      // else the translated failure.
      const detail = String(err?.detail || err?.message || "").trim();
      setSettingsMessage(detail || t("settings.message.save_failed"), true);
    } finally {
      setSettingsModalBusy(false);
    }
  }

  /** The settings read at startup: the ui section applied, and which keys
   * the environment decides kept, so a dialog can tell before offering to
   * change one. */
  function applyLoadedSettings(payload) {
    applyEnvOverrides(payload?.env_overrides);
    // Once a session: a user with a broken file rarely opens Settings to look.
    if (applyConfigLoadError(payload?.load_error, payload?.path) && !configLoadErrorAnnounced) {
      configLoadErrorAnnounced = true;
      notifyWarning(t("status.config_load_error"));
    }
    applyUiSettings(payload?.config?.ui, { source: "config" });
  }

  function isEnvOverridden(key) {
    return envOverrides.includes(key);
  }

  /** Untick "Check for updates on startup" and save, changing nothing else:
   * the update dialog's own opt-out. "locked" when the environment sets the
   * key, where saving would be ignored at the next start; a failed save
   * throws, with the server's reason as `detail`. */
  async function disableStartupUpdateCheck() {
    const payload = await fetchJSON(`${apiBase}/settings`);
    applyEnvOverrides(payload?.env_overrides);
    applyConfigLoadError(payload?.load_error, payload?.path);
    if (isEnvOverridden("ui.auto_check_updates")) return "locked";
    const current = payload?.config || {};
    const config = { ...current, ui: { ...(current.ui || {}), auto_check_updates: false } };
    const data = await fetchJSONWithInit(`${apiBase}/settings`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ config }),
    });
    applyEnvOverrides(data?.env_overrides);
    applyConfigLoadError(data?.load_error, data?.path);
    applyUiSettings(data?.config?.ui || config.ui, { source: "user" });
    if (settingsAutoCheckUpdates) settingsAutoCheckUpdates.checked = false;
    return "saved";
  }

  settingsServerExternal?.addEventListener("change", handleExternalAccessToggle);
  settingsModal?.addEventListener("click", (event) => {
    const preset = event.target.closest?.("[data-tool-preset]");
    if (!preset || settingsHiddenTools?.disabled) return;
    fillHiddenTools(TOOL_PRESETS[preset.dataset.toolPreset] || []);
  });
  onLanguageChange(() => {
    updateExternalAccessUi();
  });
  updateExternalAccessUi();

  /**
   * Fill a path field from the operating system's own folder chooser, the same
   * one the image and export paths use.
   *
   * Typing a path into a settings field means getting it exactly right with no
   * feedback until the next restart, and these two fields decide where ALBIS
   * reads data from and writes logs to -- a typo in either is discovered late
   * and confusingly.
   */
  async function browseIntoPathField(input, purpose) {
    if (!input || input.disabled) return;
    try {
      // `purpose` titles the chooser: both of these used to open saying
      // "Select Auto Load folder", which is neither of them.
      const picked = await chooseNativePath(apiBase, { kind: "folder", purpose });
      if (!picked) return;
      // Trailing separator stripped to match what the other pickers store, so
      // the same folder does not read two ways across the config.
      input.value = picked.replace(/[\\/]+$/, "");
      // The field is watched for edits elsewhere; a programmatic assignment
      // fires nothing, so say so explicitly.
      input.dispatchEvent(new window.Event("input", { bubbles: true }));
      input.dispatchEvent(new window.Event("change", { bubbles: true }));
    } catch (err) {
      console.error(err);
      setStatus(t("status.settings.browse_failed"), { tone: "error", detail: failureDetail(err) });
    }
  }

  settingsDataRootBrowse?.addEventListener("click", () =>
    browseIntoPathField(settingsDataRoot, "data_root")
  );
  settingsLogDirBrowse?.addEventListener("click", () =>
    browseIntoPathField(settingsLogDir, "log_dir")
  );

  return {
    applyLoadedSettings,
    applyUiSettings,
    closeSettingsModal,
    disableStartupUpdateCheck,
    isEnvOverridden,
    openSettingsModal,
    saveSettingsFromModal,
    showSettingsTab,
  };
}
