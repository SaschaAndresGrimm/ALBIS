/**
 * The 3D view in a window of its own (surface.html), opened from the 3D card
 * in the main window's panel, so the view can be as large as the screen while
 * the image stays where the box is drawn and moved.
 *
 * It measures nothing itself: the main window sends the box's grid and its
 * colours whenever the box, the frame or the contrast change
 * (surface_window_utils.js), and this window turns, zooms and draws it like
 * the card (roi_surface_view.js). Wire mesh and Log height are the card's,
 * stored in the same place. The theme follows the main window through
 * localStorage, the language through the messages.
 */

import { applyI18nToDom, getLanguage, initializeI18n, setLanguage, t } from "./i18n.js";
import { formatStat } from "./format_utils.js";
import { createPlotTheme } from "./plot_theme.js";
import { composeRoiPlotPng } from "./roi_plot_png_utils.js";
import { createSurfaceView, readSurfaceSettings, saveSurfaceSettings } from "./roi_surface_view.js";
import { THEME_CHANGE_EVENT, THEME_STORAGE_KEY, getThemeController } from "./theme.js";
import {
  SURFACE_WINDOW_CHANNEL,
  SURFACE_WINDOW_MESSAGE,
  readSurfaceWindowId,
  readSurfaceWindowMessage,
} from "./surface_window_utils.js";

/** Wires surface.html; returns what the tests look at. */
export async function startSurfaceWindow({ windowObj = window, doc = document, createChannel } = {}) {
  await initializeI18n().catch((error) => console.warn("3D window: locales did not load", error));
  applyI18nToDom(doc);
  const theme = getThemeController();
  const plotTheme = createPlotTheme();

  const root = doc.querySelector("[data-surface-window]");
  const canvas = root.querySelector("canvas");
  const wireBox = root.querySelector("[data-surface-wire]");
  const logBox = root.querySelector("[data-surface-log]");
  const captionEl = root.querySelector("[data-surface-caption]");

  const id = readSurfaceWindowId(windowObj.location?.search);
  let settings = readSurfaceSettings();
  // Until the main window answers, and after it has gone.
  let notice = id ? "roi.surface.window_waiting" : "roi.surface.window_no_link";
  let caption = "";
  let filename = "";

  const view = createSurfaceView({
    canvas,
    message: root.querySelector(".roi-surface-message"),
    note: root.querySelector(".roi-surface-note"),
    callbacks: {
      getWire: () => settings.wire,
      getLog: () => settings.log,
      getNotice: () => (notice ? t(notice) : ""),
      formatStat,
    },
  });

  function syncText() {
    const title = t("analysis.roi.plot.surface");
    doc.title = caption ? `${title} · ${caption}` : `${title} · ALBIS`;
    if (captionEl) {
      captionEl.textContent = caption;
      captionEl.title = caption;
    }
  }

  function syncOptions() {
    if (wireBox) wireBox.checked = settings.wire;
    if (logBox) logBox.checked = settings.log;
  }

  wireBox?.addEventListener("change", () => {
    settings = { ...settings, wire: Boolean(wireBox.checked) };
    saveSurfaceSettings({ wire: settings.wire });
    view.schedule();
  });
  logBox?.addEventListener("change", () => {
    settings = { ...settings, log: Boolean(logBox.checked) };
    saveSurfaceSettings({ log: settings.log });
    view.schedule();
  });
  root.querySelector("[data-surface-reset]")?.addEventListener("click", () => view.resetView());
  root.querySelector("[data-surface-png]")?.addEventListener("click", () => exportPng());

  function exportPng() {
    if (!canvas?._roiPlotMeta) return;
    const rootStyle = windowObj.getComputedStyle(doc.documentElement);
    const image = composeRoiPlotPng({
      source: canvas,
      title: t("analysis.roi.plot.surface"),
      caption,
      dpr: windowObj.devicePixelRatio || 1,
      colors: {
        background: rootStyle.getPropertyValue("--surface-0").trim() || plotTheme.bg,
        plot: plotTheme.bg,
        text: plotTheme.text,
        muted: plotTheme.axis,
      },
      createCanvas: (width, height) => Object.assign(doc.createElement("canvas"), { width, height }),
    });
    image?.toBlob((blob) => {
      if (!blob) return;
      const link = doc.createElement("a");
      link.href = URL.createObjectURL(blob);
      link.download = filename || "3d_view.png";
      link.click();
      URL.revokeObjectURL(link.href);
    }, "image/png");
  }

  // The theme chosen in the main window, and anything else it stores for both.
  windowObj.addEventListener("storage", (event) => {
    if (event.key === THEME_STORAGE_KEY) theme.applyPreference(event.newValue);
  });
  windowObj.addEventListener(THEME_CHANGE_EVENT, () => view.schedule());

  let channel = null;
  try {
    const make =
      createChannel ||
      ((name) => (typeof windowObj.BroadcastChannel === "function" ? new windowObj.BroadcastChannel(name) : null));
    channel = id ? make(SURFACE_WINDOW_CHANNEL) : null;
  } catch {
    channel = null;
  }
  if (id && !channel) notice = "roi.surface.window_no_link";

  const post = (type) => {
    try {
      channel?.postMessage({ type, id });
    } catch (error) {
      console.warn("3D window message failed", error);
    }
  };

  if (channel) {
    channel.onmessage = (event) => {
      const message = readSurfaceWindowMessage(event?.data, id);
      if (!message) return;
      if (message.type === SURFACE_WINDOW_MESSAGE.detached) {
        notice = "roi.surface.window_detached";
        view.setScene(null);
        return;
      }
      if (message.type !== SURFACE_WINDOW_MESSAGE.scene) return;
      const { scene } = message;
      notice = "";
      if (scene.language && scene.language !== getLanguage()) {
        setLanguage(scene.language, { persist: false, applyDom: true });
      }
      caption = scene.caption;
      filename = scene.filename;
      syncText();
      view.setScene(scene);
    };
    windowObj.addEventListener("pagehide", () => post(SURFACE_WINDOW_MESSAGE.closed));
    post(SURFACE_WINDOW_MESSAGE.ready);
  }

  syncOptions();
  syncText();
  view.schedule();
  return {
    view,
    get notice() {
      return notice;
    },
  };
}
