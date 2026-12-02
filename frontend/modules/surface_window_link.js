/**
 * The main window's end of the 3D view's own window: opening it, knowing
 * whether it is open, and sending it what to show (surface_window_utils.js
 * has the messages).
 *
 * The window is "open" from when it says it is ready until it says it is
 * closing. A reload of the 3D window closes and opens it again under the same
 * id, so the link keeps listening for that id until another window replaces
 * it.
 */

import {
  SURFACE_WINDOW_CHANNEL,
  SURFACE_WINDOW_MESSAGE,
  readSurfaceWindowMessage,
  surfaceWindowUrl,
} from "./surface_window_utils.js";

const WINDOW_FEATURES = "popup=yes,width=960,height=720";

function createId(windowObj) {
  const cryptoObj = windowObj?.crypto;
  if (typeof cryptoObj?.randomUUID === "function") return cryptoObj.randomUUID();
  return `${Date.now().toString(36)}-${Math.random().toString(36).slice(2)}`;
}

/**
 * `onReady()` asks for the scene to send now, `onChange(open)` follows the
 * window opening and closing. Returns null where there is no BroadcastChannel.
 */
export function createSurfaceWindowLink({ windowObj = window, createChannel, onReady = () => {}, onChange = () => {} } = {}) {
  const makeChannel =
    createChannel ||
    ((name) => (typeof windowObj?.BroadcastChannel === "function" ? new windowObj.BroadcastChannel(name) : null));
  let channel = null;
  try {
    channel = makeChannel(SURFACE_WINDOW_CHANNEL);
  } catch {
    channel = null;
  }
  if (!channel) return null;

  let id = "";
  let opened = null;
  let open = false;

  function setOpen(next) {
    if (open === next) return;
    open = next;
    onChange(open);
  }

  function post(type, extra = {}) {
    if (!id) return;
    try {
      channel.postMessage({ type, id, ...extra });
    } catch (error) {
      console.warn("3D window message failed", error);
    }
  }

  channel.onmessage = (event) => {
    const message = readSurfaceWindowMessage(event?.data, id);
    if (!message) return;
    if (message.type === SURFACE_WINDOW_MESSAGE.ready) {
      setOpen(true);
      onReady();
    } else if (message.type === SURFACE_WINDOW_MESSAGE.closed) {
      setOpen(false);
    }
  };

  windowObj?.addEventListener?.("pagehide", () => post(SURFACE_WINDOW_MESSAGE.detached));

  /** Open the window, or bring it to the front if it is open. False when the browser blocked it. */
  function openWindow() {
    if (opened && !opened.closed) {
      opened.focus?.();
      return true;
    }
    const nextId = createId(windowObj);
    const win = windowObj.open(surfaceWindowUrl(nextId), `albis-surface-${nextId}`, WINDOW_FEATURES);
    if (!win) return false;
    id = nextId;
    opened = win;
    return true;
  }

  function closeWindow() {
    try {
      opened?.close?.();
    } catch {
      // Already gone.
    }
    opened = null;
    id = "";
    setOpen(false);
  }

  /** Whether it is open; a window closed without saying so (a crash) counts as closed. */
  function isOpen() {
    if (open && opened?.closed) closeWindow();
    return open;
  }

  function sendScene(scene) {
    if (open) post(SURFACE_WINDOW_MESSAGE.scene, { scene });
  }

  return { open: openWindow, close: closeWindow, isOpen, sendScene };
}
