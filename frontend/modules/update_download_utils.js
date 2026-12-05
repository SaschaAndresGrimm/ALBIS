/**
 * Pure decisions for the update dialog's in-app download and install: what
 * the backend's status means and what the user may do next. No DOM, no network.
 */

export const RUNNING_DOWNLOAD_STATES = ["downloading", "verifying"];

const DOWNLOAD_STATES = ["idle", ...RUNNING_DOWNLOAD_STATES, "ready", "failed", "cancelled"];

// Polls that fail in a row before the dialog stops waiting on a backend that
// has gone away. At the 500 ms poll interval this is ten seconds.
export const MAX_POLL_FAILURES = 20;

export function normalizeDownloadStatus(payload) {
  const status = String(payload?.status || "idle");
  return {
    status: DOWNLOAD_STATES.includes(status) ? status : "idle",
    name: String(payload?.name || ""),
    path: String(payload?.path || ""),
    bytes_downloaded: Number(payload?.bytes_downloaded) || 0,
    bytes_total: Number(payload?.bytes_total) || 0,
    sha256: String(payload?.sha256 || ""),
    checksum: String(payload?.checksum || "pending"),
    signature: String(payload?.signature || "pending"),
    message: String(payload?.message || ""),
  };
}

export function normalizeApplyStatus(payload) {
  const status = String(payload?.status || "idle");
  return {
    status: ["idle", "applying", "applied", "failed"].includes(status) ? status : "idle",
    message: String(payload?.message || ""),
    refusal: String(payload?.refusal || ""),
  };
}

/**
 * Whether a failed start is the backend saying no, which asking again would
 * not change: 403 (in-app downloads are switched off) or 400 (a request it
 * will never act on). A network error, a server error or a 409 (one is
 * already running) is not a refusal.
 */
export function isStartRefusal(err) {
  return err?.status === 400 || err?.status === 403;
}

/** Whether a start failed because a download is already running. */
export function isStartConflict(err) {
  return err?.status === 409;
}

/**
 * Whether a failed download is worth another try. A file that failed its
 * checksum or signature check would fail it again, and a refused start would
 * be refused again; a download that broke off (network, timeout, disk) is not
 * either of those.
 */
export function isRetryableFailure(download, { refused = false } = {}) {
  if (refused) return false;
  return download?.checksum !== "mismatch" && download?.signature !== "invalid";
}

/**
 * The key for what a failed download says. The backend's own `message` is
 * English and meant for the log and API callers, so the dialog never shows
 * it: the status fields say everything the user needs, in their language.
 */
export function downloadFailureKey(download) {
  if (download?.signature === "invalid") return "update_check.download.untrusted";
  if (download?.checksum === "mismatch") return "update_check.download.mismatch";
  return "update_check.download.failed";
}

/**
 * The key for an install that has finished. A message beside `applied` means
 * ALBIS could not close itself (the only case the backend sets one), so the
 * user has to.
 */
export function appliedNoteKey(applyStatus) {
  return applyStatus?.message ? "update_check.apply.close_to_finish" : "update_check.apply.applied";
}
