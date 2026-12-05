import { describe, expect, it } from "vitest";

import {
  isRetryableFailure,
  isStartConflict,
  isStartRefusal,
  normalizeApplyStatus,
  normalizeDownloadStatus,
} from "../modules/update_download_utils.js";

describe("update download decisions", () => {
  it("treats only 400 and 403 as a refusal", () => {
    expect(isStartRefusal({ status: 403 })).toBe(true);
    expect(isStartRefusal({ status: 400 })).toBe(true);
    // A lost request, a server error and "one is running" are worth another look.
    expect(isStartRefusal({ status: 0 })).toBe(false);
    expect(isStartRefusal({ status: 500 })).toBe(false);
    expect(isStartRefusal({ status: 409 })).toBe(false);
    expect(isStartRefusal(undefined)).toBe(false);
  });

  it("recognises a start that found a download already running", () => {
    expect(isStartConflict({ status: 409 })).toBe(true);
    expect(isStartConflict({ status: 403 })).toBe(false);
  });

  it("offers a retry only for a download that broke off", () => {
    expect(isRetryableFailure({ checksum: "pending", signature: "pending" })).toBe(true);
    expect(isRetryableFailure({ checksum: "mismatch", signature: "pending" })).toBe(false);
    expect(isRetryableFailure({ checksum: "verified", signature: "invalid" })).toBe(false);
    expect(isRetryableFailure({ checksum: "pending" }, { refused: true })).toBe(false);
  });

  it("normalizes an unknown status to idle and fills the defaults", () => {
    const normalized = normalizeDownloadStatus({ status: "exploded", bytes_total: "12" });
    expect(normalized.status).toBe("idle");
    expect(normalized.bytes_total).toBe(12);
    expect(normalized.checksum).toBe("pending");
    expect(normalizeDownloadStatus({ status: "cancelled" }).status).toBe("cancelled");
  });

  it("normalizes an unknown install status to idle", () => {
    expect(normalizeApplyStatus({ status: "weird" })).toEqual({
      status: "idle",
      message: "",
      refusal: "",
    });
    expect(normalizeApplyStatus({ status: "applied", refusal: "busy" }).refusal).toBe("busy");
  });
});
