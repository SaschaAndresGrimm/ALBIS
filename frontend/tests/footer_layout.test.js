import fs from "node:fs";
import path from "node:path";

import { describe, expect, it } from "vitest";

/**
 * The status bar's entries in order. The cursor readout changes length with
 * every mouse move -- more digits, an XDS reflection's note -- and when it sat
 * before the flags (Sum of 100 frames, Flatfielded, Inpainted) they jumped
 * left and right with it. It is the last entry, so only its own end moves.
 */
describe("the status bar", () => {
  const html = fs.readFileSync(path.join(process.cwd(), "frontend", "index.html"), "utf8");
  const doc = new DOMParser().parseFromString(html, "text/html");
  const ids = [...doc.querySelectorAll(".viewer-footer-main > *")].map((element) => element.id);

  it("puts the cursor readout last, the pixel then the XDS reflection, after the flags that stay", () => {
    expect(ids.slice(-2)).toEqual(["footer-cursor", "footer-reflection"]);
    for (const flag of ["footer-frame-sum", "footer-flatfielded", "footer-inpainted"]) {
      expect(ids.indexOf(flag)).toBeLessThan(ids.indexOf("footer-cursor"));
    }
  });

  it("keeps the status and the zoom in front, where they were", () => {
    expect(ids.slice(0, 3)).toEqual(["status", "footer-file", "footer-zoom"]);
  });
});
