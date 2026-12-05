import { afterEach, describe, expect, it, vi } from "vitest";

vi.mock("../modules/i18n.js", () => ({ t: (key, vars) => (vars ? `${key} ${JSON.stringify(vars)}` : key) }));

import { createQuitController } from "../modules/quit_controller.js";

function setup({ canQuit = true, busy = [], confirm = true, responses = [{ status: 200 }] } = {}) {
  document.body.innerHTML = `<button id="quit" hidden></button>`;
  const sent = [];
  const urls = [];
  global.fetch = vi.fn(async (url, init) => {
    urls.push(String(url));
    sent.push(JSON.parse(init.body));
    const next = responses.shift() || { status: 200 };
    return { ok: next.status < 300, status: next.status, json: async () => next.body || { status: "stopping" } };
  });
  const showConfirmDialog = vi.fn(async () => confirm);
  const setStatus = vi.fn();
  const state = { canQuit };
  const controller = createQuitController({
    apiBase: "/api",
    state,
    elements: { menuItem: document.getElementById("quit") },
    callbacks: { collectBusyWork: () => busy, showConfirmDialog, setStatus },
  });
  return { controller, state, sent, urls, showConfirmDialog, setStatus };
}

describe("File -> Quit ALBIS", () => {
  afterEach(() => {
    delete global.fetch;
  });

  it("is shown only when the server can be stopped from here", () => {
    const { controller, state } = setup({ canQuit: false });
    const item = document.getElementById("quit");
    expect(item.hidden).toBe(true);
    state.canQuit = true;
    controller.sync();
    expect(item.hidden).toBe(false);
  });

  it("quits at once when nothing is running, and says ALBIS has stopped", async () => {
    const { controller, sent, showConfirmDialog } = setup();
    expect(await controller.quit()).toBe(true);
    expect(showConfirmDialog).not.toHaveBeenCalled();
    expect(sent).toEqual([{ force: false }]);
    expect(document.querySelector(".albis-stopped").textContent).toContain("quit.stopped_title");
  });

  it("asks first while this tab has work running, and stays when told to", async () => {
    const declined = setup({ busy: ["data_export"], confirm: false });
    expect(await declined.controller.quit()).toBe(false);
    expect(declined.sent).toEqual([]);
    const agreed = setup({ busy: ["data_export"], confirm: true });
    expect(await agreed.controller.quit()).toBe(true);
    expect(agreed.sent).toEqual([{ force: true }]);
  });

  it("asks about the server's own work too, then forces", async () => {
    const { controller, sent, showConfirmDialog } = setup({
      responses: [{ status: 409, body: { detail: { code: "busy", busy: ["series_sum"] } } }, { status: 200 }],
    });
    expect(await controller.quit()).toBe(true);
    expect(showConfirmDialog.mock.calls[0][0].message).toContain("quit.busy.series_sum");
    expect(sent).toEqual([{ force: false }, { force: true }]);
  });

  it("sends one request for a double click", async () => {
    // `stopping` is set only once the request succeeds, so a second click
    // while the first was on its way sent it again: Quit and Open Disk Image
    // opened the disk image twice.
    const { controller, sent } = setup();
    const [first, second] = await Promise.all([controller.quit(), controller.quit()]);
    expect(first).toBe(true);
    expect(second).toBe(false);
    expect(sent).toEqual([{ force: false }]);
  });

  it("says so when the server could not stop", async () => {
    const { controller, setStatus } = setup({ responses: [{ status: 503 }] });
    expect(await controller.quit()).toBe(false);
    // With the cause under it: the server answered 503.
    expect(setStatus).toHaveBeenCalledWith("quit.failed", { tone: "error", detail: "http.error.server" });
    expect(document.querySelector(".albis-stopped")).toBeNull();
  });

  it("quits through the update's endpoint, with the install steps on the stopped page", async () => {
    const { controller, urls } = setup();
    const done = await controller.quit({
      endpoint: "update-download/open-and-quit",
      stoppedText: "Drag ALBIS to Applications.",
      failedText: "ALBIS could not show the update.",
    });
    expect(done).toBe(true);
    expect(urls).toEqual(["/api/update-download/open-and-quit"]);
    expect(document.querySelector(".albis-stopped").textContent).toContain(
      "Drag ALBIS to Applications.",
    );
  });

  it("reports the update's own failure, and ALBIS stays", async () => {
    const { controller, setStatus } = setup({ responses: [{ status: 502 }] });
    const done = await controller.quit({
      endpoint: "update-download/open-and-quit",
      failedText: "ALBIS could not show the update.",
    });
    expect(done).toBe(false);
    expect(setStatus.mock.calls[0][0]).toBe("ALBIS could not show the update.");
    expect(document.querySelector(".albis-stopped")).toBeNull();
  });
});
