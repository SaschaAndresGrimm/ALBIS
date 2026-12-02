import { describe, expect, it, vi } from "vitest";

import { createSurfaceWindowLink } from "../modules/surface_window_link.js";

/** Two ends of one channel: what one posts, the other receives. */
function channelPair() {
  const ends = [];
  const make = () => {
    const end = {
      onmessage: null,
      posted: [],
      postMessage(data) {
        end.posted.push(data);
        ends.filter((other) => other !== end).forEach((other) => other.onmessage?.({ data }));
      },
    };
    ends.push(end);
    return end;
  };
  return { make };
}

function setup() {
  const pair = channelPair();
  const popup = { closed: false, focus: vi.fn(), close: vi.fn(() => (popup.closed = true)) };
  const listeners = {};
  const windowObj = {
    open: vi.fn(() => popup),
    crypto: { randomUUID: () => "id-1" },
    addEventListener: (type, fn) => (listeners[type] = fn),
  };
  const onReady = vi.fn();
  const onChange = vi.fn();
  const link = createSurfaceWindowLink({ windowObj, createChannel: () => pair.make(), onReady, onChange });
  const other = pair.make();
  return { link, popup, windowObj, listeners, onReady, onChange, other };
}

describe("the main window's link to the 3D window", () => {
  it("opens surface.html with an id, and counts it open once it says it is ready", () => {
    const { link, windowObj, other, onReady, onChange } = setup();
    expect(link.open()).toBe(true);
    expect(windowObj.open).toHaveBeenCalledWith("surface.html?id=id-1", "albis-surface-id-1", expect.any(String));
    expect(link.isOpen()).toBe(false);
    other.postMessage({ type: "ready", id: "id-1" });
    expect(link.isOpen()).toBe(true);
    expect(onReady).toHaveBeenCalledTimes(1);
    expect(onChange).toHaveBeenLastCalledWith(true);
  });

  it("ignores another window's messages", () => {
    const { link, other } = setup();
    link.open();
    other.postMessage({ type: "ready", id: "id-2" });
    expect(link.isOpen()).toBe(false);
  });

  it("sends the scene only while the window is open", () => {
    const { link, other } = setup();
    const received = vi.fn();
    other.onmessage = (event) => received(event.data);
    link.open();
    link.sendScene({ caption: "early" });
    expect(received).not.toHaveBeenCalled();
    other.postMessage({ type: "ready", id: "id-1" });
    link.sendScene({ caption: "now" });
    expect(received).toHaveBeenCalledWith({ type: "scene", id: "id-1", scene: { caption: "now" } });
  });

  it("is closed when the window says so, and open again after it reloads", () => {
    const { link, other, onChange } = setup();
    link.open();
    other.postMessage({ type: "ready", id: "id-1" });
    other.postMessage({ type: "closed", id: "id-1" });
    expect(link.isOpen()).toBe(false);
    expect(onChange).toHaveBeenLastCalledWith(false);
    other.postMessage({ type: "ready", id: "id-1" });
    expect(link.isOpen()).toBe(true);
  });

  it("brings an open window to the front instead of opening another", () => {
    const { link, popup, windowObj } = setup();
    link.open();
    link.open();
    expect(windowObj.open).toHaveBeenCalledTimes(1);
    expect(popup.focus).toHaveBeenCalled();
  });

  it("says so when the browser blocks the window", () => {
    const { link, windowObj } = setup();
    windowObj.open.mockReturnValue(null);
    expect(link.open()).toBe(false);
  });

  it("closes the window, and counts one that vanished without a word as closed", () => {
    const { link, popup, other } = setup();
    link.open();
    other.postMessage({ type: "ready", id: "id-1" });
    popup.closed = true;
    expect(link.isOpen()).toBe(false);
    link.open();
    other.postMessage({ type: "ready", id: "id-1" });
    link.close();
    expect(link.isOpen()).toBe(false);
  });

  it("tells the window when the main window goes", () => {
    const { link, listeners, other } = setup();
    const received = vi.fn();
    other.onmessage = (event) => received(event.data);
    link.open();
    listeners.pagehide();
    expect(received).toHaveBeenCalledWith({ type: "detached", id: "id-1" });
  });

  it("is not there without a BroadcastChannel", () => {
    expect(createSurfaceWindowLink({ windowObj: {}, createChannel: () => null })).toBeNull();
  });
});
