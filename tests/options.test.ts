import { describe, expect, it } from "vitest";
import type { Message } from "../src/index";
import { createMessageQueue } from "../src/index";

describe("option validation", () => {
  it("rejects a non-positive maxAttempts", () => {
    expect(() => createMessageQueue({ maxAttempts: 0 })).toThrow(TypeError);
    expect(() => createMessageQueue({ maxAttempts: -1 })).toThrow(TypeError);
    expect(() => createMessageQueue({ maxAttempts: Number.NaN })).toThrow(TypeError);
  });

  it("rejects a non-positive maxProcessingTime", () => {
    expect(() => createMessageQueue({ maxProcessingTime: 0 })).toThrow(TypeError);
    expect(() => createMessageQueue({ maxProcessingTime: -5 })).toThrow(TypeError);
  });

  it("rejects a non-positive delayTime", async () => {
    const queue = createMessageQueue<string>();
    await expect(queue.addMessage({ data: "x" }, -10)).rejects.toThrow(TypeError);
  });

  it("accepts an empty options object and no options at all", () => {
    expect(() => createMessageQueue()).not.toThrow();
    expect(() => createMessageQueue({})).not.toThrow();
  });
});

describe("queue flavours", () => {
  it("a plain queue rejects a message that carries a groupId", async () => {
    const queue = createMessageQueue<string>();
    const smuggled = { data: "x", groupId: "g" } as unknown as Message<string>;
    await expect(queue.addMessage(smuggled)).rejects.toThrow(TypeError);
    expect(queue.size()).toBe(0);
  });

  it("a grouped queue rejects a message without a groupId", async () => {
    const queue = createMessageQueue<string>({ grouped: true });
    // @ts-expect-error groupId is required on a grouped queue
    await expect(queue.addMessage({ data: "x" })).rejects.toThrow(TypeError);
  });

  it("grouped: false behaves as a plain queue", async () => {
    const queue = createMessageQueue<string>({ grouped: false });
    const message = await queue.addMessage({ data: "plain" });
    expect(message.data).toBe("plain");
  });
});
