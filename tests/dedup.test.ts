import { describe, expect, it } from "vitest";
import { createMessageQueue } from "../src/index";
import { sleep, until } from "./helpers";

describe("deduplication", () => {
  it("a newer message with the same deduplicationId replaces the queued one", async () => {
    const queue = createMessageQueue<string>();
    const seen: string[] = [];

    await queue.addMessage({ data: "draft v1", deduplicationId: "doc:1" });
    await queue.addMessage({ data: "draft v2", deduplicationId: "doc:1" });
    await queue.addMessage({ data: "draft v3", deduplicationId: "doc:1" });
    expect(queue.size()).toBe(1);

    queue.addHandler(async (input) => {
      seen.push(input.message.data);
      return true;
    });

    await until(() => seen.length === 1);
    await sleep(30);
    expect(seen).toEqual(["draft v3"]); // delivered once, latest payload wins
  });

  it("replacement keeps the unit's position in the queue", async () => {
    const queue = createMessageQueue<string>();
    const seen: string[] = [];

    await queue.addMessage({ data: "first v1", deduplicationId: "d" });
    await queue.addMessage({ data: "second" });
    await queue.addMessage({ data: "first v2", deduplicationId: "d" });

    queue.addHandler(async (input) => {
      seen.push(input.message.data);
      return true;
    });

    await until(() => seen.length === 2);
    expect(seen).toEqual(["first v2", "second"]);
  });

  it("after consumption the same deduplicationId delivers again", async () => {
    const queue = createMessageQueue<string>();
    const seen: string[] = [];

    queue.addHandler(async (input) => {
      seen.push(input.message.data);
      return true;
    });

    await queue.addMessage({ data: "v1", deduplicationId: "d" });
    await until(() => seen.length === 1);

    await queue.addMessage({ data: "v2", deduplicationId: "d" });
    await until(() => seen.length === 2);
    expect(seen).toEqual(["v1", "v2"]);
  });

  it("inside a grouped queue, deduplication replaces the batch entry and moves it to the end", async () => {
    const queue = createMessageQueue<string>({ grouped: true });
    const batches: string[][] = [];

    await queue.addMessage({ data: "a v1", groupId: "g", deduplicationId: "a" });
    await queue.addMessage({ data: "b", groupId: "g" });
    await queue.addMessage({ data: "a v2", groupId: "g", deduplicationId: "a" });

    queue.addHandler(async (input) => {
      batches.push(input.messages.map((m) => m.data));
      return true;
    });

    await until(() => batches.length === 1);
    expect(batches[0]).toEqual(["b", "a v2"]);
  });

  it("different deduplicationIds stay independent", async () => {
    const queue = createMessageQueue<string>();
    const seen: string[] = [];

    await queue.addMessage({ data: "x", deduplicationId: "dx" });
    await queue.addMessage({ data: "y", deduplicationId: "dy" });

    queue.addHandler(async (input) => {
      seen.push(input.message.data);
      return true;
    });

    await until(() => seen.length === 2);
    expect(seen).toEqual(["x", "y"]);
  });
});
