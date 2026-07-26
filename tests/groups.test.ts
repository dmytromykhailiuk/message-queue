import { describe, expect, it } from "vitest";
import type { GroupedHandlerInput } from "../src/index";
import { createMessageQueue } from "../src/index";
import { deferred, sleep, until } from "./helpers";

describe("grouped queues", () => {
  it("messages sharing a groupId are delivered together as one batch", async () => {
    const queue = createMessageQueue<string>({ grouped: true });
    const batches: GroupedHandlerInput<string>[] = [];

    await queue.addMessage({ data: "one", groupId: "g" });
    await queue.addMessage({ data: "two", groupId: "g" });
    queue.addHandler(async (input) => {
      batches.push(input);
      return true;
    });

    await until(() => batches.length === 1);
    const batch = batches[0]!;
    expect(batch.messages.map((m) => m.data)).toEqual(["one", "two"]);
    expect(batch.messages.every((m) => m.groupId === "g")).toBe(true);
    expect(batch.attempt).toBe(1);
  });

  it("a successful batch consumes the whole group", async () => {
    const queue = createMessageQueue<string>({ grouped: true });
    let calls = 0;

    await queue.addMessage({ data: "a", groupId: "g" });
    await queue.addMessage({ data: "b", groupId: "g" });
    queue.addHandler(async () => {
      calls += 1;
      return true;
    });

    await until(() => calls === 1);
    await sleep(30);
    expect(calls).toBe(1);
    expect(queue.size()).toBe(0);
  });

  it("a group is one unit in the queue — size counts it once", async () => {
    const queue = createMessageQueue<string>({ grouped: true });
    await queue.addMessage({ data: "a", groupId: "g" });
    await queue.addMessage({ data: "b", groupId: "g" });
    await queue.addMessage({ data: "solo", groupId: "other" });
    expect(queue.size()).toBe(2);
  });

  it("a message added during processing lands in the next batch, not in the void", async () => {
    const queue = createMessageQueue<string>({ grouped: true });
    const batches: string[][] = [];
    const firstBatchStarted = deferred();
    const finishFirstBatch = deferred();

    queue.addHandler(async (input) => {
      batches.push(input.messages.map((m) => m.data));
      if (batches.length === 1) {
        firstBatchStarted.resolve();
        await finishFirstBatch.promise;
      }
      return true;
    });

    await queue.addMessage({ data: "early", groupId: "g" });
    await firstBatchStarted.promise;

    // The group is mid-processing — this message must not be swallowed by
    // the success of the current batch.
    const added = queue.addMessage({ data: "late", groupId: "g" });
    finishFirstBatch.resolve();
    await added;

    await until(() => batches.length === 2);
    expect(batches).toEqual([["early"], ["late"]]);
  });

  it("different groups are independent units processed concurrently", async () => {
    const queue = createMessageQueue<string>({ grouped: true });
    let active = 0;
    let maxActive = 0;
    let done = 0;

    const work = async () => {
      active += 1;
      maxActive = Math.max(maxActive, active);
      await sleep(25);
      active -= 1;
      done += 1;
      return true;
    };
    queue.addHandler(async () => work());
    queue.addHandler(async () => work());

    await queue.addMessage({ data: "a", groupId: "g1" });
    await queue.addMessage({ data: "b", groupId: "g2" });

    await until(() => done === 2);
    expect(maxActive).toBe(2);
  });

  it("a failed batch is redelivered whole, including messages that joined while it waited", async () => {
    const queue = createMessageQueue<string>({ grouped: true });
    const batches: { attempt: number; data: string[] }[] = [];

    queue.addHandler(async (input) => {
      batches.push({ attempt: input.attempt, data: input.messages.map((m) => m.data) });
      if (input.attempt === 1) {
        // Never await addMessage for the unit being processed — it waits for
        // this very handler to finish. Fire and forget merges it afterwards.
        void queue.addMessage({ data: "joined", groupId: "g" });
        return false;
      }
      return true;
    });
    await queue.addMessage({ data: "original", groupId: "g" });

    await until(() => batches.length === 2);
    expect(batches[0]).toEqual({ attempt: 1, data: ["original"] });
    expect(batches[1]).toEqual({ attempt: 2, data: ["original", "joined"] });
  });

  it("rejects a message without a groupId", async () => {
    const queue = createMessageQueue<string>({ grouped: true });
    // @ts-expect-error groupId is required on a grouped queue
    await expect(queue.addMessage({ data: "orphan" })).rejects.toThrow(TypeError);
    await expect(queue.addMessage({ data: "orphan", groupId: "" })).rejects.toThrow(TypeError);
    expect(queue.size()).toBe(0);
  });
});
