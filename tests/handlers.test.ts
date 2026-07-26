import { describe, expect, it } from "vitest";
import { createMessageQueue } from "../src/index";
import { sleep, until } from "./helpers";

describe("handlers", () => {
  it("one handler never processes two deliveries at once", async () => {
    const queue = createMessageQueue<number>();
    let active = 0;
    let maxActive = 0;
    let done = 0;

    queue.addHandler(async () => {
      active += 1;
      maxActive = Math.max(maxActive, active);
      await sleep(15);
      active -= 1;
      done += 1;
      return true;
    });
    for (const n of [1, 2, 3, 4]) {
      await queue.addMessage({ data: n });
    }

    await until(() => done === 4);
    expect(maxActive).toBe(1);
  });

  it("two handlers process independent messages concurrently", async () => {
    const queue = createMessageQueue<number>();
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
    queue.addHandler(work);
    // A different function identity — the same function counts as one handler.
    queue.addHandler(async () => work());

    for (const n of [1, 2, 3, 4]) {
      await queue.addMessage({ data: n });
    }

    await until(() => done === 4);
    expect(maxActive).toBe(2);
  });

  it("unsubscribing stops future deliveries", async () => {
    const queue = createMessageQueue<number>();
    let calls = 0;

    const unsubscribe = queue.addHandler(async () => {
      calls += 1;
      return true;
    });
    unsubscribe();

    await queue.addMessage({ data: 1 });
    await sleep(30);
    expect(calls).toBe(0);
    expect(queue.size()).toBe(1); // still queued, waiting for a handler
  });

  it("a handler that unsubscribes mid-flight finishes its delivery and gets nothing new", async () => {
    const queue = createMessageQueue<number>();
    const seen: number[] = [];
    let unsubscribe = () => {};

    unsubscribe = queue.addHandler(async (input) => {
      seen.push(input.message.data);
      unsubscribe();
      return true;
    });
    await queue.addMessage({ data: 1 });
    await queue.addMessage({ data: 2 });

    await until(() => seen.length === 1);
    await sleep(30);
    expect(seen).toEqual([1]);
    expect(queue.size()).toBe(1);

    // A fresh handler picks up what is left.
    queue.addHandler(async (input) => {
      seen.push(input.message.data);
      return true;
    });
    await until(() => seen.length === 2);
    expect(seen).toEqual([1, 2]);
  });

  it("adding the same handler function twice registers it once", async () => {
    const queue = createMessageQueue<number>();
    let active = 0;
    let maxActive = 0;
    let done = 0;

    const handler = async () => {
      active += 1;
      maxActive = Math.max(maxActive, active);
      await sleep(15);
      active -= 1;
      done += 1;
      return true;
    };
    queue.addHandler(handler);
    queue.addHandler(handler);

    await queue.addMessage({ data: 1 });
    await queue.addMessage({ data: 2 });

    await until(() => done === 2);
    expect(maxActive).toBe(1);
  });
});
