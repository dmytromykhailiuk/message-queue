import { describe, expect, it } from "vitest";
import type { HandlerInput } from "../src/index";
import { createMessageQueue } from "../src/index";
import { sleep, until } from "./helpers";

describe("basic delivery", () => {
  it("delivers an added message to the handler", async () => {
    const queue = createMessageQueue<string>();
    const received: HandlerInput<string>[] = [];

    queue.addHandler(async (input) => {
      received.push(input);
      return true;
    });
    await queue.addMessage({ data: "hello" });

    await until(() => received.length === 1);
    const input = received[0]!;
    expect(input.message.data).toBe("hello");
    expect(input.message.id).toBeTruthy();
    expect(Date.parse(input.message.createdAt)).not.toBeNaN();
    expect(input.attempt).toBe(1);
  });

  it("resolves addMessage with the enqueued message", async () => {
    const queue = createMessageQueue<{ n: number }>();
    const message = await queue.addMessage({ data: { n: 42 } });

    expect(message.data).toEqual({ n: 42 });
    expect(typeof message.id).toBe("string");
    expect(typeof message.createdAt).toBe("string");
  });

  it("assigns a distinct id to every message", async () => {
    const queue = createMessageQueue<number>();
    const first = await queue.addMessage({ data: 1 });
    const second = await queue.addMessage({ data: 2 });
    expect(first.id).not.toBe(second.id);
  });

  it("delivers messages in FIFO order", async () => {
    const queue = createMessageQueue<number>();
    const seen: number[] = [];

    queue.addHandler(async (input) => {
      seen.push(input.message.data);
      return true;
    });
    for (const n of [1, 2, 3, 4, 5]) {
      await queue.addMessage({ data: n });
    }

    await until(() => seen.length === 5);
    expect(seen).toEqual([1, 2, 3, 4, 5]);
  });

  it("a handler added later drains the backlog", async () => {
    const queue = createMessageQueue<number>();
    await queue.addMessage({ data: 1 });
    await queue.addMessage({ data: 2 });
    expect(queue.size()).toBe(2);

    const seen: number[] = [];
    queue.addHandler(async (input) => {
      seen.push(input.message.data);
      return true;
    });

    await until(() => seen.length === 2);
    expect(seen).toEqual([1, 2]);
    expect(queue.size()).toBe(0);
  });

  it("a successful delivery is consumed — no redelivery", async () => {
    const queue = createMessageQueue<string>();
    let calls = 0;

    queue.addHandler(async () => {
      calls += 1;
      return true;
    });
    await queue.addMessage({ data: "once" });

    await until(() => calls === 1);
    await sleep(30);
    expect(calls).toBe(1);
  });

  it("supports synchronous handlers", async () => {
    const queue = createMessageQueue<string>();
    const seen: string[] = [];

    queue.addHandler((input) => {
      seen.push(input.message.data);
      return true;
    });
    await queue.addMessage({ data: "sync" });

    await until(() => seen.length === 1);
    expect(seen).toEqual(["sync"]);
  });

  it("size and inFlight reflect the queue's state", async () => {
    const queue = createMessageQueue<number>();
    await queue.addMessage({ data: 1 });
    await queue.addMessage({ data: 2 });
    expect(queue.size()).toBe(2);
    expect(queue.inFlight()).toBe(0);

    const releases: (() => void)[] = [];
    queue.addHandler(
      () =>
        new Promise<boolean>((resolve) => {
          releases.push(() => resolve(true));
        }),
    );

    await until(() => releases.length === 1);
    expect(queue.inFlight()).toBe(1);
    expect(queue.size()).toBe(1);

    releases[0]!();
    await until(() => releases.length === 2);
    expect(queue.inFlight()).toBe(1);
    expect(queue.size()).toBe(0);

    releases[1]!();
    await until(() => queue.inFlight() === 0 && queue.size() === 0);
  });

  it("the queue object is frozen — methods cannot be reassigned", () => {
    const queue = createMessageQueue<number>();
    expect(Object.isFrozen(queue)).toBe(true);
    expect(() => {
      // @ts-expect-error intentional runtime probe
      queue.addMessage = async () => ({});
    }).toThrow();
  });
});
