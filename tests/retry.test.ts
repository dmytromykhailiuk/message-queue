import { describe, expect, it, vi } from "vitest";
import type { ErrorReason, HandlerInput } from "../src/index";
import { createMessageQueue } from "../src/index";
import { sleep, until } from "./helpers";

describe("retries", () => {
  it("a false result redelivers with an incremented attempt", async () => {
    const queue = createMessageQueue<string>();
    const attempts: number[] = [];

    queue.addHandler(async (input) => {
      attempts.push(input.attempt);
      return input.attempt >= 3;
    });
    await queue.addMessage({ data: "retry me" });

    await until(() => attempts.length === 3);
    expect(attempts).toEqual([1, 2, 3]);
  });

  it("a thrown error counts as a failed attempt", async () => {
    const queue = createMessageQueue<string>();
    const attempts: number[] = [];

    queue.addHandler(async (input) => {
      attempts.push(input.attempt);
      if (input.attempt === 1) throw new Error("boom");
      return true;
    });
    await queue.addMessage({ data: "throws once" });

    await until(() => attempts.length === 2);
    expect(attempts).toEqual([1, 2]);
  });

  it("a synchronous throw counts as a failed attempt", async () => {
    const queue = createMessageQueue<string>();
    const attempts: number[] = [];

    queue.addHandler((input) => {
      attempts.push(input.attempt);
      if (input.attempt === 1) throw new Error("sync boom");
      return true;
    });
    await queue.addMessage({ data: "sync throw" });

    await until(() => attempts.length === 2);
    expect(attempts).toEqual([1, 2]);
  });

  it("a failed message goes to the back of the queue", async () => {
    const queue = createMessageQueue<string>();
    const deliveries: string[] = [];

    queue.addHandler(async (input) => {
      deliveries.push(`${input.message.data}#${input.attempt}`);
      return !(input.message.data === "a" && input.attempt === 1);
    });
    await queue.addMessage({ data: "a" });
    await queue.addMessage({ data: "b" });

    await until(() => deliveries.length === 3);
    expect(deliveries).toEqual(["a#1", "b#1", "a#2"]);
  });

  it("maxAttempts gives up and reports Max attempts exceeded", async () => {
    const errors: [ErrorReason, HandlerInput<string>][] = [];
    const queue = createMessageQueue<string>({
      maxAttempts: 3,
      onError: (reason, data) => errors.push([reason, data]),
    });
    let calls = 0;

    queue.addHandler(async () => {
      calls += 1;
      return false;
    });
    await queue.addMessage({ data: "doomed" });

    await until(() => errors.length === 1);
    const [reason, input] = errors[0]!;
    expect(calls).toBe(3);
    expect(reason).toBe("Max attempts exceeded");
    expect(input.attempt).toBe(3);
    expect(input.message.data).toBe("doomed");

    await sleep(30);
    expect(calls).toBe(3); // dropped — no further deliveries
    expect(queue.size()).toBe(0);
  });

  it("without maxAttempts it retries indefinitely", async () => {
    const onError = vi.fn();
    const queue = createMessageQueue<string>({ onError });
    const attempts: number[] = [];

    queue.addHandler(async (input) => {
      attempts.push(input.attempt);
      return input.attempt >= 6;
    });
    await queue.addMessage({ data: "persistent" });

    await until(() => attempts.length === 6);
    expect(attempts).toEqual([1, 2, 3, 4, 5, 6]);
    expect(onError).not.toHaveBeenCalled();
  });

  it("attempts start fresh for a new message after a unit was consumed", async () => {
    const queue = createMessageQueue<string>();
    const attempts: number[] = [];

    queue.addHandler(async (input) => {
      attempts.push(input.attempt);
      return input.attempt >= 2;
    });
    await queue.addMessage({ data: "first", deduplicationId: "same" });
    await until(() => attempts.length === 2);

    await queue.addMessage({ data: "second", deduplicationId: "same" });
    await until(() => attempts.length === 4);
    expect(attempts).toEqual([1, 2, 1, 2]);
  });
});
