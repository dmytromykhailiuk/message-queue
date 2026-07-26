import { describe, expect, it, vi } from "vitest";
import type { ErrorReason } from "../src/index";
import { createMessageQueue } from "../src/index";
import { deferred, sleep, until } from "./helpers";

describe("maxProcessingTime", () => {
  it("a handler that exceeds the limit fails the attempt and reports it", async () => {
    const errors: ErrorReason[] = [];
    const queue = createMessageQueue<string>({
      maxProcessingTime: 20,
      onError: (reason) => errors.push(reason),
    });
    const attempts: number[] = [];

    queue.addHandler(async (input) => {
      attempts.push(input.attempt);
      if (input.attempt === 1) await sleep(200); // way over the limit
      return true;
    });
    await queue.addMessage({ data: "slow once" });

    await until(() => attempts.length === 2);
    expect(errors).toEqual(["Max processing time exceeded"]);
    expect(attempts).toEqual([1, 2]);
  });

  it("a fast handler never triggers the timeout callback", async () => {
    const onError = vi.fn();
    const queue = createMessageQueue<string>({ maxProcessingTime: 50, onError });
    let calls = 0;

    queue.addHandler(async () => {
      calls += 1;
      return true;
    });
    await queue.addMessage({ data: "fast" });

    await until(() => calls === 1);
    await sleep(120); // give a leaked timer every chance to misfire
    expect(onError).not.toHaveBeenCalled();
  });

  it("the late result of a timed-out handler is ignored", async () => {
    const queue = createMessageQueue<string>({ maxProcessingTime: 20, maxAttempts: 2 });
    const finishFirst = deferred();
    const attempts: number[] = [];

    queue.addHandler(async (input) => {
      attempts.push(input.attempt);
      if (input.attempt === 1) {
        await finishFirst.promise;
        return true; // too late — the attempt already failed
      }
      return true;
    });
    await queue.addMessage({ data: "late success" });

    await until(() => attempts.length === 2);
    finishFirst.resolve();
    await sleep(30);
    expect(attempts).toEqual([1, 2]); // no third delivery, no double consume
    expect(queue.size()).toBe(0);
  });

  it("a rejection after the timeout is swallowed, not an unhandled rejection", async () => {
    const queue = createMessageQueue<string>({ maxProcessingTime: 20, maxAttempts: 2 });
    const failFirst = deferred();
    const attempts: number[] = [];

    queue.addHandler(async (input) => {
      attempts.push(input.attempt);
      if (input.attempt === 1) {
        await failFirst.promise; // rejects long after the timeout fired
      }
      return true;
    });
    await queue.addMessage({ data: "late failure" });

    await until(() => attempts.length === 2);
    failFirst.reject(new Error("too late to matter"));
    await sleep(30);
    expect(attempts).toEqual([1, 2]);
  });

  it("timeouts count towards maxAttempts", async () => {
    const errors: ErrorReason[] = [];
    const queue = createMessageQueue<string>({
      maxProcessingTime: 15,
      maxAttempts: 2,
      onError: (reason) => errors.push(reason),
    });
    let calls = 0;

    queue.addHandler(async () => {
      calls += 1;
      await sleep(200);
      return true;
    });
    await queue.addMessage({ data: "always slow" });

    await until(() => errors.includes("Max attempts exceeded"));
    expect(calls).toBe(2);
    expect(errors).toEqual([
      "Max processing time exceeded",
      "Max processing time exceeded",
      "Max attempts exceeded",
    ]);
  });

  it("after a timeout the handler returns to the pool and keeps the queue moving", async () => {
    const queue = createMessageQueue<string>({ maxProcessingTime: 20 });
    const stuck = deferred();
    const seen: string[] = [];

    queue.addHandler(async (input) => {
      if (input.message.data === "stuck") {
        seen.push(`stuck#${input.attempt}`);
        if (input.attempt === 1) {
          await stuck.promise; // hangs far beyond the limit
          return true;
        }
        return true;
      }
      seen.push(input.message.data);
      return true;
    });
    await queue.addMessage({ data: "stuck" });
    await queue.addMessage({ data: "next" });

    // The stuck attempt times out, "next" is still processed, and the unit
    // is retried afterwards.
    await until(() => seen.includes("next") && seen.includes("stuck#2"));
    stuck.resolve();
  });
});
