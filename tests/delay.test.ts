import { describe, expect, it } from "vitest";
import { createMessageQueue } from "../src/index";
import { sleep, until } from "./helpers";

describe("delayed delivery", () => {
  it("a delayed message enters the queue only after the delay", async () => {
    const queue = createMessageQueue<string>();
    const seen: string[] = [];

    queue.addHandler(async (input) => {
      seen.push(input.message.data);
      return true;
    });

    const pending = queue.addMessage({ data: "later" }, 60);
    await sleep(20);
    expect(queue.size()).toBe(0);
    expect(seen).toEqual([]);

    await pending;
    await until(() => seen.length === 1);
    expect(seen).toEqual(["later"]);
  });

  it("addMessage resolves after the delay, with the enqueued message", async () => {
    const queue = createMessageQueue<string>();
    const started = Date.now();
    const message = await queue.addMessage({ data: "timed" }, 50);
    expect(Date.now() - started).toBeGreaterThanOrEqual(45);
    expect(message.data).toBe("timed");
  });

  it("an undelayed message overtakes a delayed one", async () => {
    const queue = createMessageQueue<string>();
    const seen: string[] = [];

    queue.addHandler(async (input) => {
      seen.push(input.message.data);
      return true;
    });

    const delayed = queue.addMessage({ data: "slow lane" }, 60);
    await queue.addMessage({ data: "fast lane" });

    await delayed;
    await until(() => seen.length === 2);
    expect(seen).toEqual(["fast lane", "slow lane"]);
  });
});
