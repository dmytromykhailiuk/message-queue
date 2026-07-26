import { describe, expect, it, vi } from "vitest";
import type {
  GroupedHandlerInput,
  GroupedQueueMessage,
  HandlerInput,
  MessageQueue,
  QueueMessage,
} from "../src/index";
import { createMessageQueue } from "../src/index";
import { sleep, until } from "./helpers";

describe("lifecycle hooks", () => {
  it("onQueueCreated is called synchronously with the created queue", () => {
    let created: MessageQueue<string> | undefined;
    const queue = createMessageQueue<string>({
      onQueueCreated: (q) => {
        created = q;
      },
    });
    expect(created).toBe(queue);
  });

  it("onQueueCreated can rehydrate messages into the queue it receives", async () => {
    const persisted = ["restored 1", "restored 2"];
    const seen: string[] = [];

    const queue = createMessageQueue<string>({
      onQueueCreated: (q) => {
        for (const data of persisted) void q.addMessage({ data });
      },
    });
    queue.addHandler(async (input) => {
      seen.push(input.message.data);
      return true;
    });

    await until(() => seen.length === 2);
    expect(seen).toEqual(["restored 1", "restored 2"]);
  });

  it("onMessageAdded fires once per message that actually enters the queue", async () => {
    const added: QueueMessage<string>[] = [];
    const queue = createMessageQueue<string>({
      onMessageAdded: (message) => added.push(message),
    });

    const first = await queue.addMessage({ data: "a" });
    const second = await queue.addMessage({ data: "b" });

    expect(added.map((m) => m.id)).toEqual([first.id, second.id]);
    expect(added.map((m) => m.data)).toEqual(["a", "b"]);
  });

  it("onMessageAdded fires after the delay, not at the call", async () => {
    const added: string[] = [];
    const queue = createMessageQueue<string>({
      onMessageAdded: (message) => added.push(message.data),
    });

    const pending = queue.addMessage({ data: "later" }, 50);
    await sleep(15);
    expect(added).toEqual([]);

    await pending;
    expect(added).toEqual(["later"]);
  });

  it("onMessageAdded fires again for a deduplication replacement", async () => {
    const added: string[] = [];
    const queue = createMessageQueue<string>({
      onMessageAdded: (message) => added.push(message.data),
    });

    await queue.addMessage({ data: "v1", deduplicationId: "d" });
    await queue.addMessage({ data: "v2", deduplicationId: "d" });

    expect(added).toEqual(["v1", "v2"]); // keyed storage overwrites by deduplicationId
    expect(queue.size()).toBe(1);
  });

  it("onMessageHandled fires only when a delivery is consumed", async () => {
    const handled: HandlerInput<string>[] = [];
    const queue = createMessageQueue<string>({
      onMessageHandled: (input) => handled.push(input),
    });

    queue.addHandler(async (input) => input.attempt >= 2);
    await queue.addMessage({ data: "twice" });

    await until(() => handled.length === 1);
    expect(handled[0]!.message.data).toBe("twice");
    expect(handled[0]!.attempt).toBe(2); // the failed first attempt fired nothing
  });

  it("a unit dropped by maxAttempts fires onError, not onMessageHandled", async () => {
    const handled = vi.fn();
    const errors: string[] = [];
    const queue = createMessageQueue<string>({
      maxAttempts: 2,
      onMessageHandled: handled,
      onError: (reason) => errors.push(reason),
    });

    queue.addHandler(async () => false);
    await queue.addMessage({ data: "doomed" });

    await until(() => errors.length === 1);
    await sleep(30);
    expect(errors).toEqual(["Max attempts exceeded"]);
    expect(handled).not.toHaveBeenCalled();
  });

  it("grouped queues: onMessageAdded per message, onMessageHandled per batch", async () => {
    const added: GroupedQueueMessage<string>[] = [];
    const handled: GroupedHandlerInput<string>[] = [];
    const queue = createMessageQueue<string>({
      grouped: true,
      onMessageAdded: (message) => added.push(message),
      onMessageHandled: (input) => handled.push(input),
    });

    await queue.addMessage({ data: "a", groupId: "g" });
    await queue.addMessage({ data: "b", groupId: "g" });
    expect(added.map((m) => m.data)).toEqual(["a", "b"]);

    queue.addHandler(async () => true);
    await until(() => handled.length === 1);
    expect(handled[0]!.messages.map((m) => m.data)).toEqual(["a", "b"]);
  });

  it("a throwing hook is contained and never breaks the queue", async () => {
    const consoleError = vi.spyOn(console, "error").mockImplementation(() => {});
    try {
      const seen: string[] = [];
      const queue = createMessageQueue<string>({
        onQueueCreated: () => {
          throw new Error("created boom");
        },
        onMessageAdded: () => {
          throw new Error("added boom");
        },
        onMessageHandled: () => {
          throw new Error("handled boom");
        },
      });

      queue.addHandler(async (input) => {
        seen.push(input.message.data);
        return true;
      });
      await queue.addMessage({ data: "still works" });

      await until(() => seen.length === 1);
      expect(seen).toEqual(["still works"]);
      expect(consoleError).toHaveBeenCalled();
    } finally {
      consoleError.mockRestore();
    }
  });

  it("persistence round-trip: added → stored, handled → removed, dropped → dead-lettered", async () => {
    const storage = new Map<string, string>(); // messageKey → payload
    const deadLetters: string[] = [];
    const key = (m: { deduplicationId?: string; id: string }) => m.deduplicationId || m.id;

    const queue = createMessageQueue<string>({
      maxAttempts: 2,
      onMessageAdded: (message) => storage.set(key(message), message.data),
      onMessageHandled: (input) => storage.delete(key(input.message)),
      onError: (reason, input) => {
        if (reason === "Max attempts exceeded") {
          deadLetters.push(input.message.data);
          storage.delete(key(input.message));
        }
      },
    });

    queue.addHandler(async (input) => input.message.data !== "poison");
    await queue.addMessage({ data: "fine", deduplicationId: "ok" });
    await queue.addMessage({ data: "poison", deduplicationId: "bad" });
    expect(storage.size).toBe(2);

    await until(() => storage.size === 0);
    expect(deadLetters).toEqual(["poison"]);
  });
});
