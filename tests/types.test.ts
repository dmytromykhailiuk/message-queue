import { describe, expectTypeOf, it } from "vitest";
import type {
  GroupedHandlerInput,
  GroupedMessageQueue,
  GroupedQueueMessage,
  HandlerInput,
  MessageQueue,
  QueueMessage,
} from "../src/index";
import { createMessageQueue } from "../src/index";

describe("types", () => {
  it("createMessageQueue returns the flavour matching the options", () => {
    expectTypeOf(createMessageQueue<{ n: number }>()).toEqualTypeOf<MessageQueue<{ n: number }>>();
    expectTypeOf(createMessageQueue<{ n: number }>({ grouped: true })).toEqualTypeOf<
      GroupedMessageQueue<{ n: number }>
    >();
  });

  it("a plain queue's addMessage takes no groupId and resolves with a QueueMessage", () => {
    const queue = createMessageQueue<string>();
    expectTypeOf(queue.addMessage({ data: "x" })).toEqualTypeOf<Promise<QueueMessage<string>>>();
    // @ts-expect-error groupId does not exist on a plain queue's message
    void queue.addMessage({ data: "x", groupId: "g" }).catch(() => {});
  });

  it("a grouped queue's addMessage requires groupId and resolves with a GroupedQueueMessage", () => {
    const queue = createMessageQueue<string>({ grouped: true });
    expectTypeOf(queue.addMessage({ data: "x", groupId: "g" })).toEqualTypeOf<
      Promise<GroupedQueueMessage<string>>
    >();
    // @ts-expect-error groupId is required on a grouped queue's message
    void queue.addMessage({ data: "x" }).catch(() => {});
  });

  it("handler inputs match the queue flavour", () => {
    const plain = createMessageQueue<number>();
    plain.addHandler((input) => {
      expectTypeOf(input).toEqualTypeOf<HandlerInput<number>>();
      expectTypeOf(input.message).toEqualTypeOf<QueueMessage<number>>();
      expectTypeOf(input.attempt).toEqualTypeOf<number>();
      return true;
    });

    const groupedQueue = createMessageQueue<number>({ grouped: true });
    groupedQueue.addHandler((input) => {
      expectTypeOf(input).toEqualTypeOf<GroupedHandlerInput<number>>();
      expectTypeOf(input.messages).toEqualTypeOf<GroupedQueueMessage<number>[]>();
      return true;
    });
  });

  it("onError data matches the queue flavour", () => {
    createMessageQueue<string>({
      onError: (reason, data) => {
        expectTypeOf(reason).toEqualTypeOf<
          "Max processing time exceeded" | "Max attempts exceeded"
        >();
        expectTypeOf(data).toEqualTypeOf<HandlerInput<string>>();
      },
    });
    createMessageQueue<string>({
      grouped: true,
      onError: (_reason, data) => {
        expectTypeOf(data).toEqualTypeOf<GroupedHandlerInput<string>>();
      },
    });
  });

  it("hooks are typed by the queue flavour", () => {
    createMessageQueue<string>({
      onQueueCreated: (queue) => expectTypeOf(queue).toEqualTypeOf<MessageQueue<string>>(),
      onMessageAdded: (message) => expectTypeOf(message).toEqualTypeOf<QueueMessage<string>>(),
      onMessageHandled: (input) => expectTypeOf(input).toEqualTypeOf<HandlerInput<string>>(),
    });
    createMessageQueue<string>({
      grouped: true,
      onQueueCreated: (queue) => expectTypeOf(queue).toEqualTypeOf<GroupedMessageQueue<string>>(),
      onMessageAdded: (message) =>
        expectTypeOf(message).toEqualTypeOf<GroupedQueueMessage<string>>(),
      onMessageHandled: (input) => expectTypeOf(input).toEqualTypeOf<GroupedHandlerInput<string>>(),
    });
  });

  it("size and inFlight return numbers", () => {
    const queue = createMessageQueue<string>();
    expectTypeOf(queue.size()).toEqualTypeOf<number>();
    expectTypeOf(queue.inFlight()).toEqualTypeOf<number>();
  });
});
