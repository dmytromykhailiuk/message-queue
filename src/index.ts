/**
 * In-memory message queue with FIFO ordering, deduplication, retries,
 * processing timeouts, delayed delivery and persistence hooks — SQS-flavoured
 * semantics for the browser and Node.
 *
 * A queue's flavour is fixed at creation: `createMessageQueue({ grouped: true })`
 * makes `groupId` required on every message and delivers whole batches, while a
 * plain queue has no `groupId` at all and delivers single messages.
 */
import { createExecutionBlocker } from "@dmytromykhailiuk/execution-blocker";

/** What you enqueue into a plain queue: a payload plus an optional deduplication key. */
export interface Message<T> {
  /** The payload delivered to the handler. */
  data: T;
  /**
   * While a message waits in the queue, a newer message with the same
   * `deduplicationId` replaces it — the handler sees only the latest payload.
   */
  deduplicationId?: string;
  /** Plain queues have no groups — create the queue with `{ grouped: true }` instead. */
  groupId?: never;
}

/** What you enqueue into a grouped queue: a payload plus its mandatory group. */
export interface GroupedMessage<T> {
  /** The payload delivered to the handler. */
  data: T;
  /** Messages sharing a `groupId` are delivered together, as one batch. Required. */
  groupId: string;
  /**
   * While a message waits in its batch, a newer message with the same
   * `deduplicationId` replaces it — the batch keeps only the latest payload.
   */
  deduplicationId?: string;
}

/** The enqueued form of a plain message: the payload plus queue-assigned identity. */
export interface QueueMessage<T> extends Message<T> {
  /** Unique id assigned by the queue. */
  id: string;
  /** ISO-8601 timestamp of the moment the message entered the queue. */
  createdAt: string;
}

/** The enqueued form of a grouped message: the payload plus queue-assigned identity. */
export interface GroupedQueueMessage<T> extends GroupedMessage<T> {
  /** Unique id assigned by the queue. */
  id: string;
  /** ISO-8601 timestamp of the moment the message entered the queue. */
  createdAt: string;
}

/** What a plain queue's handler receives: one message and the 1-based attempt number. */
export interface HandlerInput<T> {
  message: QueueMessage<T>;
  attempt: number;
}

/** What a grouped queue's handler receives: the whole batch and the 1-based attempt number. */
export interface GroupedHandlerInput<T> {
  messages: GroupedQueueMessage<T>[];
  attempt: number;
}

/**
 * Processes one delivery. Return (or resolve with) `true` to consume it,
 * `false` to send it back for another attempt. A thrown error or a rejected
 * promise counts as `false`.
 */
export type Handler<T> = (input: HandlerInput<T>) => boolean | Promise<boolean>;

/** {@link Handler}, for a grouped queue — receives whole batches. */
export type GroupedHandler<T> = (input: GroupedHandlerInput<T>) => boolean | Promise<boolean>;

/** Why the queue gave up on a delivery — passed to `onError`. */
export type ErrorReason = "Max processing time exceeded" | "Max attempts exceeded";

interface CommonQueueOptions {
  /**
   * Give up on a unit of work after this many failed attempts (and report
   * `"Max attempts exceeded"`). Omit for unlimited retries.
   */
  maxAttempts?: number;
  /**
   * Treat an attempt as failed when the handler has not settled within this
   * many milliseconds (and report `"Max processing time exceeded"`). The
   * delivery is retried by the usual rules; the late result of the timed-out
   * handler is ignored. Omit for no time limit.
   */
  maxProcessingTime?: number;
}

/** Options for a plain queue — single-message deliveries, no `groupId` anywhere. */
export interface QueueOptions<T> extends CommonQueueOptions {
  /** A plain queue. Omit or set to `false`; `{ grouped: true }` selects the grouped flavour. */
  grouped?: false;
  /** Called once per given-up delivery / timed-out attempt. */
  onError?: (reason: ErrorReason, data: HandlerInput<T>) => void;
  /**
   * Called synchronously with the queue right after it is created — the place
   * to rehydrate persisted messages back into the queue.
   */
  onQueueCreated?: (queue: MessageQueue<T>) => void;
  /**
   * Called every time a message actually enters the queue (after its delay,
   * after deduplication replacement) — the place to persist it. A replacement
   * fires the hook again with the new message.
   */
  onMessageAdded?: (message: QueueMessage<T>) => void;
  /**
   * Called after a delivery is consumed (the handler returned `true`) — the
   * place to remove the message from storage. A unit dropped by `maxAttempts`
   * fires `onError`, not this hook.
   */
  onMessageHandled?: (input: HandlerInput<T>) => void;
}

/** Options for a grouped queue — batch deliveries, `groupId` required on every message. */
export interface GroupedQueueOptions<T> extends CommonQueueOptions {
  /** Selects the grouped flavour: every message must carry a `groupId`. */
  grouped: true;
  /** Called once per given-up delivery / timed-out attempt. */
  onError?: (reason: ErrorReason, data: GroupedHandlerInput<T>) => void;
  /**
   * Called synchronously with the queue right after it is created — the place
   * to rehydrate persisted messages back into the queue.
   */
  onQueueCreated?: (queue: GroupedMessageQueue<T>) => void;
  /**
   * Called every time a message actually enters its batch (after its delay,
   * after deduplication replacement) — the place to persist it. A replacement
   * fires the hook again with the new message.
   */
  onMessageAdded?: (message: GroupedQueueMessage<T>) => void;
  /**
   * Called after a batch is consumed (the handler returned `true`) — the
   * place to remove its messages from storage. A batch dropped by
   * `maxAttempts` fires `onError`, not this hook.
   */
  onMessageHandled?: (input: GroupedHandlerInput<T>) => void;
}

export interface MessageQueue<T> {
  /**
   * Enqueue a message. With `delayTime` the message enters the queue only
   * after that many milliseconds. Resolves with the enqueued message — its
   * queue-assigned `id` and `createdAt` included — once it is actually queued.
   */
  readonly addMessage: (message: Message<T>, delayTime?: number) => Promise<QueueMessage<T>>;
  /**
   * Register a handler (worker). Each handler processes one delivery at a
   * time; add more handlers to process independent messages concurrently.
   * Returns an unsubscribe function — in-flight work finishes, but the
   * handler receives nothing new.
   */
  readonly addHandler: (handler: Handler<T>) => () => void;
  /** How many messages are waiting for a handler. */
  readonly size: () => number;
  /** How many messages are being processed right now. */
  readonly inFlight: () => number;
}

export interface GroupedMessageQueue<T> {
  /**
   * Enqueue a message into its group's batch. With `delayTime` the message
   * enters the batch only after that many milliseconds. Resolves with the
   * enqueued message once it is actually queued.
   */
  readonly addMessage: (
    message: GroupedMessage<T>,
    delayTime?: number,
  ) => Promise<GroupedQueueMessage<T>>;
  /**
   * Register a handler (worker). Each handler processes one batch at a time;
   * add more handlers to process different groups concurrently. Returns an
   * unsubscribe function — in-flight work finishes, but the handler receives
   * nothing new.
   */
  readonly addHandler: (handler: GroupedHandler<T>) => () => void;
  /** How many batches are waiting for a handler. A ten-message group counts as one. */
  readonly size: () => number;
  /** How many batches are being processed right now. */
  readonly inFlight: () => number;
}

const delay = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

let uniqueIdCounter = 0;
const generateUniqueId = () =>
  `msg_${(++uniqueIdCounter).toString(36)}_${Math.random().toString(36).slice(2, 10)}`;

const assertPositive = (value: number | undefined, name: string) => {
  if (value === undefined) return;
  if (typeof value !== "number" || Number.isNaN(value) || value <= 0) {
    throw new TypeError(`[message-queue] ${name} must be a positive number, got ${String(value)}`);
  }
};

/** Hooks are observers — a throwing callback is reported, never breaks the queue. */
const safeCall = <A extends unknown[]>(fn: ((...args: A) => void) | undefined, ...args: A) => {
  if (!fn) return;
  try {
    fn(...args);
  } catch (error) {
    console.error("[message-queue] a callback threw — ignored:", error);
  }
};

/** The loose internal shape both flavours share; narrowed at the API boundary. */
interface InternalMessage<T> {
  data: T;
  groupId?: string;
  deduplicationId?: string;
  id: string;
  createdAt: string;
}
type InternalInput<T> =
  | { message: InternalMessage<T>; attempt: number }
  | { messages: InternalMessage<T>[]; attempt: number };
type InternalHandler<T> = (input: InternalInput<T>) => boolean | Promise<boolean>;

export function createMessageQueue<T>(options: GroupedQueueOptions<T>): GroupedMessageQueue<T>;
export function createMessageQueue<T>(options?: QueueOptions<T>): MessageQueue<T>;
export function createMessageQueue<T>(
  options: QueueOptions<T> | GroupedQueueOptions<T> = {},
): MessageQueue<T> | GroupedMessageQueue<T> {
  assertPositive(options.maxAttempts, "maxAttempts");
  assertPositive(options.maxProcessingTime, "maxProcessingTime");

  const grouped = options.grouped === true;
  const onError = options.onError as
    | ((reason: ErrorReason, data: InternalInput<T>) => void)
    | undefined;
  const onMessageAdded = options.onMessageAdded as
    | ((message: InternalMessage<T>) => void)
    | undefined;
  const onMessageHandled = options.onMessageHandled as
    | ((input: InternalInput<T>) => void)
    | undefined;

  const handlers = new Set<InternalHandler<T>>();
  const availableHandlers = new Set<InternalHandler<T>>();
  /** Latest message per message key (`deduplicationId` or own `id`). */
  const messages = new Map<string, InternalMessage<T>>();
  /** Current batch per `groupId`, in arrival order. Only used by grouped queues. */
  const groups = new Map<string, InternalMessage<T>[]>();
  /** Failed attempts so far per unit of work. */
  const attempts = new Map<string, number>();
  /** Units currently handed to a handler. */
  const processing = new Set<string>();
  /** FIFO of unit ids (a unit is a `groupId`, a `deduplicationId` or a message id). */
  const order: string[] = [];
  // Serializes queue mutation against delivery: while a unit is being
  // processed, addMessage() for the same unit waits — so a batch can never
  // be consumed and mutated at the same time.
  const blocker = createExecutionBlocker();

  const pump = () => {
    setTimeout(() => void processNext(), 0);
  };

  const getAvailableHandler = (): InternalHandler<T> | undefined =>
    availableHandlers.values().next().value;

  /**
   * Run one attempt. Settles with `false` on a sync throw, a rejection, or —
   * when `maxProcessingTime` is set — on timeout. The timeout only reports
   * `onError` when it actually fires first; a late handler result is ignored
   * and a late rejection is swallowed (never an unhandled rejection).
   */
  const runAttempt = async (
    handler: InternalHandler<T>,
    input: InternalInput<T>,
  ): Promise<boolean> => {
    let settled: Promise<boolean>;
    try {
      settled = Promise.resolve(handler(input)).catch(() => false);
    } catch {
      return false;
    }

    if (!options.maxProcessingTime) return settled;

    let timer: ReturnType<typeof setTimeout> | undefined;
    const timedOut = new Promise<false>((resolve) => {
      timer = setTimeout(() => {
        safeCall(onError, "Max processing time exceeded", input);
        resolve(false);
      }, options.maxProcessingTime);
    });
    try {
      return await Promise.race([settled, timedOut]);
    } finally {
      clearTimeout(timer);
    }
  };

  const dropUnit = (id: string) => {
    if (grouped) {
      for (const message of groups.get(id) ?? []) {
        messages.delete(message.deduplicationId || message.id);
      }
      groups.delete(id);
    } else {
      messages.delete(id);
    }
    attempts.delete(id);
  };

  const processNext = async () => {
    const handler = getAvailableHandler();
    if (!handler || order.length === 0) return;

    availableHandlers.delete(handler);
    const id = order.shift() as string;
    processing.add(id);

    const release = await blocker.block(id);
    let handledInput: InternalInput<T> | null = null;
    try {
      // The unit may already be gone — consumed under a stale order entry.
      if (!groups.has(id) && !messages.has(id)) {
        attempts.delete(id);
        return;
      }

      const attempt = (attempts.get(id) ?? 0) + 1;
      attempts.set(id, attempt);

      const input: InternalInput<T> = grouped
        ? { messages: groups.get(id) as InternalMessage<T>[], attempt }
        : { message: messages.get(id) as InternalMessage<T>, attempt };

      const isSuccess = await runAttempt(handler, input);

      if (isSuccess) {
        dropUnit(id);
        handledInput = input;
      } else if (options.maxAttempts && attempt >= options.maxAttempts) {
        safeCall(onError, "Max attempts exceeded", input);
        dropUnit(id);
      } else if (!order.includes(id)) {
        order.push(id);
      }
    } finally {
      processing.delete(id);
      release();
      if (handledInput) safeCall(onMessageHandled, handledInput);
      if (handlers.has(handler)) {
        availableHandlers.add(handler);
      }
      pump();
    }
  };

  const addMessage = async (
    message: Message<T> | GroupedMessage<T>,
    delayTime?: number,
  ): Promise<InternalMessage<T>> => {
    if (grouped && (typeof message.groupId !== "string" || message.groupId === "")) {
      throw new TypeError(
        "[message-queue] this is a grouped queue — every message needs a non-empty groupId",
      );
    }
    if (!grouped && message.groupId !== undefined) {
      throw new TypeError(
        "[message-queue] this queue has no groups — create it with { grouped: true } to use groupId",
      );
    }
    assertPositive(delayTime, "delayTime");
    if (delayTime) {
      await delay(delayTime);
    }

    const queueMessage: InternalMessage<T> = {
      ...message,
      id: generateUniqueId(),
      createdAt: new Date().toISOString(),
    };

    const unitId = queueMessage.groupId || queueMessage.deduplicationId || queueMessage.id;
    const messageKey = queueMessage.deduplicationId || queueMessage.id;

    const release = await blocker.block(unitId);
    try {
      messages.set(messageKey, queueMessage);

      if (queueMessage.groupId) {
        const batch = groups.get(queueMessage.groupId) ?? [];
        groups.set(queueMessage.groupId, [
          ...batch.filter((m) => (m.deduplicationId || m.id) !== messageKey),
          queueMessage,
        ]);
      }

      if (!order.includes(unitId)) {
        order.push(unitId);
        attempts.set(unitId, 0);
      }
    } finally {
      release();
    }

    safeCall(onMessageAdded, queueMessage);
    pump();
    return queueMessage;
  };

  const addHandler = (handler: InternalHandler<T>) => {
    handlers.add(handler);
    availableHandlers.add(handler);
    pump();
    return () => {
      handlers.delete(handler);
      availableHandlers.delete(handler);
    };
  };

  const size = () => order.length;
  const inFlight = () => processing.size;

  const queue = Object.freeze({ addMessage, addHandler, size, inFlight }) as unknown as
    | MessageQueue<T>
    | GroupedMessageQueue<T>;

  safeCall(
    options.onQueueCreated as ((q: MessageQueue<T> | GroupedMessageQueue<T>) => void) | undefined,
    queue,
  );

  return queue;
}
