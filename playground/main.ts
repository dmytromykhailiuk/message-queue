import { createMessageQueue } from "../src/index";

/* ── payloads ─────────────────────────────────────────────────────── */

interface Job {
  kind: "normal" | "fail" | "stuck" | "draft" | "delayed";
  label: string;
}
interface Order {
  label: string;
}

/* ── tiny DOM helpers ─────────────────────────────────────────────── */

const $ = (id: string) => document.getElementById(id) as HTMLElement;
const on = (id: string, fn: () => void) => $(id).addEventListener("click", fn);
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

const logEl = $("log");
const log = (key: string, message: string) => {
  const line = document.createElement("div");
  const time = new Date().toLocaleTimeString();
  line.innerHTML = `<span class="t">${time}</span><span class="k">${key}</span>`;
  line.append(message);
  logEl.prepend(line);
};

/* ── theme toggle (system preference is only the starting point) ──── */

const prefersDark =
  typeof window.matchMedia === "function" &&
  window.matchMedia("(prefers-color-scheme: dark)").matches;
if (prefersDark) document.documentElement.dataset.theme = "dark";
on("theme-toggle", () => {
  const root = document.documentElement;
  root.dataset.theme = root.dataset.theme === "dark" ? "light" : "dark";
});

/* ── persistence: localStorage bound to the queue via hooks ───────── */

const STORAGE_KEY = "message-queue-playground";
type Stored = Record<string, { data: Job; deduplicationId?: string }>;

const readStorage = (): Stored => {
  try {
    return JSON.parse(localStorage.getItem(STORAGE_KEY) ?? "{}") as Stored;
  } catch {
    return {};
  }
};
const writeStorage = (stored: Stored) => localStorage.setItem(STORAGE_KEY, JSON.stringify(stored));
const storedCount = () => Object.keys(readStorage()).length;
const storageKey = (m: { deduplicationId?: string; id: string }) => m.deduplicationId || m.id;

/* ── the plain queue: single messages, dedup, retries, timeouts ───── */

let draftQueued: string | null = null;

const queue = createMessageQueue<Job>({
  maxAttempts: 3,
  maxProcessingTime: 2500,

  // Rehydrate whatever a previous page load left behind.
  onQueueCreated: (q) => {
    const saved = Object.values(readStorage());
    writeStorage({}); // re-persisted under new ids by onMessageAdded below
    for (const entry of saved) {
      void q.addMessage({ data: entry.data, deduplicationId: entry.deduplicationId });
    }
    if (saved.length > 0) {
      log("storage", `restored ${saved.length} message(s) from localStorage`);
    }
  },

  // Persist every message that actually enters the queue.
  onMessageAdded: (message) => {
    const stored = readStorage();
    stored[storageKey(message)] = {
      data: message.data,
      deduplicationId: message.deduplicationId,
    };
    writeStorage(stored);
    if (message.data.kind === "draft") draftQueued = message.data.label;
    log("hook", `onMessageAdded: ${message.data.label} → saved to localStorage`);
    render();
  },

  // A consumed delivery leaves storage.
  onMessageHandled: (input) => {
    const stored = readStorage();
    delete stored[storageKey(input.message)];
    writeStorage(stored);
    if (input.message.data.kind === "draft") draftQueued = null;
    log("hook", `onMessageHandled: ${input.message.data.label} → removed from localStorage`);
    render();
  },

  // A given-up delivery leaves storage too — dead-letter it instead.
  onError: (reason, input) => {
    log("onError", `${reason} — ${input.message.data.label} (attempt ${input.attempt})`);
    if (reason === "Max attempts exceeded") {
      const stored = readStorage();
      delete stored[storageKey(input.message)];
      writeStorage(stored);
      if (input.message.data.kind === "draft") draftQueued = null;
      log("storage", `${input.message.data.label} dead-lettered — removed from localStorage`);
    }
    render();
  },
});

/* ── workers for the plain queue ──────────────────────────────────── */

interface Worker {
  name: string;
  busyWith: string | null;
  unsubscribe: () => void;
}
const workers: Worker[] = [];
let workerSeq = 0;

const addWorker = () => {
  const name = `w${++workerSeq}`;
  const worker: Worker = { name, busyWith: null, unsubscribe: () => {} };

  worker.unsubscribe = queue.addHandler(async (input) => {
    const what = input.message.data.label;
    worker.busyWith = what;
    log(name, `picked up ${what} (attempt ${input.attempt})`);
    render();

    try {
      if (input.message.data.kind === "stuck" && input.attempt === 1) {
        log(name, `${what} hangs — maxProcessingTime will fail the attempt…`);
        await sleep(8000); // far beyond the 2.5s limit; the retry succeeds
        return true;
      }
      await sleep(1200);
      if (input.message.data.kind === "fail") {
        log(name, `${what} failed — back to the queue`);
        return false;
      }
      log(name, `${what} done`);
      return true;
    } finally {
      // A timed-out delivery settles late — don't clobber newer work's status.
      if (worker.busyWith === what) worker.busyWith = null;
      render();
    }
  });

  workers.push(worker);
  log("workers", `${name} joined the pool`);
  render();
};

on("worker-add", addWorker);
on("worker-remove", () => {
  const worker = workers.pop();
  if (!worker) {
    log("workers", "no worker to remove");
    return;
  }
  worker.unsubscribe();
  log("workers", `${worker.name} left — in-flight work still finishes`);
  render();
});

/* ── plain-queue buttons ──────────────────────────────────────────── */

let messageSeq = 0;

on("msg-add", () => {
  const label = `#${++messageSeq}`;
  void queue.addMessage({ data: { kind: "normal", label } });
  log("queue", `${label} enqueued`);
});

on("msg-fail", () => {
  const label = `#${++messageSeq} (always fails)`;
  void queue.addMessage({ data: { kind: "fail", label } });
  log("queue", `${label} enqueued — maxAttempts is 3`);
});

on("msg-stuck", () => {
  const label = `#${++messageSeq} (stuck)`;
  void queue.addMessage({ data: { kind: "stuck", label } });
  log("queue", `${label} enqueued — first attempt will exceed 2.5s`);
});

/* ── dedup "draft": the latest payload wins ───────────────────────── */

let draftSeq = 0;

on("dedup-add", () => {
  const label = `draft v${++draftSeq}`;
  log(
    "draft",
    draftQueued ? `${label} replaces ${draftQueued} — still one delivery` : `${label} enqueued`,
  );
  void queue.addMessage({ data: { kind: "draft", label }, deduplicationId: "draft" });
});

/* ── delayed delivery ─────────────────────────────────────────────── */

on("delay-add", () => {
  const label = `#${++messageSeq} (delayed)`;
  $("delay-value").textContent = `${label} enters the queue in 2s…`;
  log("delay", `${label} scheduled — not in the queue (and not in storage) yet`);
  void queue.addMessage({ data: { kind: "delayed", label } }, 2000).then(() => {
    $("delay-value").textContent = `${label} is in the queue now`;
  });
});

/* ── the grouped queue: every message must carry a groupId ────────── */

const groupWaiting: { id: string; label: string }[] = [];

const ordersQueue = createMessageQueue<Order>({
  grouped: true,
  onMessageAdded: (message) => {
    groupWaiting.push({ id: message.id, label: message.data.label });
    log("orders", `${message.data.label} joined the "${message.groupId}" batch`);
    render();
  },
  onMessageHandled: (input) => {
    for (const message of input.messages) {
      const index = groupWaiting.findIndex((entry) => entry.id === message.id);
      if (index !== -1) groupWaiting.splice(index, 1);
    }
    log("orders", `batch of ${input.messages.length} handled`);
    render();
  },
});

// One dedicated worker drains the whole batch in a single delivery.
ordersQueue.addHandler(async (input) => {
  log("orders", `processing batch [${input.messages.map((m) => m.data.label).join(", ")}]`);
  await sleep(1500);
  return true;
});

let orderSeq = 0;
on("group-add", () => {
  void ordersQueue.addMessage({ data: { label: `order-${++orderSeq}` }, groupId: "orders" });
});

/* ── storage card buttons ─────────────────────────────────────────── */

on("storage-reload", () => location.reload());
on("storage-clear", () => {
  writeStorage({});
  log("storage", "localStorage cleared — nothing will be restored on reload");
  render();
});

/* ── rendering ────────────────────────────────────────────────────── */

const render = () => {
  const busy = workers.filter((w) => w.busyWith).length;
  $("workers-badge").textContent = `${workers.length} worker${workers.length === 1 ? "" : "s"}`;
  $("workers-badge").classList.toggle("on", busy > 0);

  const lane = $("workers-lane");
  lane.innerHTML = "";
  for (const worker of workers) {
    const chip = document.createElement("span");
    chip.className = worker.busyWith ? "chip running" : "chip";
    chip.textContent = worker.busyWith ? `${worker.name} ▶ ${worker.busyWith}` : worker.name;
    lane.append(chip);
  }
  $("workers-value").textContent =
    workers.length === 0
      ? "no workers — messages queue up and wait"
      : `${busy}/${workers.length} busy`;

  $("queue-badge").textContent = `size: ${queue.size()} · in flight: ${queue.inFlight()}`;
  $("queue-badge").classList.toggle("on", queue.inFlight() > 0);
  $("queue-value").textContent =
    queue.size() === 0 && queue.inFlight() === 0
      ? "queue is empty"
      : `${queue.size()} message(s) waiting, ${queue.inFlight()} being processed`;

  $("group-badge").textContent = `${groupWaiting.length} in batch`;
  $("group-badge").classList.toggle("on", ordersQueue.inFlight() > 0);
  const groupLane = $("group-lane");
  groupLane.innerHTML = "";
  for (const entry of groupWaiting) {
    const chip = document.createElement("span");
    chip.className = "chip";
    chip.textContent = entry.label;
    groupLane.append(chip);
  }
  $("group-value").textContent =
    groupWaiting.length === 0
      ? "batch is empty"
      : `${groupWaiting.length} order(s) travel together, to one worker`;

  $("dedup-badge").textContent = draftQueued ? "1 queued" : "0 queued";
  $("dedup-badge").classList.toggle("on", Boolean(draftQueued));
  $("dedup-value").textContent = draftQueued
    ? `${draftQueued} is waiting — saving again replaces it`
    : "nothing queued";

  const count = storedCount();
  $("storage-badge").textContent = `${count} stored`;
  $("storage-badge").classList.toggle("on", count > 0);
  $("storage-value").textContent =
    count === 0
      ? "localStorage is empty — every enqueued message was handled"
      : `${count} unhandled message(s) in localStorage — reload the page and they come back`;
};

/* ── go ───────────────────────────────────────────────────────────── */

log("playground", "ready — add messages, then reload the page mid-queue. Log is newest-first.");
addWorker();
render();
setInterval(render, 300); // keep badges fresh while tasks run in the background
