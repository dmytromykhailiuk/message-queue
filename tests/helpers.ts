/** Let every already-settled promise in the chain run its continuations. */
export const tick = async (rounds = 3) => {
  for (let i = 0; i < rounds; i++) {
    await Promise.resolve();
  }
};

export const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

/** Poll until `predicate` holds — the queue pumps on macrotasks, so tests wait, not guess. */
export const until = async (predicate: () => boolean, timeout = 2000) => {
  const started = Date.now();
  while (!predicate()) {
    if (Date.now() - started > timeout) {
      throw new Error("until(): condition not met in time");
    }
    await sleep(5);
  }
};

/** A promise settled from the outside — a task whose duration the test controls. */
export const deferred = <T = void>() => {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
};
