import { Array as Arr, Cause, Deferred, Effect, Exit, Option, Queue, type Scope } from "effect";
import type { OutputCleanup } from "./source.ts";

export interface WorkFailure<W, E = unknown> {
  readonly work: W;
  readonly cause: Cause.Cause<E>;
}

export interface WorkStatus<W, E = unknown> {
  readonly state: "working" | "complete" | "complete-with-errors" | "failed" | "stopped";
  readonly pending: number;
  readonly active: W | null;
  readonly errors: readonly WorkFailure<W, E>[];
}

export interface WorkScheduler<W, E> {
  readonly submit: (work: readonly W[]) => Effect.Effect<void, E>;
  /** Includes all required work returned by handlers, not freshness verification. */
  readonly awaitCompletion: Effect.Effect<void, E>;
  readonly status: Effect.Effect<WorkStatus<W, E>>;
}

export interface WorkOptions<W, E, R> {
  readonly handle: (work: W, cleanup?: OutputCleanup) => Effect.Effect<readonly W[], E, R>;
  /** Maximum number of independent work items that may run at the same time. Defaults to one. */
  readonly concurrency?: number;
  /** Only pending work with a defined key combines. Active work always gets a follow-up. */
  readonly key?: (work: W) => string | undefined;
  /** Error identity is separate from pending coalescing. A successful retry clears it. */
  readonly failureKey?: (work: W) => string | undefined;
}

export function createWorkScheduler<W, E, R>(options: WorkOptions<W, E, R>): Effect.Effect<WorkScheduler<W, E>, never, R | Scope.Scope> {
  return Effect.gen(function* () {
    const wake = yield* Queue.unbounded<void>();
    const pending: W[] = [];
    const active: W[] = [];
    const activeKeys = new Set<string>();
    const requestedConcurrency = options.concurrency ?? 1;
    const concurrency = Number.isFinite(requestedConcurrency) ? Math.max(1, Math.floor(requestedConcurrency)) : 1;
    let state: WorkStatus<W>["state"] = "complete";
    let failure: Cause.Cause<E> | undefined;
    const errors: WorkFailure<W, E>[] = [];
    let completion = Deferred.makeUnsafe<void, E>();
    Deferred.doneUnsafe(completion, Effect.void);

    // A repeated request reflects later changes: an earlier equivalent pending item is dropped and the latest one
    // queues behind intervening work. Each key is evaluated once, so a full plan costs linear time.
    // The queue is compacted in place: spreading it into call arguments overflows the engine limit on large plans.
    const enqueue = (work: readonly W[]) => {
      const keys = Arr.map(work, (item) => options.key?.(item));
      const latest = new Map<string, number>();
      Arr.forEach(keys, (key, index) => {
        if (key !== undefined) latest.set(key, index);
      });
      if (latest.size > 0) {
        let kept = 0;
        for (const item of pending) {
          const key = options.key?.(item);
          if (key === undefined || !latest.has(key)) pending[kept++] = item;
        }
        pending.length = kept;
      }
      Arr.forEach(work, (item, index) => {
        const key = keys[index];
        if (key === undefined || latest.get(key) === index) pending.push(item);
      });
    };

    const clearError = (work: W) => {
      const key = options.failureKey?.(work);
      const index = Arr.findFirstIndex(errors, (error) => (key === undefined ? Object.is(error.work, work) : options.failureKey?.(error.work) === key));
      if (Option.isSome(index)) errors.splice(index.value, 1);
    };

    const removeActive = (work: W) => {
      const index = Arr.findFirstIndex(active, (item) => Object.is(item, work));
      if (Option.isSome(index)) active.splice(index.value, 1);
    };

    const takeRunnable = (): { readonly found: true; readonly work: W } | { readonly found: false } => {
      const index = Arr.findFirstIndex(pending, (work) => {
        const key = options.key?.(work);

        return key === undefined || !activeKeys.has(key);
      });

      return Option.match(index, {
        onNone: () => ({ found: false }),
        onSome: (found) => ({ found: true, work: pending.splice(found, 1)[0]! }),
      });
    };

    const wakeWorkers = () => {
      for (let index = 0; index < concurrency; index += 1) Queue.offerUnsafe(wake, undefined);
    };

    const completeIfDrained = () => {
      if (state !== "working" || pending.length > 0 || active.length > 0) return;

      state = errors.length === 0 ? "complete" : "complete-with-errors";
      Deferred.doneUnsafe(completion, Effect.void);
    };

    const failDefect = (cause: Cause.Cause<E>) => {
      failure = cause;
      state = "failed";
      pending.length = 0;
      Deferred.doneUnsafe(completion, Effect.failCause(cause));
    };

    const consume = Effect.gen(function* () {
      while (true) {
        yield* Queue.take(wake);
        if (state === "failed" || state === "stopped") continue;
        while (state === "working" && pending.length > 0) {
          const step = yield* Effect.exit(
            Effect.gen(function* () {
              const runnable = takeRunnable();
              if (!runnable.found) return "blocked" as const;
              const work = runnable.work;
              const activeKey = options.key?.(work);
              active.push(work);
              if (activeKey !== undefined) activeKeys.add(activeKey);
              const exit = yield* Effect.exit(Effect.suspend(() => options.handle(work)));
              removeActive(work);
              if (activeKey !== undefined) activeKeys.delete(activeKey);
              if (state !== "working") return "stopped" as const;
              if (Exit.isFailure(exit)) {
                if (Arr.every(exit.cause.reasons, (reason) => reason._tag === "Fail")) {
                  clearError(work);
                  errors.push({ work, cause: exit.cause });
                  wakeWorkers();
                  completeIfDrained();
                  return "continue" as const;
                }
                failDefect(exit.cause);
                return "failed" as const;
              }
              clearError(work);
              // No yield may occur between clearing active state and enqueueing required work.
              enqueue(exit.value);
              wakeWorkers();
              return "continue" as const;
            }),
          );
          if (Exit.isFailure(step)) {
            failDefect(step.cause);
            return;
          }
          if (step.value === "blocked") break;
          if (step.value === "failed" || step.value === "stopped") return;
        }
        completeIfDrained();
      }
    });

    yield* Effect.forEach(Array.from({ length: concurrency }), () => Effect.forkScoped(consume), { concurrency: 1, discard: true });
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        state = "stopped";
        pending.length = 0;
        active.length = 0;
        activeKeys.clear();
        Deferred.doneUnsafe(completion, Effect.interrupt);
      }),
    );

    return {
      submit: (work) =>
        Effect.suspend(() => {
          if (failure !== undefined) return Effect.failCause(failure);
          if (state === "stopped") return Effect.interrupt;
          if (work.length === 0) return Effect.void;
          return Effect.gen(function* () {
            const exit = yield* Effect.exit(
              Effect.sync(() => {
                const wasComplete = state === "complete" || state === "complete-with-errors";
                if (wasComplete) completion = Deferred.makeUnsafe<void, E>();
                state = "working";
                enqueue(work);
                wakeWorkers();
              }),
            );
            if (Exit.isFailure(exit)) {
              failDefect(exit.cause);
              return yield* Effect.failCause(exit.cause);
            }
          });
        }),
      awaitCompletion: Effect.suspend(() => Deferred.await(completion)),
      status: Effect.sync(() => ({ state, pending: pending.length, active: active.length === 0 ? null : active[0]!, errors: [...errors] })),
    };
  });
}
