import { test, expect } from "bun:test";
import { Array as Arr, Cause, Deferred, Effect, Exit, Record, Scope, String as Str } from "effect";
import { createWorkScheduler, openSynchronization, runInitialPass } from "../src/index.ts";
import { runWithTestPlatform, testPlatform } from "./platform.ts";

const temporaryRoot = (prefix: string) =>
  Effect.gen(function* () {
    const { fs } = yield* testPlatform;
    return yield* Effect.acquireRelease(fs.makeTempDirectory({ prefix }), (root) => fs.remove(root, { recursive: true, force: true }).pipe(Effect.orDie));
  });

test("pending equivalent publication moves behind the work that invalidated it", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a required result which does not exist yet
      const root = yield* temporaryRoot("sync-engine-work-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      // #when a publication is requested again after its required preparation
      const options = {
        sourcePath,
        outputPath,
        key: (work: string) => (work === "publish" ? "publication" : undefined),
        declare: () => Effect.succeed({ work: ["publish", "prepare", "publish"], publish: Effect.void }),
        handle: (work: string) =>
          Effect.gen(function* () {
            if (work === "prepare") yield* fs.writeFileString(path.join(outputPath, "required"), "Prepared target");
            else {
              const required = yield* fs.readFileString(path.join(outputPath, "required"), "utf8");
              yield* fs.writeFileString(path.join(outputPath, "reference"), required);
            }
            return [];
          }).pipe(Effect.uninterruptible),
      };
      yield* runInitialPass(options);
      // #then the publication reads a completed required result
      const reference = yield* fs.readFileString(path.join(outputPath, "reference"), "utf8");
      expect(reference).toBe("Prepared target");
    }).pipe(Effect.scoped),
  ));

test("required downstream publication keeps public completion working", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given real output and a held downstream write
      const root = yield* temporaryRoot("sync-engine-downstream-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      // #when the initial session submits preparation with required dependent work
      const observation = yield* Effect.gen(function* () {
        const entered = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        const scheduler = yield* openSynchronization({
          sourcePath,
          outputPath,
          declare: () => Effect.succeed({ work: [], publish: Effect.void }),
          handle: (work: string) =>
            work === "prepare"
              ? fs.writeFileString(path.join(outputPath, "required"), "Prepared target").pipe(Effect.as(["publish"]))
              : Effect.gen(function* () {
                  yield* Deferred.succeed(entered, undefined);
                  yield* Deferred.await(release);
                  const required = yield* fs.readFileString(path.join(outputPath, "required"), "utf8");
                  yield* fs.writeFileString(path.join(outputPath, "reference"), required);
                  return [];
                }),
        });
        yield* scheduler.submit(["prepare"]);
        yield* Deferred.await(entered);
        const before = (yield* scheduler.status).state;
        const premature = yield* fs.exists(path.join(outputPath, "reference"));
        yield* Deferred.succeed(release, undefined);
        yield* scheduler.awaitCompletion;
        return { before, premature, after: (yield* scheduler.status).state, reference: yield* fs.readFileString(path.join(outputPath, "reference"), "utf8") };
      }).pipe(Effect.scoped);
      // #then completion includes the downstream artifact
      expect(observation).toEqual({ before: "working", premature: false, after: "complete", reference: "Prepared target" });
    }).pipe(Effect.scoped),
  ));

test("independent work can run concurrently without reporting completion early", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given two independent jobs guarded by separate barriers
      const root = yield* temporaryRoot("sync-engine-concurrent-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      // #when a scheduler with two permits receives both jobs
      const observation = yield* Effect.gen(function* () {
        const firstEntered = yield* Deferred.make<void>();
        const secondEntered = yield* Deferred.make<void>();
        const releaseFirst = yield* Deferred.make<void>();
        const releaseSecond = yield* Deferred.make<void>();
        const scheduler = yield* openSynchronization({
          sourcePath,
          outputPath,
          concurrency: 2,
          declare: () => Effect.succeed({ work: [], publish: Effect.void }),
          handle: (work: string) =>
            Effect.gen(function* () {
              if (work === "first") yield* Deferred.succeed(firstEntered, undefined);
              else yield* Deferred.succeed(secondEntered, undefined);
              yield* Deferred.await(work === "first" ? releaseFirst : releaseSecond);
              yield* fs.writeFileString(path.join(outputPath, work), work);
              return [];
            }),
        });
        yield* scheduler.submit(["first", "second"]);
        yield* Deferred.await(firstEntered);
        yield* Deferred.await(secondEntered);
        const before = yield* scheduler.status;
        yield* Deferred.succeed(releaseFirst, undefined);
        const afterFirst = yield* Effect.race(scheduler.awaitCompletion.pipe(Effect.as("completed")), Effect.sleep(25).pipe(Effect.as("pending")));
        yield* Deferred.succeed(releaseSecond, undefined);
        yield* scheduler.awaitCompletion;
        return {
          before: before.state,
          afterFirst,
          first: yield* fs.readFileString(path.join(outputPath, "first"), "utf8"),
          second: yield* fs.readFileString(path.join(outputPath, "second"), "utf8"),
          after: (yield* scheduler.status).state,
        };
      }).pipe(Effect.scoped);
      // #then both entered while completion was still pending
      expect(observation).toEqual({ before: "working", afterFirst: "pending", first: "first", second: "second", after: "complete" });
    }).pipe(Effect.scoped),
  ));

test("duplicate unkeyed work can run concurrently without completing after the first copy", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given two equal unkeyed jobs guarded by separate barriers
      const root = yield* temporaryRoot("sync-engine-duplicate-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      // #when both equal jobs run at the same time and only the first is released
      const observation = yield* Effect.gen(function* () {
        const firstEntered = yield* Deferred.make<void>();
        const secondEntered = yield* Deferred.make<void>();
        const releaseFirst = yield* Deferred.make<void>();
        const releaseSecond = yield* Deferred.make<void>();
        let seen = 0;
        const scheduler = yield* openSynchronization({
          sourcePath,
          outputPath,
          concurrency: 2,
          declare: () => Effect.succeed({ work: [], publish: Effect.void }),
          handle: (work: string) =>
            Effect.gen(function* () {
              seen += 1;
              const index = seen;
              yield* Deferred.succeed(index === 1 ? firstEntered : secondEntered, undefined);
              yield* Deferred.await(index === 1 ? releaseFirst : releaseSecond);
              yield* fs.writeFileString(path.join(outputPath, `${work}-${index}`), `${work}-${index}`);
              return [];
            }),
        });
        yield* scheduler.submit(["x", "x"]);
        yield* Deferred.await(firstEntered);
        yield* Deferred.await(secondEntered);
        yield* Deferred.succeed(releaseFirst, undefined);
        const afterFirst = yield* Effect.race(scheduler.awaitCompletion.pipe(Effect.as("completed")), Effect.sleep(25).pipe(Effect.as("pending")));
        yield* Deferred.succeed(releaseSecond, undefined);
        yield* scheduler.awaitCompletion;
        return {
          afterFirst,
          first: yield* fs.readFileString(path.join(outputPath, "x-1"), "utf8"),
          second: yield* fs.readFileString(path.join(outputPath, "x-2"), "utf8"),
          state: (yield* scheduler.status).state,
        };
      }).pipe(Effect.scoped);
      // #then public completion waits for the still-held duplicate
      expect(observation).toEqual({ afterFirst: "pending", first: "x-1", second: "x-2", state: "complete" });
    }).pipe(Effect.scoped),
  ));

test("a defect stops other workers from enqueueing cascades after failure", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given one worker that will defect and another held worker that would return a cascade
      const root = yield* temporaryRoot("sync-engine-defect-stop-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      // #when the defect fails the scheduler while the other worker is still active
      const heldEntered = yield* Deferred.make<void>();
      const releaseHeld = yield* Deferred.make<void>();
      const scheduler = yield* openSynchronization({
        sourcePath,
        outputPath,
        concurrency: 2,
        declare: () => Effect.succeed({ work: [], publish: Effect.void }),
        handle: (work: string) =>
          work === "fatal"
            ? Deferred.await(heldEntered).pipe(Effect.andThen(Effect.die("fatal defect")))
            : work === "held"
              ? Effect.gen(function* () {
                  yield* Deferred.succeed(heldEntered, undefined);
                  yield* Deferred.await(releaseHeld);
                  yield* fs.writeFileString(path.join(outputPath, "held"), "held");
                  return ["cascade"];
                })
              : fs.writeFileString(path.join(outputPath, "cascade"), "cascade").pipe(Effect.as([])),
      });
      yield* scheduler.submit(["fatal", "held"]);
      const failedExit = yield* Effect.exit(scheduler.awaitCompletion);
      const failed = Exit.isFailure(failedExit) ? "failed" : "completed";
      yield* Deferred.succeed(releaseHeld, undefined);
      while ((yield* scheduler.status).active !== null) yield* Effect.sleep(1);
      const status = yield* scheduler.status;
      const observation = {
        failed,
        state: status.state,
        pending: status.pending,
        errors: status.errors.length,
        held: yield* fs.exists(path.join(outputPath, "held")),
        cascade: yield* fs.exists(path.join(outputPath, "cascade")),
      };
      // #then the active worker's returned cascade is discarded after the defect
      expect(observation).toEqual({ failed: "failed", state: "failed", pending: 0, errors: 0, held: true, cascade: false });
    }).pipe(Effect.scoped),
  ));

test("submit after a scheduler defect fails instead of succeeding as a no-op", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      // #given a scheduler that has already failed with a handler defect
      const result = yield* Effect.gen(function* () {
        const scheduler = yield* createWorkScheduler<string, never, never>({
          handle: () => Effect.die("fatal defect"),
        });
        yield* scheduler.submit(["first"]);
        const completion = yield* Effect.exit(scheduler.awaitCompletion);
        // #when later work is submitted through the same public handle
        const submitted = yield* Effect.exit(scheduler.submit(["second"]));
        const status = yield* scheduler.status;
        return { completionFailed: Exit.isFailure(completion), submitFailed: Exit.isFailure(submitted), state: status.state, pending: status.pending };
      }).pipe(Effect.scoped);
      // #then admission still fails with the scheduler defect and no work is queued
      expect(result).toEqual({ completionFailed: true, submitFailed: true, state: "failed", pending: 0 });
    }).pipe(Effect.scoped),
  ));

test("submit on a closed standalone scheduler interrupts", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      // #given a scheduler handle whose owning scope has closed
      const scope = yield* Scope.make();
      const scheduler = yield* createWorkScheduler<string, never, never>({ handle: () => Effect.succeed([]) }).pipe(Scope.provide(scope));
      yield* Scope.close(scope, Exit.void);
      // #when work is submitted after close
      const submitted = yield* Effect.exit(scheduler.submit(["late"]));
      // #then admission is interrupted instead of succeeding
      expect(Exit.isFailure(submitted) && Arr.some(submitted.cause.reasons, (reason) => reason._tag === "Interrupt")).toBe(true);
    }).pipe(Effect.scoped),
  ));

test("non-finite concurrency falls back to one worker", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      // #given a scheduler configured from a non-numeric external value
      const result = yield* Effect.gen(function* () {
        const firstEntered = yield* Deferred.make<void>();
        const releaseFirst = yield* Deferred.make<void>();
        const secondEntered = yield* Deferred.make<void>();
        const started: string[] = [];
        const scheduler = yield* createWorkScheduler({
          concurrency: Number.NaN,
          handle: (work: string) =>
            Effect.gen(function* () {
              started.push(work);
              if (work === "first") {
                yield* Deferred.succeed(firstEntered, undefined);
                yield* Deferred.await(releaseFirst);
              } else {
                yield* Deferred.succeed(secondEntered, undefined);
              }
              return [] as string[];
            }),
        });
        // #when work is submitted through the public scheduler
        yield* scheduler.submit(["first", "second"]);
        yield* Deferred.await(firstEntered);
        const secondBeforeRelease = yield* Deferred.await(secondEntered).pipe(Effect.as("started"), Effect.race(Effect.sleep(25).pipe(Effect.as("blocked"))));
        yield* Deferred.succeed(releaseFirst, undefined);
        yield* scheduler.awaitCompletion;
        return { secondBeforeRelease, started, state: (yield* scheduler.status).state };
      }).pipe(Effect.scoped);
      // #then it is processed by the default single worker instead of hanging
      expect(result).toEqual({ secondBeforeRelease: "blocked", started: ["first", "second"], state: "complete" });
    }).pipe(Effect.scoped),
  ));

test("undefined is a valid work item rather than an empty-queue sentinel", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      // #given a payload-free public work scheduler
      const result = yield* Effect.gen(function* () {
        let handled = 0;
        const scheduler = yield* createWorkScheduler<void, never, never>({
          handle: (work) =>
            Effect.sync(() => {
              if (work === undefined) handled += 1;
              return [] as void[];
            }),
        });
        // #when undefined is submitted as the work value
        yield* scheduler.submit([undefined]);
        yield* scheduler.awaitCompletion;
        return { handled, state: (yield* scheduler.status).state };
      }).pipe(Effect.scoped);
      // #then the handler sees the item exactly once
      expect(result).toEqual({ handled: 1, state: "complete" });
    }).pipe(Effect.scoped),
  ));

test("status reports an active undefined work item", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      // #given a held payload-free item
      const result = yield* Effect.gen(function* () {
        const entered = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        const scheduler = yield* createWorkScheduler<void, never, never>({
          handle: () => Deferred.succeed(entered, undefined).pipe(Effect.andThen(Deferred.await(release)), Effect.as([] as void[])),
        });
        // #when undefined is active
        yield* scheduler.submit([undefined]);
        yield* Deferred.await(entered);
        const active = (yield* scheduler.status).active;
        yield* Deferred.succeed(release, undefined);
        yield* scheduler.awaitCompletion;
        return { hasActiveProperty: Record.has({ active }, "active"), active };
      }).pipe(Effect.scoped);
      // #then status preserves the payload value instead of replacing it with null
      expect(result).toEqual({ hasActiveProperty: true, active: undefined });
    }).pipe(Effect.scoped),
  ));

test("key callback defects fail the scheduler instead of hanging completion", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      // #given an application key callback that throws
      const result = yield* Effect.gen(function* () {
        const scheduler = yield* createWorkScheduler<string, never, never>({
          key: () => {
            throw new Error("bad key");
          },
          handle: () => Effect.succeed([]),
        });
        // #when work is submitted
        const submitted = yield* Effect.exit(scheduler.submit(["work"]));
        const exit = yield* Effect.exit(scheduler.awaitCompletion);
        const status = yield* scheduler.status;
        return { submitFailed: Exit.isFailure(submitted), failed: Exit.isFailure(exit), state: status.state, pending: status.pending };
      }).pipe(Effect.scoped);
      // #then completion fails and pending work is cleared
      expect(result).toEqual({ submitFailed: true, failed: true, state: "failed", pending: 0 });
    }).pipe(Effect.scoped),
  ));

test("a successful retry clears its failure identity while preserving an independent error", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      // #given two failed identities and a retry with a different pending key
      const result = yield* Effect.gen(function* () {
        const scheduler = yield* createWorkScheduler<string, string, never>({
          key: (work) => work,
          failureKey: (work) => Str.split(work, ":")[0],
          handle: (work) => (work === "a:retry" ? Effect.succeed([]) : Effect.fail(work)),
        });
        const snapshot = scheduler.status.pipe(
          Effect.map(({ state, pending, active, errors }) => ({
            state,
            pending,
            active,
            errors: Arr.map(errors, ({ work, cause }) => ({ work, error: Cause.squash(cause) })),
          })),
        );
        yield* scheduler.submit(["a:first", "b:first"]);
        yield* scheduler.awaitCompletion;
        const before = yield* snapshot;
        // #when a new request successfully retries only identity a
        yield* scheduler.submit(["a:retry"]);
        yield* scheduler.awaitCompletion;
        return { before, after: yield* snapshot };
      }).pipe(Effect.scoped);
      // #then identity b remains observable after the retry drains
      expect(result).toEqual({
        before: {
          state: "complete-with-errors",
          pending: 0,
          active: null,
          errors: [
            { work: "a:first", error: "a:first" },
            { work: "b:first", error: "b:first" },
          ],
        },
        after: {
          state: "complete-with-errors",
          pending: 0,
          active: null,
          errors: [{ work: "b:first", error: "b:first" }],
        },
      });
    }).pipe(Effect.scoped),
  ));

test("failureKey callback defects fail the scheduler instead of hanging completion", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      // #given a failure-key callback that throws while clearing a typed failure
      const result = yield* Effect.gen(function* () {
        const scheduler = yield* createWorkScheduler<string, string, never>({
          failureKey: () => {
            throw new Error("bad failure key");
          },
          handle: () => Effect.fail("typed failure"),
        });
        // #when work reaches the typed-failure path
        yield* scheduler.submit(["work"]);
        const exit = yield* Effect.exit(scheduler.awaitCompletion);
        const status = yield* scheduler.status;
        return { failed: Exit.isFailure(exit), state: status.state, pending: status.pending, errors: status.errors.length };
      }).pipe(Effect.scoped);
      // #then completion fails as a scheduler defect rather than hanging
      expect(result).toEqual({ failed: true, state: "failed", pending: 0, errors: 0 });
    }).pipe(Effect.scoped),
  ));

test("pending work with an active equivalent key waits while different-key work starts", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a held active publication, an equivalent follow-up and an independent publication
      const root = yield* temporaryRoot("sync-engine-keyed-concurrent-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      // #when the scheduler has more than one permit
      const firstEntered = yield* Deferred.make<void>();
      const sameEntered = yield* Deferred.make<void>();
      const otherEntered = yield* Deferred.make<void>();
      const releaseFirst = yield* Deferred.make<void>();
      const releaseSame = yield* Deferred.make<void>();
      const started: string[] = [];
      const scheduler = yield* openSynchronization({
        sourcePath,
        outputPath,
        concurrency: 2,
        key: (work: string) => (Str.startsWith("same:")(work) ? "same" : work),
        declare: () => Effect.succeed({ work: [], publish: Effect.void }),
        handle: (work: string) =>
          Effect.gen(function* () {
            started.push(work);
            if (work === "same:first") {
              yield* Deferred.succeed(firstEntered, undefined);
              yield* Deferred.await(releaseFirst);
            } else if (work === "same:second") {
              yield* Deferred.succeed(sameEntered, undefined);
              yield* Deferred.await(releaseSame);
            } else {
              yield* Deferred.succeed(otherEntered, undefined);
            }
            yield* fs.writeFileString(path.join(outputPath, Str.replace(":", "-")(work)), Arr.join(started, ","));
            return [];
          }),
      });
      yield* scheduler.submit(["same:first"]);
      yield* Deferred.await(firstEntered);
      yield* scheduler.submit(["same:second", "other"]);
      yield* Deferred.await(otherEntered);
      const beforeRelease = [...started];
      yield* Deferred.succeed(releaseFirst, undefined);
      yield* Deferred.await(sameEntered);
      const afterRelease = [...started];
      yield* Deferred.succeed(releaseSame, undefined);
      yield* scheduler.awaitCompletion;
      const final = yield* fs.readFileString(path.join(outputPath, "same-second"), "utf8");
      const observation = { beforeRelease, afterRelease, final };

      // #then the equivalent follow-up starts only after the active same-key work finishes
      expect(observation).toEqual({
        beforeRelease: ["same:first", "other"],
        afterRelease: ["same:first", "other", "same:second"],
        final: "same:first,other,same:second",
      });
    }).pipe(Effect.scoped),
  ));

test("an equivalent refresh requested while active publishes the later source", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a real mutable source and a held refresh that already read its earlier bytes
      const root = yield* temporaryRoot("sync-engine-active-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(path.join(sourcePath, "document"), "Earlier source");
      // #when another refresh arrives after a later source write
      const entered = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      let first = true;
      const scheduler = yield* openSynchronization({
        sourcePath,
        outputPath,
        key: () => "refresh",
        declare: () => Effect.succeed({ work: [], publish: Effect.void }),
        handle: (_work: string) =>
          Effect.gen(function* () {
            const bytes = yield* fs.readFileString(path.join(sourcePath, "document"), "utf8");
            if (first) {
              first = false;
              yield* Deferred.succeed(entered, undefined);
              yield* Deferred.await(release);
            }
            yield* fs.writeFileString(path.join(outputPath, "published"), bytes);
            return [];
          }),
      });
      yield* scheduler.submit(["refresh"]);
      yield* Deferred.await(entered);
      yield* fs.writeFileString(path.join(sourcePath, "document"), "Later source");
      yield* scheduler.submit(["refresh", "refresh"]);
      yield* Deferred.succeed(release, undefined);
      yield* scheduler.awaitCompletion;
      const result = yield* fs.readFileString(path.join(outputPath, "published"), "utf8");
      // #then a pending follow-up repairs the first refresh's stale publication
      expect(result).toBe("Later source");
    }).pipe(Effect.scoped),
  ));

test("a failed source retains its result while independent work finishes with an observable error", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given previously published bytes and an unreadable replacement source
      const root = yield* temporaryRoot("sync-engine-errors-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.writeFileString(path.join(outputPath, "broken"), "Earlier source");
      yield* fs.writeFileString(path.join(sourcePath, "healthy"), "Independent source");
      // #when the public scheduler receives failed work followed by independent work
      const session = yield* openSynchronization({
        sourcePath,
        outputPath,
        declare: () => Effect.succeed({ work: [], publish: Effect.void }),
        handle: (work: string) =>
          Effect.gen(function* () {
            const bytes = yield* fs.readFileString(path.join(sourcePath, work), "utf8");
            yield* fs.writeFileString(path.join(outputPath, work), bytes);
            return [];
          }).pipe(Effect.uninterruptible),
      });
      yield* session.submit(["broken", "healthy"]);
      yield* session.awaitCompletion;
      const status = yield* session.status;
      const observation = {
        state: status.state,
        pending: status.pending,
        active: status.active,
        failed: Arr.map(status.errors, (error) => error.work),
        retained: yield* fs.readFileString(path.join(outputPath, "broken"), "utf8"),
        independent: yield* fs.readFileString(path.join(outputPath, "healthy"), "utf8"),
      };
      // #then drained work remains distinguishable from successful processing
      expect(observation).toEqual({
        state: "complete-with-errors",
        pending: 0,
        active: null,
        failed: ["broken"],
        retained: "Earlier source",
        independent: "Independent source",
      });
    }).pipe(Effect.scoped),
  ));

test("submitting keyed work evaluates each item's key once", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      // #given a scheduler whose single worker is held, so submitted work stays pending
      const items = Array.from({ length: 2000 }, (_, index) => `item-${index}`);
      let keyCalls = 0;
      const release = Promise.withResolvers<void>();
      const result = yield* Effect.gen(function* () {
        const scheduler = yield* createWorkScheduler({
          key: (work: string) => {
            keyCalls += 1;
            return work;
          },
          handle: () => Effect.promise(() => release.promise).pipe(Effect.as([] as string[])),
        });
        // #when a full plan of distinct keyed items is submitted at once
        yield* scheduler.submit(items);
        const calls = keyCalls;
        release.resolve();
        return { calls, pending: (yield* scheduler.status).pending };
      }).pipe(Effect.scoped);
      // #then the cost is one key evaluation per submitted item, not one per pending pair
      expect(result).toEqual({ calls: 2000, pending: 2000 });
    }).pipe(Effect.scoped),
  ));

test(
  "a keyed cascade enqueued behind a very large pending queue keeps the scheduler working",
  () =>
    runWithTestPlatform(
      Effect.gen(function* () {
        // #given a queue larger than any engine's call-argument limit (Bun 1.4.2 fails at about 700k, Node at 100k–150k)
        const size = 2_000_000;
        const items = Array.from({ length: size }, (_, index) => `item-${index}`);
        const firstHeld = Promise.withResolvers<void>();
        const secondStarted = Promise.withResolvers<void>();
        const result = yield* Effect.gen(function* () {
          const scheduler = yield* createWorkScheduler({
            key: (work: string) => work,
            handle: (work: string) =>
              work === "item-0"
                ? Effect.promise(() => firstHeld.promise).pipe(Effect.as(["cascade"]))
                : Effect.sync(() => secondStarted.resolve()).pipe(Effect.andThen(Effect.never)),
          });
          yield* scheduler.submit(items);
          // #when the first handler returns a keyed follow-up while the rest of the plan is still pending
          firstHeld.resolve();
          const next = yield* Effect.race(
            Effect.promise(() => secondStarted.promise).pipe(Effect.as("next item started" as const)),
            Effect.sleep(5000).pipe(Effect.as("no item started" as const)),
          );
          const status = yield* scheduler.status;
          return { next, state: status.state, pending: status.pending };
        }).pipe(Effect.scoped);
        // #then the follow-up joins the queue and the next item runs; the scheduler does not fail
        expect(result).toEqual({ next: "next item started", state: "working", pending: size - 1 });
      }).pipe(Effect.scoped),
    ),
  30_000,
);
