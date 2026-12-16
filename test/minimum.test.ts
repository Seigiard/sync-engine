import { test, expect } from "bun:test";
import { access, mkdir, mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Deferred, Effect, Fiber } from "effect";
import { openSynchronization } from "../src/index.ts";
import { TestFailure } from "./test-failure.ts";

const io = <A>(run: () => Promise<A>) =>
  Effect.tryPromise({ try: run, catch: (cause) => TestFailure.make({ message: String(cause) }) }).pipe(Effect.uninterruptible);

const temporaryRoot = (prefix: string) =>
  Effect.acquireRelease(
    io(() => mkdtemp(join(tmpdir(), prefix))),
    (root) => Effect.promise(() => rm(root, { recursive: true, force: true })),
  );

const exists = (path: string) =>
  io(() => access(path)).pipe(
    Effect.as(true),
    Effect.orElseSucceed(() => false),
  );

test("the minimum is published and reported before held remaining work finishes", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return Effect.runPromise(
    Effect.gen(function* () {
      // #given a source whose remaining work is held after the minimum was declared
      const root = yield* temporaryRoot("sync-engine-minimum-");
      const sourcePath = join(root, "source");
      const outputPath = join(root, "output");
      yield* io(() => mkdir(sourcePath));
      yield* io(() => Bun.write(join(sourcePath, "document"), "Source"));
      const entered = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const reported = yield* Deferred.make<void>();
      cleanup.push(Deferred.succeed(release, undefined));
      let atReport: { minimum: string; remaining: boolean } | undefined;
      const running = yield* Effect.forkScoped(
        openSynchronization({
          sourcePath,
          outputPath,
          declare: () => Effect.succeed({ minimum: ["minimum"], work: ["remaining"], publish: Effect.void }),
          onMinimum: Effect.gen(function* () {
            atReport = {
              minimum: yield* io(() => readFile(join(outputPath, "minimum"), "utf8")),
              remaining: yield* exists(join(outputPath, "remaining")),
            };
            yield* Deferred.succeed(reported, undefined);
          }),
          handle: (work: string) =>
            Effect.gen(function* () {
              if (work === "remaining") {
                yield* Deferred.succeed(entered, undefined);
                yield* Deferred.await(release);
              }
              yield* io(() => Bun.write(join(outputPath, work), `${work} result`));
              return [];
            }).pipe(Effect.uninterruptible),
        }).pipe(Effect.asVoid, Effect.scoped),
      );
      // #when the minimum drains while the remaining work is still held
      yield* Effect.raceFirst(reported.pipe(Deferred.await), running.pipe(Fiber.join));
      yield* Effect.race(entered.pipe(Deferred.await), Effect.sleep("2000 millis"));
      const heldRemaining = yield* exists(join(outputPath, "remaining"));
      yield* Deferred.succeed(release, undefined);
      yield* running.pipe(Fiber.join);
      const remaining = yield* io(() => readFile(join(outputPath, "remaining"), "utf8"));
      // #then readiness preceded the remaining output, and that output still completes
      expect({ atReport, heldRemaining, remaining }).toEqual({
        atReport: { minimum: "minimum result", remaining: false },
        heldRemaining: false,
        remaining: "remaining result",
      });
    }).pipe(
      Effect.ensuring(
        Effect.gen(function* () {
          for (const finalizer of cleanup) yield* finalizer;
        }),
      ),
      Effect.scoped,
    ),
  );
});

test("a minimum that cannot be prepared fails before readiness and before remaining work starts", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      // #given a minimum whose handler fails beside independent remaining work
      const root = yield* temporaryRoot("sync-engine-minimum-failure-");
      const sourcePath = join(root, "source");
      const outputPath = join(root, "output");
      yield* io(() => mkdir(sourcePath));
      let reported = false;

      // #when the open runs
      const outcome = yield* openSynchronization({
        sourcePath,
        outputPath,
        declare: () => Effect.succeed({ minimum: ["minimum"], work: ["remaining"], publish: Effect.void }),
        onMinimum: Effect.sync(() => {
          reported = true;
        }),
        handle: (work: string) =>
          work === "minimum"
            ? Effect.fail(TestFailure.make({ message: "Cannot prepare minimum" }))
            : io(() => Bun.write(join(outputPath, "remaining"), "started")).pipe(Effect.as([])),
      }).pipe(
        Effect.as("success"),
        Effect.catch((error) => Effect.succeed(error.message)),
        Effect.scoped,
      );
      const remainingStarted = yield* exists(join(outputPath, "remaining"));
      // #then no readiness was reported and the remaining work never ran
      expect({ outcome, reported, remainingStarted }).toEqual({ outcome: "Cannot prepare minimum", reported: false, remainingStarted: false });
    }).pipe(Effect.scoped),
  ));
