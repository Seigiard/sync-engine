import { test, expect } from "bun:test";
import { Deferred, Effect, Fiber } from "effect";
import { openSynchronization } from "../src/index.ts";
import { TestFailure } from "./test-failure.ts";
import { runWithTestPlatform, testPlatform } from "./platform.ts";

const temporaryRoot = (prefix: string) =>
  Effect.gen(function* () {
    const { fs } = yield* testPlatform;
    return yield* Effect.acquireRelease(fs.makeTempDirectory({ prefix }), (root) => fs.remove(root, { recursive: true, force: true }).pipe(Effect.orDie));
  });

const exists = (filePath: string) =>
  Effect.gen(function* () {
    const { fs } = yield* testPlatform;
    return yield* fs.exists(filePath);
  });

test("the minimum is published and reported before held remaining work finishes", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a source whose remaining work is held after the minimum was declared
      const root = yield* temporaryRoot("sync-engine-minimum-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(path.join(sourcePath, "document"), "Source");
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
              minimum: yield* fs.readFileString(path.join(outputPath, "minimum"), "utf8"),
              remaining: yield* exists(path.join(outputPath, "remaining")),
            };
            yield* Deferred.succeed(reported, undefined);
          }),
          handle: (work: string) =>
            Effect.gen(function* () {
              if (work === "remaining") {
                yield* Deferred.succeed(entered, undefined);
                yield* Deferred.await(release);
              }
              yield* fs.writeFileString(path.join(outputPath, work), `${work} result`);
              return [];
            }).pipe(Effect.uninterruptible),
        }).pipe(Effect.asVoid, Effect.scoped),
      );
      // #when the minimum drains while the remaining work is still held
      yield* Effect.raceFirst(reported.pipe(Deferred.await), running.pipe(Fiber.join));
      yield* Effect.race(entered.pipe(Deferred.await), Effect.sleep("2000 millis"));
      const heldRemaining = yield* exists(path.join(outputPath, "remaining"));
      yield* Deferred.succeed(release, undefined);
      yield* running.pipe(Fiber.join);
      const remaining = yield* fs.readFileString(path.join(outputPath, "remaining"), "utf8");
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
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a minimum whose handler fails beside independent remaining work
      const root = yield* temporaryRoot("sync-engine-minimum-failure-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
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
            : fs.writeFileString(path.join(outputPath, "remaining"), "started").pipe(Effect.as([])),
      }).pipe(
        Effect.as("success"),
        Effect.catch((error) => Effect.succeed(error.message)),
        Effect.scoped,
      );
      const remainingStarted = yield* exists(path.join(outputPath, "remaining"));
      // #then no readiness was reported and the remaining work never ran
      expect({ outcome, reported, remainingStarted }).toEqual({ outcome: "Cannot prepare minimum", reported: false, remainingStarted: false });
    }).pipe(Effect.scoped),
  ));
