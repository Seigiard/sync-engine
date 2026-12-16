import { expect, test } from "bun:test";
import { mkdir, mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Cause, Deferred, Effect, Exit, Fiber } from "effect";
import { openLiveSynchronization, openSynchronization, type LiveSynchronization } from "../src/index.ts";
import { TestFailure } from "./test-failure.ts";

const io = <A>(run: () => Promise<A>) =>
  Effect.tryPromise({ try: run, catch: (cause) => TestFailure.make({ message: String(cause) }) }).pipe(Effect.uninterruptible);

const temporaryRoot = (prefix: string) =>
  Effect.acquireRelease(
    io(() => mkdtemp(join(tmpdir(), prefix))),
    (root) => Effect.promise(() => rm(root, { recursive: true, force: true })),
  );

type BoundCleanup = (outputs: readonly string[]) => Effect.Effect<boolean, Error>;

const releaseCleanup = (cleanup: readonly Effect.Effect<unknown, never, never>[]) =>
  Effect.gen(function* () {
    for (const finalizer of cleanup) yield* finalizer;
  });

test("scope shutdown closes pass admission before awaiting a started publication and restart replays it", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return Effect.runPromise(
    Effect.gen(function* () {
      // #given a published source held after a write, before successful completion
      const root = yield* temporaryRoot("sync-stop-");
      const sourcePath = join(root, "source");
      const outputPath = join(root, "output");
      yield* io(() => mkdir(sourcePath));
      yield* io(() => Bun.write(join(sourcePath, "document"), "Current document"));
      const opened = yield* Deferred.make<LiveSynchronization<string, Error>>();
      const entered = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      cleanup.push(Deferred.succeed(release, undefined));
      let held = false;
      const options = {
        sourcePath,
        outputPath,
        freshness: { describe: (path: string) => ({ sourcePaths: [path], resultKind: "document", processingVersion: "1", outputPaths: ["published"] }) },
        declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
        handle: (path: string) =>
          Effect.gen(function* () {
            const bytes = yield* io(() => readFile(join(sourcePath, path), "utf8"));
            yield* io(() => Bun.write(join(outputPath, "published"), bytes));
            if (held) {
              yield* Deferred.succeed(entered, undefined);
              yield* Deferred.await(release);
            }
            return [];
          }).pipe(Effect.uninterruptible),
      };
      let finished = false;
      const running = yield* Effect.gen(function* () {
        const session = yield* openLiveSynchronization(options);
        yield* Deferred.succeed(opened, session);
        return yield* Effect.never;
      }).pipe(
        Effect.scoped,
        Effect.onExit(() => Effect.sync(() => (finished = true))),
        Effect.forkScoped,
      );
      const session = yield* Deferred.await(opened);
      held = true;
      yield* session.requestPass({ force: true });
      yield* Deferred.await(entered);
      // #when shutdown starts while the handler's publication boundary must still finish
      const interrupting = yield* running.pipe(Fiber.interrupt, Effect.forkScoped);
      yield* Effect.sleep("25 millis");
      const state = yield* session.status;
      const admission = yield* session.requestPass();
      const notification = yield* session.notify(["document"]);
      const during = { admission, notification, state: state.state, finished };
      yield* Deferred.succeed(release, undefined);
      const exit = yield* running.pipe(Fiber.await);
      yield* interrupting.pipe(Fiber.await);
      // An independently damaged output proves restart did not trust unfinished success.
      yield* io(() => Bun.write(join(outputPath, "published"), "Unfinished publication"));
      held = false;
      yield* openLiveSynchronization(options).pipe(Effect.scoped);
      const stopped = yield* session.status;
      const published = yield* io(() => readFile(join(outputPath, "published"), "utf8"));
      // #then admission was closed immediately and startup repaired the actual artifact
      expect({
        during,
        stopped,
        interrupted: Exit.isFailure(exit) && Cause.hasInterrupts(exit.cause),
        published,
      }).toEqual({
        during: { admission: "rejected", notification: "rejected", state: "stopped", finished: false },
        stopped: {
          state: "stopped",
          pass: null,
          followUp: null,
          failure: null,
          availability: "minimum-publication",
          work: { state: "stopped", pending: 0, active: null, errors: [] },
        },
        interrupted: true,
        published: "Current document",
      });
    }).pipe(Effect.ensuring(releaseCleanup(cleanup)), Effect.scoped),
  );
});

test("shutdown during initial traversal leaves prior output intact and releases ownership for a new scan", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      // #given real nested sources and an existing publication before initial traversal completes
      const root = yield* temporaryRoot("sync-scan-stop-");
      const sourcePath = join(root, "source");
      const outputPath = join(root, "output");
      yield* io(() => mkdir(join(sourcePath, "folder"), { recursive: true }));
      yield* io(() => mkdir(outputPath));
      yield* io(() => Bun.write(join(sourcePath, "folder", "document"), "Current nested source"));
      yield* io(() => Bun.write(join(outputPath, "published"), "Previous publication"));
      const traversalStarted = Promise.withResolvers<void>();
      const options = {
        sourcePath,
        outputPath,
        declare: () => Effect.succeed({ work: ["folder/document"], publish: Effect.void }),
        handle: (path: string) =>
          Effect.gen(function* () {
            const bytes = yield* io(() => readFile(join(sourcePath, path), "utf8"));
            yield* io(() => Bun.write(join(outputPath, "published"), bytes));
            return [];
          }).pipe(Effect.uninterruptible),
      };
      // #when shutdown is delivered from the public source-filter boundary during traversal
      const running = yield* openLiveSynchronization({
        ...options,
        includeSource: () => {
          traversalStarted.resolve();
          return true;
        },
      }).pipe(Effect.scoped, Effect.forkScoped);
      yield* io(() => traversalStarted.promise);
      yield* running.pipe(Fiber.interrupt);
      const exit = yield* running.pipe(Fiber.await);
      const before = yield* io(() => readFile(join(outputPath, "published"), "utf8"));
      yield* openLiveSynchronization(options).pipe(Effect.scoped);
      const after = yield* io(() => readFile(join(outputPath, "published"), "utf8"));
      // #then the cancelled scan did not publish and a fresh owner can rediscover current work
      expect({
        interrupted: Exit.isFailure(exit) && Cause.hasInterrupts(exit.cause),
        before,
        after,
      }).toEqual({
        interrupted: true,
        before: "Previous publication",
        after: "Current nested source",
      });
    }).pipe(Effect.scoped),
  ));

test("shutdown joins an admitted cleanup handler before releasing output ownership", () => {
  const cleanupActions: Array<Effect.Effect<unknown, never, never>> = [];
  return Effect.runPromise(
    Effect.gen(function* () {
      // #given a later handler admitted by a live session but held before its cleanup boundary
      const root = yield* temporaryRoot("sync-stop-cleanup-");
      const sourcePath = join(root, "source");
      const outputPath = join(root, "output");
      const obsoleteOutput = join(outputPath, "obsolete");
      yield* io(() => mkdir(sourcePath));
      yield* io(() => mkdir(outputPath));
      yield* io(() => Bun.write(obsoleteOutput, "Obsolete result"));
      const opened = yield* Deferred.make<LiveSynchronization<string, Error>>();
      const entered = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      cleanupActions.push(Deferred.succeed(release, undefined));
      let later = false;
      let removed: boolean | undefined;
      const options = {
        sourcePath,
        outputPath,
        declare: () => Effect.succeed({ work: ["cleanup"], publish: Effect.void }),
        handle: (_work: string, cleanup?: BoundCleanup) =>
          Effect.gen(function* () {
            if (!later) return [];
            yield* Deferred.succeed(entered, undefined);
            yield* Deferred.await(release);
            removed = yield* cleanup?.(["obsolete"]) ?? Effect.succeed(false);
            return [];
          }).pipe(Effect.uninterruptible),
      };
      const running = yield* Effect.gen(function* () {
        const session = yield* openLiveSynchronization(options);
        yield* Deferred.succeed(opened, session);
        return yield* Effect.never;
      }).pipe(Effect.scoped, Effect.forkScoped);
      const session = yield* Deferred.await(opened);
      later = true;
      yield* session.requestPass({ force: true });
      yield* Deferred.await(entered);
      // #when shutdown closes future admission while the admitted handler still owns cleanup
      const interrupting = yield* running.pipe(Fiber.interrupt, Effect.forkScoped);
      yield* Effect.sleep("25 millis");
      const during = yield* session.requestPass();
      yield* Deferred.succeed(release, undefined);
      const exit = yield* running.pipe(Fiber.await);
      yield* interrupting.pipe(Fiber.await);
      later = false;
      yield* openSynchronization(options).pipe(Effect.scoped);
      const obsoleteExists = yield* io(() => Bun.file(obsoleteOutput).exists());
      // #then cleanup finishes before the released lease permits a new owner
      expect({
        during,
        removed,
        obsoleteExists,
        interrupted: Exit.isFailure(exit) && Cause.hasInterrupts(exit.cause),
      }).toEqual({ during: "rejected", removed: true, obsoleteExists: false, interrupted: true });
    }).pipe(Effect.ensuring(releaseCleanup(cleanupActions)), Effect.scoped),
  );
});
