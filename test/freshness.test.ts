import { test, expect } from "bun:test";
import { Cause, DateTime, Deferred, Effect, Exit, Fiber, Scope } from "effect";
import { openFreshness, openSynchronization, removeAssociatedOutputs, runInitialPass, type InitialPass } from "../src/index.ts";
import { TestFailure } from "./test-failure.ts";
import { inspectFile, runWithTestPlatform, testPlatform } from "./platform.ts";

const io = <A>(run: () => Promise<A>) =>
  Effect.tryPromise({ try: run, catch: (cause) => TestFailure.make({ message: String(cause) }) }).pipe(Effect.uninterruptible);

const temporaryRoot = (prefix: string) =>
  Effect.gen(function* () {
    const { fs } = yield* testPlatform;
    return yield* Effect.acquireRelease(fs.makeTempDirectory({ prefix }), (root) => fs.remove(root, { recursive: true, force: true }).pipe(Effect.orDie));
  });
const ancient = DateTime.toDateUtc(DateTime.makeUnsafe("2020-01-01T00:00:00Z"));

test("a new engine instance reuses a successfully published result without rewriting it", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given an independently specified source and a real derived artifact
      const root = yield* temporaryRoot("sync-freshness-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(path.join(sourcePath, "note.txt"), "Original source");
      const options = {
        sourcePath,
        outputPath,
        declare: () => Effect.succeed({ work: ["note"], publish: Effect.void }),
        freshness: {
          describe: () => ({ sourcePaths: ["note.txt"], resultKind: "text", processingVersion: "v1", outputPaths: ["note"] }),
        },
        handle: () =>
          Effect.gen(function* () {
            const awaitedValue0 = yield* fs.readFileString(path.join(sourcePath, "note.txt"), "utf8");
            yield* fs.writeFileString(path.join(outputPath, "note"), `Published: ${awaitedValue0}`);
            return [] as string[];
          }).pipe(Effect.uninterruptible),
      };

      yield* runInitialPass(options);
      yield* fs.utimes(path.join(outputPath, "note"), ancient, ancient);
      // #when a fresh scoped instance scans unchanged sources
      yield* runInitialPass(options);
      // #then published content and its deliberately old timestamp survive
      const awaitedValue1229 = yield* fs.readFileString(path.join(outputPath, "note"), "utf8");
      expect({ text: awaitedValue1229, mtime: (yield* inspectFile(path.join(outputPath, "note"))).mtimeMs }).toEqual({
        text: "Published: Original source",
        mtime: ancient.getTime(),
      });
    }).pipe(Effect.scoped),
  ));

test("a literal pre-refactor retained state reuses an unchanged output without running its handler", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given separately written source/output artifacts and a pre-refactor retained-state record
      const root = yield* temporaryRoot("sync-freshness-legacy-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      const statePath = path.join(root, "state");
      const retainedRecord = '{"[\\"text\\",[\\"note.txt\\"]]":"[\\"v1\\",\\"metadata\\",[[\\"note.txt\\",15,1577836800000,null]]]"}';
      let handled = 0;
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.makeDirectory(statePath);
      yield* fs.writeFileString(path.join(sourcePath, "note.txt"), "Original source");
      yield* fs.utimes(path.join(sourcePath, "note.txt"), ancient, ancient);
      yield* fs.writeFileString(path.join(outputPath, "note"), "Published: Original source");
      yield* fs.utimes(path.join(outputPath, "note"), ancient, ancient);
      yield* fs.writeFileString(path.join(statePath, "freshness.json"), retainedRecord);

      // #when a new engine instance opens the unchanged persisted state
      yield* runInitialPass({
        sourcePath,
        outputPath,
        statePath,
        declare: () => Effect.succeed({ work: ["note"], publish: Effect.void }),
        freshness: {
          describe: () => ({ sourcePaths: ["note.txt"], resultKind: "text", processingVersion: "v1", outputPaths: ["note"] }),
        },
        handle: () =>
          Effect.sync(() => {
            handled += 1;
            return [] as string[];
          }),
      });
      // #then the independent artifact remains untouched and no work is repeated
      expect({ handled, outputMtime: (yield* inspectFile(path.join(outputPath, "note"))).mtimeMs }).toEqual({ handled: 0, outputMtime: ancient.getTime() });
    }).pipe(Effect.scoped),
  ));

function textTree() {
  return Effect.gen(function* () {
    const { fs, path } = yield* testPlatform;
    const root = yield* temporaryRoot("sync-text-freshness-");
    const sourcePath = path.join(root, "source");
    const outputPath = path.join(root, "output");
    yield* fs.makeDirectory(sourcePath);
    yield* fs.writeFileString(path.join(sourcePath, "note.txt"), "Original source");
    const options = (version = "v1", check: "metadata" | "content" = "metadata"): InitialPass<string, Error, never> => ({
      sourcePath,
      outputPath,
      declare: () => Effect.succeed({ work: ["note"], publish: Effect.void }),
      freshness: { check, describe: () => ({ sourcePaths: ["note.txt"], resultKind: "text", processingVersion: version, outputPaths: ["note"] }) },
      handle: () =>
        Effect.gen(function* () {
          const source = yield* fs.readFileString(path.join(sourcePath, "note.txt"), "utf8");
          yield* fs.writeFileString(path.join(outputPath, "note"), `Published: ${source}`);
          return [] as string[];
        }).pipe(Effect.uninterruptible),
    });
    return { root, sourcePath, outputPath, options };
  });
}

test.each(["size", "mtime", "version"])("an ordinary fresh instance rebuilds after a %s change", (change) =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a successfully retained real result with an independently old output timestamp
      const { sourcePath, outputPath, options } = yield* textTree();

      if (change === "size") yield* fs.utimes(path.join(sourcePath, "note.txt"), ancient, ancient);
      yield* runInitialPass(options());
      yield* fs.utimes(path.join(outputPath, "note"), ancient, ancient);
      // #when one applicable freshness component changes
      if (change === "size") {
        yield* fs.writeFileString(path.join(sourcePath, "note.txt"), "Larger replacement source");
        yield* fs.utimes(path.join(sourcePath, "note.txt"), ancient, ancient);
      }
      if (change === "mtime") yield* fs.utimes(path.join(sourcePath, "note.txt"), ancient, ancient);
      yield* runInitialPass(options(change === "version" ? "v2" : "v1"));
      // #then actual processing replaces the old output in place
      const awaitedValue876 = yield* fs.readFileString(path.join(outputPath, "note"), "utf8");
      expect({ text: awaitedValue876, rebuilt: (yield* inspectFile(path.join(outputPath, "note"))).mtimeMs !== ancient.getTime() }).toEqual({
        text: change === "size" ? "Published: Larger replacement source" : "Published: Original source",
        rebuilt: true,
      });
    }).pipe(Effect.scoped),
  ),
);

test.each(["hint", "content"])("%s detection replaces content whose size and mtime are preserved", (mode) =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given saved successful work and a source with an exact reproducible timestamp
      const { sourcePath, outputPath, options } = yield* textTree();
      const source = path.join(sourcePath, "note.txt");
      yield* fs.utimes(source, ancient, ancient);
      const initial = options("v1", mode === "content" ? "content" : "metadata");

      yield* runInitialPass(initial);
      const old = yield* inspectFile(source);
      // #when a replacement preserves both default metadata fields
      yield* fs.writeFileString(source, "Replaced source");
      yield* fs.utimes(source, ancient, ancient);
      yield* openSynchronization(initial).pipe(
        Effect.flatMap((session) =>
          mode === "hint" ? session.submit(["note"], { changedPaths: ["note.txt"] }).pipe(Effect.andThen(session.awaitCompletion)) : Effect.void,
        ),
        Effect.scoped,
      );
      const current = yield* inspectFile(source);
      // #then the public output reflects the replacement and the metadata really matches
      const awaitedValue1005 = yield* fs.readFileString(path.join(outputPath, "note"), "utf8");
      expect({ text: awaitedValue1005, sameSize: old.size === current.size, sameMtime: old.mtimeMs === current.mtimeMs }).toEqual({
        text: "Published: Replaced source",
        sameSize: true,
        sameMtime: true,
      });
    }).pipe(Effect.scoped),
  ),
);

test("without a hint the default metadata check can hide an equal-stamp replacement", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given saved metadata freshness and exact old source stamps
      const { sourcePath, outputPath, options } = yield* textTree();
      const source = path.join(sourcePath, "note.txt");
      yield* fs.utimes(source, ancient, ancient);

      yield* runInitialPass(options());
      yield* fs.utimes(path.join(outputPath, "note"), ancient, ancient);
      // #when content changes but metadata stays identical and no hint is delivered
      yield* fs.writeFileString(source, "Replaced source");
      yield* fs.utimes(source, ancient, ancient);
      yield* runInitialPass(options());
      // #then this documented detection limit leaves the previous real result unchanged
      const awaitedValue683 = yield* fs.readFileString(path.join(outputPath, "note"), "utf8");
      expect({ text: awaitedValue683, mtime: (yield* inspectFile(path.join(outputPath, "note"))).mtimeMs }).toEqual({
        text: "Published: Original source",
        mtime: ancient.getTime(),
      });
    }).pipe(Effect.scoped),
  ));

test.each([
  { mode: "failure", outcome: "complete-with-errors", errors: 1 },
  { mode: "interruption", outcome: "interrupted", errors: null },
])("$mode after writing cannot mark unfinished work current on restart", ({ mode, outcome, errors }) =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given prior success and equal-stamp replacement delivered through the public input
      const { sourcePath, outputPath, options } = yield* textTree();
      const source = path.join(sourcePath, "note.txt");
      yield* fs.utimes(source, ancient, ancient);
      const written = yield* Deferred.make<void>();
      yield* runInitialPass(options());
      const incomplete = {
        ...options(),
        handle: () =>
          Effect.gen(function* () {
            yield* fs.writeFileString(path.join(outputPath, "note"), "Unfinished publication");
            yield* Deferred.succeed(written, undefined);
          }).pipe(Effect.uninterruptible, Effect.andThen(mode === "failure" ? Effect.fail(TestFailure.make({ message: "Cannot finish" })) : Effect.never)),
      };
      // #when output is written but required work fails or gets interrupted before success
      const running = yield* openSynchronization(incomplete).pipe(
        Effect.flatMap((session) =>
          Effect.gen(function* () {
            yield* fs.writeFileString(source, "Replaced source");
            yield* fs.utimes(source, ancient, ancient);
          }).pipe(
            Effect.uninterruptible,
            Effect.andThen(session.submit(["note"], { changedPaths: ["note.txt"] })),
            Effect.andThen(session.awaitCompletion),
            Effect.andThen(session.status),
          ),
        ),
        Effect.scoped,
        Effect.forkScoped,
      );
      yield* written.pipe(Deferred.await);
      if (mode === "interruption") yield* running.pipe(Fiber.interrupt);
      const exit = yield* running.pipe(Fiber.await);
      yield* runInitialPass(options());
      // #then a fresh engine discovers unfinished work and repairs its actual artifact
      expect({
        outcome: Exit.isSuccess(exit) ? exit.value.state : Cause.hasInterruptsOnly(exit.cause) ? "interrupted" : "failed",
        errors: Exit.isSuccess(exit) ? exit.value.errors.length : null,
        text: yield* fs.readFileString(path.join(outputPath, "note"), "utf8"),
      }).toEqual({ outcome, errors, text: "Published: Replaced source" });
    }).pipe(Effect.scoped),
  ),
);

test("a required dependent failure leaves the successful upstream eligible for replay", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given an upstream text artifact whose final publication requires a dependent result
      const { outputPath, options } = yield* textTree();
      const descriptor = options().freshness!;
      const dependentOptions = (fail: boolean): InitialPass<string, Error, never> => ({
        ...options(),
        freshness: { ...descriptor, describe: (work) => (work === "note" ? descriptor.describe(work) : undefined) },
        handle: (work) =>
          work === "note"
            ? options()
                .handle(work)
                .pipe(Effect.as(["dependent"]))
            : fail
              ? Effect.fail(TestFailure.make({ message: "Dependent failed" }))
              : Effect.gen(function* () {
                  const awaitedValue0 = yield* fs.readFileString(path.join(outputPath, "note"), "utf8");
                  yield* fs.writeFileString(path.join(outputPath, "dependent"), awaitedValue0);
                  return [] as string[];
                }).pipe(Effect.uninterruptible),
      });

      // #when downstream fails after upstream writing, then a fresh instance retries
      const failed = yield* Effect.exit(runInitialPass(dependentOptions(true)));
      yield* fs.utimes(path.join(outputPath, "note"), ancient, ancient);
      yield* runInitialPass(dependentOptions(false));
      // #then required publication exists and the upstream was replayed rather than cached
      expect({
        failed: Exit.isFailure(failed),
        result: yield* fs.readFileString(path.join(outputPath, "dependent"), "utf8"),
        replayed: (yield* inspectFile(path.join(outputPath, "note"))).mtimeMs !== ancient.getTime(),
      }).toEqual({ failed: true, result: "Published: Original source", replayed: true });
    }).pipe(Effect.scoped),
  ));

test("a source changed during processing is not recorded as a current result", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given real work held after publishing the earlier source it actually read
      const { sourcePath, outputPath, options } = yield* textTree();
      const { promise: published, resolve: entered } = Promise.withResolvers<void>();
      const { promise: released, resolve: release } = Promise.withResolvers<void>();
      cleanup.push(Effect.sync(() => release()));
      const held = {
        ...options(),
        handle: () =>
          options()
            .handle("note")
            .pipe(
              Effect.andThen(
                Effect.gen(function* () {
                  entered();
                  yield* io(() => released);
                  return [] as string[];
                }).pipe(Effect.uninterruptible),
              ),
            ),
      };
      // #when source mutation happens before work completion and a fresh instance later verifies
      const running = yield* runInitialPass(held).pipe(Effect.scoped, Effect.forkScoped);
      yield* io(() => published);
      yield* fs.writeFileString(path.join(sourcePath, "note.txt"), "Later source");
      release();
      yield* running.pipe(Fiber.join);
      const earlier = yield* fs.readFileString(path.join(outputPath, "note"), "utf8");
      yield* runInitialPass(options());
      // #then earlier work is available but cannot make the later source look processed
      const awaitedValue1220 = yield* fs.readFileString(path.join(outputPath, "note"), "utf8");
      expect({ earlier, repaired: awaitedValue1220 }).toEqual({
        earlier: "Published: Original source",
        repaired: "Published: Later source",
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

test("a hint during active equal-stamp work prevents an earlier read from becoming current", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a prior result and later work held after reading the real source
      const { sourcePath, outputPath, options } = yield* textTree();
      const source = path.join(sourcePath, "note.txt");
      yield* fs.utimes(source, ancient, ancient);
      const { promise: read, resolve: entered } = Promise.withResolvers<void>();
      const { promise: released, resolve: release } = Promise.withResolvers<void>();
      cleanup.push(Effect.sync(() => release()));
      yield* runInitialPass(options());
      const held = {
        ...options(),
        handle: () =>
          Effect.gen(function* () {
            const text = yield* fs.readFileString(source, "utf8");
            entered();
            yield* io(() => released);
            yield* fs.writeFileString(path.join(outputPath, "note"), `Published: ${text}`);
            return [] as string[];
          }).pipe(Effect.uninterruptible),
      };
      // #when a public hint arrives during processing, even before later work is declared
      yield* openSynchronization(held).pipe(
        Effect.flatMap((session) =>
          session.submit(["note"]).pipe(
            Effect.andThen(
              Effect.gen(function* () {
                yield* io(() => read);
                yield* fs.writeFileString(source, "Replaced source");
                yield* fs.utimes(source, ancient, ancient);
              }).pipe(Effect.uninterruptible),
            ),
            Effect.andThen(session.submit([], { changedPaths: ["note.txt"] })),
            Effect.andThen(Effect.sync(release)),
            Effect.andThen(session.awaitCompletion),
          ),
        ),
        Effect.scoped,
      );
      yield* runInitialPass(options());
      // #then a fresh instance replays the dirty source instead of accepting the earlier read
      const awaitedValue1745 = yield* fs.readFileString(path.join(outputPath, "note"), "utf8");
      expect(awaitedValue1745).toBe("Published: Replaced source");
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

test("work whose declared source disappeared reaches its handler instead of failing freshness", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a result recorded for a source that is then removed, with its output still present
      const { sourcePath, outputPath, options } = yield* textTree();
      const handled: string[] = [];

      yield* runInitialPass(options());
      yield* fs.remove(path.join(sourcePath, "note.txt"));
      // #when a fresh instance declares the same work for the vanished source
      const outcome = yield* runInitialPass({
        ...options(),
        handle: (work: string) =>
          Effect.gen(function* () {
            handled.push(work);
            yield* fs.remove(path.join(outputPath, "note"));
            return [] as string[];
          }).pipe(Effect.uninterruptible),
      }).pipe(
        Effect.as("completed"),
        Effect.catchTag("FreshnessFailed", () => Effect.succeed("freshness failed")),
      );
      // #then absence is the handler's to confirm: it ran, and the pass did not fail on the missing stamp
      const awaitedValue1000 = yield* fs.exists(path.join(outputPath, "note"));
      expect({ outcome, handled, output: awaitedValue1000 }).toEqual({ outcome: "completed", handled: ["note"], output: false });
    }).pipe(Effect.scoped),
  ));

test("malformed retained state is exposed as FreshnessFailed", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a state file whose top-level value is invalid under the retained-state protocol
      const root = yield* temporaryRoot("sync-freshness-malformed-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      const statePath = path.join(root, "state");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.makeDirectory(statePath);
      yield* fs.writeFileString(path.join(statePath, "freshness.json"), "[]");

      // #when freshness initializes from that state
      const result = yield* openFreshness(
        {
          sourcePath,
          outputPath,
          freshness: { describe: () => undefined },
          handle: () => Effect.succeed([] as string[]),
        },
        statePath,
      ).pipe(
        Effect.as("opened"),
        Effect.catchTag("FreshnessFailed", () => Effect.succeed("freshness failed")),
      );
      // #then callers receive the documented typed failure
      expect(result).toBe("freshness failed");
    }).pipe(Effect.scoped),
  ));

test("a dirty retained record is saved before its handler observes the state file", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a stale retained record for otherwise real source/output roots
      const root = yield* temporaryRoot("sync-freshness-dirty-before-handler-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      const statePath = path.join(root, "state");
      const staleRecord = '{"[\\"text\\",[\\"note.txt\\"]]":"[\\"v1\\",\\"metadata\\",[[\\"note.txt\\",15,0,null]]]"}';
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.makeDirectory(statePath);
      yield* fs.writeFileString(path.join(sourcePath, "note.txt"), "Original source");
      yield* fs.utimes(path.join(sourcePath, "note.txt"), ancient, ancient);
      yield* fs.writeFileString(path.join(statePath, "freshness.json"), staleRecord);

      // #when processing starts for the stale record
      const freshness = yield* openFreshness(
        {
          sourcePath,
          outputPath,
          freshness: {
            describe: () => ({ sourcePaths: ["note.txt"], resultKind: "text", processingVersion: "v1", outputPaths: ["note"] }),
          },
          handle: () =>
            Effect.gen(function* () {
              return [yield* fs.readFileString(path.join(statePath, "freshness.json"), "utf8")] as string[];
            }).pipe(Effect.uninterruptible),
        },
        statePath,
      );
      const stateAtHandler = yield* freshness.handle("note");
      // #then the handler sees the dirty record removed from persisted state
      expect(stateAtHandler).toEqual(["{}"]);
    }).pipe(Effect.scoped),
  ));

test("a failed freshness save does not poison later saves in the same session", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a retained-state writer whose state path fails once and then becomes writable again
      const { root, sourcePath, outputPath, options } = yield* textTree();
      yield* fs.makeDirectory(outputPath, { recursive: true });
      const statePath = path.join(root, "state");

      // #when one save fails before the next real write succeeds
      const freshness = yield* openFreshness(options(), statePath);
      yield* freshness.handle("note");
      yield* freshness.commit;
      yield* fs.remove(statePath, { recursive: true, force: true });
      yield* fs.writeFileString(statePath, "not a directory");
      const failed = yield* freshness.invalidateWork(["note"]).pipe(
        Effect.as("saved"),
        Effect.catchTag("FreshnessFailed", () => Effect.succeed("failed")),
      );
      yield* fs.remove(statePath, { force: true });
      yield* fs.makeDirectory(statePath);
      yield* fs.writeFileString(path.join(sourcePath, "note.txt"), "Recovered source");
      yield* freshness.handle("note");
      yield* freshness.commit;
      const text = yield* fs.readFileString(path.join(outputPath, "note"), "utf8");
      // #then the later save is attempted and the recovered source is retained
      expect({ failed, text }).toEqual({ failed: "failed", text: "Published: Recovered source" });
    }).pipe(Effect.scoped),
  ));

test("freshness handle does not rewrite unchanged state after leaf work", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a described leaf item whose invalidation save already recorded every state change
      const root = yield* temporaryRoot("sync-freshness-noop-save-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      const statePath = path.join(root, "state");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.writeFileString(path.join(sourcePath, "note.txt"), "Original source");

      const freshness = yield* openFreshness(
        {
          sourcePath,
          outputPath,
          freshness: { describe: () => ({ sourcePaths: ["note.txt"], resultKind: "note", processingVersion: "v1", outputPaths: ["note"] }) },
          handle: () =>
            Effect.gen(function* () {
              yield* fs.writeFileString(path.join(outputPath, "note"), "Prepared");
              yield* fs.remove(statePath, { recursive: true, force: true });
              return [] as string[];
            }).pipe(Effect.uninterruptible),
        },
        statePath,
      );
      // #when leaf work returns no downstream invalidations after the first save
      const handled = yield* freshness.handle("note").pipe(
        Effect.as("handled"),
        Effect.catchTag("FreshnessFailed", () => Effect.succeed("failed")),
      );
      const output = yield* fs.readFileString(path.join(outputPath, "note"), "utf8");
      // #then no second identical freshness write is required after the handler
      expect({ handled, output }).toEqual({ handled: "handled", output: "Prepared" });
    }).pipe(Effect.scoped),
  ));

test("freshness treats a regular-file ancestor as confirmed absence for cleanup work", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a described removed descendant whose parent path is now a regular file
      const root = yield* temporaryRoot("sync-freshness-file-ancestor-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      const statePath = path.join(root, "state");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(path.join(outputPath, "folder"), { recursive: true });
      yield* fs.writeFileString(path.join(sourcePath, "folder"), "not a directory");
      yield* fs.writeFileString(path.join(outputPath, "folder", "book"), "Previous result");

      const freshness = yield* openFreshness(
        {
          sourcePath,
          outputPath,
          freshness: { describe: () => ({ sourcePaths: ["folder/book"], resultKind: "book", processingVersion: "v1", outputPaths: ["folder/book"] }) },
          handle: () =>
            removeAssociatedOutputs({ sourcePath, outputPath, sourceRelativePath: "folder/book", outputs: ["folder/book"] }).pipe(
              Effect.map(() => [] as string[]),
            ),
        },
        statePath,
      );
      // #when freshness stamps the descendant before running the cleanup handler
      yield* freshness.handle("folder/book");
      const result = yield* fs.exists(path.join(outputPath, "folder", "book"));
      // #then ENOTDIR is treated as absence and the handler can confirm removal
      expect(result).toBe(false);
    }).pipe(Effect.scoped),
  ));

test("freshness treats ENOTDIR under an output ancestor as a missing declared output", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a retained result whose declared output is later obstructed by a regular-file ancestor
      const root = yield* temporaryRoot("sync-freshness-output-enotdir-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      const statePath = path.join(root, "state");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(path.join(sourcePath, "note.txt"), "Current source");

      let handled = 0;
      const freshness = yield* openFreshness(
        {
          sourcePath,
          outputPath,
          freshness: { describe: () => ({ sourcePaths: ["note.txt"], resultKind: "note", processingVersion: "v1", outputPaths: ["folder/result"] }) },
          handle: () =>
            Effect.gen(function* () {
              handled += 1;
              yield* fs.remove(path.join(outputPath, "folder"), { recursive: true, force: true });
              yield* fs.makeDirectory(path.join(outputPath, "folder"), { recursive: true });
              yield* fs.writeFileString(path.join(outputPath, "folder", "result"), `Published ${handled}`);
              return [] as string[];
            }).pipe(Effect.uninterruptible),
        },
        statePath,
      );
      yield* freshness.handle("note");
      yield* freshness.commit;
      yield* fs.remove(path.join(outputPath, "folder"), { recursive: true, force: true });
      yield* fs.writeFileString(path.join(outputPath, "folder"), "not a directory");
      // #when the retained source stamp matches but the output lstat gets ENOTDIR
      const result = yield* freshness.handle("note").pipe(
        Effect.as("handled"),
        Effect.catchTag("FreshnessFailed", () => Effect.succeed("freshness failed")),
      );
      // #then freshness treats the output as absent and lets the handler restore it
      const outputExists = yield* fs.exists(path.join(outputPath, "folder", "result"));
      const output = outputExists ? yield* fs.readFileString(path.join(outputPath, "folder", "result"), "utf8") : "missing";
      expect({ result, handled, output }).toEqual({ result: "handled", handled: 2, output: "Published 2" });
    }).pipe(Effect.scoped),
  ));

test("a closed synchronization handle cannot rewrite retained freshness", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a scoped session that recorded freshness in an explicit state directory
      const { root, options } = yield* textTree();
      const statePath = path.join(root, "state");

      const scope = yield* Scope.make();
      const session = yield* openSynchronization({ ...options(), statePath }).pipe(Scope.provide(scope));
      const before = yield* fs.readFileString(path.join(statePath, "freshness.json"), "utf8");
      yield* Scope.close(scope, Exit.void);
      // #when a stale handle is used after its scope closed
      const submit = yield* Effect.exit(session.submit(["note"], { force: true }));
      const completion = yield* Effect.exit(session.awaitCompletion);
      const after = yield* fs.readFileString(path.join(statePath, "freshness.json"), "utf8");
      const result = {
        submitInterrupted: Exit.isFailure(submit) && Cause.hasInterruptsOnly(submit.cause),
        completionInterrupted: Exit.isFailure(completion) && Cause.hasInterruptsOnly(completion.cause),
        unchanged: before === after,
      };
      // #then it is rejected before invalidation or commit can save stale state
      expect(result).toEqual({ submitInterrupted: true, completionInterrupted: true, unchanged: true });
    }).pipe(Effect.scoped),
  ));
