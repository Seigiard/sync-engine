import { test, expect } from "bun:test";
import { Array as Arr, Cause, DateTime, Effect, Exit, Fiber, Option, Scope, String as Str } from "effect";
import {
  acquireOutputTree,
  openLiveSynchronization,
  runInitialPass,
  startLiveSynchronization,
  type LiveHandle,
  type LiveSynchronization,
} from "../src/index.ts";
import { startLiveSynchronizationWithHooks } from "../src/live.ts";
import { TestFailure } from "./test-failure.ts";
import { runWithTestPlatform, testPlatform } from "./platform.ts";

const io = <A>(run: () => Promise<A>) =>
  Effect.tryPromise({ try: run, catch: (cause) => TestFailure.make({ message: String(cause) }) }).pipe(Effect.uninterruptible);

const temporaryRoot = (prefix: string) =>
  Effect.gen(function* () {
    const { fs } = yield* testPlatform;
    return yield* Effect.acquireRelease(fs.makeTempDirectory({ prefix }), (root) => fs.remove(root, { recursive: true, force: true }).pipe(Effect.orDie));
  });

function gate() {
  const { promise, resolve } = Promise.withResolvers<void>();
  return { promise, open: () => resolve() };
}

type PassSnapshot = { readonly kind: string; readonly force: boolean; readonly changedPaths: readonly string[] };

test("a source replaced during initial processing converges without a watcher notice", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a real source whose old bytes have been read at a held publication boundary
      const root = yield* temporaryRoot("sync-engine-live-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Earlier source");
      const entered = gate();
      const release = gate();
      cleanup.push(Effect.sync(() => release.open()));
      let first = true;

      const running = yield* Effect.forkScoped(
        Effect.gen(function* () {
          const session = yield* openLiveSynchronization({
            sourcePath,
            outputPath,
            declare: (entries) =>
              Effect.succeed({
                work: Arr.map(
                  Arr.filter(entries, (entry) => entry.kind === "file"),
                  (entry) => entry.path,
                ),
                publish: Effect.void,
              }),
            handle: (path: string) =>
              Effect.gen(function* () {
                const bytes = yield* fs.readFileString(paths.join(sourcePath, path));
                if (first) {
                  first = false;
                  entered.open();
                  yield* io(() => release.promise);
                }
                yield* fs.writeFileString(paths.join(outputPath, "published"), bytes);
                return [];
              }).pipe(Effect.uninterruptible),
          });
          yield* session.awaitCompletion;
          return yield* fs.readFileString(paths.join(outputPath, "published"));
        }).pipe(Effect.scoped),
      );
      // #when processing finishes after an unannounced replacement
      yield* io(() => entered.promise);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Current replacement source");
      release.open();
      const result = yield* Fiber.join(running);
      // #then the published result reflects the current source, not captured old bytes
      expect(result).toBe("Current replacement source");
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

test("a publication failure does not discard an already admitted forced follow-up", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a real published reference and a held update before a real failed read
      const root = yield* temporaryRoot("sync-engine-follow-up-failure-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Original publication");
      const entered = gate();
      const release = gate();
      cleanup.push(Effect.sync(() => release.open()));
      let hold = false;
      let failPublication = false;

      const result = yield* Effect.gen(function* () {
        const session = yield* openLiveSynchronization({
          sourcePath,
          outputPath,
          declare: () =>
            Effect.succeed({
              work: ["document"],
              publish: Effect.gen(function* () {
                if (failPublication) {
                  failPublication = false;
                  yield* fs.readFileString(paths.join(root, "unavailable-publication-target"));
                }
                const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, "document"));
                yield* fs.writeFileString(paths.join(outputPath, "reference"), awaitedValue0);
              }).pipe(Effect.uninterruptible),
            }),
          handle: (_path: string) =>
            Effect.gen(function* () {
              if (hold) {
                hold = false;
                entered.open();
                yield* io(() => release.promise);
              }
              return [];
            }).pipe(Effect.uninterruptible),
        });
        yield* fs.writeFileString(paths.join(sourcePath, "document"), "Current publication");
        hold = true;
        failPublication = true;
        yield* session.requestPass();
        yield* io(() => entered.promise);
        // #when the forced follow-up is admitted before the current publication fails
        yield* session.requestPass({ force: true });
        release.open();
        yield* session.awaitCompletion;
        return yield* fs.readFileString(paths.join(outputPath, "reference"));
      }).pipe(Effect.scoped);
      // #then the already admitted pass repairs publication instead of being dropped
      expect(result).toBe("Current publication");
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

test("a failed later publication does not record freshness for unpublished output", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given an initial retained output whose later live publication will fail
      const root = yield* temporaryRoot("sync-engine-live-publish-before-commit-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Original");
      const stamp = DateTime.toDateUtc(DateTime.makeUnsafe("2020-01-01T00:00:00Z"));
      let failPublish = false;
      let handled = 0;
      const options = () => ({
        sourcePath,
        outputPath,
        reconcileIntervalMs: 0,
        freshness: { describe: () => ({ sourcePaths: ["note.txt"], resultKind: "note", processingVersion: "v1", outputPaths: ["published.txt"] }) },
        declare: () =>
          Effect.succeed({
            work: ["note.txt"],
            publish: failPublish
              ? Effect.fail(TestFailure.make({ message: "publish failed" }))
              : fs.writeFileString(paths.join(outputPath, "published.txt"), "published").pipe(Effect.asVoid),
          }),
        handle: (_path: string) =>
          Effect.sync(() => {
            handled += 1;
            return [] as string[];
          }),
      });

      yield* runInitialPass(options());
      yield* Effect.gen(function* () {
        const session = yield* openLiveSynchronization(options());
        yield* Effect.gen(function* () {
          yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Changed!");
          yield* fs.utimes(paths.join(sourcePath, "note.txt"), stamp, stamp);
        }).pipe(Effect.uninterruptible);
        failPublish = true;
        yield* session.requestPass();
        yield* Effect.exit(session.awaitCompletion);
      }).pipe(Effect.scoped);
      handled = 0;
      failPublish = false;
      // #when a fresh session starts after the failed publication
      yield* runInitialPass(options());
      // #then freshness did not record the unpublished later pass as reusable
      expect(handled).toBe(1);
    }).pipe(Effect.scoped),
  ));

test("a recovered live pass retains output after its failed handler and publication", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a retained result and a later pass whose handler and publication both fail
      const root = yield* temporaryRoot("sync-engine-live-recovered-freshness-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Initial");
      const handled: string[] = [];
      let failHandler = false;
      let failPublish = false;
      const options = {
        sourcePath,
        outputPath,
        reconcileIntervalMs: 0,
        freshness: { describe: () => ({ sourcePaths: ["note.txt"], resultKind: "note", processingVersion: "v1", outputPaths: ["published.txt"] }) },
        declare: () =>
          Effect.succeed({
            work: ["note"],
            publish: failPublish ? Effect.fail(TestFailure.make({ message: "publish failed" })) : Effect.void,
          }),
        handle: () =>
          fs.readFileString(paths.join(sourcePath, "note.txt")).pipe(
            Effect.flatMap((text) => {
              handled.push(text);
              return failHandler
                ? Effect.fail(TestFailure.make({ message: "handler failed" }))
                : Effect.gen(function* () {
                    yield* fs.writeFileString(paths.join(outputPath, "published.txt"), `Published: ${text}`);
                    return [] as string[];
                  }).pipe(Effect.uninterruptible);
            }),
          ),
      };

      const result = yield* Effect.gen(function* () {
        const session = yield* openLiveSynchronization(options);
        yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Failed");
        failHandler = true;
        failPublish = true;
        yield* session.requestPass();
        const failed = yield* Effect.exit(session.awaitCompletion);
        yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Recovered");
        failHandler = false;
        failPublish = false;
        yield* session.requestPass();
        yield* session.awaitCompletion;
        // #when an unchanged pass and a fresh session follow the recovered pass
        yield* session.requestPass();
        yield* session.awaitCompletion;
        return {
          failed: Exit.isFailure(failed),
          published: yield* fs.readFileString(paths.join(outputPath, "published.txt")),
        };
      }).pipe(Effect.scoped);
      yield* runInitialPass(options);
      // #then both reuse the recovered output without another handler execution
      expect({ ...result, handled }).toEqual({
        failed: true,
        published: "Published: Recovered",
        handled: ["Initial", "Failed", "Recovered"],
      });
    }).pipe(Effect.scoped),
  ));

test("combined requests during processing preserve a forced repair of unchanged sources", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given two real sources and a previously published representation
      const root = yield* temporaryRoot("sync-engine-forced-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "first"), "First original");
      yield* fs.writeFileString(paths.join(sourcePath, "second"), "Second unchanged");
      const entered = gate();
      const release = gate();
      cleanup.push(Effect.sync(() => release.open()));
      let hold = false;

      const result = yield* Effect.gen(function* () {
        const session = yield* openLiveSynchronization({
          sourcePath,
          outputPath,
          declare: (entries, request) =>
            Effect.succeed({
              work: Arr.map(
                Arr.filter(
                  entries,
                  (entry) => entry.kind === "file" && (request.kind === "initial" || request.force || request.changedPaths.includes(entry.path)),
                ),
                (entry) => entry.path,
              ),
              publish: Effect.void,
            }),
          handle: (path: string) =>
            Effect.gen(function* () {
              const bytes = yield* fs.readFileString(paths.join(sourcePath, path));
              if (hold && path === "first") {
                hold = false;
                entered.open();
                yield* io(() => release.promise);
              }
              yield* fs.writeFileString(paths.join(outputPath, path), bytes);
              return [];
            }).pipe(Effect.uninterruptible),
        });
        yield* Effect.gen(function* () {
          hold = true;
          yield* fs.writeFileString(paths.join(sourcePath, "first"), "First current replacement");
        }).pipe(Effect.uninterruptible);
        yield* session.requestPass();
        yield* io(() => entered.promise);
        const before = yield* fs.readFileString(paths.join(outputPath, "first"));
        yield* fs.writeFileString(paths.join(outputPath, "second"), "Damaged old representation");
        const admissions = [yield* session.requestPass(), yield* session.requestPass({ force: true }), yield* session.requestPass()];
        release.open();
        yield* session.awaitCompletion;
        return {
          before,
          admissions,
          first: yield* fs.readFileString(paths.join(outputPath, "first")),
          second: yield* fs.readFileString(paths.join(outputPath, "second")),
        };
      }).pipe(Effect.scoped);
      // #then prior results stayed available and the combined follow-up retained forced mode
      expect(result).toEqual({
        before: "First original",
        admissions: ["queued", "queued", "queued"],
        first: "First current replacement",
        second: "Second unchanged",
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

test("a failed pass exposes its failure while earlier output stays available", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a completed real session whose source root is then removed
      const root = yield* temporaryRoot("sync-engine-pass-failure-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Original publication");

      const result = yield* Effect.gen(function* () {
        const session = yield* openLiveSynchronization({
          sourcePath,
          outputPath,
          declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
          handle: (path: string) =>
            Effect.gen(function* () {
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
              yield* fs.writeFileString(paths.join(outputPath, "reference"), awaitedValue0);
              return [];
            }).pipe(Effect.uninterruptible),
        });
        yield* session.awaitCompletion;
        yield* fs.remove(sourcePath, { recursive: true, force: true });
        // #when the next pass cannot read the source
        yield* session.requestPass();
        const outcome = yield* session.awaitCompletion.pipe(
          Effect.as("success"),
          Effect.catchTag("ScanFailed", () => Effect.succeed("scan failed")),
        );
        const status = yield* session.status;

        return {
          outcome,
          state: status.state,
          failure: status.failure !== null ? status.failure.pipe(Cause.pretty, Str.includes(sourcePath)) : null,
          reference: yield* fs.readFileString(paths.join(outputPath, "reference")),
        };
      }).pipe(Effect.scoped);
      // #then the failure is a public fact and the earlier publication is intact
      expect(result).toEqual({ outcome: "scan failed", state: "failed", failure: true, reference: "Original publication" });
    }).pipe(Effect.scoped),
  ));

test("typed required failures still publish prior results and remain visible in status", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a live session with a previously published required result
      const root = yield* temporaryRoot("sync-engine-live-typed-failure-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Original source");

      const result = yield* Effect.gen(function* () {
        let publishes = 0;
        const session = yield* openLiveSynchronization({
          sourcePath,
          outputPath,
          declare: () =>
            Effect.succeed({
              work: ["document"],
              publish: Effect.gen(function* () {
                publishes += 1;
                const awaitedValue0 = yield* fs.readFileString(paths.join(outputPath, "document"));
                yield* fs.writeFileString(paths.join(outputPath, "reference"), `${publishes}:${awaitedValue0}`);
              }).pipe(Effect.uninterruptible),
            }),
          handle: (path: string) =>
            fs.readFileString(paths.join(sourcePath, path)).pipe(
              Effect.flatMap((bytes) =>
                bytes === "Broken source"
                  ? Effect.fail(TestFailure.make({ message: "Cannot prepare document" }))
                  : Effect.gen(function* () {
                      yield* fs.writeFileString(paths.join(outputPath, path), `Prepared: ${bytes}`);
                      return [];
                    }).pipe(Effect.uninterruptible),
              ),
            ),
        });
        yield* fs.writeFileString(paths.join(sourcePath, "document"), "Broken source");
        // #when required work fails with a typed error during a later live pass
        yield* session.requestPass({ force: true });
        yield* session.awaitCompletion;
        const status = yield* session.status;
        return {
          state: status.state,
          errors: Arr.map(status.work.errors, (error) => error.work),
          publishes,
          result: yield* fs.readFileString(paths.join(outputPath, "document")),
          reference: yield* fs.readFileString(paths.join(outputPath, "reference")),
        };
      }).pipe(Effect.scoped);
      // #then the pass published with visible errors and retained the prior required result
      expect(result).toEqual({
        state: "complete-with-errors",
        errors: ["document"],
        publishes: 2,
        result: "Prepared: Original source",
        reference: "2:Prepared: Original source",
      });
    }).pipe(Effect.scoped),
  ));

test("failed pass hints merge into an already queued follow-up", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a retained metadata result and a held pass that will fail before freshness invalidation
      const root = yield* temporaryRoot("sync-engine-live-carried-pending-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      const stamp = DateTime.toDateUtc(DateTime.makeUnsafe("2020-01-01T00:00:00Z"));
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Original");
      yield* fs.utimes(paths.join(sourcePath, "note.txt"), stamp, stamp);
      let failNext = false;

      const result = yield* Effect.gen(function* () {
        const entered = gate();
        const release = gate();
        const session = yield* openLiveSynchronization({
          sourcePath,
          outputPath,
          freshness: { describe: () => ({ sourcePaths: ["note.txt"], resultKind: "note", processingVersion: "v1", outputPaths: ["note.txt"] }) },
          declare: (_entries, request) =>
            failNext
              ? Effect.gen(function* () {
                  entered.open();
                  yield* io(() => release.promise);
                  return yield* TestFailure.make({ message: `declare failed for ${Arr.join(request.changedPaths, ",")}` });
                }).pipe(Effect.uninterruptible)
              : Effect.succeed({ work: request.changedPaths.includes("note.txt") ? ["note.txt"] : [], publish: Effect.void }),
          handle: (path: string) =>
            Effect.gen(function* () {
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
              yield* fs.writeFileString(paths.join(outputPath, path), awaitedValue0);
              return [];
            }).pipe(Effect.uninterruptible),
        });
        yield* Effect.gen(function* () {
          yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Changed!");
          yield* fs.utimes(paths.join(sourcePath, "note.txt"), stamp, stamp);
        }).pipe(Effect.uninterruptible);
        failNext = true;
        yield* session.notify(["note.txt"]);
        yield* io(() => entered.promise);
        // #when a follow-up is already queued before the failing pass returns
        yield* session.requestPass();
        failNext = false;
        release.open();
        yield* session.awaitCompletion;
        return yield* fs.readFileString(paths.join(outputPath, "note.txt"));
      }).pipe(Effect.scoped);
      // #then the queued follow-up receives the failed pass hint and repairs equal-stamp output
      expect(result).toBe("Changed!");
    }).pipe(Effect.scoped),
  ));

test("failed forced pass preserves force for an already queued follow-up", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given retained work that only a forced retry will rebuild
      const root = yield* temporaryRoot("sync-engine-live-carried-force-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Original");
      let failNext = false;

      const result = yield* Effect.gen(function* () {
        const entered = gate();
        const release = gate();
        const session = yield* openLiveSynchronization({
          sourcePath,
          outputPath,
          freshness: { describe: () => ({ sourcePaths: ["note.txt"], resultKind: "note", processingVersion: "v1", outputPaths: ["note.txt"] }) },
          declare: (_entries, request) =>
            failNext
              ? Effect.gen(function* () {
                  entered.open();
                  yield* io(() => release.promise);
                  return yield* TestFailure.make({ message: `declare failed force=${request.force}` });
                }).pipe(Effect.uninterruptible)
              : Effect.succeed({ work: request.force ? ["note.txt"] : [], publish: Effect.void }),
          handle: (path: string) =>
            Effect.gen(function* () {
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
              yield* fs.writeFileString(paths.join(outputPath, path), awaitedValue0);
              return [];
            }).pipe(Effect.uninterruptible),
        });
        yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Forced");
        failNext = true;
        yield* session.requestPass({ force: true });
        yield* io(() => entered.promise);
        yield* session.requestPass();
        failNext = false;
        release.open();
        yield* session.awaitCompletion;
        return yield* fs.readFileString(paths.join(outputPath, "note.txt"));
      }).pipe(Effect.scoped);
      // #then the queued follow-up inherits force and rebuilds despite no hint
      expect(result).toBe("Forced");
    }).pipe(Effect.scoped),
  ));

test("a later live pass handler defect stops admission and releases the lease", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given an opened live session over a real output tree
      const root = yield* temporaryRoot("sync-engine-live-later-defect-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Original");
      let defect = false;

      const result = yield* Effect.gen(function* () {
        const session = yield* openLiveSynchronization({
          sourcePath,
          outputPath,
          declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
          handle: (path: string) =>
            defect
              ? Effect.die("later handler defect")
              : Effect.gen(function* () {
                  const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
                  yield* fs.writeFileString(paths.join(outputPath, path), awaitedValue0);
                  return [];
                }).pipe(Effect.uninterruptible),
        });
        defect = true;
        yield* fs.writeFileString(paths.join(sourcePath, "document"), "Changed");
        yield* session.requestPass({ force: true });
        const failed = yield* Effect.exit(session.awaitCompletion);
        const admission = yield* session.requestPass();
        const status = yield* session.status;
        const release = yield* acquireOutputTree(outputPath);
        yield* Effect.promise(release);
        return { failed: Exit.isFailure(failed), admission, state: status.state, active: status.work.active };
      }).pipe(Effect.scoped);
      // #then the session is terminal instead of keeping a failed scheduler alive
      expect(result).toEqual({ failed: true, admission: "rejected", state: "stopped", active: null });
    }).pipe(Effect.scoped),
  ));

test("later live pass defects from scan declare publish and handle end the attempt", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      const cases = ["scan", "declare", "publish", "handle"] as const;
      for (const defect of cases) {
        // #given an opened live session for each pass phase that can defect
        const root = yield* temporaryRoot(`sync-engine-live-${defect}-defect-`);
        const sourcePath = paths.join(root, "source");
        const outputPath = paths.join(root, "output");
        yield* fs.makeDirectory(sourcePath);
        yield* fs.writeFileString(paths.join(sourcePath, "document"), "Original");
        let fail = false;

        const result = yield* Effect.gen(function* () {
          const session = yield* openLiveSynchronization({
            sourcePath,
            outputPath,
            includeSource: (path) => {
              if (fail && defect === "scan") throw TestFailure.make({ message: `scan defect ${path}` });
              return true;
            },
            declare: () =>
              fail && defect === "declare"
                ? Effect.die("declare defect")
                : Effect.succeed({
                    work: ["document"],
                    publish: fail && defect === "publish" ? Effect.die("publish defect") : Effect.void,
                  }),
            handle: (path: string) =>
              fail && defect === "handle"
                ? Effect.die("handle defect")
                : Effect.gen(function* () {
                    const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
                    yield* fs.writeFileString(paths.join(outputPath, path), awaitedValue0);
                    return [];
                  }).pipe(Effect.uninterruptible),
          });
          fail = true;
          yield* session.requestPass({ force: true });
          const failed = yield* Effect.exit(session.awaitCompletion);
          const admission = yield* session.requestPass();
          const status = yield* session.status;
          const release = yield* acquireOutputTree(outputPath);
          yield* Effect.promise(release);
          return { defect, failed: Exit.isFailure(failed), admission, state: status.state };
        }).pipe(Effect.scoped);
        // #then every defect path stops admission and releases the attempt lease
        expect(result).toEqual({ defect, failed: true, admission: "rejected", state: "stopped" });
      }
    }).pipe(Effect.scoped),
  ));

test("notify during the first pass prevents the initial stale read from being retained", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given metadata freshness and an initial pass held after reading old bytes
      const root = yield* temporaryRoot("sync-engine-live-opening-notify-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      const stamp = DateTime.toDateUtc(DateTime.makeUnsafe("2020-01-01T00:00:00Z"));
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Original");
      yield* fs.utimes(paths.join(sourcePath, "note.txt"), stamp, stamp);
      let holdInitial = false;
      const activeRead = gate();
      const releaseInitial = gate();
      cleanup.push(Effect.sync(() => releaseInitial.open()));
      const watcherEntered = gate();
      cleanup.push(Effect.sync(() => watcherEntered.open()));
      const options = {
        sourcePath,
        outputPath,
        reconcileIntervalMs: 0,
        freshness: { describe: () => ({ sourcePaths: ["note.txt"], resultKind: "note", processingVersion: "v1", outputPaths: ["note.txt"] }) },
        declare: (_entries: unknown, request: { readonly kind: string }) =>
          request.kind === "watcher"
            ? Effect.gen(function* () {
                watcherEntered.open();
                return yield* TestFailure.make({ message: "stop before watcher submit" });
              }).pipe(Effect.uninterruptible)
            : Effect.succeed({ work: ["note.txt"], publish: Effect.void }),
        handle: (path: string) =>
          Effect.gen(function* () {
            const bytes = yield* fs.readFileString(paths.join(sourcePath, path));
            if (holdInitial) {
              holdInitial = false;
              activeRead.open();
              yield* io(() => releaseInitial.promise);
            }
            yield* fs.writeFileString(paths.join(outputPath, path), bytes);
            return [] as string[];
          }).pipe(Effect.uninterruptible),
      };
      const initialOptions = { ...options, declare: () => Effect.succeed({ work: ["note.txt"], publish: Effect.void }) };

      const scope = yield* Scope.make();
      holdInitial = true;
      const session = (yield* startLiveSynchronization(options).pipe(Scope.provide(scope))) as LiveHandle<string, Error>;
      yield* io(() => activeRead.promise);
      // #when an equal-stamp replacement is notified before ready settles
      yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Changed!");
      yield* fs.utimes(paths.join(sourcePath, "note.txt"), stamp, stamp);
      yield* session.notify(["note.txt"]);
      releaseInitial.open();
      yield* session.ready;
      yield* io(() => watcherEntered.promise);
      yield* Effect.exit(session.awaitCompletion);
      yield* Scope.close(scope, Exit.void);
      yield* runInitialPass(initialOptions);
      // #then a fresh session replays the replacement instead of trusting the opening stale read
      const awaitedValue2631 = yield* fs.readFileString(paths.join(outputPath, "note.txt"));
      expect(awaitedValue2631).toBe("Changed!");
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

test("a queued request retries immediately after a recoverable opening failure", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a warm live session whose first attempt is held and then fails recoverably
      const root = yield* temporaryRoot("sync-engine-live-opening-retry-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Recovered");
      yield* fs.writeFileString(paths.join(outputPath, "reference"), "Prior");
      let failFirst = true;
      let attempts = 0;
      const entered = gate();
      const release = gate();

      cleanup.push(Effect.sync(() => release.open()));
      const result = yield* Effect.gen(function* () {
        const session = yield* startLiveSynchronization({
          sourcePath,
          outputPath,
          reconcileIntervalMs: 0,
          recovery: { existing: Effect.succeed(true) },
          declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
          handle: (path: string) =>
            Effect.gen(function* () {
              attempts += 1;
              if (failFirst) {
                entered.open();
                yield* io(() => release.promise);
                failFirst = false;
                return yield* TestFailure.make({ message: "opening failed" });
              }
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
              yield* fs.writeFileString(paths.join(outputPath, "reference"), awaitedValue0);
              return [] as string[];
            }).pipe(Effect.uninterruptible),
        });
        yield* io(() => entered.promise);
        // #when a resync is admitted while the opening attempt is still active
        const admission = yield* session.requestPass();
        release.open();
        yield* session.awaitCompletion;
        return { admission, attempts, reference: yield* fs.readFileString(paths.join(outputPath, "reference")) };
      }).pipe(Effect.scoped);
      // #then the request admitted during the failed opening starts one more attempt, then runs as its follow-up
      expect(result).toEqual({ admission: "queued", attempts: 3, reference: "Recovered" });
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

test("a queued retry after repeated recoverable opening failures settles instead of hot looping", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a warm session whose opening work always fails
      const root = yield* temporaryRoot("sync-engine-live-opening-loop-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Broken");
      yield* fs.writeFileString(paths.join(outputPath, "reference"), "Prior");
      let attempts = 0;
      const entered = gate();
      const release = gate();

      cleanup.push(Effect.sync(() => release.open()));
      const result = yield* Effect.gen(function* () {
        const session = yield* startLiveSynchronization({
          sourcePath,
          outputPath,
          reconcileIntervalMs: 0,
          recovery: { existing: Effect.succeed(true) },
          declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
          handle: () =>
            Effect.gen(function* () {
              attempts += 1;
              if (attempts === 1) {
                entered.open();
                yield* io(() => release.promise);
              }
              return yield* TestFailure.make({ message: "still failing" });
            }).pipe(Effect.uninterruptible),
        });
        yield* io(() => entered.promise);
        // #when a request is queued behind a failed opening and the retry also fails
        const admission = yield* session.requestPass();
        release.open();
        const completion = yield* Effect.exit(session.awaitCompletion);
        yield* Effect.sleep(25);
        const status = yield* session.status;
        return { admission, completionFailed: Exit.isFailure(completion), attempts, state: status.state, followUp: status.followUp };
      }).pipe(Effect.scoped);
      // #then the retry's own trigger starts no further attempt, so the session waits instead of looping, with no follow-up scheduled
      expect(result).toEqual({ admission: "queued", completionFailed: true, attempts: 2, state: "failed", followUp: null });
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

test("a request-triggered reopen failure does not spend an immediate second attempt", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a warm session whose first opening has already failed recoverably
      const root = yield* temporaryRoot("sync-engine-live-reopen-trigger-fail-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Still broken");
      yield* fs.writeFileString(paths.join(outputPath, "reference"), "Prior");
      let attempts = 0;

      const result = yield* Effect.gen(function* () {
        const session = yield* startLiveSynchronization({
          sourcePath,
          outputPath,
          reconcileIntervalMs: 0,
          recovery: { existing: Effect.succeed(true) },
          declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
          handle: () =>
            Effect.sync(() => {
              attempts += 1;
              throw new Error("outage");
            }),
        });
        yield* Effect.exit(session.awaitCompletion);
        const before = attempts;
        // #when a request starts a reopen and that reopen also fails
        const admission = yield* session.requestPass();
        const completion = yield* Effect.exit(session.awaitCompletion);
        yield* Effect.sleep(25);
        const status = yield* session.status;
        return { admission, failed: Exit.isFailure(completion), attemptsAfterRequest: attempts - before, state: status.state, followUp: status.followUp };
      }).pipe(Effect.scoped);
      // #then the trigger is consumed by that attempt and is not retried as if it had queued during the attempt
      expect(result).toEqual({ admission: "started", failed: true, attemptsAfterRequest: 1, state: "failed", followUp: null });
    }).pipe(Effect.scoped),
  ));

test("a request admitted during a failed retry attempt starts another attempt", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a recoverable opening failure followed by a retry attempt
      const root = yield* temporaryRoot("sync-engine-live-retry-arrival-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Recovered");
      yield* fs.writeFileString(paths.join(outputPath, "reference"), "Prior");
      let attempts = 0;
      const firstEntered = gate();
      const releaseFirst = gate();
      cleanup.push(Effect.sync(() => releaseFirst.open()));
      const retryEntered = gate();
      const releaseRetry = gate();

      cleanup.push(Effect.sync(() => releaseRetry.open()));
      const result = yield* Effect.gen(function* () {
        const session = yield* startLiveSynchronization({
          sourcePath,
          outputPath,
          reconcileIntervalMs: 0,
          recovery: { existing: Effect.succeed(true) },
          declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
          handle: (path: string) =>
            Effect.gen(function* () {
              attempts += 1;
              if (attempts === 1) {
                firstEntered.open();
                yield* io(() => releaseFirst.promise);
                return yield* TestFailure.make({ message: "opening failed" });
              }
              if (attempts === 2) {
                retryEntered.open();
                yield* io(() => releaseRetry.promise);
                return yield* TestFailure.make({ message: "retry failed" });
              }
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
              yield* fs.writeFileString(paths.join(outputPath, "reference"), awaitedValue0);
              return [] as string[];
            }).pipe(Effect.uninterruptible),
        });
        yield* io(() => firstEntered.promise);
        const firstAdmission = yield* session.requestPass();
        releaseFirst.open();
        yield* io(() => retryEntered.promise);
        // #when another request is admitted while the retry attempt runs
        const secondAdmission = yield* session.requestPass();
        releaseRetry.open();
        yield* session.awaitCompletion;
        const status = yield* session.status;
        return {
          firstAdmission,
          secondAdmission,
          attempts,
          state: status.state,
          reference: yield* fs.readFileString(paths.join(outputPath, "reference")),
        };
      }).pipe(Effect.scoped);
      // #then that request starts another attempt even though the retry failed
      expect(result).toEqual({ firstAdmission: "queued", secondAdmission: "queued", attempts: 4, state: "complete", reference: "Recovered" });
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

test("reconcile ticks during a failing retry attempt do not keep completion outstanding", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a positive reconcile interval shorter than a held failing retry
      const root = yield* temporaryRoot("sync-engine-live-retry-timer-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Outage");
      let attempts = 0;
      const firstEntered = gate();
      const releaseFirst = gate();
      cleanup.push(Effect.sync(() => releaseFirst.open()));
      const retryEntered = gate();
      const releaseRetry = gate();

      cleanup.push(Effect.sync(() => releaseRetry.open()));
      const result = yield* Effect.gen(function* () {
        const session = yield* startLiveSynchronization({
          sourcePath,
          outputPath,
          reconcileIntervalMs: 1,
          recovery: { existing: Effect.succeed(true) },
          declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
          handle: () =>
            Effect.gen(function* () {
              attempts += 1;
              if (attempts === 1) {
                firstEntered.open();
                yield* io(() => releaseFirst.promise);
                return yield* TestFailure.make({ message: "opening failed" });
              }
              if (attempts === 2) {
                retryEntered.open();
                yield* io(() => releaseRetry.promise);
                return yield* TestFailure.make({ message: "retry failed" });
              }
              return yield* TestFailure.make({ message: "unexpected extra attempt" });
            }).pipe(Effect.uninterruptible),
        });
        yield* io(() => firstEntered.promise);
        yield* session.requestPass();
        releaseFirst.open();
        yield* io(() => retryEntered.promise);
        yield* Effect.sleep(25);
        releaseRetry.open();
        const completion = yield* Effect.race(
          session.awaitCompletion.pipe(
            Effect.exit,
            Effect.map((exit) => (Exit.isFailure(exit) ? "failed" : "succeeded")),
          ),
          Effect.sleep(250).pipe(Effect.as("hung")),
        );
        const status = yield* session.status;
        return { completion, attempts, state: status.state };
      }).pipe(Effect.scoped);
      // #then timer ticks during the retry do not count as newer requests that keep completion pending
      expect(result).toEqual({ completion: "failed", attempts: 2, state: "failed" });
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

type PayloadScenario =
  | "opening-ok"
  | "opening-fail-retry-ok"
  | "opening-fail-retry-fail-reopen-ok"
  | "retry-ok"
  | "retry-fail-reopen-ok"
  | "reopen-ok"
  | "reopen-fail-later-ok"
  | "running-recoverable-defect";

function runPayloadScenario(scenario: PayloadScenario) {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return Effect.gen(function* () {
    const { fs, path: paths } = yield* testPlatform;
    const root = yield* temporaryRoot(`sync-engine-payload-model-${scenario}-`);
    const sourcePath = paths.join(root, "source");
    const outputPath = paths.join(root, "output");
    yield* fs.makeDirectory(sourcePath);
    yield* fs.makeDirectory(outputPath);
    yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Current");
    const followUps: PassSnapshot[] = [];
    const entered = gate();
    const release = gate();
    cleanup.push(Effect.sync(() => release.open()));
    const retryEntered = gate();
    const releaseRetry = gate();
    cleanup.push(Effect.sync(() => releaseRetry.open()));
    let attempts = 0;
    let openings = 0;
    const shouldFail = (attempt: number) => {
      if (scenario === "opening-fail-retry-ok" || scenario === "retry-ok" || scenario === "reopen-ok") return attempt === 1;
      if (scenario === "opening-fail-retry-fail-reopen-ok") return attempt === 1 || attempt === 2;
      if (scenario === "retry-fail-reopen-ok") return attempt === 1 || attempt === 2;
      if (scenario === "reopen-fail-later-ok") return attempt === 1 || attempt === 2;
      return false;
    };

    const result = yield* Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      const session = yield* startLiveSynchronization({
        sourcePath,
        outputPath,
        reconcileIntervalMs: 0,
        recovery: { existing: Effect.succeed(true) },
        declare: (_entries, request) =>
          Effect.sync(() => {
            if (request.kind === "initial") openings += 1;
            else followUps.push({ kind: request.kind, force: request.force, changedPaths: [...request.changedPaths] });
            return { work: ["note.txt"], publish: Effect.void };
          }),
        handle: (path: string) => {
          const effect = Effect.gen(function* () {
            attempts += 1;
            const attempt = attempts;
            if (scenario === "opening-fail-retry-fail-reopen-ok" && attempt === 1) {
              entered.open();
              yield* io(() => release.promise);
            }
            if (scenario === "opening-fail-retry-fail-reopen-ok" && attempt === 2) {
              retryEntered.open();
              yield* io(() => releaseRetry.promise);
            }
            const held =
              scenario !== "opening-fail-retry-fail-reopen-ok" &&
              ((scenario === "opening-ok" && attempt === 1) ||
                (scenario === "opening-fail-retry-ok" && attempt === 1) ||
                (scenario === "retry-ok" && attempt === 2) ||
                (scenario === "retry-fail-reopen-ok" && attempt === 2) ||
                (scenario === "reopen-ok" && attempt === 2) ||
                (scenario === "reopen-fail-later-ok" && attempt === 2) ||
                (scenario === "running-recoverable-defect" && attempt === 2));
            if (held) {
              entered.open();
              yield* io(() => release.promise);
            }
            if (scenario === "running-recoverable-defect" && attempt === 2) return yield* TestFailure.make({ message: "recoverable running defect" });
            if (shouldFail(attempt)) return yield* TestFailure.make({ message: "recoverable opening failure" });
            const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
            yield* fs.writeFileString(paths.join(outputPath, path), awaitedValue0);
            return [] as string[];
          }).pipe(Effect.uninterruptible);
          return scenario === "running-recoverable-defect" ? effect.pipe(Effect.orDie) : effect;
        },
      });

      if (scenario === "opening-ok" || scenario === "opening-fail-retry-ok") {
        yield* io(() => entered.promise);
        yield* session.requestPass({ force: true });
        yield* session.notify(["note.txt"]);
        release.open();
      } else if (scenario === "opening-fail-retry-fail-reopen-ok") {
        yield* io(() => entered.promise);
        yield* session.requestPass({ force: true });
        yield* session.notify(["note.txt"]);
        release.open();
        yield* io(() => retryEntered.promise);
        yield* session.requestPass();
        releaseRetry.open();
      } else if (scenario === "retry-ok" || scenario === "retry-fail-reopen-ok") {
        yield* session.requestPass();
        yield* io(() => entered.promise);
        yield* session.requestPass({ force: true });
        yield* session.notify(["note.txt"]);
        release.open();
      } else if (scenario === "reopen-ok" || scenario === "reopen-fail-later-ok") {
        yield* Effect.exit(session.awaitCompletion);
        yield* session.requestPass({ force: true });
        yield* session.notify(["note.txt"]);
        yield* io(() => entered.promise);
        release.open();
        if (scenario === "reopen-fail-later-ok") yield* Effect.exit(session.awaitCompletion).pipe(Effect.andThen(session.requestPass()));
      } else {
        yield* session.awaitCompletion;
        yield* session.requestPass();
        yield* io(() => entered.promise);
        yield* session.requestPass({ force: true });
        yield* session.notify(["note.txt"]);
        release.open();
      }

      yield* session.awaitCompletion;
      return { attempts, followUps };
    }).pipe(Effect.scoped);
    const payloadBearing = Arr.filter(result.followUps, (request) => request.force || request.changedPaths.length > 0);
    const matching = Arr.filter(payloadBearing, (request) => request.force && request.changedPaths.length === 1 && request.changedPaths[0] === "note.txt");
    return { attempts: result.attempts, openings, followUps: result.followUps, payloadBearing, matching };
  }).pipe(
    Effect.ensuring(
      Effect.gen(function* () {
        for (const finalizer of cleanup) yield* finalizer;
      }),
    ),
    Effect.scoped,
  );
}

test.each([
  // `openings` counts initial declarations, so each label's retry or reopen is proven to have happened.
  ["during first opening -> open ok", "opening-ok", 1],
  ["during first opening -> open fail -> retry ok", "opening-fail-retry-ok", 2],
  ["during first opening -> open fail -> retry fail -> reopen ok", "opening-fail-retry-fail-reopen-ok", 3],
  ["during the retry attempt -> retry ok", "retry-ok", 2],
  ["during the retry attempt -> retry fail -> reopen ok", "retry-fail-reopen-ok", 3],
  ["during reopen -> open ok", "reopen-ok", 2],
  ["during reopen -> open fail -> later open ok", "reopen-fail-later-ok", 3],
  ["while running -> recoverable defect -> retry ok", "running-recoverable-defect", 2],
] as const)("request payload model preserves force and hints exactly once: %s", (_label, scenario, openings) =>
  runWithTestPlatform(
    Effect.gen(function* () {
      // #given a table cell that admits a forced request and a source hint at a distinct live state
      const result = yield* runPayloadScenario(scenario);
      // #then the cell reached its state, and the next successful follow-up declare receives their union exactly once
      expect({ openings: result.openings, matching: result.matching, payloadBearing: result.payloadBearing }).toEqual({
        openings,
        matching: [{ kind: "resync", force: true, changedPaths: ["note.txt"] }],
        payloadBearing: [{ kind: "resync", force: true, changedPaths: ["note.txt"] }],
      });
    }).pipe(Effect.scoped),
  ),
);

test.each(["force", "hint"])("a request admitted during a retry attempt preserves earlier %s payload", (mode) => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a recoverable opening whose queued retry carries force or a source hint
      const root = yield* temporaryRoot(`sync-engine-live-retry-payload-${mode}-`);
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Recovered");
      const firstEntered = gate();
      const releaseFirst = gate();
      cleanup.push(Effect.sync(() => releaseFirst.open()));
      const retryEntered = gate();
      const releaseRetry = gate();
      cleanup.push(Effect.sync(() => releaseRetry.open()));
      let attempts = 0;
      const followUps: PassSnapshot[] = [];

      const result = yield* Effect.gen(function* () {
        const session = yield* startLiveSynchronization({
          sourcePath,
          outputPath,
          reconcileIntervalMs: 0,
          recovery: { existing: Effect.succeed(true) },
          declare: (_entries, request) =>
            Effect.sync(() => {
              if (request.kind !== "initial") followUps.push({ kind: request.kind, force: request.force, changedPaths: [...request.changedPaths] });
              return { work: ["note.txt"], publish: Effect.void };
            }),
          handle: (path: string) =>
            Effect.gen(function* () {
              attempts += 1;
              if (attempts === 1) {
                firstEntered.open();
                yield* io(() => releaseFirst.promise);
                return yield* TestFailure.make({ message: "opening failed" });
              }
              if (attempts === 2) {
                retryEntered.open();
                yield* io(() => releaseRetry.promise);
                return yield* TestFailure.make({ message: "retry failed" });
              }
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
              yield* fs.writeFileString(paths.join(outputPath, path), awaitedValue0);
              return [] as string[];
            }).pipe(Effect.uninterruptible),
        });
        yield* io(() => firstEntered.promise);
        if (mode === "force") yield* session.requestPass({ force: true });
        else yield* session.notify(["note.txt"]);
        releaseFirst.open();
        yield* io(() => retryEntered.promise);
        yield* session.requestPass();
        releaseRetry.open();
        yield* session.awaitCompletion;
        return followUps.at(-1);
      }).pipe(Effect.scoped);
      // #then the successful follow-up receives the original retry payload exactly once
      expect(result).toEqual(
        mode === "force" ? { kind: "resync", force: true, changedPaths: [] } : { kind: "resync", force: false, changedPaths: ["note.txt"] },
      );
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

test.each(["force", "hint"])("a reopen trigger preserves %s across a failed reopen and a later request", (mode) =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a failed recoverable session whose trigger attempt will fail before a later request succeeds
      const root = yield* temporaryRoot(`sync-engine-live-reopen-trigger-${mode}-`);
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Current");
      let fail = true;
      const followUps: Array<{ readonly kind: string; readonly force: boolean; readonly changedPaths: readonly string[] }> = [];

      const result = yield* Effect.gen(function* () {
        const session = yield* startLiveSynchronization({
          sourcePath,
          outputPath,
          reconcileIntervalMs: 0,
          recovery: { existing: Effect.succeed(true) },
          declare: (_entries, request) =>
            Effect.sync(() => {
              if (request.kind !== "initial") followUps.push({ kind: request.kind, force: request.force, changedPaths: request.changedPaths });
              return { work: ["note.txt"], publish: Effect.void };
            }),
          handle: (path: string) =>
            fail
              ? Effect.fail(TestFailure.make({ message: "reopen failed" }))
              : Effect.gen(function* () {
                  const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
                  yield* fs.writeFileString(paths.join(outputPath, path), awaitedValue0);
                  return [] as string[];
                }).pipe(Effect.uninterruptible),
        });
        yield* Effect.exit(session.awaitCompletion);
        if (mode === "force") yield* session.requestPass({ force: true });
        else yield* session.notify(["note.txt"]);
        yield* Effect.exit(session.awaitCompletion);
        fail = false;
        yield* session.requestPass();
        yield* session.awaitCompletion;
        return followUps.at(-1);
      }).pipe(Effect.scoped);
      // #then the consumed trigger's force or hint reaches the successful follow-up instead of being overwritten
      expect(result).toEqual(
        mode === "force" ? { kind: "resync", force: true, changedPaths: [] } : { kind: "resync", force: false, changedPaths: ["note.txt"] },
      );
    }).pipe(Effect.scoped),
  ),
);

test.each(["force", "hint"])("a reopen trigger preserves %s through a failed retry chain", (mode) => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a failed recoverable session that will fail the trigger attempt and the retry attempt that follows it
      const root = yield* temporaryRoot(`sync-engine-live-retry-trigger-${mode}-`);
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Current");
      let attempts = 0;
      const followUps: Array<{ readonly kind: string; readonly force: boolean; readonly changedPaths: readonly string[] }> = [];
      const triggerEntered = gate();
      const releaseTrigger = gate();
      cleanup.push(Effect.sync(() => releaseTrigger.open()));
      const retryEntered = gate();
      const releaseRetry = gate();

      cleanup.push(Effect.sync(() => releaseRetry.open()));
      const result = yield* Effect.gen(function* () {
        const session = yield* startLiveSynchronization({
          sourcePath,
          outputPath,
          reconcileIntervalMs: 0,
          recovery: { existing: Effect.succeed(true) },
          declare: (_entries, request) =>
            Effect.sync(() => {
              if (request.kind !== "initial") followUps.push({ kind: request.kind, force: request.force, changedPaths: request.changedPaths });
              return { work: ["note.txt"], publish: Effect.void };
            }),
          handle: (path: string) =>
            Effect.gen(function* () {
              attempts += 1;
              if (attempts === 1) return yield* TestFailure.make({ message: "precondition failure" });
              if (attempts === 2) {
                triggerEntered.open();
                yield* io(() => releaseTrigger.promise);
                return yield* TestFailure.make({ message: "trigger failed" });
              }
              if (attempts === 3) {
                retryEntered.open();
                yield* io(() => releaseRetry.promise);
                return yield* TestFailure.make({ message: "retry failed" });
              }
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
              yield* fs.writeFileString(paths.join(outputPath, path), awaitedValue0);
              return [] as string[];
            }).pipe(Effect.uninterruptible),
        });
        yield* Effect.exit(session.awaitCompletion);
        if (mode === "force") yield* session.requestPass({ force: true });
        else yield* session.notify(["note.txt"]);
        yield* io(() => triggerEntered.promise);
        yield* session.requestPass();
        releaseTrigger.open();
        yield* io(() => retryEntered.promise);
        yield* session.requestPass();
        releaseRetry.open();
        yield* session.awaitCompletion;
        return followUps.at(-1);
      }).pipe(Effect.scoped);
      // #then the original trigger survives the failed retry chain and refreshes the equal-stamp source
      expect(result).toEqual(
        mode === "force" ? { kind: "resync", force: true, changedPaths: [] } : { kind: "resync", force: false, changedPaths: ["note.txt"] },
      );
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

test("status exposes the reopen trigger while the attempt is running", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a failed recoverable session and a held reopen attempt
      const root = yield* temporaryRoot("sync-engine-live-reopen-status-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Recovered");
      const entered = gate();
      const release = gate();
      cleanup.push(Effect.sync(() => release.open()));
      let fail = true;
      let closeScope: Effect.Effect<void> | undefined;
      cleanup.push(Effect.suspend(() => (closeScope === undefined ? Effect.void : closeScope)));
      const scope = yield* Scope.make();
      closeScope = Scope.close(scope, Exit.void);
      const session = (yield* startLiveSynchronization({
        sourcePath,
        outputPath,
        reconcileIntervalMs: 0,
        recovery: { existing: Effect.succeed(true) },
        declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
        handle: (path: string) =>
          fail
            ? Effect.fail(TestFailure.make({ message: "opening failed" }))
            : Effect.gen(function* () {
                entered.open();
                yield* io(() => release.promise);
                const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
                yield* fs.writeFileString(paths.join(outputPath, "reference"), awaitedValue0);
                return [] as string[];
              }).pipe(Effect.uninterruptible),
      }).pipe(Scope.provide(scope))) as LiveHandle<string, Error>;
      yield* Effect.exit(session.awaitCompletion);
      fail = false;
      yield* session.requestPass({ force: true });
      yield* io(() => entered.promise);
      const result = yield* session.status.pipe(Effect.map((status) => status.followUp));
      // #then the trigger is visible while it waits to become the post-open follow-up
      expect(result).toEqual({ kind: "resync", force: true, changedPaths: [] });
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

test("a completion waiter request after recoverable open failure starts the reopen", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a warm session whose opening fails with no queued retry
      const root = yield* temporaryRoot("sync-engine-live-inline-completion-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Recovered");
      yield* fs.writeFileString(paths.join(outputPath, "reference"), "Prior");
      let failing = true;

      const result = yield* Effect.gen(function* () {
        const session = yield* startLiveSynchronization({
          sourcePath,
          outputPath,
          reconcileIntervalMs: 0,
          recovery: { existing: Effect.succeed(true) },
          declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
          handle: (path: string) =>
            failing
              ? Effect.fail(TestFailure.make({ message: "opening failed" }))
              : Effect.gen(function* () {
                  const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
                  yield* fs.writeFileString(paths.join(outputPath, "reference"), awaitedValue0);
                  return [] as string[];
                }).pipe(Effect.uninterruptible),
        });
        // #when an awaitCompletion waiter requests a retry inline after the failure
        const admission = yield* Effect.exit(session.awaitCompletion).pipe(
          Effect.andThen(() => {
            failing = false;
            return session.requestPass();
          }),
        );
        yield* session.awaitCompletion;
        return { admission, reference: yield* fs.readFileString(paths.join(outputPath, "reference")) };
      }).pipe(Effect.scoped);
      // #then the request starts the reopen and runs instead of being queued forever
      expect(result).toEqual({ admission: "started", reference: "Recovered" });
    }).pipe(Effect.scoped),
  ));

test("a request stopped during async invalidation stays rejected", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given an opened session with a request paused after freshness invalidation
      const root = yield* temporaryRoot("sync-engine-live-stop-gap-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Original");
      const invalidated = gate();
      const releaseInvalidation = gate();

      cleanup.push(Effect.sync(() => releaseInvalidation.open()));
      const scope = yield* Scope.make();
      const session = (yield* startLiveSynchronizationWithHooks(
        {
          sourcePath,
          outputPath,
          freshness: { describe: () => ({ sourcePaths: ["note.txt"], resultKind: "note", processingVersion: "v1", outputPaths: ["note.txt"] }) },
          declare: () => Effect.succeed({ work: ["note.txt"], publish: Effect.void }),
          handle: (path: string) =>
            Effect.gen(function* () {
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
              yield* fs.writeFileString(paths.join(outputPath, path), awaitedValue0);
              return [] as string[];
            }).pipe(Effect.uninterruptible),
        },
        {
          afterRequestInvalidation: Effect.gen(function* () {
            invalidated.open();
            yield* io(() => releaseInvalidation.promise);
          }).pipe(Effect.uninterruptible, Effect.orDie),
        },
      ).pipe(Scope.provide(scope))) as LiveHandle<string, Error>;
      yield* session.ready;
      const notifying = yield* Effect.forkScoped(session.notify(["note.txt"]));
      yield* io(() => invalidated.promise);
      // #when the owning scope closes during the async invalidation gap
      yield* Scope.close(scope, Exit.void);
      releaseInvalidation.open();
      const admission = yield* Fiber.join(notifying);
      const status = yield* session.status;
      const later = yield* session.requestPass();
      // #then the in-flight request cannot bring the stopped session back to life
      expect({ admission, state: status.state, followUp: status.followUp, later }).toEqual({
        admission: "rejected",
        state: "stopped",
        followUp: null,
        later: "rejected",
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

test("ready waiters cannot orphan an outstanding retry completion", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a recoverable opening failure with a queued retry and an existing completion waiter
      const root = yield* temporaryRoot("sync-engine-live-ready-inline-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Recovered");
      yield* fs.writeFileString(paths.join(outputPath, "reference"), "Prior");
      let failFirst = true;
      const entered = gate();
      const release = gate();

      cleanup.push(Effect.sync(() => release.open()));
      const scope = yield* Scope.make();
      const session = (yield* startLiveSynchronization({
        sourcePath,
        outputPath,
        reconcileIntervalMs: 0,
        recovery: { existing: Effect.succeed(true) },
        declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
        handle: (path: string) =>
          Effect.gen(function* () {
            if (failFirst) {
              failFirst = false;
              entered.open();
              yield* io(() => release.promise);
              return yield* TestFailure.make({ message: "opening failed" });
            }
            const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
            yield* fs.writeFileString(paths.join(outputPath, "reference"), awaitedValue0);
            return [] as string[];
          }).pipe(Effect.uninterruptible),
      }).pipe(Scope.provide(scope))) as LiveHandle<string, Error>;
      const completion = yield* Effect.forkScoped(session.awaitCompletion.pipe(Effect.exit));
      const readyThenRequest = yield* Effect.forkScoped(session.ready.pipe(Effect.andThen(session.requestPass())));
      yield* io(() => entered.promise);
      yield* session.requestPass();
      // #when ready resumes callers inline during retry setup
      release.open();
      const settled = yield* Effect.race(completion.pipe(Fiber.join, Effect.as("settled")), Effect.sleep(250).pipe(Effect.as("hung")));
      const admission = yield* Fiber.join(readyThenRequest);
      yield* Scope.close(scope, Exit.void);
      // #then the original completion waiter is not orphaned
      expect({ settled, admission }).toEqual({ settled: "settled", admission: "queued" });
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

test("a failed post-open follow-up does not reopen without a request", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given after-initial changes that queue a follow-up which then defects
      const root = yield* temporaryRoot("sync-engine-live-no-unrequested-reopen-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Original");
      let failWatcher = false;
      let initialChanged = false;
      let declarations = 0;

      const result = yield* Effect.gen(function* () {
        const session = yield* openLiveSynchronization({
          sourcePath,
          outputPath,
          reconcileIntervalMs: 0,
          recovery: { existing: Effect.succeed(true) },
          declare: (_entries, request) =>
            Effect.sync(() => {
              declarations += 1;
              if (failWatcher && request.kind === "watcher") throw new Error("watcher defect");
              return { work: ["document"], publish: Effect.void };
            }),
          handle: (path: string) =>
            Effect.gen(function* () {
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
              yield* fs.writeFileString(paths.join(outputPath, "reference"), awaitedValue0);
              if (!initialChanged) {
                initialChanged = true;
                failWatcher = true;
                yield* fs.writeFileString(paths.join(sourcePath, "document"), "Changed");
              }
              return [] as string[];
            }).pipe(Effect.uninterruptible),
        });
        const failed = yield* Effect.exit(session.awaitCompletion);
        yield* Effect.sleep(50);
        const status = yield* session.status;
        return { failed: Exit.isFailure(failed), declarations, state: status.state, failure: status.failure !== null };
      }).pipe(Effect.scoped);
      // #then no unrequested reopen runs
      expect(result).toEqual({ failed: true, declarations: 2, state: "failed", failure: true });
    }).pipe(Effect.scoped),
  ));

test("a successful first publication makes later defects recoverable on a cold start", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given no prior output but recovery is configured for future attempts
      const root = yield* temporaryRoot("sync-engine-live-cold-recovery-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Original");
      let defect = false;

      const result = yield* Effect.gen(function* () {
        const session = yield* openLiveSynchronization({
          sourcePath,
          outputPath,
          reconcileIntervalMs: 0,
          recovery: { existing: Effect.succeed(false) },
          declare: () => (defect ? Effect.die("later defect") : Effect.succeed({ work: ["document"], publish: Effect.void })),
          handle: (path: string) =>
            Effect.gen(function* () {
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
              yield* fs.writeFileString(paths.join(outputPath, "reference"), awaitedValue0);
              return [];
            }).pipe(Effect.uninterruptible),
        });
        defect = true;
        yield* session.requestPass();
        const failed = yield* Effect.exit(session.awaitCompletion);
        const admission = yield* session.requestPass();
        const status = yield* session.status;
        return { failed: Exit.isFailure(failed), admission, state: status.state, availability: status.availability };
      }).pipe(Effect.scoped);
      // #then the completed first publication is usable output for recovery
      expect(result).toEqual({ failed: true, admission: "started", state: "working", availability: "minimum-publication" });
    }).pipe(Effect.scoped),
  ));

test("publication before opening failure counts as usable output", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a cold start whose publication succeeds before an internal opening failure
      const root = yield* temporaryRoot("sync-engine-live-published-before-fail-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Published");

      const result = yield* Effect.gen(function* () {
        const session = yield* startLiveSynchronizationWithHooks(
          {
            sourcePath,
            outputPath,
            reconcileIntervalMs: 0,
            recovery: { existing: Effect.succeed(false) },
            declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
            handle: (path: string) =>
              Effect.gen(function* () {
                const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
                yield* fs.writeFileString(paths.join(outputPath, "reference"), awaitedValue0);
                return [] as string[];
              }).pipe(Effect.uninterruptible),
          },
          { afterOpeningPublication: Effect.die("after publication") },
        );
        const ready = yield* Effect.exit(session.ready);
        const status = yield* session.status;
        return {
          readyFailed: Exit.isFailure(ready),
          state: status.state,
          availability: status.availability,
          reference: yield* fs.readFileString(paths.join(outputPath, "reference")),
        };
      }).pipe(Effect.scoped);
      // #then the session is recoverable because the first publication is usable output
      expect(result).toEqual({ readyFailed: false, state: "failed", availability: "minimum-publication", reference: "Published" });
    }).pipe(Effect.scoped),
  ));

test("admitting a retry keeps the last failure visible until success", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a recoverable failed opening
      const root = yield* temporaryRoot("sync-engine-live-failure-retained-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Recovered");
      yield* fs.writeFileString(paths.join(outputPath, "reference"), "Prior");
      let releaseRetry = false;

      const result = yield* Effect.gen(function* () {
        const session = yield* startLiveSynchronization({
          sourcePath,
          outputPath,
          reconcileIntervalMs: 0,
          recovery: { existing: Effect.succeed(true) },
          declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
          handle: (path: string) =>
            releaseRetry
              ? Effect.gen(function* () {
                  const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
                  yield* fs.writeFileString(paths.join(outputPath, "reference"), awaitedValue0);
                  return [] as string[];
                }).pipe(Effect.uninterruptible)
              : Effect.fail(TestFailure.make({ message: "opening failed" })),
        });
        yield* Effect.exit(session.awaitCompletion);
        releaseRetry = true;
        const admission = yield* session.requestPass();
        const during = yield* session.status;
        yield* session.awaitCompletion;
        const after = yield* session.status;
        return { admission, duringFailure: during.failure !== null, afterFailure: after.failure !== null };
      }).pipe(Effect.scoped);
      // #then failure remains visible during retry and clears only after success
      expect(result).toEqual({ admission: "started", duringFailure: true, afterFailure: false });
    }).pipe(Effect.scoped),
  ));

test("fatal stop clears terminal follow-up state", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a fatal opening failure with a queued request
      const root = yield* temporaryRoot("sync-engine-live-terminal-followup-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      const entered = gate();
      const release = gate();
      cleanup.push(Effect.sync(() => release.open()));
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Original");

      const result = yield* Effect.gen(function* () {
        const session = yield* startLiveSynchronization({
          sourcePath,
          outputPath,
          declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
          handle: () =>
            Effect.gen(function* () {
              entered.open();
              yield* io(() => release.promise);
              return yield* TestFailure.make({ message: "fatal open" });
            }).pipe(Effect.uninterruptible),
        });
        yield* io(() => entered.promise);
        const admission = yield* session.requestPass();
        release.open();
        yield* Effect.exit(session.ready);
        const status = yield* session.status;
        return { admission, state: status.state, followUp: status.followUp };
      }).pipe(Effect.scoped);
      // #then terminal status does not expose a follow-up that can never run
      expect(result).toEqual({ admission: "queued", state: "stopped", followUp: null });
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

test("notify during the after-initial opening window invalidates the opening commit", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given metadata freshness and an internal pause in the opening window after publication
      const root = yield* temporaryRoot("sync-engine-live-after-initial-notify-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      const stamp = DateTime.toDateUtc(DateTime.makeUnsafe("2020-01-01T00:00:00Z"));
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Original");
      yield* fs.utimes(paths.join(sourcePath, "note.txt"), stamp, stamp);
      let failWatcher = false;
      const watcherEntered = gate();
      cleanup.push(Effect.sync(() => watcherEntered.open()));
      const options = {
        sourcePath,
        outputPath,
        reconcileIntervalMs: 0,
        freshness: { describe: () => ({ sourcePaths: ["note.txt"], resultKind: "note", processingVersion: "v1", outputPaths: ["note.txt"] }) },
        declare: (_entries: unknown, request: { readonly kind: string }) =>
          failWatcher && request.kind === "watcher"
            ? Effect.gen(function* () {
                watcherEntered.open();
                return yield* TestFailure.make({ message: "stop before watcher submit" });
              }).pipe(Effect.uninterruptible)
            : Effect.succeed({ work: ["note.txt"], publish: Effect.void }),
        handle: (path: string) =>
          Effect.gen(function* () {
            const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
            yield* fs.writeFileString(paths.join(outputPath, path), awaitedValue0);
            return [] as string[];
          }).pipe(Effect.uninterruptible),
      };
      const initialOptions = { ...options, declare: () => Effect.succeed({ work: ["note.txt"], publish: Effect.void }) };

      const scope = yield* Scope.make();
      let session!: LiveHandle<string, Error>;
      session = (yield* startLiveSynchronizationWithHooks(options, {
        afterOpeningPublication: Effect.gen(function* () {
          yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Changed!");
          yield* fs.utimes(paths.join(sourcePath, "note.txt"), stamp, stamp);
          failWatcher = true;
          yield* session.notify(["note.txt"]);
        }).pipe(Effect.uninterruptible, Effect.orDie),
      }).pipe(Scope.provide(scope))) as LiveHandle<string, Error>;
      yield* session.ready;
      yield* io(() => watcherEntered.promise);
      yield* Effect.exit(session.awaitCompletion);
      yield* Scope.close(scope, Exit.void);
      yield* runInitialPass(initialOptions);
      // #then a fresh session replays the replacement instead of trusting the opening commit
      const awaitedValue2556 = yield* fs.readFileString(paths.join(outputPath, "note.txt"));
      expect(awaitedValue2556).toBe("Changed!");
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

test("a delayed watcher invalidation retargets a replacement opening before restart", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a retained equal-metadata record, a paused watcher admission, and a recoverable replacement opening
      const root = yield* temporaryRoot("sync-engine-live-retarget-invalidation-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      const stamp = DateTime.toDateUtc(DateTime.makeUnsafe("2020-01-01T00:00:00Z"));
      const firstOpening = gate();
      const releaseFirstOpening = gate();
      cleanup.push(Effect.sync(() => releaseFirstOpening.open()));
      const secondOpening = gate();
      const releaseSecondOpening = gate();
      cleanup.push(Effect.sync(() => releaseSecondOpening.open()));
      const invalidated = gate();
      const releaseAdmission = gate();
      cleanup.push(Effect.sync(() => releaseAdmission.open()));
      let pauseAdmission = true;
      let openings = 0;
      const options = {
        sourcePath,
        outputPath,
        reconcileIntervalMs: 0,
        freshness: { describe: () => ({ sourcePaths: ["note.txt"], resultKind: "note", processingVersion: "v1", outputPaths: ["note.txt"] }) },
        declare: (_entries: unknown, request: { readonly kind: string }) =>
          request.kind === "resync"
            ? Effect.fail(TestFailure.make({ message: "stop before resync submit" }))
            : Effect.succeed({ work: ["note.txt"], publish: Effect.void }),
        handle: (path: string) =>
          Effect.gen(function* () {
            const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
            yield* fs.writeFileString(paths.join(outputPath, path), awaitedValue0);
            return [] as string[];
          }).pipe(Effect.uninterruptible),
      };
      const initialOptions = { ...options, declare: () => Effect.succeed({ work: ["note.txt"], publish: Effect.void }) };

      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Original");
      yield* fs.utimes(paths.join(sourcePath, "note.txt"), stamp, stamp);
      yield* runInitialPass(initialOptions);
      const scope = yield* Scope.make();
      const session = (yield* startLiveSynchronizationWithHooks(
        { ...options, recovery: { existing: Effect.succeed(true) } },
        {
          afterOpeningPublication: Effect.gen(function* () {
            openings += 1;
            if (openings === 1) {
              firstOpening.open();
              yield* io(() => releaseFirstOpening.promise);
              return yield* TestFailure.make({ message: "fail attempt A" });
            }
            secondOpening.open();
            yield* io(() => releaseSecondOpening.promise);
          }).pipe(Effect.uninterruptible, Effect.orDie),
          afterRequestInvalidation: Effect.gen(function* () {
            if (!pauseAdmission) return;
            pauseAdmission = false;
            invalidated.open();
            yield* io(() => releaseAdmission.promise);
          }).pipe(Effect.uninterruptible, Effect.orDie),
        },
      ).pipe(Scope.provide(scope))) as LiveHandle<string, Error>;
      yield* io(() => firstOpening.promise);
      const watcher = yield* Effect.forkScoped(session.notify(["note.txt"]));
      yield* io(() => invalidated.promise);
      const followUp = yield* session.requestPass();
      releaseFirstOpening.open();
      yield* io(() => secondOpening.promise);
      yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Changed!");
      yield* fs.utimes(paths.join(sourcePath, "note.txt"), stamp, stamp);
      releaseAdmission.open();
      const watcherAdmission = yield* Fiber.join(watcher);
      releaseSecondOpening.open();
      const completion = yield* Effect.exit(session.awaitCompletion);
      yield* Scope.close(scope, Exit.void);
      yield* runInitialPass(initialOptions);
      // #when attempt B commits after the delayed watcher request retargets its freshness and its follow-up stops before submit
      const result = {
        followUp,
        watcherAdmission,
        completionFailed: Exit.isFailure(completion),
        output: yield* fs.readFileString(paths.join(outputPath, "note.txt")),
      };
      // #then restart reprocesses the equal-metadata replacement instead of trusting B's stale retained record
      expect(result).toEqual({ followUp: "queued", watcherAdmission: "queued", completionFailed: true, output: "Changed!" });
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

test("notify during active work prevents the active stale read from being retained", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given retained metadata freshness and a force pass held after reading the old source
      const root = yield* temporaryRoot("sync-engine-live-active-notify-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      const stamp = DateTime.toDateUtc(DateTime.makeUnsafe("2020-01-01T00:00:00Z"));
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Original");
      yield* fs.utimes(paths.join(sourcePath, "note.txt"), stamp, stamp);
      const options = {
        sourcePath,
        outputPath,
        freshness: { describe: () => ({ sourcePaths: ["note.txt"], resultKind: "note", processingVersion: "v1", outputPaths: ["note.txt"] }) },
        declare: (_entries: unknown, request: { readonly kind: string }) =>
          request.kind === "watcher"
            ? Effect.gen(function* () {
                watcherEntered.open();
                return yield* TestFailure.make({ message: "stop before watcher submit" });
              }).pipe(Effect.uninterruptible)
            : Effect.succeed({ work: ["note.txt"], publish: Effect.void }),
        handle: (path: string) =>
          Effect.gen(function* () {
            const bytes = yield* fs.readFileString(paths.join(sourcePath, path));
            if (holdActive) {
              holdActive = false;
              activeRead.open();
              yield* io(() => releaseActive.promise);
            }
            yield* fs.writeFileString(paths.join(outputPath, path), bytes);
            return [] as string[];
          }).pipe(Effect.uninterruptible),
      };
      const initialOptions = {
        ...options,
        declare: () => Effect.succeed({ work: ["note.txt"], publish: Effect.void }),
      };
      let holdActive = false;
      const activeRead = gate();
      const releaseActive = gate();
      cleanup.push(Effect.sync(() => releaseActive.open()));
      const watcherEntered = gate();

      cleanup.push(Effect.sync(() => watcherEntered.open()));
      const scope = yield* Scope.make();
      const session = (yield* openLiveSynchronization(options).pipe(Scope.provide(scope))) as LiveSynchronization<string, Error>;
      holdActive = true;
      yield* session.requestPass({ force: true });
      yield* io(() => activeRead.promise);
      // #when an equal-stamp replacement is notified while the stale read is active
      yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Changed!");
      yield* fs.utimes(paths.join(sourcePath, "note.txt"), stamp, stamp);
      yield* session.notify(["note.txt"]);
      releaseActive.open();
      yield* io(() => watcherEntered.promise);
      yield* Effect.exit(session.awaitCompletion);
      yield* Scope.close(scope, Exit.void);
      yield* runInitialPass(initialOptions);
      // #then a fresh session replays the replacement instead of trusting the active read's stale record
      const awaitedValue2666 = yield* fs.readFileString(paths.join(outputPath, "note.txt"));
      expect(awaitedValue2666).toBe("Changed!");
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

test("fatal first-pass failure rejects later admission instead of starting unreachable work", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { path: paths } = yield* testPlatform;
      // #given a live handle whose first pass cannot recover
      const root = yield* temporaryRoot("sync-engine-live-fatal-open-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");

      const result = yield* Effect.gen(function* () {
        const session = yield* startLiveSynchronization({
          sourcePath,
          outputPath,
          declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
          handle: (_path: string) => Effect.succeed([]),
        });
        const readyExit = yield* Effect.exit(session.ready);
        const ready = Exit.isFailure(readyExit) ? "failed" : "ready";
        // #when the application asks for another pass after the fatal first-pass failure
        const admission = yield* session.requestPass();
        const status = yield* session.status;
        return { ready, admission, state: status.state };
      }).pipe(Effect.scoped);
      // #then no unreachable pass is reported as started
      expect(result).toEqual({ ready: "failed", admission: "rejected", state: "stopped" });
    }).pipe(Effect.scoped),
  ));

test("fatal first-pass completion waiters resume with terminal admission already closed", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { path: paths } = yield* testPlatform;
      // #given a live handle whose unrecoverable first pass is awaited through awaitCompletion
      const root = yield* temporaryRoot("sync-engine-live-fatal-waiter-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");

      const result = yield* Effect.gen(function* () {
        const session = yield* startLiveSynchronization({
          sourcePath,
          outputPath,
          declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
          handle: (_path: string) => Effect.succeed([]),
        });
        const completion = yield* Effect.exit(session.awaitCompletion);
        // #when the waiter asks for another pass immediately after completion failure
        const admission = yield* session.requestPass();
        const status = yield* session.status;
        return { completionFailed: Exit.isFailure(completion), admission, state: status.state };
      }).pipe(Effect.scoped);
      // #then no unreachable pass is admitted
      expect(result).toEqual({ completionFailed: true, admission: "rejected", state: "stopped" });
    }).pipe(Effect.scoped),
  ));

test("adding a child file does not invalidate unchanged sibling files through the parent directory", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given retained sibling files under the same directory
      const root = yield* temporaryRoot("sync-engine-live-directory-add-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(paths.join(sourcePath, "book"), { recursive: true });
      yield* fs.writeFileString(paths.join(sourcePath, "book", "one.txt"), "One");
      yield* fs.writeFileString(paths.join(sourcePath, "book", "two.txt"), "Two");

      const result = yield* Effect.gen(function* () {
        const handled: string[] = [];
        const session = yield* openLiveSynchronization({
          sourcePath,
          outputPath,
          freshness: { describe: (path: string) => ({ sourcePaths: [path], resultKind: "file", processingVersion: "v1", outputPaths: [path] }) },
          declare: (entries) =>
            Effect.succeed({
              work: Arr.map(
                Arr.filter(entries, (entry) => entry.kind === "file"),
                (entry) => entry.path,
              ),
              publish: Effect.void,
            }),
          handle: (path: string) =>
            Effect.gen(function* () {
              handled.push(path);
              yield* fs.makeDirectory(paths.join(outputPath, "book"), { recursive: true });
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
              yield* fs.writeFileString(paths.join(outputPath, path), awaitedValue0);
              return [];
            }).pipe(Effect.uninterruptible),
        });
        handled.length = 0;
        // #when one child is added and the parent directory mtime changes
        yield* fs.writeFileString(paths.join(sourcePath, "book", "three.txt"), "Three");
        yield* session.requestPass();
        yield* session.awaitCompletion;
        return handled;
      }).pipe(Effect.scoped);
      // #then only the new file needs processing
      expect(result).toEqual(["book/three.txt"]);
    }).pipe(Effect.scoped),
  ));

test("directory removal and kind changes keep prefix invalidation", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given retained records under a directory and at a path that will change kind
      const root = yield* temporaryRoot("sync-engine-live-directory-kind-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      const stamp = DateTime.toDateUtc(DateTime.makeUnsafe("2020-01-01T00:00:00Z"));
      yield* fs.makeDirectory(paths.join(sourcePath, "gone"), { recursive: true });
      yield* fs.writeFileString(paths.join(sourcePath, "gone", "one.txt"), "Gone one");
      yield* fs.writeFileString(paths.join(sourcePath, "flip"), "File first");
      yield* fs.utimes(paths.join(sourcePath, "gone", "one.txt"), stamp, stamp);
      yield* fs.utimes(paths.join(sourcePath, "flip"), stamp, stamp);

      const result = yield* Effect.gen(function* () {
        const handled: string[] = [];
        const requests: string[][] = [];
        const session = yield* openLiveSynchronization({
          sourcePath,
          outputPath,
          freshness: {
            describe: (path: string) => ({
              sourcePaths: [path],
              resultKind: "file",
              processingVersion: "v1",
              outputPaths: [`out-${Str.replaceAll("/", "__")(path)}`],
            }),
          },
          declare: (entries, request) =>
            Effect.sync(() => {
              requests.push([...request.changedPaths]);
              return {
                work: Arr.map(
                  Arr.filter(entries, (entry) => entry.kind === "file"),
                  (entry) => entry.path,
                ),
                publish: Effect.void,
              };
            }),
          handle: (path: string) =>
            Effect.gen(function* () {
              handled.push(path);
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
              yield* fs.writeFileString(paths.join(outputPath, `out-${Str.replaceAll("/", "__")(path)}`), awaitedValue0);
              return [];
            }).pipe(Effect.uninterruptible),
        });

        handled.length = 0;
        // #when a directory is removed, then recreated with equal child metadata
        yield* fs.remove(paths.join(sourcePath, "gone"), { recursive: true });
        yield* session.requestPass();
        yield* session.awaitCompletion;
        const removalHints = requests.at(-1) ?? [];
        yield* fs.makeDirectory(paths.join(sourcePath, "gone"));
        yield* fs.writeFileString(paths.join(sourcePath, "gone", "one.txt"), "Gone one");
        yield* fs.utimes(paths.join(sourcePath, "gone", "one.txt"), stamp, stamp);
        yield* session.requestPass();
        yield* session.awaitCompletion;
        const afterRemoval = [...handled];

        handled.length = 0;
        // #and a file path changes to a directory and back to the same file metadata
        const old = yield* fs.stat(paths.join(sourcePath, "flip"));
        yield* fs.remove(paths.join(sourcePath, "flip"));
        yield* fs.makeDirectory(paths.join(sourcePath, "flip"));
        yield* fs.writeFileString(paths.join(sourcePath, "flip", "child.txt"), "Child");
        yield* session.requestPass();
        yield* session.awaitCompletion;
        const fileToDirectoryHints = requests.at(-1) ?? [];
        yield* fs.remove(paths.join(sourcePath, "flip"), { recursive: true });
        yield* fs.writeFileString(paths.join(sourcePath, "flip"), "File first");
        yield* fs.utimes(paths.join(sourcePath, "flip"), Option.getOrThrow(old.atime), Option.getOrThrow(old.mtime));
        yield* session.requestPass();
        yield* session.awaitCompletion;
        return { afterRemoval, afterKindChange: [...handled], removalHints, fileToDirectoryHints };
      }).pipe(Effect.scoped);
      // #then removed directories and kind changes drop the old retained records
      expect(result).toEqual({
        afterRemoval: ["gone/one.txt"],
        afterKindChange: ["flip/child.txt", "flip"],
        removalHints: ["gone", "gone/one.txt"],
        fileToDirectoryHints: ["flip", "flip/child.txt"],
      });
    }).pipe(Effect.scoped),
  ));

test("watcher hints survive a failed pass that stops before freshness invalidation", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a retained metadata result and a replacement with equal metadata
      const root = yield* temporaryRoot("sync-engine-live-hint-carry-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      const stamp = DateTime.toDateUtc(DateTime.makeUnsafe("2020-01-01T00:00:00Z"));
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Original");
      yield* fs.utimes(paths.join(sourcePath, "note.txt"), stamp, stamp);
      let failDeclare = false;

      const result = yield* Effect.gen(function* () {
        const session = yield* openLiveSynchronization({
          sourcePath,
          outputPath,
          freshness: { describe: () => ({ sourcePaths: ["note.txt"], resultKind: "note", processingVersion: "v1", outputPaths: ["note.txt"] }) },
          declare: (_entries, request) =>
            failDeclare
              ? Effect.fail(TestFailure.make({ message: `declare failed for ${Arr.join(request.changedPaths, ",")}` }))
              : Effect.succeed({ work: request.changedPaths.includes("note.txt") ? ["note.txt"] : [], publish: Effect.void }),
          handle: (path: string) =>
            Effect.gen(function* () {
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
              yield* fs.writeFileString(paths.join(outputPath, path), awaitedValue0);
              return [];
            }).pipe(Effect.uninterruptible),
        });
        yield* Effect.gen(function* () {
          yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Changed!");
          yield* fs.utimes(paths.join(sourcePath, "note.txt"), stamp, stamp);
        }).pipe(Effect.uninterruptible);
        failDeclare = true;
        // #when the hinted pass fails before it can invalidate freshness, then a plain retry runs
        yield* session.notify(["note.txt"]);
        const failed = yield* Effect.exit(session.awaitCompletion);
        failDeclare = false;
        yield* session.requestPass();
        yield* session.awaitCompletion;
        return { failed: Exit.isFailure(failed), text: yield* fs.readFileString(paths.join(outputPath, "note.txt")) };
      }).pipe(Effect.scoped);
      // #then the retry still uses the carried watcher hint and rebuilds the equal-stamp result
      expect(result).toEqual({ failed: true, text: "Changed!" });
    }).pipe(Effect.scoped),
  ));

type ClosingWindow = "before attempt close" | "after attempt close";

function runClosingWindowScenario(window: ClosingWindow, retry: "succeeds" | "fails after publication") {
  return Effect.gen(function* () {
    const { fs, path: paths } = yield* testPlatform;
    const root = yield* temporaryRoot("sync-engine-live-closing-window-");
    const sourcePath = paths.join(root, "source");
    const outputPath = paths.join(root, "output");
    const stamp = DateTime.toDateUtc(DateTime.makeUnsafe("2020-01-01T00:00:00Z"));
    yield* fs.makeDirectory(sourcePath);
    yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Original");
    yield* fs.utimes(paths.join(sourcePath, "note.txt"), stamp, stamp);
    const followUps: PassSnapshot[] = [];
    let dieOnTrigger = false;
    let failRetryAfterPublication = false;
    const admissions: string[] = [];
    const options = {
      sourcePath,
      outputPath,
      reconcileIntervalMs: 0,
      recovery: { existing: Effect.succeed(true) },
      // Only note.txt is cacheable; the trigger always runs, so the failing pass carries no force or hint of its own.
      freshness: {
        describe: (path: string) =>
          path === "note.txt" ? { sourcePaths: ["note.txt"], resultKind: "note", processingVersion: "v1", outputPaths: ["note.txt"] } : undefined,
      },
      declare: (_entries: unknown, request: PassSnapshot) =>
        Effect.sync(() => {
          if (request.kind !== "initial") followUps.push({ kind: request.kind, force: request.force, changedPaths: [...request.changedPaths] });
          return { work: ["note.txt", "trigger"], publish: Effect.void };
        }),
      handle: (path: string) =>
        path === "trigger"
          ? dieOnTrigger
            ? Effect.sync(() => {
                dieOnTrigger = false;
              }).pipe(Effect.andThen(Effect.die("recoverable running defect")))
            : Effect.succeed([] as string[])
          : Effect.gen(function* () {
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
              yield* fs.writeFileString(paths.join(outputPath, path), awaitedValue0);
              return [] as string[];
            }).pipe(Effect.uninterruptible),
    };

    const scope = yield* Scope.make();
    let session!: LiveHandle<string, Error>;
    // #when the window of the failed attempt receives an equal-stamp replacement hint and a forced request
    let windowUsed = false;
    // One window only: a later close of the failed retry must not admit again.
    const admitInWindow = Effect.suspend(() =>
      windowUsed
        ? Effect.void
        : Effect.gen(function* () {
            windowUsed = true;
            yield* fs.writeFileString(paths.join(sourcePath, "note.txt"), "Changed!");
            yield* fs.utimes(paths.join(sourcePath, "note.txt"), stamp, stamp);
            if (retry === "fails after publication") failRetryAfterPublication = true;
            const awaitedValue288 = yield* session.notify(["note.txt"]);
            admissions.push(awaitedValue288);
            const awaitedValue372 = yield* session.requestPass({ force: true });
            admissions.push(awaitedValue372);
          }).pipe(Effect.uninterruptible, Effect.orDie),
    );
    session = (yield* startLiveSynchronizationWithHooks(options, {
      beforeAttemptClose: () => (window === "before attempt close" ? admitInWindow : Effect.void),
      afterAttemptClose: () => (window === "after attempt close" ? admitInWindow : Effect.void),
      afterOpeningPublication: Effect.suspend(() => (failRetryAfterPublication ? Effect.die("retry failed after publication") : Effect.void)),
    }).pipe(Scope.provide(scope))) as LiveHandle<string, Error>;
    yield* session.ready;
    dieOnTrigger = true;
    yield* session.requestPass();
    const completion = yield* Effect.exit(session.awaitCompletion);
    const status = yield* session.status;
    const published = yield* fs.readFileString(paths.join(outputPath, "note.txt"));
    yield* Scope.close(scope, Exit.void);
    // A fresh session trusts only retained freshness, so it shows whether the window's requests reached it.
    yield* runInitialPass({ ...options, declare: () => Effect.succeed({ work: ["note.txt"], publish: Effect.void }) });
    const payloadBearing = Arr.filter(followUps, (request) => request.force || request.changedPaths.length > 0);
    return {
      admissions,
      completion: Exit.isSuccess(completion) ? "succeeded" : "failed",
      state: status.state,
      followUp: status.followUp,
      published,
      payloadBearing,
      restarted: yield* fs.readFileString(paths.join(outputPath, "note.txt")),
    };
  }).pipe(Effect.scoped);
}

test.each(["before attempt close", "after attempt close"] as const)(
  "requests in the closing window of a recoverable running failure reach the retry once: %s",
  (window) =>
    runWithTestPlatform(
      Effect.gen(function* () {
        // #given an opened recoverable session whose follow-up pass dies, and a retry that succeeds
        const result = yield* runClosingWindowScenario(window, "succeeds");
        // #then both requests are queued for the retry, its declare gets their union once, and output and restart are current
        expect(result).toEqual({
          admissions: ["queued", "queued"],
          completion: "succeeded",
          state: "complete",
          followUp: null,
          published: "Changed!",
          payloadBearing: [{ kind: "resync", force: true, changedPaths: ["note.txt"] }],
          restarted: "Changed!",
        });
      }).pipe(Effect.scoped),
    ),
);

test.each(["before attempt close", "after attempt close"] as const)(
  "requests in the closing window of a recoverable running failure reach freshness when the retry fails: %s",
  (window) =>
    runWithTestPlatform(
      Effect.gen(function* () {
        // #given an opened recoverable session whose follow-up pass dies, and a retry that fails after its publication
        const result = yield* runClosingWindowScenario(window, "fails after publication");
        // #then the session waits failed with nothing scheduled, and a restart rebuilds instead of trusting the old record
        expect(result).toEqual({
          admissions: ["queued", "queued"],
          completion: "failed",
          state: "failed",
          followUp: null,
          published: "Original",
          payloadBearing: [],
          restarted: "Changed!",
        });
      }).pipe(Effect.scoped),
    ),
);

test("a fatal first pass fails ready only after the output lease is released", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a cold session without recovery whose first pass fails, with the attempt close observed
      const root = yield* temporaryRoot("sync-engine-live-fatal-lease-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Original");
      const order: string[] = [];

      const result = yield* Effect.gen(function* () {
        const session = yield* startLiveSynchronizationWithHooks(
          {
            sourcePath,
            outputPath,
            declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
            handle: () => Effect.fail(TestFailure.make({ message: "first pass failed" })),
          },
          {
            beforeAttemptClose: () =>
              Effect.sync(() => {
                order.push("closing attempt");
              }),
            afterAttemptClose: () =>
              Effect.sync(() => {
                order.push("attempt scope closed");
              }),
          },
        );
        // #when ready fails, the caller immediately takes the output lease as a restart would
        const ready = yield* Effect.exit(session.ready);
        order.push("ready failed");
        const lease = yield* Effect.exit(acquireOutputTree(outputPath));
        if (Exit.isSuccess(lease)) yield* Effect.promise(lease.value);
        return { readyFailed: Exit.isFailure(ready), lease: Exit.isSuccess(lease) ? "acquired" : "contended", admission: yield* session.requestPass() };
      }).pipe(Effect.scoped);
      // #then the attempt scope, which holds the lease, closed before ready failed, and admission is closed
      expect({ ...result, order }).toEqual({
        readyFailed: true,
        lease: "acquired",
        admission: "rejected",
        order: ["closing attempt", "attempt scope closed", "ready failed"],
      });
    }).pipe(Effect.scoped),
  ));

test("scoped resources of a later pass are released when its failed attempt closes", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a recoverable session whose later declaration acquires a scoped resource and whose publication dies
      const root = yield* temporaryRoot("sync-engine-live-pass-scope-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Original");
      const resource = { acquired: 0, released: 0 };

      const result = yield* Effect.gen(function* () {
        const session = yield* openLiveSynchronization({
          sourcePath,
          outputPath,
          reconcileIntervalMs: 0,
          recovery: { existing: Effect.succeed(true) },
          declare: (_entries, request) =>
            request.kind === "initial"
              ? Effect.succeed({ work: ["document"], publish: Effect.void })
              : Effect.acquireRelease(
                  Effect.sync(() => {
                    resource.acquired += 1;
                  }),
                  () =>
                    Effect.sync(() => {
                      resource.released += 1;
                    }),
                ).pipe(Effect.as({ work: ["document"], publish: Effect.die("publication defect") })),
          handle: (path: string) =>
            Effect.gen(function* () {
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
              yield* fs.writeFileString(paths.join(outputPath, path), awaitedValue0);
              return [] as string[];
            }).pipe(Effect.uninterruptible),
        });
        // #when the later pass dies and its attempt closes while the session stays open
        yield* session.requestPass();
        const completion = yield* Effect.exit(session.awaitCompletion);
        return { failed: Exit.isFailure(completion), state: (yield* session.status).state, resource: { ...resource } };
      }).pipe(Effect.scoped);
      // #then the resource belonged to the failed attempt, not to the whole session
      expect(result).toEqual({ failed: true, state: "failed", resource: { acquired: 1, released: 1 } });
    }).pipe(Effect.scoped),
  ));

test("a later pass's resources are released only after the scheduler stopped the handlers still using them", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given two workers: one handler of a later pass is still running when the other dies
      const root = yield* temporaryRoot("sync-engine-live-pass-order-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Original");
      const order: string[] = [];
      const running = gate();

      const result = yield* Effect.gen(function* () {
        const session = yield* openLiveSynchronization({
          sourcePath,
          outputPath,
          concurrency: 2,
          reconcileIntervalMs: 0,
          recovery: { existing: Effect.succeed(true) },
          declare: (_entries, request) =>
            request.kind === "initial"
              ? Effect.succeed({ work: ["document"], publish: Effect.void })
              : Effect.acquireRelease(Effect.void, () =>
                  Effect.sync(() => {
                    order.push("pass resource released");
                  }),
                ).pipe(Effect.as({ work: ["still running", "dies"], publish: Effect.void })),
          handle: (work: string) => {
            if (work === "still running")
              return Effect.sync(() => running.open()).pipe(
                Effect.andThen(Effect.never),
                Effect.onInterrupt(() =>
                  Effect.sync(() => {
                    order.push("handler stopped");
                  }),
                ),
              );
            if (work === "dies") return Effect.promise(() => running.promise).pipe(Effect.andThen(Effect.die("handler defect")));
            return Effect.gen(function* () {
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, work));
              yield* fs.writeFileString(paths.join(outputPath, work), awaitedValue0);
              return [] as string[];
            }).pipe(Effect.uninterruptible);
          },
        });
        // #when the scheduler fails while the other handler is in flight, and the failed attempt closes
        yield* session.requestPass();
        const completion = yield* Effect.exit(session.awaitCompletion);
        return { failed: Exit.isFailure(completion), order: [...order] };
      }).pipe(Effect.scoped);
      // #then the running handler is stopped before the resource it may use is released
      expect(result).toEqual({ failed: true, order: ["handler stopped", "pass resource released"] });
    }).pipe(Effect.scoped),
  ));

test.each([
  ["defect", () => Effect.die("handler defect")],
  ["self-interruption", () => Effect.interrupt],
] as const)("a later pass with null work releases resources only after a handler stops when another worker ends by %s", (_ending, endWorker) =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given two workers: a null handler is still running when the other worker ends the attempt
      const root = yield* temporaryRoot("sync-engine-live-null-pass-order-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      const order: string[] = [];
      const running = gate();

      const result = yield* Effect.gen(function* () {
        const session = yield* openLiveSynchronization({
          sourcePath,
          outputPath,
          concurrency: 2,
          reconcileIntervalMs: 0,
          recovery: { existing: Effect.succeed(true) },
          declare: (_entries, request) =>
            request.kind === "initial"
              ? Effect.succeed({ work: [] as Array<string | null>, publish: Effect.void })
              : Effect.acquireRelease(Effect.void, () =>
                  Effect.sync(() => {
                    order.push("pass resource released");
                  }),
                ).pipe(Effect.as({ work: [null, "ends"] as Array<string | null>, publish: Effect.void })),
          handle: (work: string | null) => {
            if (work === null)
              return Effect.sync(() => running.open()).pipe(
                Effect.andThen(Effect.never),
                Effect.onInterrupt(() =>
                  Effect.sync(() => {
                    order.push("handler stopped");
                  }),
                ),
              );
            return Effect.promise(() => running.promise).pipe(Effect.andThen(endWorker()));
          },
        });
        // #when the scheduler ends the attempt while the null handler is in flight
        yield* session.requestPass();
        const completion = yield* Effect.exit(session.awaitCompletion);
        return { failed: Exit.isFailure(completion), order: [...order] };
      }).pipe(Effect.scoped);
      // #then the null handler is stopped before the pass resource it may use is released
      expect(result).toEqual({ failed: true, order: ["handler stopped", "pass resource released"] });
    }).pipe(Effect.scoped),
  ),
);

test("a successful later pass releases its scoped resources when it ends", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a healthy session whose later declarations each acquire a scoped resource
      const root = yield* temporaryRoot("sync-engine-live-pass-release-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Original");
      const resource = { acquired: 0, released: 0 };

      const result = yield* Effect.gen(function* () {
        const session = yield* openLiveSynchronization({
          sourcePath,
          outputPath,
          reconcileIntervalMs: 0,
          declare: (_entries, request) =>
            request.kind === "initial"
              ? Effect.succeed({ work: ["document"], publish: Effect.void })
              : Effect.acquireRelease(
                  Effect.sync(() => {
                    resource.acquired += 1;
                  }),
                  () =>
                    Effect.sync(() => {
                      resource.released += 1;
                    }),
                ).pipe(Effect.as({ work: ["document"], publish: Effect.void })),
          handle: (path: string) =>
            Effect.gen(function* () {
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
              yield* fs.writeFileString(paths.join(outputPath, path), awaitedValue0);
              return [] as string[];
            }).pipe(Effect.uninterruptible),
        });
        // #when three later passes succeed while the session stays open
        for (let pass = 0; pass < 3; pass += 1) {
          yield* session.requestPass();
          yield* session.awaitCompletion;
        }
        return { state: (yield* session.status).state, resource: { ...resource } };
      }).pipe(Effect.scoped);
      // #then no pass holds its resource after it ended
      expect(result).toEqual({ state: "complete", resource: { acquired: 3, released: 3 } });
    }).pipe(Effect.scoped),
  ));

test("a failed traversal after the initial pass fails the opening although it published", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path: paths } = yield* testPlatform;
      // #given a session without recovery whose source root vanishes right after the initial publication
      const root = yield* temporaryRoot("sync-engine-live-opening-traversal-");
      const sourcePath = paths.join(root, "source");
      const outputPath = paths.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(paths.join(sourcePath, "document"), "Original");

      const scope = yield* Scope.make();
      const session = (yield* startLiveSynchronizationWithHooks(
        {
          sourcePath,
          outputPath,
          reconcileIntervalMs: 0,
          declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
          handle: (path: string) =>
            Effect.gen(function* () {
              const awaitedValue0 = yield* fs.readFileString(paths.join(sourcePath, path));
              yield* fs.writeFileString(paths.join(outputPath, path), awaitedValue0);
              return [] as string[];
            }).pipe(Effect.uninterruptible),
        },
        {
          afterOpeningPublication: fs.rename(sourcePath, paths.join(root, "parked")).pipe(Effect.orDie),
        },
      ).pipe(Scope.provide(scope))) as LiveHandle<string, Error>;
      // #when the opening's trailing traversal fails
      const ready = yield* Effect.exit(session.ready);
      const state = (yield* session.status).state;
      const published = yield* fs.readFileString(paths.join(outputPath, "document"));
      yield* Scope.close(scope, Exit.void);
      // #then the opening fails with the traversal error and the session stops, as the README states
      expect({ ready: Exit.isFailure(ready) ? Cause.squash(ready.cause) : "succeeded", state, published }).toEqual({
        ready: expect.objectContaining({ _tag: "ScanFailed" }),
        state: "stopped",
        published: "Original",
      });
    }).pipe(Effect.scoped),
  ));
