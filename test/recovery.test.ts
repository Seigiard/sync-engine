import { test, expect } from "bun:test";
import { Array as Arr, Effect, Scope, Exit } from "effect";
import { acquireOutputTree, openLiveSynchronization, startLiveSynchronization } from "../src/index.ts";
import { TestFailure } from "./test-failure.ts";
import { runWithTestPlatform, testPlatform } from "./platform.ts";

const io = <A>(run: () => Promise<A>) =>
  Effect.tryPromise({ try: run, catch: (cause) => TestFailure.make({ message: String(cause) }) }).pipe(Effect.uninterruptible);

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

function gate() {
  const { promise, resolve } = Promise.withResolvers<void>();
  return { promise, open: () => resolve() };
}

const workspace = (prefix: string) =>
  Effect.gen(function* () {
    const { fs, path } = yield* testPlatform;
    const root = yield* temporaryRoot(prefix);
    const sourcePath = path.join(root, "source");
    const outputPath = path.join(root, "output");
    yield* fs.makeDirectory(outputPath);

    return { sourcePath, outputPath };
  });

const copyDocument = (sourcePath: string, outputPath: string) => (relativePath: string) =>
  Effect.gen(function* () {
    const { fs, path } = yield* testPlatform;
    const bytes = yield* fs.readFileString(path.join(sourcePath, relativePath), "utf8");
    yield* fs.writeFileString(path.join(outputPath, "reference"), bytes);
    return [];
  }).pipe(Effect.uninterruptible);

const waitFor = <E>(check: () => Effect.Effect<boolean, E>) =>
  Effect.gen(function* () {
    for (let attempt = 0; attempt < 100; attempt++) {
      if (yield* check()) return true;
      yield* Effect.sleep("50 millis");
    }

    return false;
  });

test("a failed first pass keeps serving prior output, reports the failure and recovers on the next request", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given earlier output and a source that cannot be read at start
      const { sourcePath, outputPath } = yield* workspace("sync-engine-warm-");
      yield* fs.writeFileString(path.join(outputPath, "reference"), "Prior publication");

      // #when the session opens
      const session = yield* startLiveSynchronization({
        sourcePath,
        outputPath,
        recovery: { existing: exists(path.join(outputPath, "reference")).pipe(Effect.orDie) },
        declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
        handle: copyDocument(sourcePath, outputPath),
      });
      yield* session.ready;
      const failed = yield* session.status;
      const kept = yield* fs.readFileString(path.join(outputPath, "reference"), "utf8");
      // #and the source returns and a pass is requested
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(path.join(sourcePath, "document"), "Current publication");
      const admission = yield* session.requestPass();
      yield* session.awaitCompletion;
      const recovered = yield* session.status;

      const result = {
        failed: { state: failed.state, availability: failed.availability, failure: failed.failure !== null },
        kept,
        admission,
        recovered: { state: recovered.state, failure: recovered.failure },
        current: yield* fs.readFileString(path.join(outputPath, "reference"), "utf8"),
      };
      // #then the open succeeded with the failure visible, then the same session repaired the output
      expect(result).toEqual({
        failed: { state: "failed", availability: "prior-output", failure: true },
        kept: "Prior publication",
        admission: "started",
        recovered: { state: "complete", failure: null },
        current: "Current publication",
      });
    }).pipe(Effect.scoped),
  ));

test("a failed first pass without usable output fails the open", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      // #given no earlier output and an unreadable source
      const { sourcePath, outputPath } = yield* workspace("sync-engine-cold-");

      // #when the session opens with recovery enabled
      const outcome = yield* openLiveSynchronization({
        sourcePath,
        outputPath,
        recovery: { existing: Effect.succeed(false) },
        declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
        handle: copyDocument(sourcePath, outputPath),
      }).pipe(
        Effect.as("opened"),
        Effect.catchTag("ScanFailed", () => Effect.succeed("scan failed")),
        Effect.scoped,
      );
      // #then recovery does not turn an empty deployment into a served one
      expect(outcome).toBe("scan failed");
    }).pipe(Effect.scoped),
  ));

test("a pass failing after the minimum was published is served, and not a failed open", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given no earlier output, a minimum that publishes and remaining work that fails
      const { sourcePath, outputPath } = yield* workspace("sync-engine-minimum-recovery-");
      yield* fs.makeDirectory(sourcePath);

      const session = yield* openLiveSynchronization({
        sourcePath,
        outputPath,
        recovery: { existing: Effect.succeed(false) },
        declare: () => Effect.succeed({ minimum: ["minimum"], work: ["remaining"], publish: Effect.void }),
        onMinimum: Effect.void,
        handle: (work: string) =>
          work === "minimum"
            ? fs.writeFileString(path.join(outputPath, "minimum"), "ready").pipe(Effect.as([]))
            : Effect.fail(TestFailure.make({ message: "Remaining failed" })),
      });
      const status = yield* session.status;
      const minimum = yield* fs.readFileString(path.join(outputPath, "minimum"), "utf8");
      // #then the open resolved because the minimum is usable
      expect({ availability: status.availability, minimum }).toEqual({ availability: "minimum-publication", minimum: "ready" });
    }).pipe(Effect.scoped),
  ));

test("the reconcile timer reopens a failed session without any request", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a served prior output, an unreadable source and a short owned timer
      const { sourcePath, outputPath } = yield* workspace("sync-engine-timer-");
      yield* fs.writeFileString(path.join(outputPath, "reference"), "Prior publication");
      const session = yield* startLiveSynchronization({
        sourcePath,
        outputPath,
        reconcileIntervalMs: 100,
        recovery: { existing: Effect.succeed(true) },
        declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
        handle: copyDocument(sourcePath, outputPath),
      });
      yield* session.ready;
      // #when the source returns and nobody asks
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(path.join(sourcePath, "document"), "Timer publication");
      const repaired = yield* waitFor(() => fs.readFileString(path.join(outputPath, "reference")).pipe(Effect.map((value) => value === "Timer publication")));
      yield* waitFor(() => session.status.pipe(Effect.map((status) => status.failure === null)));
      const status = yield* session.status;
      // #then the library's own timer retried and repaired the output
      expect({ repaired, failure: status.failure }).toEqual({ repaired: true, failure: null });
    }).pipe(Effect.scoped),
  ));

test("a disabled timer leaves a failed session waiting for a request", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given the same failed warm session with the timer off
      const { sourcePath, outputPath } = yield* workspace("sync-engine-no-timer-");
      yield* fs.writeFileString(path.join(outputPath, "reference"), "Prior publication");
      const session = yield* startLiveSynchronization({
        sourcePath,
        outputPath,
        recovery: { existing: Effect.succeed(true) },
        declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
        handle: copyDocument(sourcePath, outputPath),
      });
      yield* session.ready;
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(path.join(sourcePath, "document"), "Unrequested publication");
      yield* Effect.sleep("400 millis");
      const result = yield* fs.readFileString(path.join(outputPath, "reference"), "utf8");
      // #then nothing retried by itself
      expect(result).toBe("Prior publication");
    }).pipe(Effect.scoped),
  ));

test("requests made while the first pass is held combine and apply after it", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given two sources and a first pass held inside its first handler
      const { sourcePath, outputPath } = yield* workspace("sync-engine-pre-open-");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(path.join(sourcePath, "first"), "First original");
      yield* fs.writeFileString(path.join(sourcePath, "second"), "Second unchanged");
      const entered = gate();
      const release = gate();
      cleanup.push(Effect.sync(() => release.open()));
      let hold = true;
      const session = yield* startLiveSynchronization({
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
        handle: (relativePath: string) =>
          Effect.gen(function* () {
            const bytes = yield* fs.readFileString(path.join(sourcePath, relativePath), "utf8");
            if (hold && relativePath === "second") hold = false;
            yield* fs.writeFileString(path.join(outputPath, relativePath), bytes);
            if (relativePath === "second" && !hold) {
              entered.open();
              yield* io(() => release.promise);
            }
            return [];
          }).pipe(Effect.uninterruptible),
      });
      yield* io(() => entered.promise);
      // #when a hint and a forced request arrive before the open finished
      yield* fs.writeFileString(path.join(outputPath, "second"), "Damaged after initial write");
      const hintAdmission = yield* session.notify(["first"]);
      const forceAdmission = yield* session.requestPass({ force: true });
      release.open();
      yield* session.ready;
      yield* session.awaitCompletion;
      const second = yield* fs.readFileString(path.join(outputPath, "second"), "utf8");
      // #then both were admitted as queued and the forced mode repaired the unchanged source
      expect({ admissions: [hintAdmission, forceAdmission], second }).toEqual({ admissions: ["queued", "queued"], second: "Second unchanged" });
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

test("a request made during a first pass that then fails is consumed by the immediate retry", () => {
  const cleanup: Array<Effect.Effect<unknown, never, never>> = [];
  return runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given prior output and a first pass held inside a handler that will fail
      const { sourcePath, outputPath } = yield* workspace("sync-engine-queued-then-failed-");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(path.join(sourcePath, "document"), "Current publication");
      yield* fs.writeFileString(path.join(outputPath, "reference"), "Prior publication");
      const entered = gate();
      const release = gate();
      cleanup.push(Effect.sync(() => release.open()));
      let failing = true;
      const session = yield* startLiveSynchronization({
        sourcePath,
        outputPath,
        recovery: { existing: Effect.succeed(true) },
        declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
        handle: (relativePath: string) =>
          failing
            ? Effect.gen(function* () {
                entered.open();
                yield* io(() => release.promise);
                return yield* TestFailure.make({ message: "Cannot prepare document" });
              }).pipe(Effect.uninterruptible)
            : copyDocument(sourcePath, outputPath)(relativePath),
      });
      yield* io(() => entered.promise);
      // #when a request arrives during the open and the open then fails
      const during = yield* session.requestPass();
      failing = false;
      release.open();
      yield* session.ready;
      const retrying = yield* session.status;
      // #and a later request arrives while the immediate retry is active
      const later = yield* session.requestPass();
      yield* session.awaitCompletion;
      const current = yield* fs.readFileString(path.join(outputPath, "reference"), "utf8");
      // #then the queued request drives the retry, and later admission queues behind it
      expect({ during, retrying: retrying.state, later, current }).toEqual({
        during: "queued",
        retrying: "working",
        later: "queued",
        current: "Current publication",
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

test("a request made right after ready on an unchanged source starts a pass instead of queueing", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given an opened session over an unchanged source
      const { sourcePath, outputPath } = yield* workspace("sync-engine-idle-after-ready-");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(path.join(sourcePath, "document"), "Publication");
      const session = yield* openLiveSynchronization({
        sourcePath,
        outputPath,
        declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
        handle: copyDocument(sourcePath, outputPath),
      });
      // #when a request arrives as soon as the open returned
      const admission = yield* session.requestPass();
      // #then nothing was pending, so the request is the pass
      expect(admission).toBe("started");
    }).pipe(Effect.scoped),
  ));

test("closing the scope while a failed session waits releases the output lease", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a failed warm session that has released its lease and waits for a retry
      const { sourcePath, outputPath } = yield* workspace("sync-engine-stop-failed-");
      yield* fs.writeFileString(path.join(outputPath, "reference"), "Prior publication");
      const scope = yield* Effect.acquireRelease(Scope.make(), (ownedScope) => Scope.close(ownedScope, Exit.void));
      const session = yield* startLiveSynchronization({
        sourcePath,
        outputPath,
        recovery: { existing: Effect.succeed(true) },
        declare: () => Effect.succeed({ work: ["document"], publish: Effect.void }),
        handle: copyDocument(sourcePath, outputPath),
      }).pipe(Scope.provide(scope));
      yield* session.ready;
      // #when the scope closes
      yield* Scope.close(scope, Exit.void);
      const status = yield* session.status;
      const release = yield* acquireOutputTree(outputPath);
      yield* Effect.promise(release);
      const admission = yield* session.requestPass();
      // #then the session is stopped, admission is rejected and the lease is free
      expect({ state: status.state, admission }).toEqual({ state: "stopped", admission: "rejected" });
    }).pipe(Effect.scoped),
  ));
