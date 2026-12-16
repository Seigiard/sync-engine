import { test, expect } from "bun:test";
import { mkdir, mkdtemp, readFile, readdir, rm, symlink } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Array as Arr, Effect, Exit, String as Str } from "effect";
import { openSynchronization, runInitialPass } from "../src/index.ts";
import { TestFailure } from "./test-failure.ts";

const io = <A>(run: () => Promise<A>) =>
  Effect.tryPromise({ try: run, catch: (cause) => TestFailure.make({ message: String(cause) }) }).pipe(Effect.uninterruptible);

const temporaryRoot = (prefix: string) =>
  Effect.acquireRelease(
    io(() => mkdtemp(join(tmpdir(), prefix))),
    (root) => Effect.promise(() => rm(root, { recursive: true, force: true })),
  );

type BoundCleanup = (outputs: readonly string[]) => Effect.Effect<boolean, Error>;

test("regular source paths produce downstream work before final publication", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      // #given real files and a source symlink which must not enter the listing
      const root = yield* temporaryRoot("sync-engine-");
      const sourcePath = join(root, "source");
      const outputPath = join(root, "output");
      yield* io(() => mkdir(join(sourcePath, "nested"), { recursive: true }));
      yield* io(() => Bun.write(join(sourcePath, "nested", "document.txt"), "hello"));
      yield* io(() => symlink(join(sourcePath, "nested"), join(sourcePath, "alias")));

      // #when application work writes a result, cascades a dependent write, then publishes
      yield* runInitialPass({
        sourcePath,
        outputPath,
        declare: (entries) =>
          Effect.succeed({
            work: ["prepare"],
            publish: Effect.gen(function* () {
              const downstream = yield* io(() => readFile(join(outputPath, "downstream"), "utf8"));
              yield* io(() =>
                Bun.write(
                  join(outputPath, "published"),
                  `${Arr.join(
                    Arr.map(entries, (entry) => `${entry.kind}:${entry.path}`),
                    "\n",
                  )}\n${downstream}`,
                ),
              );
            }).pipe(Effect.uninterruptible),
          }),
        handle: (work) =>
          Effect.gen(function* () {
            if (work === "prepare") {
              yield* io(() => Bun.write(join(outputPath, "prepared"), "Required result"));
              return ["dependent"];
            }

            const prepared = yield* io(() => readFile(join(outputPath, "prepared"), "utf8"));
            yield* io(() => Bun.write(join(outputPath, "downstream"), `${prepared} exists`));
            return [];
          }).pipe(Effect.uninterruptible),
      });
      // #then the public artifact records only authoritative paths and completed dependencies
      const published = yield* io(() => readFile(join(outputPath, "published"), "utf8"));
      expect(published).toBe("directory:nested\nfile:nested/document.txt\nRequired result exists");
    }).pipe(Effect.scoped),
  ));

test("a killed output owner does not block a new process from publishing", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      // #given a real child process holds the public output lease
      const root = yield* temporaryRoot("sync-engine-killed-owner-");
      const sourcePath = join(root, "source");
      const outputPath = join(root, "output");
      yield* io(() => mkdir(sourcePath));
      const child = yield* Effect.acquireRelease(
        Effect.sync(() =>
          Bun.spawn([process.execPath, join(import.meta.dir, "lease-owner.ts"), outputPath], {
            stdin: "ignore",
            stdout: "pipe",
            stderr: "inherit",
          }),
        ),
        (owner) =>
          Effect.gen(function* () {
            if (owner.exitCode === null) owner.kill("SIGKILL");
            yield* Effect.promise(() => owner.exited).pipe(Effect.asVoid);
          }),
      );

      const reader = child.stdout.getReader();
      const ready = yield* io(() => reader.read());
      reader.releaseLock();
      if (Str.trim(new TextDecoder().decode(ready.value)) !== "output acquired") throw new Error("Child did not acquire output");
      // #when the owner is killed and a new initial pass uses its output tree
      child.kill("SIGKILL");
      const exit = yield* io(() => child.exited);
      yield* runInitialPass({
        sourcePath,
        outputPath,
        declare: () =>
          Effect.succeed({
            work: [],
            publish: io(() => Bun.write(join(outputPath, "published"), "Recovered publication")).pipe(Effect.asVoid),
          }),
        handle: () => Effect.succeed([]),
      });
      // #then process termination is observed and publication succeeds without wiping output
      expect({ exit, published: yield* io(() => readFile(join(outputPath, "published"), "utf8")) }).toEqual({
        exit: 137,
        published: "Recovered publication",
      });
    }).pipe(Effect.scoped),
  ));

test("a failed handler retains prior publication and releases ownership for replay", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      // #given a prior successful publication and an application that cannot prepare its work
      const root = yield* temporaryRoot("sync-engine-failure-");
      const sourcePath = join(root, "source");
      const outputPath = join(root, "output");
      yield* io(() => mkdir(sourcePath));
      yield* io(() => mkdir(outputPath));
      yield* io(() => Bun.write(join(outputPath, "published"), "Last successful result"));
      const declare = () =>
        Effect.succeed({
          work: ["prepare"],
          publish: io(() => Bun.write(join(outputPath, "published"), "Replacement")).pipe(Effect.asVoid),
        });

      // #when preparation fails, and a new initial pass retries after that failure
      const failure = yield* runInitialPass({
        sourcePath,
        outputPath,
        declare,
        handle: () => Effect.fail(TestFailure.make({ message: "Cannot prepare" })),
      }).pipe(
        Effect.as("unexpected success"),
        Effect.catch((error) => Effect.succeed(error.message)),
      );
      const retained = yield* io(() => readFile(join(outputPath, "published"), "utf8"));
      yield* runInitialPass({ sourcePath, outputPath, declare, handle: () => Effect.succeed([]) });
      // #then the failure is observable, retention precedes successful replay
      expect({ failure, retained, replay: yield* io(() => readFile(join(outputPath, "published"), "utf8")) }).toEqual({
        failure: "Cannot prepare",
        retained: "Last successful result",
        replay: "Replacement",
      });
    }).pipe(Effect.scoped),
  ));

test("a missing source fails instead of publishing an empty replacement", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      // #given published data but no readable source root
      const root = yield* temporaryRoot("sync-engine-read-");
      const outputPath = join(root, "output");
      yield* io(() => mkdir(outputPath));
      yield* io(() => Bun.write(join(outputPath, "published"), "Last successful result"));

      // #when the engine scans the absent root
      const outcome = yield* runInitialPass({
        sourcePath: join(root, "absent"),
        outputPath,
        declare: () =>
          Effect.succeed({
            work: [],
            publish: io(() => Bun.write(join(outputPath, "published"), "Empty")).pipe(Effect.asVoid),
          }),
        handle: () => Effect.succeed([]),
      }).pipe(
        Effect.as("success"),
        Effect.catchTag("ScanFailed", () => Effect.succeed("read failure")),
      );
      // #then the published representation is unchanged
      expect({ outcome, published: yield* io(() => readFile(join(outputPath, "published"), "utf8")) }).toEqual({
        outcome: "read failure",
        published: "Last successful result",
      });
    }).pipe(Effect.scoped),
  ));

test("an output inside the source is rejected before creating directories", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      // #given an output path nested under the authoritative source
      const root = yield* temporaryRoot("sync-engine-source-");
      const sourcePath = join(root, "source");
      yield* io(() => mkdir(sourcePath));

      // #when an application attempts to use that output
      const outcome = yield* runInitialPass({
        sourcePath,
        outputPath: join(sourcePath, "new", "output"),
        declare: () => Effect.succeed({ work: [], publish: Effect.void }),
        handle: () => Effect.succeed([]),
      }).pipe(
        Effect.as("success"),
        Effect.catchTag("OutputOwnershipFailed", () => Effect.succeed("invalid output")),
      );
      // #then the source tree is still empty
      expect({ outcome, sourceEntries: yield* io(() => readdir(sourcePath)) }).toEqual({ outcome: "invalid output", sourceEntries: [] });
    }).pipe(Effect.scoped),
  ));

test("handlers remove declared obsolete projections during initial and later session work", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      // #given obsolete outputs owned by one source/output session
      const root = yield* temporaryRoot("sync-engine-handler-cleanup-");
      const sourcePath = join(root, "source");
      const outputPath = join(root, "output");
      const initialOutput = join(outputPath, "obsolete-initial");
      const laterOutput = join(outputPath, "obsolete-later");
      yield* io(() => mkdir(sourcePath));
      yield* io(() => mkdir(outputPath));
      yield* io(() => Bun.write(initialOutput, "Initial obsolete result"));
      yield* io(() => Bun.write(laterOutput, "Later obsolete result"));
      const removed: { readonly work: string; readonly value: boolean }[] = [];

      // #when the same handler receives work during opening and after opening returns
      const session = yield* openSynchronization({
        sourcePath,
        outputPath,
        declare: () => Effect.succeed({ work: ["initial"], publish: Effect.void }),
        handle: (work: string, cleanup?: BoundCleanup) =>
          (cleanup?.([`obsolete-${work}`]) ?? Effect.succeed(false)).pipe(
            Effect.map((value) => {
              removed.push({ work, value });
              return [];
            }),
          ),
      });
      yield* session.submit(["later"]);
      yield* session.awaitCompletion;
      // #then the public handler capability removes exactly its declared obsolete paths in both phases
      expect({
        removed,
        initialExists: yield* io(() => Bun.file(initialOutput).exists()),
        laterExists: yield* io(() => Bun.file(laterOutput).exists()),
      }).toEqual({
        removed: [
          { work: "initial", value: true },
          { work: "later", value: true },
        ],
        initialExists: false,
        laterExists: false,
      });
    }).pipe(Effect.scoped),
  ));

test("captured cleanup rejects after successful and failed opening scopes without deleting output", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      // #given one successful and one failed partial opening that each expose a handler cleanup operation
      const root = yield* temporaryRoot("sync-engine-closed-cleanup-");
      const sourcePath = join(root, "source");
      const successfulOutputPath = join(root, "successful-output");
      const failedOutputPath = join(root, "failed-output");
      const successfulResult = join(successfulOutputPath, "obsolete");
      const failedResult = join(failedOutputPath, "obsolete");
      yield* io(() => mkdir(sourcePath));
      yield* io(() => mkdir(successfulOutputPath));
      yield* io(() => mkdir(failedOutputPath));
      yield* io(() => Bun.write(successfulResult, "Successful-scope result"));
      yield* io(() => Bun.write(failedResult, "Failed-scope result"));
      let afterSuccessfulScope: BoundCleanup | undefined;
      let afterFailedScope: BoundCleanup | undefined;

      // #when each captured operation is called only after its owning scope has closed
      yield* openSynchronization({
        sourcePath,
        outputPath: successfulOutputPath,
        declare: () => Effect.succeed({ work: ["capture"], publish: Effect.void }),
        handle: (_work: string, cleanup?: BoundCleanup) =>
          Effect.sync(() => {
            afterSuccessfulScope = cleanup;
            return [];
          }),
      }).pipe(Effect.scoped);
      const failedOpening = yield* openSynchronization({
        sourcePath,
        outputPath: failedOutputPath,
        declare: () => Effect.succeed({ work: ["capture", "fail"], publish: Effect.void }),
        handle: (work: string, cleanup?: BoundCleanup) =>
          work === "capture"
            ? Effect.sync(() => {
                afterFailedScope = cleanup;
                return [];
              })
            : Effect.fail(TestFailure.make({ message: "Opening failed after capture" })),
      }).pipe(Effect.scoped, Effect.exit);
      const successfulCall = yield* Effect.exit(afterSuccessfulScope?.(["obsolete"]) ?? Effect.succeed(false));
      const failedCall = yield* Effect.exit(afterFailedScope?.(["obsolete"]) ?? Effect.succeed(false));
      // #then owner-scope lifetime, not captured function identity, prevents later removal
      expect({
        failedOpening: Exit.isFailure(failedOpening),
        successfulCallFailed: Exit.isFailure(successfulCall),
        failedCallFailed: Exit.isFailure(failedCall),
        successfulResult: yield* io(() => readFile(successfulResult, "utf8")),
        failedResult: yield* io(() => readFile(failedResult, "utf8")),
      }).toEqual({
        failedOpening: true,
        successfulCallFailed: true,
        failedCallFailed: true,
        successfulResult: "Successful-scope result",
        failedResult: "Failed-scope result",
      });
    }).pipe(Effect.scoped),
  ));
