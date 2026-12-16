import { test, expect } from "bun:test";
import { Array as Arr, Effect, Exit } from "effect";
import { engineStatePath, observeSourcePath, openSynchronization, readSourceDirectory, removeAssociatedOutputs, type SourceFileSystem } from "../src/index.ts";
import { inspectFile, runWithTestPlatform, testPlatform } from "./platform.ts";

const temporaryRoot = (prefix: string) =>
  Effect.gen(function* () {
    const { fs } = yield* testPlatform;
    return yield* Effect.acquireRelease(fs.makeTempDirectory({ prefix }), (root) => fs.remove(root, { recursive: true, force: true }).pipe(Effect.orDie));
  });

const sourceStat = (filePath: string) =>
  runWithTestPlatform(inspectFile(filePath)).then(({ size, mtimeMs, type }) => ({
    size,
    mtimeMs,
    isFile: () => type === "File",
    isDirectory: () => type === "Directory",
    isSymbolicLink: () => type === "SymbolicLink",
  }));

const readDirectory = (directory: string) =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs } = yield* testPlatform;
      return yield* fs.readDirectory(directory);
    }),
  );

type BoundCleanup = (outputs: readonly string[]) => Effect.Effect<boolean, Error>;

test("a child symlink exposes unsupported-path while retaining legacy observation fields", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a real source child symlink
      const root = yield* temporaryRoot("sync-engine-source-symlink-");
      const sourcePath = path.join(root, "source");
      const childPath = path.join(sourcePath, "child");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.symlink(path.join(root, "target"), childPath);

      // #when the public observer reads the unsupported child
      const failure = yield* observeSourcePath(sourcePath, "child").pipe(
        Effect.match({
          onFailure: (failure) => ({
            reason: (failure as { readonly reason?: "unsupported-path" }).reason,
            path: failure.path,
            cause: failure.cause instanceof Error ? { name: failure.cause.name, message: failure.cause.message } : failure.cause,
            message: failure.message,
          }),
          onSuccess: () => undefined,
        }),
      );
      // #then consumers receive a stable classification without losing legacy fields
      expect(failure).toEqual({
        reason: "unsupported-path",
        path: childPath,
        cause: { name: "Error", message: "Unsupported source path" },
        message: "Unsupported source path",
      });
    }).pipe(Effect.scoped),
  ));

test("an unavailable source root retains declared output", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a real output and an external root-stat read fault
      const root = yield* temporaryRoot("sync-engine-source-root-fault-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      const outputFile = path.join(outputPath, "gone", "result");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(path.join(outputPath, "gone"), { recursive: true });
      yield* fs.writeFileString(outputFile, "Previous result");
      const fault: SourceFileSystem = {
        lstat: (path) => (path === sourcePath ? Promise.reject(Object.assign(new Error("Unreadable source root"), { code: "EACCES" })) : sourceStat(path)),
        readdir: readDirectory,
      };

      // #when cleanup cannot establish source-root authority
      const cleanup = yield* Effect.exit(
        removeAssociatedOutputs(
          {
            sourcePath,
            outputPath,
            sourceRelativePath: "gone",
            outputs: ["gone"],
          },
          fault,
        ),
      );
      // #then failure leaves the declared output intact
      expect({
        failed: Exit.isFailure(cleanup),
        retained: yield* fs.exists(outputFile),
      }).toEqual({ failed: true, retained: true });
    }).pipe(Effect.scoped),
  ));

test("an incomplete parent read retains declared output", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a real source child and an external child-stat read fault
      const root = yield* temporaryRoot("sync-engine-source-parent-fault-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      const outputFile = path.join(outputPath, "folder", "book");
      const childPath = path.join(sourcePath, "folder", "book");
      yield* fs.makeDirectory(path.join(sourcePath, "folder"), { recursive: true });
      yield* fs.writeFileString(childPath, "Source book");
      yield* fs.makeDirectory(path.join(outputPath, "folder"), { recursive: true });
      yield* fs.writeFileString(outputFile, "Previous result");
      const fault: SourceFileSystem = {
        lstat: (path) => (path === childPath ? Promise.reject(Object.assign(new Error("Missing during read"), { code: "ENOENT" })) : sourceStat(path)),
        readdir: readDirectory,
      };

      // #when the parent listing contradicts the failed child stat
      const cleanup = yield* Effect.exit(
        removeAssociatedOutputs(
          {
            sourcePath,
            outputPath,
            sourceRelativePath: "folder/book",
            outputs: ["folder/book"],
          },
          fault,
        ),
      );
      // #then absence is not confirmed and cleanup preserves output
      expect({
        failed: Exit.isFailure(cleanup),
        retained: yield* fs.exists(outputFile),
      }).toEqual({ failed: true, retained: true });
    }).pipe(Effect.scoped),
  ));

test("an incomplete source observation retains results but confirmed removal permits associated cleanup", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given real trees and an external directory-read fault
      const root = yield* temporaryRoot("sync-engine-source-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      yield* fs.makeDirectory(path.join(sourcePath, "folder"), { recursive: true });
      yield* fs.makeDirectory(path.join(outputPath, "folder"), { recursive: true });
      yield* fs.writeFileString(path.join(outputPath, "folder", "result"), "Previous result");
      const fault = {
        lstat: sourceStat,
        readdir: (_path: string): Promise<string[]> => Promise.reject(Object.assign(new Error("Unreadable folder"), { code: "EACCES" })),
      };

      // #when a read fails and cleanup later receives independently confirmed absence
      const failedRead = yield* Effect.exit(readSourceDirectory(sourcePath, "folder", fault));
      const stale = yield* removeAssociatedOutputs({ sourcePath, outputPath, sourceRelativePath: "folder", outputs: ["folder"] });
      const retained = yield* fs.readFileString(path.join(outputPath, "folder", "result"), "utf8");
      yield* fs.remove(path.join(sourcePath, "folder"), { recursive: true });
      const uncertain = yield* Effect.exit(removeAssociatedOutputs({ sourcePath, outputPath, sourceRelativePath: "folder", outputs: ["folder"] }, fault));
      const stillRetained = yield* fs.readFileString(path.join(outputPath, "folder", "result"), "utf8");
      const absent = yield* observeSourcePath(sourcePath, "folder");
      const removed = yield* removeAssociatedOutputs({ sourcePath, outputPath, sourceRelativePath: "folder", outputs: ["folder"] });
      // #then only a successful observation authorizes deletion
      expect({
        failedRead: Exit.isFailure(failedRead),
        stale,
        retained,
        uncertain: Exit.isFailure(uncertain),
        stillRetained,
        absent: absent.state,
        removed,
        exists: yield* fs.exists(path.join(outputPath, "folder", "result")),
      }).toEqual({
        failedRead: true,
        stale: false,
        retained: "Previous result",
        uncertain: true,
        stillRetained: "Previous result",
        absent: "absent",
        removed: true,
        exists: false,
      });
    }).pipe(Effect.scoped),
  ));

test("a regular file ancestor confirms descendant absence for associated cleanup", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given output for a source descendant whose parent path is now a regular file
      const root = yield* temporaryRoot("sync-engine-source-file-ancestor-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(path.join(outputPath, "folder"), { recursive: true });
      yield* fs.writeFileString(path.join(sourcePath, "folder"), "not a directory");
      yield* fs.writeFileString(path.join(outputPath, "folder", "book"), "Previous result");

      // #when cleanup observes folder/book through the regular-file ancestor folder
      const observation = yield* observeSourcePath(sourcePath, "folder/book");
      const removed = yield* removeAssociatedOutputs({ sourcePath, outputPath, sourceRelativePath: "folder/book", outputs: ["folder/book"] });
      // #then the descendant is confirmed absent and stale output can be removed
      const awaitedValue951 = yield* fs.exists(path.join(outputPath, "folder", "book"));
      expect({ state: observation.state, removed, exists: awaitedValue951 }).toEqual({
        state: "absent",
        removed: true,
        exists: false,
      });
    }).pipe(Effect.scoped),
  ));

test("cleanup rejects traversal, root removal and symlink ancestors without touching unrelated data", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given user data outside the dedicated output and an alias from inside it
      const root = yield* temporaryRoot("sync-engine-confinement-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(outputPath);
      yield* fs.makeDirectory(path.join(root, "user"));
      yield* fs.writeFileString(path.join(root, "user", "keep"), "User data");
      yield* fs.writeFileString(path.join(outputPath, "keep"), "Unrelated output");
      yield* fs.symlink(path.join(root, "user"), path.join(outputPath, "alias"));

      // #when the public cleanup API receives unsafe application projections
      const failures = [];
      for (const outputs of [["../user"], [""], ["alias/keep"], [path.join(root, "user")]]) {
        const cleanup = yield* Effect.exit(removeAssociatedOutputs({ sourcePath, outputPath, sourceRelativePath: "gone", outputs }));
        failures.push(Exit.isFailure(cleanup) ? Arr.map(cleanup.cause.reasons, (reason) => (reason._tag === "Fail" ? reason.error._tag : reason._tag)) : []);
      }
      const missingRoot = yield* Effect.exit(
        removeAssociatedOutputs({ sourcePath: path.join(root, "missing"), outputPath, sourceRelativePath: "gone", outputs: ["keep"] }),
      );
      // #then neither incomplete authority nor unsafe declarations remove useful files
      expect({
        failures,
        missingRoot: Exit.isFailure(missingRoot),
        user: yield* fs.readFileString(path.join(root, "user", "keep"), "utf8"),
        unrelated: yield* fs.readFileString(path.join(outputPath, "keep"), "utf8"),
      }).toEqual({
        failures: [["OutputCleanupFailed"], ["OutputCleanupFailed"], ["OutputCleanupFailed"], ["OutputCleanupFailed"]],
        missingRoot: true,
        user: "User data",
        unrelated: "Unrelated output",
      });
    }).pipe(Effect.scoped),
  ));

test("a supported source directory can project to the old lease filename", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a legal source directory name that used to collide with bookkeeping
      const root = yield* temporaryRoot("sync-engine-bookkeeping-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      yield* fs.makeDirectory(path.join(sourcePath, ".sync-engine.lock"), { recursive: true });

      // #when the public engine retains output ownership during domain publication
      yield* openSynchronization({
        sourcePath,
        outputPath,
        declare: () => Effect.succeed({ work: [".sync-engine.lock"], publish: Effect.void }),
        handle: (relativePath: string) =>
          Effect.gen(function* () {
            yield* fs.makeDirectory(path.join(outputPath, relativePath));
            yield* fs.writeFileString(path.join(outputPath, relativePath, "result"), "Projected result");
            return [];
          }).pipe(Effect.uninterruptible),
      }).pipe(Effect.scoped);
      // #then application output and engine bookkeeping have distinct locations
      const awaitedValue967 = yield* fs.readFileString(path.join(outputPath, ".sync-engine.lock", "result"), "utf8");
      expect(awaitedValue967).toBe("Projected result");
    }).pipe(Effect.scoped),
  ));

test("explicit in-output bookkeeping shares canonical aliases and is excluded from associated cleanup", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a dedicated state area and an alias to the same real output
      const root = yield* temporaryRoot("sync-engine-explicit-state-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      const alias = path.join(root, "alias");
      const statePath = path.join(outputPath, ".sync-engine");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(statePath, { recursive: true });
      yield* fs.symlink(outputPath, alias);
      yield* fs.writeFileString(path.join(statePath, "saved"), "Persistent engine state");

      // #when an alias selects the state and cleanup attempts to remove its namespace
      const canonical = yield* engineStatePath(alias, path.join(alias, ".sync-engine"));
      const cleanup = yield* Effect.exit(removeAssociatedOutputs({ sourcePath, outputPath, statePath, sourceRelativePath: "gone", outputs: [".sync-engine"] }));
      // #then configuration preserves canonical identity and protects the state itself
      const awaitedValue1021 = yield* fs.readFileString(path.join(statePath, "saved"), "utf8");
      expect({ canonical, rejected: Exit.isFailure(cleanup), saved: awaitedValue1021 }).toEqual({
        canonical: statePath,
        rejected: true,
        saved: "Persistent engine state",
      });
    }).pipe(Effect.scoped),
  ));

test("session-bound cleanup validates every projection before removing any declared output", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a session-owned output tree with one safe projection and several unsafe declarations
      const root = yield* temporaryRoot("sync-engine-bound-cleanup-");
      const sourcePath = path.join(root, "source");
      const outputPath = path.join(root, "output");
      const statePath = path.join(outputPath, ".sync-engine");
      const safeFile = path.join(outputPath, "safe", "result");
      const outsideFile = path.join(root, "outside", "result");
      yield* fs.makeDirectory(sourcePath);
      yield* fs.makeDirectory(path.join(outputPath, "safe"), { recursive: true });
      yield* fs.makeDirectory(path.join(root, "outside"), { recursive: true });
      yield* fs.makeDirectory(statePath);
      yield* fs.writeFileString(safeFile, "Safe projection");
      yield* fs.writeFileString(outsideFile, "Outside output");
      yield* fs.writeFileString(path.join(statePath, "saved"), "Engine state");
      yield* fs.symlink(path.join(root, "outside"), path.join(outputPath, "alias"));
      const declarations = [
        ["safe", "../outside"],
        ["safe", ""],
        ["safe", path.join(root, "outside")],
        ["safe", "alias/result"],
        ["safe", ".sync-engine"],
      ] as const;
      const rejected: boolean[] = [];

      // #when a handler requests bound cleanup for each unsafe complete declaration
      yield* openSynchronization({
        sourcePath,
        outputPath,
        statePath,
        declare: () => Effect.succeed({ work: ["cleanup"], publish: Effect.void }),
        handle: (_work: string, cleanup?: BoundCleanup) =>
          Effect.forEach(declarations, (outputs) => (cleanup?.(outputs) ?? Effect.succeed(false)).pipe(Effect.exit), { concurrency: 1 }).pipe(
            Effect.map((exits) => {
              rejected.push(...Arr.map(exits, Exit.isFailure));
              return [];
            }),
          ),
      }).pipe(Effect.scoped);
      // #then each rejection preserves every previously declared projection and protected tree
      expect({
        rejected,
        safe: yield* fs.readFileString(safeFile, "utf8"),
        outside: yield* fs.readFileString(outsideFile, "utf8"),
        state: yield* fs.readFileString(path.join(statePath, "saved"), "utf8"),
      }).toEqual({
        rejected: [true, true, true, true, true],
        safe: "Safe projection",
        outside: "Outside output",
        state: "Engine state",
      });
    }).pipe(Effect.scoped),
  ));

test("a default state area overlapping the source root is rejected before source writes", () =>
  runWithTestPlatform(
    Effect.gen(function* () {
      const { fs, path } = yield* testPlatform;
      // #given a legal source-root name that happens to equal the default external state area
      const root = yield* temporaryRoot("sync-engine-state-source-");
      const outputPath = path.join(root, "output");
      yield* fs.makeDirectory(outputPath);
      const sourcePath = yield* engineStatePath(outputPath);
      yield* fs.makeDirectory(sourcePath);
      yield* fs.writeFileString(path.join(sourcePath, "source.txt"), "Original source");

      // #when a public engine session tries to use that overlapping state layout
      const exit = yield* Effect.exit(
        openSynchronization({
          sourcePath,
          outputPath,
          declare: () => Effect.succeed({ work: [], publish: Effect.void }),
          handle: (_work: string) => Effect.succeed([]),
        }).pipe(Effect.scoped),
      );
      // #then source authority remains read-only, including before a scan begins
      const awaitedValue879 = yield* fs.readDirectory(sourcePath);
      const awaitedValue913 = yield* fs.readFileString(path.join(sourcePath, "source.txt"), "utf8");
      expect({ rejected: Exit.isFailure(exit), sourceNames: awaitedValue879, bytes: awaitedValue913 }).toEqual({
        rejected: true,
        sourceNames: ["source.txt"],
        bytes: "Original source",
      });
    }).pipe(Effect.scoped),
  ));
