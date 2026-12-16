import { test, expect } from "bun:test";
import { lstat, mkdir, mkdtemp, readFile, readdir, rm, symlink } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Effect, Exit } from "effect";
import { engineStatePath, observeSourcePath, openSynchronization, readSourceDirectory, removeAssociatedOutputs, type SourceFileSystem } from "../src/index.ts";
import { TestFailure } from "./test-failure.ts";

type BoundCleanup = (outputs: readonly string[]) => Effect.Effect<boolean, Error>;

test("a child symlink exposes unsupported-path while retaining legacy observation fields", async () => {
  // #given a real source child symlink
  const root = await mkdtemp(join(tmpdir(), "sync-engine-source-symlink-"));
  const sourcePath = join(root, "source");
  const childPath = join(sourcePath, "child");
  await mkdir(sourcePath);
  await symlink(join(root, "target"), childPath);
  try {
    // #when the public observer reads the unsupported child
    const failure = await Effect.runPromise(
      observeSourcePath(sourcePath, "child").pipe(
        Effect.match({
          onFailure: (failure) => ({
            reason: (failure as { readonly reason?: "unsupported-path" }).reason,
            path: failure.path,
            cause: failure.cause instanceof Error ? { name: failure.cause.name, message: failure.cause.message } : failure.cause,
            message: failure.message,
          }),
          onSuccess: () => undefined,
        }),
      ),
    );
    // #then consumers receive a stable classification without losing legacy fields
    expect(failure).toEqual({
      reason: "unsupported-path",
      path: childPath,
      cause: { name: "Error", message: "Unsupported source path" },
      message: "Unsupported source path",
    });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("an unavailable source root retains declared output", async () => {
  // #given a real output and an external root-stat read fault
  const root = await mkdtemp(join(tmpdir(), "sync-engine-source-root-fault-"));
  const sourcePath = join(root, "source");
  const outputPath = join(root, "output");
  const outputFile = join(outputPath, "gone", "result");
  await mkdir(sourcePath);
  await mkdir(join(outputPath, "gone"), { recursive: true });
  await Bun.write(outputFile, "Previous result");
  const fault: SourceFileSystem = {
    lstat: async (path) => {
      if (path === sourcePath) throw Object.assign(new Error("Unreadable source root"), { code: "EACCES" });
      return lstat(path);
    },
    readdir,
  };
  try {
    // #when cleanup cannot establish source-root authority
    const cleanup = await Effect.runPromiseExit(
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
      retained: await Bun.file(outputFile).exists(),
    }).toEqual({ failed: true, retained: true });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("an incomplete parent read retains declared output", async () => {
  // #given a real source child and an external child-stat read fault
  const root = await mkdtemp(join(tmpdir(), "sync-engine-source-parent-fault-"));
  const sourcePath = join(root, "source");
  const outputPath = join(root, "output");
  const outputFile = join(outputPath, "folder", "book");
  const childPath = join(sourcePath, "folder", "book");
  await mkdir(join(sourcePath, "folder"), { recursive: true });
  await Bun.write(childPath, "Source book");
  await mkdir(join(outputPath, "folder"), { recursive: true });
  await Bun.write(outputFile, "Previous result");
  const fault: SourceFileSystem = {
    lstat: async (path) => {
      if (path === childPath) throw Object.assign(new Error("Missing during read"), { code: "ENOENT" });
      return lstat(path);
    },
    readdir,
  };
  try {
    // #when the parent listing contradicts the failed child stat
    const cleanup = await Effect.runPromiseExit(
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
      retained: await Bun.file(outputFile).exists(),
    }).toEqual({ failed: true, retained: true });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("an incomplete source observation retains results but confirmed removal permits associated cleanup", async () => {
  // #given real trees and an external directory-read fault
  const root = await mkdtemp(join(tmpdir(), "sync-engine-source-"));
  const sourcePath = join(root, "source");
  const outputPath = join(root, "output");
  await mkdir(join(sourcePath, "folder"), { recursive: true });
  await mkdir(join(outputPath, "folder"), { recursive: true });
  await Bun.write(join(outputPath, "folder", "result"), "Previous result");
  const fault = {
    lstat,
    readdir: async (_path: string): Promise<string[]> => {
      throw Object.assign(new Error("Unreadable folder"), { code: "EACCES" });
    },
  };
  try {
    // #when a read fails and cleanup later receives independently confirmed absence
    const failedRead = await Effect.runPromiseExit(readSourceDirectory(sourcePath, "folder", fault));
    const stale = await Effect.runPromise(removeAssociatedOutputs({ sourcePath, outputPath, sourceRelativePath: "folder", outputs: ["folder"] }));
    const retained = await readFile(join(outputPath, "folder", "result"), "utf8");
    await rm(join(sourcePath, "folder"), { recursive: true });
    const uncertain = await Effect.runPromiseExit(
      removeAssociatedOutputs({ sourcePath, outputPath, sourceRelativePath: "folder", outputs: ["folder"] }, fault),
    );
    const stillRetained = await readFile(join(outputPath, "folder", "result"), "utf8");
    const absent = await Effect.runPromise(observeSourcePath(sourcePath, "folder"));
    const removed = await Effect.runPromise(removeAssociatedOutputs({ sourcePath, outputPath, sourceRelativePath: "folder", outputs: ["folder"] }));
    // #then only a successful observation authorizes deletion
    expect({
      failedRead: Exit.isFailure(failedRead),
      stale,
      retained,
      uncertain: Exit.isFailure(uncertain),
      stillRetained,
      absent: absent.state,
      removed,
      exists: await Bun.file(join(outputPath, "folder", "result")).exists(),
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
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("a regular file ancestor confirms descendant absence for associated cleanup", async () => {
  // #given output for a source descendant whose parent path is now a regular file
  const root = await mkdtemp(join(tmpdir(), "sync-engine-source-file-ancestor-"));
  const sourcePath = join(root, "source");
  const outputPath = join(root, "output");
  await mkdir(sourcePath);
  await mkdir(join(outputPath, "folder"), { recursive: true });
  await Bun.write(join(sourcePath, "folder"), "not a directory");
  await Bun.write(join(outputPath, "folder", "book"), "Previous result");
  try {
    // #when cleanup observes folder/book through the regular-file ancestor folder
    const observation = await Effect.runPromise(observeSourcePath(sourcePath, "folder/book"));
    const removed = await Effect.runPromise(removeAssociatedOutputs({ sourcePath, outputPath, sourceRelativePath: "folder/book", outputs: ["folder/book"] }));
    // #then the descendant is confirmed absent and stale output can be removed
    expect({ state: observation.state, removed, exists: await Bun.file(join(outputPath, "folder", "book")).exists() }).toEqual({
      state: "absent",
      removed: true,
      exists: false,
    });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("cleanup rejects traversal, root removal and symlink ancestors without touching unrelated data", async () => {
  // #given user data outside the dedicated output and an alias from inside it
  const root = await mkdtemp(join(tmpdir(), "sync-engine-confinement-"));
  const sourcePath = join(root, "source");
  const outputPath = join(root, "output");
  await mkdir(sourcePath);
  await mkdir(outputPath);
  await mkdir(join(root, "user"));
  await Bun.write(join(root, "user", "keep"), "User data");
  await Bun.write(join(outputPath, "keep"), "Unrelated output");
  await symlink(join(root, "user"), join(outputPath, "alias"));
  try {
    // #when the public cleanup API receives unsafe application projections
    const failures = [];
    for (const outputs of [["../user"], [""], ["alias/keep"], [join(root, "user")]]) {
      const cleanup = await Effect.runPromiseExit(removeAssociatedOutputs({ sourcePath, outputPath, sourceRelativePath: "gone", outputs }));
      failures.push(Exit.isFailure(cleanup) ? cleanup.cause.reasons.map((reason) => (reason._tag === "Fail" ? reason.error._tag : reason._tag)) : []);
    }
    const missingRoot = await Effect.runPromiseExit(
      removeAssociatedOutputs({ sourcePath: join(root, "missing"), outputPath, sourceRelativePath: "gone", outputs: ["keep"] }),
    );
    // #then neither incomplete authority nor unsafe declarations remove useful files
    expect({
      failures,
      missingRoot: Exit.isFailure(missingRoot),
      user: await readFile(join(root, "user", "keep"), "utf8"),
      unrelated: await readFile(join(outputPath, "keep"), "utf8"),
    }).toEqual({
      failures: [["OutputCleanupFailed"], ["OutputCleanupFailed"], ["OutputCleanupFailed"], ["OutputCleanupFailed"]],
      missingRoot: true,
      user: "User data",
      unrelated: "Unrelated output",
    });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("a supported source directory can project to the old lease filename", async () => {
  // #given a legal source directory name that used to collide with bookkeeping
  const root = await mkdtemp(join(tmpdir(), "sync-engine-bookkeeping-"));
  const sourcePath = join(root, "source");
  const outputPath = join(root, "output");
  await mkdir(join(sourcePath, ".sync-engine.lock"), { recursive: true });
  try {
    // #when the public engine retains output ownership during domain publication
    await Effect.runPromise(
      Effect.scoped(
        openSynchronization({
          sourcePath,
          outputPath,
          declare: () => Effect.succeed({ work: [".sync-engine.lock"], publish: Effect.void }),
          handle: (path: string) =>
            Effect.tryPromise({
              try: async () => {
                await mkdir(join(outputPath, path));
                await Bun.write(join(outputPath, path, "result"), "Projected result");
                return [];
              },
              catch: (cause) => new TestFailure({ message: String(cause) }),
            }).pipe(Effect.uninterruptible),
        }),
      ),
    );
    // #then application output and engine bookkeeping have distinct locations
    expect(await readFile(join(outputPath, ".sync-engine.lock", "result"), "utf8")).toBe("Projected result");
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("explicit in-output bookkeeping shares canonical aliases and is excluded from associated cleanup", async () => {
  // #given a dedicated state area and an alias to the same real output
  const root = await mkdtemp(join(tmpdir(), "sync-engine-explicit-state-"));
  const sourcePath = join(root, "source");
  const outputPath = join(root, "output");
  const alias = join(root, "alias");
  const statePath = join(outputPath, ".sync-engine");
  await mkdir(sourcePath);
  await mkdir(statePath, { recursive: true });
  await symlink(outputPath, alias);
  await Bun.write(join(statePath, "saved"), "Persistent engine state");
  try {
    // #when an alias selects the state and cleanup attempts to remove its namespace
    const canonical = await Effect.runPromise(engineStatePath(alias, join(alias, ".sync-engine")));
    const cleanup = await Effect.runPromiseExit(
      removeAssociatedOutputs({ sourcePath, outputPath, statePath, sourceRelativePath: "gone", outputs: [".sync-engine"] }),
    );
    // #then configuration preserves canonical identity and protects the state itself
    expect({ canonical, rejected: Exit.isFailure(cleanup), saved: await readFile(join(statePath, "saved"), "utf8") }).toEqual({
      canonical: statePath,
      rejected: true,
      saved: "Persistent engine state",
    });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("session-bound cleanup validates every projection before removing any declared output", async () => {
  // #given a session-owned output tree with one safe projection and several unsafe declarations
  const root = await mkdtemp(join(tmpdir(), "sync-engine-bound-cleanup-"));
  const sourcePath = join(root, "source");
  const outputPath = join(root, "output");
  const statePath = join(outputPath, ".sync-engine");
  const safeFile = join(outputPath, "safe", "result");
  const outsideFile = join(root, "outside", "result");
  await mkdir(sourcePath);
  await mkdir(join(outputPath, "safe"), { recursive: true });
  await mkdir(join(root, "outside"), { recursive: true });
  await mkdir(statePath);
  await Bun.write(safeFile, "Safe projection");
  await Bun.write(outsideFile, "Outside output");
  await Bun.write(join(statePath, "saved"), "Engine state");
  await symlink(join(root, "outside"), join(outputPath, "alias"));
  const declarations = [
    ["safe", "../outside"],
    ["safe", ""],
    ["safe", join(root, "outside")],
    ["safe", "alias/result"],
    ["safe", ".sync-engine"],
  ] as const;
  const rejected: boolean[] = [];
  try {
    // #when a handler requests bound cleanup for each unsafe complete declaration
    await Effect.runPromise(
      Effect.scoped(
        openSynchronization({
          sourcePath,
          outputPath,
          statePath,
          declare: () => Effect.succeed({ work: ["cleanup"], publish: Effect.void }),
          handle: (_work: string, cleanup?: BoundCleanup) =>
            Effect.forEach(declarations, (outputs) => (cleanup?.(outputs) ?? Effect.succeed(false)).pipe(Effect.exit)).pipe(
              Effect.map((exits) => {
                rejected.push(...exits.map(Exit.isFailure));
                return [];
              }),
            ),
        }),
      ),
    );
    // #then each rejection preserves every previously declared projection and protected tree
    expect({
      rejected,
      safe: await readFile(safeFile, "utf8"),
      outside: await readFile(outsideFile, "utf8"),
      state: await readFile(join(statePath, "saved"), "utf8"),
    }).toEqual({
      rejected: [true, true, true, true, true],
      safe: "Safe projection",
      outside: "Outside output",
      state: "Engine state",
    });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("a default state area overlapping the source root is rejected before source writes", async () => {
  // #given a legal source-root name that happens to equal the default external state area
  const root = await mkdtemp(join(tmpdir(), "sync-engine-state-source-"));
  const outputPath = join(root, "output");
  await mkdir(outputPath);
  const sourcePath = await Effect.runPromise(engineStatePath(outputPath));
  await mkdir(sourcePath);
  await Bun.write(join(sourcePath, "source.txt"), "Original source");
  try {
    // #when a public engine session tries to use that overlapping state layout
    const exit = await Effect.runPromiseExit(
      Effect.scoped(
        openSynchronization({
          sourcePath,
          outputPath,
          declare: () => Effect.succeed({ work: [], publish: Effect.void }),
          handle: (_work: string) => Effect.succeed([]),
        }),
      ),
    );
    // #then source authority remains read-only, including before a scan begins
    expect({ rejected: Exit.isFailure(exit), sourceNames: await readdir(sourcePath), bytes: await readFile(join(sourcePath, "source.txt"), "utf8") }).toEqual({
      rejected: true,
      sourceNames: ["source.txt"],
      bytes: "Original source",
    });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
