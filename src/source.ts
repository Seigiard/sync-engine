import { Array as Arr, Effect, Result, Schema, String as Str } from "effect";
import { lstat, readdir, realpath, rm } from "node:fs/promises";
import { dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import type { SourceEntry } from "./source-snapshot.ts";
import { canonicalDestination } from "./ownership.ts";
import { isPathWithin, pathsOverlap } from "./paths.ts";

interface SourceStat {
  readonly size: number;
  readonly mtimeMs: number;
  readonly isFile: () => boolean;
  readonly isDirectory: () => boolean;
  readonly isSymbolicLink: () => boolean;
}

/** Injectable external filesystem boundary. Production uses native read-only operations. */
export interface SourceFileSystem {
  readonly lstat: (path: string) => Promise<SourceStat>;
  readonly readdir: (path: string) => Promise<string[]>;
}

export const nativeSourceFileSystem: SourceFileSystem = { lstat, readdir };

export type SourceObservation = { readonly state: "present"; readonly entry: SourceEntry } | { readonly state: "absent" };

export class SourceObservationFailed extends Schema.TaggedError<SourceObservationFailed, { readonly brand: unique symbol }>()("SourceObservationFailed", {
  path: Schema.String,
  cause: Schema.Defect(),
  message: Schema.String,
  reason: Schema.optionalKey(Schema.Literal("unsupported-path")),
}) {}

export class OutputCleanupFailed extends Schema.TaggedError<OutputCleanupFailed, { readonly brand: unique symbol }>()("OutputCleanupFailed", {
  path: Schema.String,
  cause: Schema.Defect(),
  message: Schema.String,
}) {}

export type OutputCleanup = (outputs: readonly string[]) => Effect.Effect<boolean, OutputCleanupFailed>;

/** Path components below a root, without the empty ones. */
const components = (path: string) => Arr.filter(Str.split(path, sep), Str.isNonEmpty);

function confinedPath(root: string, path: string, allowRoot = false): string {
  if (isAbsolute(path) || Arr.contains(Str.split(path, sep), "..")) throw new Error("Expected a confined relative path");
  const absolute = resolve(root, path);
  const rootPath = resolve(root);
  if ((!allowRoot && absolute === rootPath) || !isPathWithin(rootPath, absolute)) throw new Error("Path leaves its owned tree");
  return absolute;
}

const isMissing = (cause: unknown) => cause instanceof Error && "code" in cause && cause.code === "ENOENT";
const message = (cause: unknown) => (cause instanceof Error ? String(cause.message) : String(cause));
const observationFailure = (path: string, cause: unknown) => SourceObservationFailed.make({ path, cause, message: message(cause) });

function removeOutputPaths(outputPath: string, statePath: string | undefined, outputs: readonly string[]): Effect.Effect<boolean, OutputCleanupFailed> {
  const failure = (cause: unknown) => OutputCleanupFailed.make({ path: outputPath, cause, message: message(cause) });
  const io = <A>(run: () => Promise<A>) => Effect.tryPromise({ try: run, catch: failure });
  /** Checks every existing ancestor, not just lexical containment. Never traverses an alias. */
  const validatedOutputPath = (root: string, state: string | undefined, output: string) =>
    Effect.gen(function* () {
      const path = yield* Effect.try({ try: () => confinedPath(root, output), catch: failure });
      if (state !== undefined && pathsOverlap(path, state)) return yield* failure(new Error("Cleanup overlaps engine state"));
      let current = root;
      for (const component of components(relative(root, dirname(path)))) {
        current = join(current, component);
        const ancestor = current;
        const looked = yield* Effect.result(io(() => lstat(ancestor)));
        if (Result.isFailure(looked)) {
          if (!isMissing(looked.failure.cause)) return yield* looked.failure;
          break;
        }
        if (looked.success.isSymbolicLink() || !looked.success.isDirectory()) return yield* failure(new Error("Output ancestor is not an owned directory"));
      }
      return path;
    });
  return Effect.gen(function* () {
    const root = yield* io(() => realpath(outputPath));
    const state = statePath === undefined ? undefined : yield* canonicalDestination(resolve(statePath)).pipe(Effect.mapError(({ cause }) => failure(cause)));
    // Validate the whole declaration before removing any output.
    const paths = yield* Effect.forEach(outputs, (output) => validatedOutputPath(root, state, output), { concurrency: 1 });
    yield* Effect.forEach(paths, (path) => io(() => rm(path, { recursive: true, force: true })), { concurrency: 1, discard: true });
    return true;
  }).pipe(Effect.uninterruptible);
}

export function removeBoundOutputs(outputPath: string, statePath: string, outputs: readonly string[]): Effect.Effect<boolean, OutputCleanupFailed> {
  return removeOutputPaths(outputPath, statePath, outputs);
}

/** Confirm ancestors and root authority; a missing/unreadable root never means mass deletion. */
export function observeSourcePath(
  sourcePath: string,
  path: string,
  fs: SourceFileSystem = nativeSourceFileSystem,
): Effect.Effect<SourceObservation, SourceObservationFailed> {
  const failure = (cause: unknown) => observationFailure(join(sourcePath, path), cause);
  const io = <A>(run: () => Promise<A>) => Effect.tryPromise({ try: run, catch: failure });
  const absent: SourceObservation = { state: "absent" };
  return Effect.gen(function* () {
    const target = yield* Effect.try({ try: () => confinedPath(sourcePath, path, true), catch: failure });
    const root = resolve(sourcePath);
    const rootInfo = yield* io(() => fs.lstat(root));
    if (!rootInfo.isDirectory() || rootInfo.isSymbolicLink()) return yield* failure(new Error("Source root must be a directory"));
    const confirmRoot = Effect.gen(function* () {
      const confirmedRoot = yield* io(() => fs.lstat(root));
      if (!confirmedRoot.isDirectory() || confirmedRoot.isSymbolicLink()) return yield* failure(new Error("Source root is unavailable"));
    });
    let current = root;
    let info = rootInfo;
    for (const component of components(relative(root, target))) {
      const parent = current;
      current = join(current, component);
      const child = current;
      const looked = yield* Effect.result(io(() => fs.lstat(child)));
      if (Result.isFailure(looked)) {
        if (!isMissing(looked.failure.cause)) return yield* looked.failure;
        // A failed/incomplete directory read is not proof of removal.
        if ((yield* io(() => fs.readdir(parent))).includes(component)) return yield* looked.failure;
        yield* confirmRoot;
        return absent;
      }
      info = looked.success;
      if (info.isSymbolicLink() || (!info.isFile() && !info.isDirectory())) {
        const cause = new Error("Unsupported source path");
        return yield* SourceObservationFailed.make({ path: join(sourcePath, path), cause, message: message(cause), reason: "unsupported-path" });
      }
      if (current !== target && info.isFile()) {
        yield* confirmRoot;
        return absent;
      }
    }
    const present: SourceObservation = {
      state: "present",
      entry: { path: relative(root, target), kind: info.isDirectory() ? "directory" : "file", size: info.size, mtimeMs: info.mtimeMs },
    };
    return present;
  }).pipe(Effect.uninterruptible);
}

/** Read errors stay failures, including ENOENT after a prior successful observation. */
export function readSourceDirectory(
  sourcePath: string,
  path: string,
  fs: SourceFileSystem = nativeSourceFileSystem,
): Effect.Effect<readonly string[], SourceObservationFailed> {
  return observeSourcePath(sourcePath, path, fs).pipe(
    Effect.flatMap((observation) => {
      if (observation.state === "absent" || observation.entry.kind !== "directory")
        return Effect.fail(observationFailure(join(sourcePath, path), "Not an observable source directory"));
      return Effect.tryPromise({
        try: () => fs.readdir(join(sourcePath, path)),
        catch: (cause) => observationFailure(join(sourcePath, path), cause),
      }).pipe(Effect.uninterruptible);
    }),
  );
}

export interface AssociatedOutputs {
  readonly sourcePath: string;
  readonly outputPath: string;
  readonly statePath?: string;
  readonly sourceRelativePath: string;
  /** Application-owned projection, relative to the dedicated derived-data area. */
  readonly outputs: readonly string[];
}

/** Stale hints do nothing. Validate the whole declaration before removing any output. */
export function removeAssociatedOutputs(
  options: AssociatedOutputs,
  fs: SourceFileSystem = nativeSourceFileSystem,
): Effect.Effect<boolean, SourceObservationFailed | OutputCleanupFailed> {
  return Effect.gen(function* () {
    const observation = yield* observeSourcePath(options.sourcePath, options.sourceRelativePath, fs);
    if (observation.state === "present") return false;
    return yield* removeOutputPaths(options.outputPath, options.statePath, options.outputs);
  });
}
