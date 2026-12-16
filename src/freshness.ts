import { createHash } from "node:crypto";
import { lstat, mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { isAbsolute, join, normalize } from "node:path";
import { Array as Arr, Effect, Function, Schema, Semaphore, String as Str } from "effect";
import {
  decodeFreshnessRecords,
  decodeResultIdentity,
  encodeFreshnessRecords,
  encodeResultIdentity,
  encodeSourceStamp,
  type FreshnessSourceSnapshot,
} from "./freshness-codec.ts";
import type { WorkOptions } from "./work.ts";
import { isPathWithin } from "./paths.ts";
import type { OutputCleanup } from "./source.ts";

export interface ResultDescriptor {
  readonly sourcePaths: readonly string[];
  readonly resultKind: string;
  readonly processingVersion: string;
  readonly outputPaths: readonly string[];
}

export interface FreshnessOptions<W> {
  readonly describe: (work: W) => ResultDescriptor | undefined;
  /** Metadata is cheaper; content additionally reads and hashes regular files. */
  readonly check?: "metadata" | "content";
}

export interface WorkInput {
  readonly changedPaths?: readonly string[];
  readonly force?: boolean;
}

export class FreshnessFailed extends Schema.TaggedError<FreshnessFailed, { readonly brand: unique symbol }>()("FreshnessFailed", {
  cause: Schema.Defect(),
}) {}

const failure = (cause: unknown) => FreshnessFailed.make({ cause });
const io = <A>(run: () => Promise<A>) => Effect.tryPromise({ try: run, catch: failure });
const attempt = <A>(run: () => A) => Effect.try({ try: run, catch: failure });
const isMissing = (cause: unknown) => cause instanceof Error && "code" in cause && cause.code === "ENOENT";
const isAbsentPath = (cause: unknown) => cause instanceof Error && "code" in cause && (cause.code === "ENOENT" || cause.code === "ENOTDIR");
/** Runs a filesystem read; an absent path succeeds with `undefined` instead of failing. */
const unlessAbsent = <A>(run: () => Promise<A>, absent: (cause: unknown) => boolean) =>
  io(run).pipe(
    Effect.catchIf(
      (failed) => absent(failed.cause),
      () => Effect.undefined,
    ),
  );

function checkedPath(root: string, path: string) {
  const normalized = normalize(path);
  if (isAbsolute(path) || !isPathWithin(root, join(root, normalized))) throw new Error(`Expected a tree-relative path: ${path}`);
  return join(root, path);
}

type OpenFreshnessOptions<W, E, R> = WorkOptions<W, E, R> & {
  readonly sourcePath: string;
  readonly outputPath: string;
  readonly freshness?: FreshnessOptions<W>;
};

interface OpenFreshnessHandle<W, E, R> {
  readonly beginBatch: Effect.Effect<void>;
  readonly invalidateWork: (work: readonly W[]) => Effect.Effect<void, FreshnessFailed>;
  readonly invalidate: (input?: WorkInput) => Effect.Effect<void, FreshnessFailed>;
  readonly handle: (work: W, cleanup?: OutputCleanup) => Effect.Effect<readonly W[], E | FreshnessFailed, R>;
  readonly commit: Effect.Effect<void, FreshnessFailed>;
}

type OpenFreshnessEffect<W, E, R> = Effect.Effect<OpenFreshnessHandle<W, E, R>, FreshnessFailed>;

function openFreshnessEffect<W, E, R>(options: OpenFreshnessOptions<W, E, R>, statePath: string): OpenFreshnessEffect<W, E, R> {
  return Effect.gen(function* () {
    const records = new Map<string, string>();
    const candidates = new Map<string, { descriptor: ResultDescriptor; stamp: string; revision: number }>();
    const revisions = new Map<string, number>();
    let failed = false;
    const path = join(statePath, "freshness.json");

    if (options.freshness !== undefined)
      yield* Effect.gen(function* () {
        yield* io(() => mkdir(statePath, { recursive: true }));
        const text = yield* unlessAbsent(() => readFile(path, "utf8"), isMissing);
        if (text === undefined) return;
        for (const [key, value] of yield* attempt(() => decodeFreshnessRecords(text))) {
          records.set(key, value);
        }
      }).pipe(Effect.uninterruptible);

    const writeRecords = Effect.gen(function* () {
      const text = yield* attempt(() => encodeFreshnessRecords(records));
      yield* io(() => writeFile(`${path}.tmp`, text));
      yield* io(() => rename(`${path}.tmp`, path));
    });
    // Saves run one at a time. The semaphore does not serve waiters in arrival order, so each save encodes the
    // records when it holds the permit: a later save can never be overwritten by an older snapshot.
    const saving = yield* Semaphore.make(1);
    const save = options.freshness === undefined ? Effect.void : Semaphore.withPermit(saving, writeRecords).pipe(Effect.uninterruptible);
    const identity = (descriptor: ResultDescriptor) => encodeResultIdentity(descriptor);
    const invalidateKey = (key: string) => {
      records.delete(key);
      candidates.delete(key);
      revisions.set(key, (revisions.get(key) ?? 0) + 1);
    };
    const snapshot = (source: string): Effect.Effect<FreshnessSourceSnapshot, FreshnessFailed> =>
      Effect.gen(function* () {
        const absolute = yield* attempt(() => checkedPath(options.sourcePath, source));
        // A vanished source differs from a prior present source. If a handler confirms absence successfully,
        // the absent stamp can be retained until the source returns.
        const info = yield* unlessAbsent(() => lstat(absolute), isAbsentPath);
        if (info === undefined) return { path: source, size: null, mtimeMs: null, digest: null };
        if (!info.isFile() && !info.isDirectory()) return yield* failure(new Error(`Unsupported freshness source: ${source}`));
        const content = options.freshness?.check === "content" && info.isFile() ? yield* io(() => readFile(absolute)) : undefined;
        const digest = content === undefined ? null : createHash("sha256").update(content).digest("hex");
        return { path: source, size: info.size, mtimeMs: info.mtimeMs, digest };
      });
    const stamp = (descriptor: ResultDescriptor): Effect.Effect<string, FreshnessFailed> =>
      Effect.gen(function* () {
        const sources = yield* Effect.forEach(descriptor.sourcePaths, snapshot, { concurrency: 1 });
        return yield* attempt(() =>
          encodeSourceStamp({
            processingVersion: descriptor.processingVersion,
            check: options.freshness?.check ?? "metadata",
            sources,
          }),
        );
      }).pipe(Effect.uninterruptible);
    const outputsExist = (descriptor: ResultDescriptor): Effect.Effect<boolean, FreshnessFailed> =>
      Effect.gen(function* () {
        for (const output of descriptor.outputPaths) {
          const absolute = yield* attempt(() => checkedPath(options.outputPath, output));
          if ((yield* unlessAbsent(() => lstat(absolute), isAbsentPath)) === undefined) return false;
        }
        return true;
      }).pipe(Effect.uninterruptible);

    const handleAndInvalidateDownstream = (work: W, cleanup?: OutputCleanup): Effect.Effect<readonly W[], E | FreshnessFailed, R> =>
      Effect.gen(function* () {
        const downstream = yield* options.handle(work, cleanup);
        // A returned dependency must run even when its own source stamp is unchanged.
        let invalidatedDownstream = false;
        for (const item of downstream) {
          const dependent = options.freshness?.describe(item);
          if (dependent !== undefined) {
            invalidateKey(identity(dependent));
            invalidatedDownstream = true;
          }
        }
        if (invalidatedDownstream) yield* save;
        return downstream;
      });
    /** Keeps the result as a commit candidate only if its sources, outputs and revision held still while it ran. */
    const retainIfUnchanged = (descriptor: ResultDescriptor, key: string, before: string, revision: number): Effect.Effect<void, FreshnessFailed> =>
      Effect.gen(function* () {
        const after = yield* stamp(descriptor);
        const present = yield* outputsExist(descriptor);
        if (revision === revisions.get(key) && before === after && present) candidates.set(key, { descriptor, stamp: before, revision });
      });
    const isHinted = (input: WorkInput, sources: readonly string[]) =>
      input.changedPaths !== undefined &&
      Arr.some(input.changedPaths, (hint) => Arr.some(sources, (source) => source === hint || Str.startsWith(`${hint}/`)(source)));

    return {
      beginBatch: Effect.sync(() => {
        failed = false;
        candidates.clear();
      }),
      invalidateWork: (work: readonly W[]) =>
        Effect.gen(function* () {
          for (const item of work) {
            const descriptor = yield* attempt(() => options.freshness?.describe(item));
            if (descriptor !== undefined) invalidateKey(identity(descriptor));
          }
          yield* save;
        }).pipe(Effect.uninterruptible),
      invalidate: (input: WorkInput = {}) =>
        Effect.gen(function* () {
          for (const key of new Set([...records.keys(), ...candidates.keys(), ...revisions.keys()])) {
            const { sourcePaths: sources } = yield* attempt(() => decodeResultIdentity(key));
            if (input.force === true || isHinted(input, sources)) invalidateKey(key);
          }
          yield* save;
        }).pipe(Effect.uninterruptible),
      handle: (work: W, cleanup?: OutputCleanup): Effect.Effect<readonly W[], E | FreshnessFailed, R> =>
        Effect.gen(function* () {
          const descriptor = options.freshness?.describe(work);
          if (descriptor === undefined) return yield* handleAndInvalidateDownstream(work, cleanup);
          const key = identity(descriptor);
          const before = yield* stamp(descriptor);
          if (records.get(key) === before && (yield* outputsExist(descriptor))) return [];
          invalidateKey(key);
          yield* save;
          const revision = revisions.get(key)!;
          const downstream = yield* handleAndInvalidateDownstream(work, cleanup);
          yield* retainIfUnchanged(descriptor, key, before, revision);
          return downstream;
        }).pipe(
          Effect.onExit((exit) =>
            Effect.sync(() => {
              if (exit._tag === "Failure") failed = true;
            }),
          ),
        ),
      commit: Effect.gen(function* () {
        if (failed) {
          candidates.clear();
          failed = false;
          return;
        }
        for (const [key, candidate] of Arr.fromIterable(candidates)) {
          const current = yield* stamp(candidate.descriptor);
          const present = yield* outputsExist(candidate.descriptor);
          // Admission can invalidate a result while these filesystem reads are pending.
          if (candidate.revision === revisions.get(key) && candidate.stamp === current && present) records.set(key, candidate.stamp);
          if (candidates.get(key) === candidate) candidates.delete(key);
        }
        yield* save;
      }).pipe(Effect.uninterruptible),
    };
  });
}

/**
 * Compose under the output lease with `openFreshness(options, statePath)` or `openFreshness(statePath)(options)`.
 * Persistence describes completed work, never the queue.
 */
export const openFreshness: {
  (statePath: string): <W, E, R>(options: OpenFreshnessOptions<W, E, R>) => OpenFreshnessEffect<W, E, R>;
  <W, E, R>(options: OpenFreshnessOptions<W, E, R>, statePath: string): OpenFreshnessEffect<W, E, R>;
} = Function.dual(2, openFreshnessEffect);
