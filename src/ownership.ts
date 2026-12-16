import { Effect, Schema } from "effect";
import { createHash } from "node:crypto";
import { mkdir, realpath } from "node:fs/promises";
import { dirname, join, relative, resolve } from "node:path";

export class OutputOwnershipFailed extends Schema.TaggedError<OutputOwnershipFailed, { readonly brand: unique symbol }>()("OutputOwnershipFailed", {
  path: Schema.String,
  cause: Schema.Defect(),
}) {}

export interface OutputIdentity {
  readonly outputPath: string;
  readonly statePath: string;
}

/** Keeps the raw filesystem cause, so a caller can classify it before wrapping it in its own error. */
interface PathFailure {
  readonly cause: unknown;
}

const isMissing = (cause: unknown) => cause instanceof Error && "code" in cause && cause.code === "ENOENT";

/** Bookkeeping is outside application projections, keyed by canonical output identity. */
export function engineStatePath(outputPath: string, statePath?: string): Effect.Effect<string, OutputOwnershipFailed> {
  return resolveOutputIdentity(outputPath, statePath).pipe(Effect.map((identity) => identity.statePath));
}

export function resolveOutputIdentity(outputPath: string, statePath?: string): Effect.Effect<OutputIdentity, OutputOwnershipFailed> {
  const failure = ({ cause }: PathFailure) => OutputOwnershipFailed.make({ path: outputPath, cause });
  return Effect.gen(function* () {
    const canonical = yield* canonicalDestination(resolve(outputPath)).pipe(Effect.mapError(failure));
    if (statePath !== undefined) {
      const state = yield* canonicalDestination(resolve(statePath)).pipe(Effect.mapError(failure));
      if (state === canonical) return yield* failure({ cause: new Error("State area must be distinct from the output root") });
      return { outputPath: canonical, statePath: state };
    }
    const key = createHash("sha256").update(canonical).digest("hex");
    return { outputPath: canonical, statePath: join(dirname(canonical), `.sync-engine-state-${key}`) };
  }).pipe(Effect.uninterruptible);
}

/** Linux lease: persistent inode in a separate state area; EOF releases an owned child. */
export function acquireOutputTree(outputPath: string, statePath?: string): Effect.Effect<() => Promise<void>, OutputOwnershipFailed> {
  return resolveOutputIdentity(outputPath, statePath).pipe(Effect.flatMap(acquireResolvedOutputTree));
}

export function acquireResolvedOutputTree(identity: OutputIdentity): Effect.Effect<() => Promise<void>, OutputOwnershipFailed> {
  const failure = (cause: unknown) => OutputOwnershipFailed.make({ path: identity.outputPath, cause });
  const io = <A>(run: () => Promise<A>) => Effect.tryPromise({ try: run, catch: failure });
  return Effect.gen(function* () {
    yield* io(() => mkdir(identity.outputPath, { recursive: true }));
    yield* io(() => mkdir(identity.statePath, { recursive: true }));
    const holder = yield* Effect.try({
      try: () =>
        Bun.spawn(["flock", "-w", "1", "-E", "73", join(identity.statePath, "lock"), "sh", "-c", "printf 'locked\\n'; read -r _ || :"], {
          stdin: "pipe",
          stdout: "pipe",
          stderr: "ignore",
        }),
      catch: failure,
    });
    const reader = holder.stdout.getReader();
    // Closing stdin ends the holder's read, so it exits and the lock is released.
    const endHolder = () =>
      Promise.resolve()
        .then(() => holder.stdin.end())
        .then(() => holder.exited);
    let released: Promise<void> | undefined;
    const release = () =>
      (released ??= endHolder().then((exit) => {
        if (exit !== 0) throw new Error(`Output lock holder exited with ${exit}`);
      }));
    const acquired = Effect.gen(function* () {
      const ready = yield* io(() => reader.read());
      if (ready.done || new TextDecoder().decode(ready.value) !== "locked\n") {
        yield* io(() => holder.exited);
        return yield* failure(new Error(`Output is owned or lock acquisition failed (exit ${holder.exitCode})`));
      }
      return release;
    });
    return yield* acquired.pipe(
      Effect.tapError(() => io(endHolder)),
      Effect.ensuring(Effect.sync(() => reader.releaseLock())),
    );
  }).pipe(Effect.uninterruptible);
}

export function canonicalDestination(path: string): Effect.Effect<string, PathFailure> {
  return Effect.tryPromise({ try: () => realpath(path), catch: (cause): PathFailure => ({ cause }) }).pipe(
    Effect.catch((failure) => {
      const parent = dirname(path);
      if (!isMissing(failure.cause) || parent === path) return Effect.fail(failure);
      return canonicalDestination(parent).pipe(Effect.map((canonicalParent) => join(canonicalParent, relative(parent, path))));
    }),
  );
}
