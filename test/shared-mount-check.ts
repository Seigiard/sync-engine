import { strict as assert } from "node:assert";
import { Array as Arr, Clock, Config, Console, Effect, Path, Schema, String as Str } from "effect";

import { TestFailure } from "./test-failure.ts";

// Host runner; the public API and filesystem operations execute in separate Linux containers.
const project = Effect.runSync(Config.String("COMPOSE_PROJECT_NAME").pipe(Config.withDefault("opds49-52")));
const identity = `${project}-lease-${process.pid}`;
const image = `${project}-engine-test`;

const io = <A>(run: () => Promise<A>) =>
  Effect.tryPromise({ try: run, catch: (cause) => TestFailure.make({ message: String(cause) }) }).pipe(Effect.uninterruptible);

function command(args: string[]) {
  const child = Bun.spawn(args, { stdout: "pipe", stderr: "pipe" });
  return Effect.all([io(() => child.exited), io(() => new Response(child.stdout).text()), io(() => new Response(child.stderr).text())], {
    concurrency: "unbounded",
  }).pipe(Effect.map(([code, stdout, stderr]) => ({ code, stdout: Str.trim(stdout), stderr: Str.trim(stderr) })));
}

function successful(args: string[]) {
  return Effect.gen(function* () {
    const result = yield* command(args);
    yield* Effect.sync(() => assert.equal(result.code, 0, `${Arr.join(args, " ")}\n${result.stderr}`));
    return result.stdout;
  });
}

const Snapshot = Schema.Struct({ state: Schema.String, inode: Schema.Finite, saved: Schema.String });

const imports = `import { Console, Effect, Exit, FileSystem, Option } from "effect"; import { BunFileSystem } from "@effect/platform-bun"; import { acquireOutputTree, engineStatePath } from "/app/src/index.ts";`;
const holder = `${imports}
await Effect.runPromise(Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const release = yield* acquireOutputTree("/derived", "/derived/.sync-engine");
  yield* fs.writeFileString("/derived/.sync-engine/saved", "Persistent engine state");
  yield* Console.log("LEASE_HELD");
  while (!(yield* fs.exists("/derived/release"))) yield* Effect.sleep("50 millis");
  yield* Effect.promise(release);
  yield* Console.log("LEASE_RELEASED");
}).pipe(Effect.provide(BunFileSystem.layer)));`;

const main = Effect.gen(function* () {
  const path = yield* Path.Path;
  const source = path.resolve(import.meta.dir, "../src");
  const mounts = ["--mount", `type=volume,src=${identity},dst=/derived`, "--mount", `type=bind,src=${source},dst=/app/src,readonly`];
  // #given one volume and an actual Linux owner whose stdin retains the flock child
  yield* successful(["docker", "volume", "create", identity]);
  yield* successful(["docker", "run", "-d", "--name", identity, "--label", `com.docker.compose.project=${project}`, ...mounts, image, "bun", "-e", holder]);
  const deadline = (yield* Clock.currentTimeMillis) + 10_000;
  while (true) {
    const logs = yield* successful(["docker", "logs", identity]);
    if (Str.includes("LEASE_HELD")(logs)) break;
    const running = yield* successful(["docker", "inspect", "--format", "{{.State.Running}}", identity]);
    yield* Effect.sync(() => assert.equal(running, "true", logs));
    const currentTime = yield* Clock.currentTimeMillis;
    yield* Effect.sync(() => assert.ok(currentTime < deadline, "Owner did not reach its acquisition handshake in 10 seconds"));
    yield* Effect.sleep("100 millis");
  }
  yield* Console.log("shared-mount: first container owns the configured DATA state area");

  // #when a second container mounts that volume under an alias and tries to acquire ownership
  const contender = yield* command([
    "docker",
    "run",
    "--rm",
    ...mounts,
    image,
    "bun",
    "-e",
    `${imports}
await Effect.runPromise(Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  yield* fs.symlink("/derived", "/alias");
  const state = yield* engineStatePath("/alias", "/alias/.sync-engine");
  const inode = Option.getOrThrow((yield* fs.stat(state + "/lock")).ino);
  const exit = yield* Effect.exit(acquireOutputTree("/alias", "/alias/.sync-engine"));
  if (Exit.isSuccess(exit)) {
    yield* Effect.promise(exit.value);
    yield* Effect.sync(() => process.exit(2));
  }
  const saved = yield* fs.readFileString(state + "/saved");
  yield* Console.log(JSON.stringify({ state, inode, saved }));
  yield* Effect.sync(() => process.exit(73));
}).pipe(Effect.provide(BunFileSystem.layer)));`,
  ]);
  yield* Effect.sync(() => assert.equal(contender.code, 73, contender.stderr));
  const before = yield* io(() => Schema.decodePromise(Schema.fromJsonString(Snapshot))(contender.stdout));
  yield* Effect.sync(() =>
    assert.deepEqual({ state: before.state, saved: before.saved }, { state: "/derived/.sync-engine", saved: "Persistent engine state" }),
  );
  yield* Console.log("shared-mount: alias contender was refused");

  yield* successful([
    "docker",
    "exec",
    identity,
    "bun",
    "-e",
    `import { Effect, FileSystem } from "effect"; import { BunFileSystem } from "@effect/platform-bun"; await Effect.runPromise(Effect.gen(function* () { const fs = yield* FileSystem.FileSystem; yield* fs.writeFileString("/derived/release", "release") }).pipe(Effect.provide(BunFileSystem.layer)))`,
  ]);
  const exited = yield* successful(["docker", "wait", identity]);
  yield* Effect.sync(() => assert.equal(exited, "0"));
  const after = yield* successful([
    "docker",
    "run",
    "--rm",
    ...mounts,
    image,
    "bun",
    "-e",
    `${imports}
await Effect.runPromise(Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  yield* fs.symlink("/derived", "/alias");
  const release = yield* acquireOutputTree("/alias", "/alias/.sync-engine");
  const state = yield* engineStatePath("/alias", "/alias/.sync-engine");
  const inode = Option.getOrThrow((yield* fs.stat(state + "/lock")).ino);
  const saved = yield* fs.readFileString(state + "/saved");
  yield* Console.log(JSON.stringify({ state, inode, saved }));
  yield* Effect.promise(release);
}).pipe(Effect.provide(BunFileSystem.layer)));`,
  ]);
  // #then a recreated container acquires the same inode and retains state bytes on that mount
  const decodedAfter = yield* io(() => Schema.decodePromise(Schema.fromJsonString(Schema.Unknown))(after));
  yield* Effect.sync(() => assert.deepEqual(decodedAfter, before));
  yield* Console.log("shared-mount: recreated container acquired the same inode and retained state; PASS");
});

const cleanup = Effect.gen(function* () {
  yield* command([
    "docker",
    "exec",
    identity,
    "bun",
    "-e",
    `import { Effect, FileSystem } from "effect"; import { BunFileSystem } from "@effect/platform-bun"; await Effect.runPromise(Effect.gen(function* () { const fs = yield* FileSystem.FileSystem; yield* fs.writeFileString("/derived/release", "release") }).pipe(Effect.provide(BunFileSystem.layer)))`,
  ]);
  yield* command(["docker", "stop", "-t", "10", identity]);
  yield* command(["docker", "rm", identity]);
  yield* successful(["docker", "volume", "rm", identity]);
});

await Effect.runPromise(main.pipe(Effect.ensuring(cleanup.pipe(Effect.orDie)), Effect.provide(Path.layer)));
