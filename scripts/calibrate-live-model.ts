/**
 * Calibrates test/live-machine.test.ts. Each named mutation of src/live-machine.ts must turn the model test red and
 * name its expected invariant; the unmutated reducer must stay green. A mutation that stays green is a defect in the
 * model, not in the reducer.
 *
 * Usage: bun scripts/calibrate-live-model.ts [--depth 10] [--only M1,M7] [--parallel 3] [--no-baseline] [--dry-run]
 * `--dry-run` only checks that every selected mutation anchor matches the reducer exactly once.
 */
import { BunFileSystem, BunPath } from "@effect/platform-bun";
import { Array as Arr, Config, ConfigProvider, Console, Effect, FileSystem, Layer, Option, Path, PlatformError, String as Str, pipe } from "effect";

interface Mutation {
  readonly id: string;
  readonly name: string;
  readonly expect: string;
  readonly search: string;
  readonly replace: string;
}

const passingClaimed = `      }
      return { state: { ...state, phase: { ...phase, due: "arrived" }, owed }, commands: retarget, admission: "queued" };
    case "opening":`;

const mutations: readonly Mutation[] = [
  {
    id: "M1",
    name: "combine overwrites the held payload (round 8)",
    expect: "P1",
    search: `    force: left.force || right.force,
    paths: [...new Set([...left.paths, ...right.paths])],`,
    replace: `    force: right.kind === null ? left.force : right.force,
    paths: right.kind === null ? left.paths : right.paths,`,
  },
  {
    id: "M2",
    name: "a retry after an arrival drops the held payload (round 9)",
    expect: "P1",
    search: `state: { ...closed, phase: { tag: "opening", attempt, freshness: "pending", due: "carried" }, ids: { ...state.ids, attempt } },`,
    replace: `state: { ...closed, phase: { tag: "opening", attempt, freshness: "pending", due: "carried" }, owed: empty, ids: { ...state.ids, attempt } },`,
  },
  {
    id: "M3",
    name: "a request while closing is not an arrival (round 7)",
    expect: "G1",
    search: `    case "opening":
    case "closing":
      return { state: { ...state, phase: { ...phase, due: "arrived" }, owed }, commands: retarget, admission: "queued" };`,
    replace: `    case "closing":
      return { state: { ...state, owed }, commands: retarget, admission: "queued" };
    case "opening":
      return { state: { ...state, phase: { ...phase, due: "arrived" }, owed }, commands: retarget, admission: "queued" };`,
  },
  {
    id: "M4",
    name: "a closed attempt reopens whenever payload is held (round 5)",
    expect: "H1",
    search: `  if (phase.due === "arrived") {
    const attempt = state.ids.attempt + 1;`,
    replace: `  if (phase.due === "arrived" || state.owed.kind !== null) {
    const attempt = state.ids.attempt + 1;`,
  },
  {
    id: "M5",
    name: "stop settles an already settled generation",
    expect: "C1",
    search: `  if (busy) commands.push({ tag: "settleCompletion", gen: state.ids.gen, exit: { tag: "interrupt" } });`,
    replace: `  commands.push({ tag: "settleCompletion", gen: state.ids.gen, exit: { tag: "interrupt" } });`,
  },
  {
    id: "M6",
    name: "a failed attempt waits without settling completion",
    expect: "C2",
    search: `    commands: [...readyCommands(state), { tag: "settleCompletion", gen: state.ids.gen, exit: { tag: "failure", cause } }],`,
    replace: `    commands: [...readyCommands(state)],`,
  },
  {
    id: "M7",
    name: "the opening applies only payload that arrived during it (old slot)",
    expect: "F1",
    search: `const commands: Command<C>[] = Payload.invalidates(state.owed)`,
    replace: `const commands: Command<C>[] = phase.due === "arrived" && Payload.invalidates(state.owed)`,
  },
  {
    id: "M8",
    name: "a stopped session admits requests (round 6)",
    expect: "A1",
    search: `if (state.tag === "stopped") return unchanged(state, event.tag === "request" ? "rejected" : null);`,
    replace: `if (state.tag === "stopped") return unchanged(state, event.tag === "request" ? "queued" : null);`,
  },
  {
    id: "M9",
    name: "a fatal failure fails ready before the lease is released",
    expect: "R1",
    search: `return { state: { ...rest, tag: "halting", attempt, cause, failure: cause }, commands: [command], admission: null };`,
    replace: `return { state: { ...rest, tag: "halting", attempt, cause, failure: cause }, commands: state.ready === "pending" ? [command, { tag: "settleReady", exit: { tag: "failure", cause } }] : [command], admission: null };`,
  },
  {
    id: "M10",
    name: "a request during a claimed pass is not scheduled",
    expect: "G1",
    search: passingClaimed,
    replace: `      }
      return { state: { ...state, owed }, commands: retarget, admission: "queued" };
    case "opening":`,
  },
  {
    id: "M11",
    name: "ticks while busy count as arrivals (round 9)",
    expect: "H1",
    search: `return phase.tag === "running" || phase.tag === "waiting"`,
    replace: `return phase.tag !== "passing"`,
  },
  {
    id: "M12",
    name: "a request during a claimed pass starts a second pass",
    expect: "L1",
    search: passingClaimed,
    replace: `      }
      { const next = startPass(state, phase.attempt, owed); return { state: next.state, commands: [...retarget, next.command], admission: "queued" }; }
    case "opening":`,
  },
  {
    id: "M13",
    name: "a successful open keeps the last failure",
    expect: "S2",
    search: `const opened: Live<C> = { ...state, failure: null, ready: "settled" };`,
    replace: `const opened: Live<C> = { ...state, ready: "settled" };`,
  },
  {
    id: "M14",
    name: "publication does not make output usable (round 6)",
    expect: "V1",
    search: `{ ...state, phase: { ...phase, freshness: "ready" }, availability: state.availability ?? "minimum-publication" }`,
    replace: `{ ...state, phase: { ...phase, freshness: "ready" } }`,
  },
  {
    id: "M15",
    name: "the closing attempt stays an invalidation target (round 9 window)",
    expect: "F2",
    search: `return phase.tag === "passing" || phase.tag === "running" ? phase.attempt : null;`,
    replace: `return phase.tag === "passing" || phase.tag === "running" || phase.tag === "closing" ? phase.attempt : null;`,
  },
  {
    id: "M16",
    name: "a pass that failed after its commit owes its payload again (round 10)",
    expect: "P2",
    search: `const owed = event.discharged ? state.owed : Payload.combine(phase.payload, state.owed);`,
    replace: `const owed = Payload.combine(phase.payload, state.owed);`,
  },
  {
    id: "M17",
    name: "a closing attempt shows a carried trigger as scheduled (round 10)",
    expect: "W1",
    search: `followUp: owed(phase.due === "arrived"), work: { attempt: phase.attempt, fallback: "failed" } };`,
    replace: `followUp: owed(phase.due !== "none"), work: { attempt: phase.attempt, fallback: "failed" } };`,
  },
  {
    id: "M18",
    name: "a request during an opening makes output usable (round 10)",
    expect: "V1",
    search: `    case "opening":
    case "closing":
      return { state: { ...state, phase: { ...phase, due: "arrived" }, owed }, commands: retarget, admission: "queued" };`,
    replace: `    case "opening":
    case "closing":
      return { state: { ...state, phase: { ...phase, due: "arrived" }, owed, availability: state.availability ?? "minimum-publication" }, commands: retarget, admission: "queued" };`,
  },
  {
    id: "M19",
    name: "a failed close drops its cause (round 10)",
    expect: "S2",
    search: `const cause = event.cause ?? phase.cause;`,
    replace: `const cause = phase.cause;`,
  },
  {
    id: "M20",
    name: "a fatal failed close drops its cause (round 12)",
    expect: "S2",
    search: `const cause = event.cause ?? state.cause;`,
    replace: `const cause = state.cause;`,
  },
  {
    id: "M21",
    name: "a recoverable failed close settles completion with the old cause (round 12)",
    expect: "S2",
    search: `commands: [...readyCommands(state), { tag: "settleCompletion", gen: state.ids.gen, exit: { tag: "failure", cause } }],`,
    replace: `commands: [...readyCommands(state), { tag: "settleCompletion", gen: state.ids.gen, exit: { tag: "failure", cause: phase.cause } }],`,
  },
  {
    id: "M22",
    name: "a fatal failed close settles ready and completion with the old cause (round 12)",
    expect: "S2",
    search: `const failure: Settlement<C> = { tag: "failure", cause };`,
    replace: `const failure: Settlement<C> = { tag: "failure", cause: state.cause };`,
  },
  {
    id: "M23",
    name: "init starts an attempt other than the one it opens (round 12)",
    expect: "L1",
    search: `commands: [{ tag: "startAttempt", attempt: 1 }],`,
    replace: `commands: [{ tag: "startAttempt", attempt: 2 }],`,
  },
];

const argument = (name: string) => {
  const index = process.argv.indexOf(name);
  return index === -1 ? undefined : process.argv[index + 1];
};
const fail = (message: string) => Console.error(message).pipe(Effect.andThen(Effect.sync(() => process.exit(2))));
const requirePositiveInteger = (flag: string, text: string): Effect.Effect<void> =>
  /^[1-9]\d*$/.test(text) ? Effect.void : fail(`${flag} must be a positive integer, got ${text}`);
const machinePath = "src/live-machine.ts";
const anchorMatches = (source: string, mutation: Mutation) => Str.split(source, mutation.search).length - 1;
const fsIO = <A>(effect: Effect.Effect<A, PlatformError.PlatformError>) => effect.pipe(Effect.orDie);

interface Outcome {
  readonly id: string;
  readonly name: string;
  readonly expect: string;
  readonly red: boolean;
  readonly named: readonly string[];
  readonly seconds: number;
  readonly ok: boolean;
  readonly tail: string;
}

function writeMutation(workspace: string, mutation: Mutation) {
  return Effect.gen(function* () {
    const [fs, path] = yield* Effect.all([FileSystem.FileSystem, Path.Path], { concurrency: 1 });
    const root = path.resolve(import.meta.dir, "..");
    const source = yield* fsIO(fs.readFileString(path.join(root, machinePath)));
    const matches = anchorMatches(source, mutation);
    if (matches !== 1) return yield* Effect.die(new Error(`${mutation.id}: anchor matched ${matches} times`));
    yield* fsIO(fs.writeFileString(path.join(workspace, machinePath), Str.replace(mutation.search, mutation.replace)(source)));
  });
}

function run(mutation: Mutation | null, depth: string): Effect.Effect<Outcome, never, FileSystem.FileSystem | Path.Path> {
  return Effect.gen(function* () {
    const [fs, path] = yield* Effect.all([FileSystem.FileSystem, Path.Path], { concurrency: 1 });
    const root = path.resolve(import.meta.dir, "..");
    const workspace = yield* Effect.acquireRelease(fsIO(fs.makeTempDirectory({ prefix: "live-model-calibration-" })), (directory) =>
      fsIO(fs.remove(directory, { recursive: true, force: true })),
    );
    yield* fsIO(fs.makeDirectory(path.join(workspace, "test")));
    yield* fsIO(fs.copy(path.join(root, "src"), path.join(workspace, "src")));
    yield* fsIO(fs.copy(path.join(root, "test/live-machine.test.ts"), path.join(workspace, "test/live-machine.test.ts")));
    yield* fsIO(fs.copy(path.join(root, "package.json"), path.join(workspace, "package.json")));
    yield* fsIO(fs.symlink(path.join(root, "node_modules"), path.join(workspace, "node_modules")));
    if (mutation !== null) yield* writeMutation(workspace, mutation);
    const startedAt = performance.now();
    const child = Bun.spawn(["bun", "test", "test/live-machine.test.ts"], {
      cwd: workspace,
      env: { ...process.env, LIVE_MODEL_DEPTH: depth },
      stdout: "pipe",
      stderr: "pipe",
    });
    const [stdout, stderr, code] = yield* Effect.all(
      [Effect.promise(() => new Response(child.stdout).text()), Effect.promise(() => new Response(child.stderr).text()), Effect.promise(() => child.exited)],
      { concurrency: "unbounded" },
    );
    const seconds = Number(((performance.now() - startedAt) / 1000).toFixed(1));
    const output = stdout + stderr;
    const named = pipe(
      Arr.fromIterable(Str.matchAll(/\[([A-Z]\d)\]/g)(output)),
      Arr.map((match) => match[1]!),
      Arr.dedupe,
      Arr.sort(Str.Order),
    );
    const red = code !== 0;
    const tail = pipe(output, Str.trim, Str.split("\n"), Arr.takeRight(25), Arr.join("\n"));
    if (mutation === null) return { id: "baseline", name: "unmutated reducer", expect: "-", red, named, seconds, ok: !red, tail };
    return { id: mutation.id, name: mutation.name, expect: mutation.expect, red, named, seconds, ok: red && named.includes(mutation.expect), tail };
  }).pipe(Effect.scoped);
}

const readOptions = Effect.gen(function* () {
  const depthVariable = yield* Config.option(Config.String("LIVE_MODEL_DEPTH"));
  const depth = argument("--depth") ?? Option.getOrElse(depthVariable, () => "10");
  yield* requirePositiveInteger("--depth", depth);
  const parallelText = argument("--parallel") ?? "3";
  yield* requirePositiveInteger("--parallel", parallelText);
  const only = Option.map(Option.fromUndefinedOr(argument("--only")), Str.split(","));
  const known = new Set(["none", ...Arr.map(mutations, (mutation) => mutation.id)]);
  const unknown = Arr.filter(
    Option.getOrElse(only, () => []),
    (id) => !known.has(id),
  );
  if (unknown.length > 0) return yield* fail(`unknown --only ids: ${Arr.join(unknown, ", ")}; known: ${Arr.join(Arr.fromIterable(known), ", ")}`);
  return { depth, parallel: Number(parallelText), only };
});

const checkAnchors = (selected: readonly Mutation[]) =>
  Effect.gen(function* () {
    const [fs, path] = yield* Effect.all([FileSystem.FileSystem, Path.Path], { concurrency: 1 });
    const root = path.resolve(import.meta.dir, "..");
    const source = yield* fsIO(fs.readFileString(path.join(root, machinePath)));
    const broken = pipe(
      selected,
      Arr.filter((mutation) => anchorMatches(source, mutation) !== 1),
      Arr.map((mutation) => mutation.id),
    );
    if (broken.length > 0) return yield* fail(`anchors that do not match the reducer exactly once: ${Arr.join(broken, ", ")}`);
    if (process.argv.includes("--dry-run")) {
      const selectedIds = Arr.map(selected, (mutation) => mutation.id);
      yield* Console.log(`anchors ok: ${Arr.join(selectedIds, ", ")}`);
      return yield* Effect.sync(() => process.exit(0));
    }
  });

const progressLine = (outcome: Outcome) =>
  `${outcome.id}\t${outcome.red ? "RED" : "GREEN"}\texpected ${outcome.expect}\tnamed ${Arr.join(outcome.named, ",") || "-"}\t${outcome.seconds}s\t${outcome.ok ? "ok" : "NOT CALIBRATED"}\t${outcome.name}`;

const tableRow = (outcome: Outcome) =>
  `| ${outcome.id} ${outcome.name} | ${outcome.red ? "RED" : "GREEN"} | ${outcome.expect} | ${Arr.join(outcome.named, ", ") || "-"} | ${outcome.seconds} | ${outcome.ok ? "yes" : "NO"} |`;

const runQueue = (queue: (Mutation | null)[], depth: string, parallel: number) =>
  Effect.gen(function* () {
    const outcomes: Outcome[] = [];
    const worker = Effect.gen(function* () {
      for (let next = queue.shift(); next !== undefined; next = queue.shift()) {
        const mutation = next;
        const outcome = yield* run(mutation, depth);
        outcomes.push(outcome);
        if (!outcome.ok) yield* Console.log(`--- ${outcome.id} output tail\n${outcome.tail}\n---`);
        yield* Console.log(progressLine(outcome));
      }
    });
    yield* Effect.all(Arr.replicate(worker, parallel), { concurrency: "unbounded", discard: true });
    return outcomes;
  });

const order = (id: string) => (id === "baseline" ? 0 : Number(Str.slice(1)(id)));

const report = (outcomes: Outcome[], expected: number, depth: string) =>
  Effect.gen(function* () {
    outcomes.sort((left, right) => order(left.id) - order(right.id));
    yield* Console.log(`\n| Mutation | Result | Expected | Named | Seconds | Calibrated |\n| --- | --- | --- | --- | --- | --- |`);
    yield* Effect.forEach(outcomes, (outcome) => Console.log(tableRow(outcome)), { concurrency: 1, discard: true });
    yield* Console.log(`\ndepth ${depth}`);
    if (outcomes.length !== expected) return yield* fail(`ran ${outcomes.length} of ${expected} selected cases`);
    if (Arr.some(outcomes, (outcome) => !outcome.ok)) return yield* Effect.sync(() => process.exit(1));
  });

const program = Effect.gen(function* () {
  const { depth, parallel, only } = yield* readOptions;
  const selected = Arr.filter(mutations, (mutation) => Option.match(only, { onNone: () => true, onSome: (ids) => ids.includes(mutation.id) }));
  yield* checkAnchors(selected);
  const baseline = process.argv.includes("--no-baseline") ? [] : [null];
  const queue: (Mutation | null)[] = [...baseline, ...selected];
  const expected = queue.length;
  if (expected === 0) return yield* fail("nothing selected to run");
  const outcomes = yield* runQueue(queue, depth, parallel);
  yield* report(outcomes, expected, depth);
});

// An empty LIVE_MODEL_DEPTH stays a value rather than a missing one, so the --depth check rejects it.
await Effect.runPromise(
  program.pipe(
    Effect.provideService(ConfigProvider.ConfigProvider, ConfigProvider.fromEnv({ preserveEmptyStrings: true })),
    Effect.provide(Layer.merge(BunFileSystem.layer, BunPath.layer)),
  ),
);
