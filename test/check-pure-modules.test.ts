import { expect, test } from "bun:test";
import { Effect, String as Str } from "effect";
import { cp, mkdir, mkdtemp, readFile, rm, symlink } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { TestFailure } from "./test-failure.ts";

const root = resolve(import.meta.dir, "..");
const fixtureDirectory = join(import.meta.dir, "fixtures", "pure-modules");
const pureModules = ["src/live-machine.ts", "src/source-snapshot.ts", "src/freshness-codec.ts"] as const;

type PureModule = (typeof pureModules)[number];

interface CheckResult {
  readonly exitCode: number;
  readonly stderr: string;
  readonly stdout: string;
}

const io = <A>(run: () => Promise<A>) =>
  Effect.tryPromise({ try: run, catch: (cause) => TestFailure.make({ message: String(cause) }) }).pipe(Effect.uninterruptible);

function checkFixture(module: PureModule, fixture: string): Effect.Effect<CheckResult, TestFailure> {
  return Effect.gen(function* () {
    const temporaryRoot = yield* Effect.acquireRelease(
      io(() => mkdtemp(join(tmpdir(), "sync-engine-pure-modules-"))),
      (directory) => Effect.promise(() => rm(directory, { recursive: true, force: true })),
    );
    const checkerPath = join(temporaryRoot, "scripts", "check-pure-modules.ts");
    const source = yield* io(() => readFile(join(fixtureDirectory, fixture), "utf8"));
    yield* io(() => mkdir(dirname(checkerPath), { recursive: true }));
    yield* io(() => cp(join(root, "scripts", "check-pure-modules.ts"), checkerPath));
    // The checker imports effect; the copy resolves it from the repository instead of auto-installing it.
    yield* io(() => symlink(join(root, "node_modules"), join(temporaryRoot, "node_modules")));
    for (const pureModule of pureModules) {
      const fixtureSource = pureModule === module ? source : yield* io(() => readFile(join(fixtureDirectory, "empty.ts"), "utf8"));
      yield* io(() => Bun.write(join(temporaryRoot, pureModule), fixtureSource));
    }
    const child = Bun.spawn([process.execPath, "scripts/check-pure-modules.ts"], {
      cwd: temporaryRoot,
      stdout: "pipe",
      stderr: "pipe",
    });
    const [exitCode, stdout, stderr] = yield* Effect.all(
      [io(() => child.exited), io(() => new Response(child.stdout).text()), io(() => new Response(child.stderr).text())],
      { concurrency: "unbounded" },
    );
    return { exitCode, stdout, stderr };
  }).pipe(Effect.scoped);
}

for (const module of pureModules) {
  test(`${module} rejects a multiline runtime import`, () =>
    Effect.runPromise(
      Effect.gen(function* () {
        // #given an independent multiline runtime-import source fixture in a protected module
        const result = yield* checkFixture(module, "multiline-runtime-import.ts");
        // #when the real pure-module checker runs from the repository root
        // #then it fails and names the runtime dependency in the protected module
        expect({
          exitCode: result.exitCode,
          stdout: result.stdout,
          reportsRuntimeDependency: Str.includes('pure module imports runtime dependency "node:fs/promises"')(result.stderr),
        }).toEqual({
          exitCode: 1,
          stdout: "",
          reportsRuntimeDependency: true,
        });
      }),
    ));

  test(`${module} rejects a multiline runtime re-export`, () =>
    Effect.runPromise(
      Effect.gen(function* () {
        // #given an independent multiline runtime-re-export source fixture in a protected module
        const result = yield* checkFixture(module, "multiline-runtime-export.ts");
        // #when the real pure-module checker runs from the repository root
        // #then it fails and names the runtime dependency in the protected module
        expect({
          exitCode: result.exitCode,
          stdout: result.stdout,
          reportsRuntimeDependency: Str.includes('pure module imports runtime dependency "node:fs/promises"')(result.stderr),
        }).toEqual({
          exitCode: 1,
          stdout: "",
          reportsRuntimeDependency: true,
        });
      }),
    ));
}

test("the checker preserves static import rejection", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      // #given an independent one-line runtime-import source fixture in a protected module
      const result = yield* checkFixture("src/live-machine.ts", "runtime-import.ts");
      // #when the real pure-module checker runs from the repository root
      // #then it rejects the runtime dependency
      expect({
        exitCode: result.exitCode,
        stdout: result.stdout,
        reportsRuntimeDependency: Str.includes('pure module imports runtime dependency "node:fs/promises"')(result.stderr),
      }).toEqual({
        exitCode: 1,
        stdout: "",
        reportsRuntimeDependency: true,
      });
    }),
  ));

test("the checker preserves dynamic import rejection", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      // #given an independent dynamic-import source fixture in a protected module
      const result = yield* checkFixture("src/live-machine.ts", "dynamic-import.ts");
      // #when the real pure-module checker runs from the repository root
      // #then it rejects the runtime dependency
      expect({
        exitCode: result.exitCode,
        stdout: result.stdout,
        reportsRuntimeDependency: Str.includes('pure module imports runtime dependency "node:fs/promises"')(result.stderr),
      }).toEqual({
        exitCode: 1,
        stdout: "",
        reportsRuntimeDependency: true,
      });
    }),
  ));

test("the checker preserves require rejection", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      // #given an independent require-call source fixture in a protected module
      const result = yield* checkFixture("src/live-machine.ts", "require.ts");
      // #when the real pure-module checker runs from the repository root
      // #then it rejects the runtime dependency
      expect({
        exitCode: result.exitCode,
        stdout: result.stdout,
        reportsRuntimeDependency: Str.includes('pure module imports runtime dependency "node:fs/promises"')(result.stderr),
      }).toEqual({
        exitCode: 1,
        stdout: "",
        reportsRuntimeDependency: true,
      });
    }),
  ));

test("the checker accepts a type-only import", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      // #given an independent type-only source fixture in a protected module
      const result = yield* checkFixture("src/live-machine.ts", "type-only-import.ts");
      // #when the real pure-module checker runs from the repository root
      // #then it accepts the type-only dependency
      expect(result).toEqual({
        exitCode: 0,
        stdout: "Pure module dependency check passed: src/live-machine.ts, src/source-snapshot.ts, src/freshness-codec.ts\n",
        stderr: "",
      });
    }),
  ));

test("the checker accepts an allowed pure relative import", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      // #given an independent allowed-relative-import source fixture in a protected module
      const result = yield* checkFixture("src/live-machine.ts", "allowed-pure-relative-import.fixture");
      // #when the real pure-module checker runs from the repository root
      // #then it accepts the dependency on another designated pure module
      expect(result).toEqual({
        exitCode: 0,
        stdout: "Pure module dependency check passed: src/live-machine.ts, src/source-snapshot.ts, src/freshness-codec.ts\n",
        stderr: "",
      });
    }),
  ));

test("the checker accepts a pure Effect module", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      // #given an import of effect/Array, a module of pure functions over plain data
      const result = yield* checkFixture("src/live-machine.ts", "pure-effect-module-import.ts");
      // #when the real pure-module checker runs from the repository root
      // #then it accepts the dependency
      expect(result).toEqual({
        exitCode: 0,
        stdout: "Pure module dependency check passed: src/live-machine.ts, src/source-snapshot.ts, src/freshness-codec.ts\n",
        stderr: "",
      });
    }),
  ));

test("the checker rejects the root Effect entry", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      // #given an import from the root "effect" entry, which carries the Effect runtime
      const result = yield* checkFixture("src/live-machine.ts", "root-effect-import.ts");
      // #when the real pure-module checker runs from the repository root
      // #then it rejects the runtime dependency
      expect({
        exitCode: result.exitCode,
        stdout: result.stdout,
        reportsRuntimeDependency: Str.includes('pure module imports runtime dependency "effect"')(result.stderr),
      }).toEqual({
        exitCode: 1,
        stdout: "",
        reportsRuntimeDependency: true,
      });
    }),
  ));
