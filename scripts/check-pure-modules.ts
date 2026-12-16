import { BunFileSystem, BunPath } from "@effect/platform-bun";
import { Array as Arr, Console, Effect, FileSystem, Layer, Number as Num, Option, Path, String as Str, pipe } from "effect";

const pureModules = ["src/live-machine.ts", "src/source-snapshot.ts", "src/freshness-codec.ts"] as const;
// Effect modules of pure functions over plain data. The root "effect" entry and runtime modules (Effect, Layer, Stream) stay out.
const pureEffectModules = [
  "effect/Array",
  "effect/Boolean",
  "effect/Equivalence",
  "effect/Function",
  "effect/Number",
  "effect/Option",
  "effect/Order",
  "effect/Predicate",
  "effect/Record",
  "effect/Result",
  "effect/Schema",
  "effect/String",
] as const;
const transpiler = new Bun.Transpiler({ loader: "ts" });

const modulePath = (root: string, path: Path.Path, filePath: string) => Str.replaceAll("\\", "/")(path.relative(root, filePath));

const isRelative = (specifier: string) => Str.startsWith(".")(specifier);

const checkSpecifier = (root: string, path: Path.Path, module: string, line: number, specifier: string, source: string) => {
  if (pureEffectModules.includes(specifier as (typeof pureEffectModules)[number])) return null;
  if (!isRelative(specifier)) {
    return `${module}:${line}: pure module imports runtime dependency "${specifier}"${source}`;
  }

  const target = modulePath(root, path, path.resolve(root, path.dirname(module), specifier));
  if (!pureModules.includes(target as (typeof pureModules)[number])) {
    return `${module}:${line}: pure module depends on non-pure module "${specifier}"${source}`;
  }

  return null;
};

// String.indexOf from effect takes no start position; this restores the native `indexOf(needle, from)` result.
const indexFrom = (source: string, needle: string, from: number) =>
  pipe(
    source,
    Str.slice(from),
    Str.indexOf(needle),
    Option.map((index) => index + from),
  );

const locationOf = (source: string, specifier: string, from: number) => {
  const index = pipe(
    [indexFrom(source, `"${specifier}"`, from), indexFrom(source, `'${specifier}'`, from)],
    Arr.flatMap(Option.toArray),
    Arr.sort(Num.Order),
    Arr.head,
    Option.getOrElse(() => 0),
  );
  const lineStart = pipe(source, Str.slice(0, Num.max(index, 1)), Str.lastIndexOf("\n"), Option.match({ onNone: () => 0, onSome: (newline) => newline + 1 }));
  const lineEnd = Option.getOrElse(indexFrom(source, "\n", index), () => source.length);
  return {
    index,
    line: pipe(source, Str.slice(0, index), Str.split("\n")).length,
    text: pipe(source, Str.slice(lineStart, lineEnd), Str.trim),
  };
};

const violationsIn = (root: string, path: Path.Path, module: string, source: string) => {
  const violations: string[] = [];
  let searchFrom = 0;
  for (const dependency of transpiler.scanImports(source)) {
    const location = locationOf(source, dependency.path, searchFrom);
    searchFrom = location.index + dependency.path.length;
    const violation = checkSpecifier(root, path, module, location.line, dependency.path, ` (${location.text})`);
    if (violation !== null) violations.push(violation);
  }
  return violations;
};

const program = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const root = path.resolve(import.meta.dir, "..");
  const violations = yield* Effect.forEach(
    pureModules,
    (module) => fs.readFileString(path.resolve(root, module)).pipe(Effect.map((source) => violationsIn(root, path, module, source))),
    { concurrency: 1 },
  ).pipe(Effect.map(Arr.flatten));

  if (violations.length > 0) {
    yield* Console.error("Pure module dependency check failed:");
    yield* Effect.forEach(violations, (violation) => Console.error(`- ${violation}`), { concurrency: 1, discard: true });
    return yield* Effect.sync(() => process.exit(1));
  }

  yield* Console.log(`Pure module dependency check passed: ${Arr.join(pureModules, ", ")}`);
});

await Effect.runPromise(program.pipe(Effect.provide(Layer.merge(BunFileSystem.layer, BunPath.layer))));
