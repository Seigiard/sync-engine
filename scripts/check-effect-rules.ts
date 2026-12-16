import { Array as Arr, Console, Effect, Option, Record, Schema, String as Str } from "effect";

// tsconfig.json lists every @effect/language-service rule by name, because a rule left unlisted runs at its default
// severity, often "off". An @effect/tsgo upgrade that adds a rule fails here until the rule is listed. A rule whose
// description starts with "Deprecated:" stays out of the list: its replacement rules cover it.

const root = new URL("..", import.meta.url);

const RuleSchema = Schema.Struct({
  definitions: Schema.Struct({
    effectLanguageServicePluginDiagnosticSeverityDefinition: Schema.Struct({
      properties: Schema.Record(Schema.String, Schema.Struct({ description: Schema.String })),
    }),
  }),
});

const TsconfigSchema = Schema.Struct({
  compilerOptions: Schema.Struct({
    plugins: Schema.Array(
      Schema.Struct({
        name: Schema.String,
        diagnosticSeverity: Schema.optional(Schema.Record(Schema.String, Schema.String)),
      }),
    ),
  }),
});

class RuleCheckFailed extends Schema.TaggedError<RuleCheckFailed, { readonly brand: unique symbol }>()("RuleCheckFailed", {
  message: Schema.String,
}) {}

const readText = (path: string) =>
  Effect.tryPromise({
    try: () => Bun.file(new URL(path, root)).text(),
    catch: (cause) => RuleCheckFailed.make({ message: `Cannot read ${path}: ${String(cause)}` }),
  });

const readRules = Effect.gen(function* () {
  const text = yield* readText("node_modules/@effect/tsgo/schema.json");
  const schema = yield* Schema.decodeEffect(Schema.fromJsonString(RuleSchema))(text);
  const rules = Record.toEntries(schema.definitions.effectLanguageServicePluginDiagnosticSeverityDefinition.properties);
  const isDeprecated = ([, rule]: (typeof rules)[number]) => Str.startsWith("Deprecated:")(rule.description);
  const names = (entries: typeof rules) => Arr.map(entries, ([name]) => name);
  return { current: names(Arr.filter(rules, (entry) => !isDeprecated(entry))), deprecated: names(Arr.filter(rules, isDeprecated)) };
});

const readListedRules = Effect.gen(function* () {
  const text = yield* readText("tsconfig.json");
  const tsconfig = yield* Schema.decodeUnknownEffect(TsconfigSchema)(Bun.JSONC.parse(text));
  const plugin = Arr.findFirst(tsconfig.compilerOptions.plugins, (entry) => entry.name === "@effect/language-service");
  return Option.match(plugin, { onNone: () => [], onSome: (entry) => Record.keys(entry.diagnosticSeverity ?? {}) });
});

const mismatches = (current: readonly string[], deprecated: readonly string[], listed: readonly string[]) => [
  ...Arr.map(Arr.difference(current, listed), (rule) => `- missing from tsconfig.json: ${rule}`),
  ...Arr.map(Arr.intersection(listed, deprecated), (rule) => `- deprecated, remove from tsconfig.json: ${rule}`),
  ...Arr.map(Arr.difference(Arr.difference(listed, current), deprecated), (rule) => `- unknown to @effect/tsgo: ${rule}`),
];

const program = Effect.gen(function* () {
  const { current, deprecated } = yield* readRules;
  const listed = yield* readListedRules;
  const lines = mismatches(current, deprecated, listed);
  if (Arr.isReadonlyArrayNonEmpty(lines)) {
    return yield* RuleCheckFailed.make({ message: Arr.join(["Effect rule list check failed:", ...lines], "\n") });
  }
  yield* Console.log(`Effect rule list check passed: ${current.length} rules listed`);
});

await Effect.runPromise(program.pipe(Effect.catch((failure) => Console.error(failure.message).pipe(Effect.andThen(Effect.sync(() => process.exit(1)))))));
