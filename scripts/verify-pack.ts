/**
 * Packs the checkout and verifies the archive against it: identity, peer, exact inventory and byte equality.
 * Prints the archive path, size, SHA256 and the SHA512 integrity string a consumer's lockfile records.
 * Run it from a clean checkout: `node scripts/verify-pack.ts [destination]` (Node 24+), or use Bun.
 */
import { createHash } from "node:crypto";
import { execFile } from "node:child_process";
import { mkdir, mkdtemp, readdir, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { Array as Arr, Console, Effect, Equivalence, Option, Record, Schema, String as Str, pipe } from "effect";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");

const Manifest = Schema.Struct({
  name: Schema.String,
  version: Schema.String,
  peerDependencies: Schema.optional(Schema.Record(Schema.String, Schema.String)),
});
type Peers = (typeof Manifest.Type)["peerDependencies"];

const decodeManifest = Schema.decodeEffect(Schema.fromJsonString(Manifest));
const encodeReport = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown, { space: 2 }));

// Peer maps compare entry by entry in key order, as their JSON text would.
const samePeers = (left: Peers, right: Peers) =>
  Option.makeEquivalence(Arr.makeEquivalence(Equivalence.Tuple([Equivalence.String, Equivalence.String])))(
    Option.map(Option.fromUndefinedOr(left), Record.toEntries),
    Option.map(Option.fromUndefinedOr(right), Record.toEntries),
  );
const sameFiles = Arr.makeEquivalence(Equivalence.String);

const execute = promisify(execFile);
const run = ([command, ...args]: [string, ...string[]], cwd: string) => Effect.promise(async () => (await execute(command, args, { cwd })).stdout);
const readManifest = (path: string) => Effect.promise(() => readFile(path, "utf8")).pipe(Effect.flatMap(decodeManifest));

const inventory = async (base: string, prefix = ""): Promise<string[]> => {
  const entries = await readdir(join(base, prefix), { withFileTypes: true });
  const nested = await Promise.all(Arr.map(entries, (entry) => (entry.isDirectory() ? inventory(base, join(prefix, entry.name)) : [join(prefix, entry.name)])));

  return Arr.sort(Arr.flatten(nested), Str.Order);
};

const program = Effect.gen(function* () {
  const destinationArgument = process.argv[2];
  const destinationPath = destinationArgument ?? (yield* Effect.promise(() => mkdtemp(join(tmpdir(), "sync-engine-pack-"))));
  const destination = resolve(destinationPath);
  const manifest = yield* readManifest(join(root, "package.json"));

  const failures: string[] = [];
  const expect = (ok: boolean, message: string) => {
    if (!ok) failures.push(message);
  };

  const dirty = yield* run(["git", "status", "--porcelain"], root).pipe(Effect.map(Str.trim));
  if (dirty !== "") return yield* Effect.die(new Error(`checkout is not clean:\n${dirty}`));
  const commit = yield* run(["git", "rev-parse", "HEAD"], root).pipe(Effect.map(Str.trim));

  yield* Effect.promise(() => mkdir(destination, { recursive: true }));
  yield* run(["npm", "pack", "--ignore-scripts", "--pack-destination", destination], root);
  const archive = join(destination, `${pipe(manifest.name, Str.replace("@", ""), Str.replace("/", "-"))}-${manifest.version}.tgz`);
  const bytes = yield* Effect.promise(() => readFile(archive));
  const extracted = yield* Effect.promise(() => mkdtemp(join(tmpdir(), "sync-engine-unpacked-")));

  yield* Effect.gen(function* () {
    yield* run(["tar", "-xzf", archive, "-C", extracted], root);
    const packed = yield* readManifest(join(extracted, "package", "package.json"));
    expect(packed.name === manifest.name && packed.version === manifest.version, "packed name/version differ from package.json");
    expect(samePeers(packed.peerDependencies, manifest.peerDependencies), "packed peer dependencies differ");
    expect(manifest.peerDependencies?.effect !== undefined, "effect must stay a peer dependency");

    const packedFiles = yield* Effect.promise(() => inventory(join(extracted, "package")));
    const sourceNames = yield* Effect.promise(() => readdir(join(root, "src")));
    const sources = Arr.map(sourceNames, (name) => join("src", name));
    const expected = Arr.sort(["README.md", "package.json", ...sources], Str.Order);
    expect(sameFiles(packedFiles, expected), `inventory differs:\n packed:   ${Arr.join(packedFiles, ", ")}\n expected: ${Arr.join(expected, ", ")}`);

    for (const file of Arr.filter(packedFiles, (name) => name !== "package.json")) {
      const packedBytes = yield* Effect.promise(() => readFile(join(extracted, "package", file)));
      const checkoutBytes = yield* Effect.promise(() => readFile(join(root, file)));
      expect(Buffer.compare(packedBytes, checkoutBytes) === 0, `${file} differs from the checkout`);
    }

    const report = yield* encodeReport({
      package: `${manifest.name}@${manifest.version}`,
      commit,
      archive,
      bytes: bytes.byteLength,
      sha256: createHash("sha256").update(bytes).digest("hex"),
      integrity: `sha512-${createHash("sha512").update(bytes).digest("base64")}`,
      inventory: packedFiles,
      peerDependencies: packed.peerDependencies,
    });
    yield* Console.log(report);
  }).pipe(Effect.ensuring(Effect.promise(() => rm(extracted, { recursive: true, force: true }))));

  if (failures.length > 0) {
    yield* Console.error(Arr.join(failures, "\n"));
    return yield* Effect.sync(() => process.exit(1));
  }
});

await Effect.runPromise(program);
