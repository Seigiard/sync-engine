import { ByteSize, Effect, FileSystem, Layer, Option, Path } from "effect";
import { BunFileSystem, BunPath } from "@effect/platform-bun";
import { TestFailure } from "./test-failure.ts";

const testPlatformLayer = Layer.merge(BunFileSystem.layer, BunPath.layer);

const testFileEffect = <A, E, R>(effect: Effect.Effect<A, E, R>) => effect.pipe(Effect.mapError((cause) => TestFailure.make({ message: String(cause) })));

export const testPlatform = Effect.gen(function* () {
  const rawFs = yield* FileSystem.FileSystem;
  return {
    fs: {
      copyFile: (...args: Parameters<typeof rawFs.copyFile>) => testFileEffect(rawFs.copyFile(...args)),
      exists: (...args: Parameters<typeof rawFs.exists>) => testFileEffect(rawFs.exists(...args)),
      makeDirectory: (...args: Parameters<typeof rawFs.makeDirectory>) => testFileEffect(rawFs.makeDirectory(...args)),
      makeTempDirectory: (...args: Parameters<typeof rawFs.makeTempDirectory>) => testFileEffect(rawFs.makeTempDirectory(...args)),
      readDirectory: (...args: Parameters<typeof rawFs.readDirectory>) => testFileEffect(rawFs.readDirectory(...args)),
      readFileString: (...args: Parameters<typeof rawFs.readFileString>) => testFileEffect(rawFs.readFileString(...args)),
      remove: (...args: Parameters<typeof rawFs.remove>) => testFileEffect(rawFs.remove(...args)),
      rename: (...args: Parameters<typeof rawFs.rename>) => testFileEffect(rawFs.rename(...args)),
      stat: (...args: Parameters<typeof rawFs.stat>) => testFileEffect(rawFs.stat(...args)),
      symlink: (...args: Parameters<typeof rawFs.symlink>) => testFileEffect(rawFs.symlink(...args)),
      utimes: (...args: Parameters<typeof rawFs.utimes>) => testFileEffect(rawFs.utimes(...args)),
      writeFileString: (...args: Parameters<typeof rawFs.writeFileString>) => testFileEffect(rawFs.writeFileString(...args)),
    },
    path: yield* Path.Path,
  };
});

export const inspectFile = (filePath: string) =>
  Effect.gen(function* () {
    const { fs } = yield* testPlatform;
    const info = yield* fs.stat(filePath);
    return {
      size: ByteSize.toNumberUnsafe(info.size),
      mtimeMs: Option.getOrThrow(info.mtime).getTime(),
      type: info.type,
    };
  });

export const runWithTestPlatform = <A, E>(program: Effect.Effect<A, E, FileSystem.FileSystem | Path.Path>) =>
  Effect.runPromise(program.pipe(Effect.provide(testPlatformLayer)));
