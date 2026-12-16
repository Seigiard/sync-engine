import { Console, Effect } from "effect";
import { acquireOutputTree } from "../src/index.ts";

await Effect.gen(function* () {
  yield* Effect.acquireRelease(acquireOutputTree(process.argv[2]!), (release) => Effect.promise(release));
  yield* Console.log("output acquired");
  return yield* Effect.never;
}).pipe(Effect.scoped, Effect.runPromise);
