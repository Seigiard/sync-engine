import { Config, Console, Effect } from "effect";

// Preloaded by bunfig.toml. Without flock every lease-opening test fails on its own, burying the cause under timeouts.
const missingFlock = Effect.gen(function* () {
  const pure = yield* Config.String("SYNC_ENGINE_PURE").pipe(Config.withDefault(""));
  if (Bun.which("flock") !== null || pure === "1") return false;
  yield* Console.error(`flock (util-linux) is not on PATH, and the output lease needs it. Run the tests in Docker:

  docker compose -f docker-compose.test.yml run --rm --build engine-test
  docker compose -f docker-compose.test.yml run --rm --build engine-test bun test test/work.test.ts -t "<name>"
`);
  return true;
});

if (Effect.runSync(missingFlock)) process.exit(1);
