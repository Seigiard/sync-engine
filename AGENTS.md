# AGENTS.md

This file provides guidance to coding agents working with code in this repository. `CLAUDE.md` is a symlink to it.

`@seigiard/sync-engine` owns synchronization mechanisms: scan, required work, freshness, live passes, output ownership. Consuming applications (OPDS, TTRPG, OPML) own domain processing and publication. The package ships its TypeScript source to Bun consumers, so `src/` is the release.

`README.md` is the behavior contract for the public API. A change to observable behavior updates the README in the same change.

## Commands

`mise run check` runs every check, and a change is done when it passes. CI (`.github/workflows/test.yml`) runs the same task on every PR, push to `main`, and weekly. It has two halves: `check:suite` runs `bun run check` in the Linux test image, and `check:repo` runs the scanners pinned in `mise.toml`. Run `mise install` once per checkout.

The output lease spawns Linux `flock` (util-linux), which macOS lacks. Without it, `bun test` stops at the `test/flock-guard.ts` preload and prints the Docker commands. Run the suite in Docker:

```sh
docker compose -f docker-compose.test.yml run --rm --build engine-test                      # bun run check
docker compose -f docker-compose.test.yml run --rm engine-test bun test test/work.test.ts    # one file
docker compose -f docker-compose.test.yml run --rm engine-test bun test test/live.test.ts -t "<name>"
```

Compose bind-mounts `src`, `test`, `scripts`, `tsconfig.json`, `bunfig.toml`, `.fallowrc.json`, `fallow-baseline.json`, `fallow-health-baseline.json` and `.oxfmtrc.json`; pass `--build` after a change to `package.json` or `bun.lock`.

Host-safe, after `bun install`: `bun run lint`, `bun run format` (oxfmt writes in place), `bun run typecheck`, `bun run fallow`, `mise run check:repo`. The model check is the one test free of `flock`, and the calibration baseline runs it on the host: `bun scripts/calibrate-live-model.ts --only none`.

`bun run typecheck` runs TypeScript 7 through `effect-tsgo` (`@effect/tsgo`), which adds the Effect language-service rules configured as the `@effect/language-service` plugin in `tsconfig.json`. Every rule is listed there as `"error"`, apart from the exceptions commented beside them, and `bun run check:effect-rules` fails when an `@effect/tsgo` upgrade adds a rule the list lacks: add it as `"error"` and fix its findings. Fix a finding in the code; each rule's page is in `node_modules/@effect/tsgo/docs/rules/`. `effect-tsgo` replaces `tsc` and `tsgo` rather than running beside them, so point an editor at `effect-tsgo tsc --lsp --stdio`.

`bun install` installs Lefthook from `lefthook.yml` in Git checkouts. Before commit, it scans staged changes for secrets and typos, lints and formats staged code with Oxlint and oxfmt, re-stages fixes, and runs the full typecheck when TypeScript is staged. Before push, it runs the whole-project checks that need no Docker. Installs without `.git`, including Docker builds and published-package installs, skip hook setup. The full test suite uses the Docker commands above.

Manual checks:

- `bun test/shared-mount-check.ts` runs on the host and drives containers that share one volume, to prove the lease holds across containers. It uses the compose image `${COMPOSE_PROJECT_NAME}-engine-test` (default project `opds49-52`); build the image under the same project name first.
- `bun scripts/verify-pack.ts` verifies the packed tarball from a clean checkout. Run it before a release.

Before changing publication or releasing a version, read `docs/releases.md` for the staged-publishing procedure and its verification criteria.

### Exceptions and generated files

- Lint rules stay on. An exception covers one path and one rule, states its reason beside it, and needs a human decision. Existing ones: MD013 in `.rumdl.toml`, DL3018 in `Dockerfile`. A rule set below `"error"` in the `tsconfig.json` plugin, or an `overrides` entry there, is such an exception; so is an `@effect-diagnostics` comment in code.
- `fallow-baseline.json` (dead code) and `fallow-health-baseline.json` (function complexity, counted per file) list findings that predate fallow; new findings fail the build. Regenerate them with `bunx fallow dead-code --no-baseline --save-baseline fallow-baseline.json` and `bunx fallow health --complexity --no-baseline --save-baseline fallow-health-baseline.json` only to shrink them; growing them needs a human decision.
- `bun.lock` changes only through `bun install` or `bun add`.

## Architecture

- `src/index.ts` is the public entry. `openSynchronization` composes the internal opening with its initial freshness commit, while `runInitialPass` scopes it. It builds on `ownership.ts` (lease, state area), `work.ts` (scheduler) and `freshness.ts` (retained results), and re-exports `source.ts` (observation, output cleanup).
- `src/internal.ts` owns the type-checked two-phase opening: validation, lease, scan, declaration, minimum/required work and publication, followed by a synchronization handle whose completion only drains later work and an explicit freshness commit. `src/source-snapshot.ts` owns `SourceEntry` and `differences`; `src/source-scan.ts` owns native scanning and `ScanFailed`; `src/initial-pass.ts` holds the shared opening contracts. Public and live callers compose the commit operation.
- `effect` is an exact peer (`4.0.1`) so consumers share one runtime identity. Keep the dev and peer versions equal.

### Live session: pure reducer + interpreter

The live API is split in two, and the split is load-bearing:

- `src/live-machine.ts` holds the whole session as one immutable value and a pure `step(state, event) → { state, commands, admission }`, free of the Effect runtime and I/O. Pure modules may import only the pure `effect` submodules listed in `scripts/check-pure-modules.ts`, such as `effect/Array`. Retry, reopen, follow-up, closing-window and `ready` rules live here; a change to session rules lands here.
- `src/live.ts` is the interpreter. It executes commands, owns fibers, scopes and Deferreds, and feeds outcomes back as events. `startLiveSynchronizationWithHooks` exposes test seams for timing windows.

`test/live-machine.test.ts` is a bounded-exhaustive model check over every event sequence up to `LIVE_MODEL_DEPTH` (default 10, about 80 s). Violations name an invariant id, e.g. `[P1]`. It also asserts coverage goals, so a depth below 10 goes red on `missingGoals` while the reducer is sound.

`scripts/calibrate-live-model.ts` applies named mutations to the reducer; each must turn the model check red on its expected invariant. Mutations anchor on exact reducer text. `bun run check` runs `bun run check:calibration` (the `--dry-run`), so an edit to `src/live-machine.ts`, formatting included, that breaks an anchor fails the build: re-anchor every mutation it reports, then run those mutations with `--only` to confirm each still turns the model check red.

## Agent skills

### Issue tracker

Issues live in GitHub Issues for `Seigiard/sync-engine` (`gh` CLI). See `docs/agents/issue-tracker.md`.

### Triage labels

The five default labels: `needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`. See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: one root `GLOSSARY.md` and `docs/adr/`. See `docs/agents/domain.md`.
