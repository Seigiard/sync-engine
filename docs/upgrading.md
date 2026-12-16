# Updating from `0.6.0` to `0.7.0`

This guide is for every application that consumes
`@seigiard/sync-engine`. It describes the package version update to `0.7.0`.
It does not name or change a consuming application. The guide for earlier
versions is in the `v0.6.0` tag.

## Required package update

Use the exact registry version `0.7.0` after publication is complete.

1. Set `@seigiard/sync-engine` to that exact registry version in the consumer
   manifest. Do not use a version range, a `file:` dependency, a local
   checkout, or a local archive for the shipped dependency.
2. Regenerate the consumer lockfile with its package manager. Commit the
   resulting lockfile with the manifest change.
3. Rebuild the consumer's dependency-containing image. A restart does not
   install the new package or lockfile.
4. Run the consumer checks for startup, output safety, retry and publication,
   and cooperative shutdown.

## Compatibility

No source change is required. Existing package-root imports, calls, error
tags and fields remain valid. The retained freshness format and default state
location are unchanged, so existing retained results stay valid. Keep the
exact `effect@4.0.1` peer and the matching development dependency.

`openFreshness` gains an optional data-last form,
`openFreshness(statePath)(options)`. Adopting it is optional.
