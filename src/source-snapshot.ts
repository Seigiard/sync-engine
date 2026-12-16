import * as Arr from "effect/Array";
import { dual } from "effect/Function";

export interface SourceEntry {
  readonly path: string;
  readonly kind: "file" | "directory";
  readonly size: number;
  readonly mtimeMs: number;
}

/** Returns changed paths with `differences(before, after)` or, data-last, `differences(after)(before)`. */
export const differences: {
  (before: readonly SourceEntry[], after: readonly SourceEntry[]): string[];
  (after: readonly SourceEntry[]): (before: readonly SourceEntry[]) => string[];
} = dual(2, (before: readonly SourceEntry[], after: readonly SourceEntry[]): string[] => {
  const previous = new Map(Arr.map(before, (entry) => [entry.path, entry] as const));
  const changed = new Set<string>();
  for (const entry of after) {
    const old = previous.get(entry.path);
    if (old === undefined || old.kind !== entry.kind || (entry.kind === "file" && (old.size !== entry.size || old.mtimeMs !== entry.mtimeMs)))
      changed.add(entry.path);
    previous.delete(entry.path);
  }
  for (const path of previous.keys()) changed.add(path);
  return [...changed];
});
