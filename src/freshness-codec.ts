import * as Arr from "effect/Array";
import * as Record from "effect/Record";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";

interface FreshnessIdentity {
  readonly resultKind: string;
  readonly sourcePaths: readonly string[];
}

export interface FreshnessSourceSnapshot {
  readonly path: string;
  readonly size: number | null;
  readonly mtimeMs: number | null;
  readonly digest: string | null;
}

interface FreshnessSourceStamp {
  readonly processingVersion: string;
  readonly check: "metadata" | "content";
  readonly sources: readonly FreshnessSourceSnapshot[];
}

/** Persisted state: an object of identity keys to stamp texts. Values are checked per record. */
const SavedState = Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown));
/** A result kind and its source paths. Trailing elements are tolerated, as the protocol always did. */
const ResultIdentity = Schema.fromJsonString(Schema.TupleWithRest(Schema.Tuple([Schema.String, Schema.Array(Schema.String)]), [Schema.Unknown]));
const Json = Schema.fromJsonString(Schema.Unknown);

const decodeSavedState = Schema.decodeUnknownResult(SavedState);
const decodeIdentity = Schema.decodeUnknownResult(ResultIdentity);
const encodeJson = Schema.encodeResult(Json);

export function decodeFreshnessRecords(savedText: string): Map<string, string> {
  const saved = decodeSavedState(savedText);
  if (Result.isFailure(saved)) throw new Error("Invalid freshness state", { cause: saved.failure });

  const records = new Map<string, string>();
  for (const [key, value] of Record.toEntries(saved.success)) {
    decodeResultIdentity(key);
    if (typeof value !== "string") throw new Error("Invalid freshness record");
    records.set(key, value);
  }
  return records;
}

export function encodeFreshnessRecords(records: ReadonlyMap<string, string>): string {
  return Result.getOrThrow(encodeJson(Record.fromEntries(records)));
}

export function decodeResultIdentity(key: string): FreshnessIdentity {
  const identity = decodeIdentity(key);
  if (Result.isFailure(identity)) throw new Error("Invalid freshness record", { cause: identity.failure });
  return { resultKind: identity.success[0], sourcePaths: identity.success[1] };
}

export function encodeResultIdentity(descriptor: Pick<FreshnessIdentity, "resultKind" | "sourcePaths">): string {
  return Result.getOrThrow(encodeJson([descriptor.resultKind, descriptor.sourcePaths]));
}

export function encodeSourceStamp(stamp: FreshnessSourceStamp): string {
  return Result.getOrThrow(
    encodeJson([stamp.processingVersion, stamp.check, Arr.map(stamp.sources, (source) => [source.path, source.size, source.mtimeMs, source.digest])]),
  );
}
