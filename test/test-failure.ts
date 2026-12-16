import { Schema } from "effect";

// A tagged stand-in for the failures and defects that consumer callbacks raise in tests.
export class TestFailure extends Schema.TaggedError<TestFailure, { readonly brand: unique symbol }>()("TestFailure", {
  message: Schema.String,
}) {}
