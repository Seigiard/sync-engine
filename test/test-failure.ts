import { Data } from "effect";

// A tagged stand-in for the failures and defects that consumer callbacks raise in tests.
export class TestFailure extends Data.TaggedError("TestFailure")<{ readonly message: string }> {}
