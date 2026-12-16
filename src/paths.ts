import { Function, String as Str } from "effect";
import { isAbsolute, relative, sep } from "node:path";

/** Checks path containment with `isPathWithin(root, path)` or, data-last, `isPathWithin(path)(root)`. */
export const isPathWithin: {
  (root: string, path: string): boolean;
  (path: string): (root: string) => boolean;
} = Function.dual(2, (root: string, path: string): boolean => {
  const within = relative(root, path);
  return within === "" || (within !== ".." && !Str.startsWith(`..${sep}`)(within) && !isAbsolute(within));
});

/** Checks path overlap with `pathsOverlap(left, right)` or, data-last, `pathsOverlap(right)(left)`. */
export const pathsOverlap: {
  (left: string, right: string): boolean;
  (right: string): (left: string) => boolean;
} = Function.dual(2, (left: string, right: string): boolean => isPathWithin(left, right) || isPathWithin(right, left));
