/** Reads what `valgrind --tool=cachegrind --cache-sim=no` writes: a file of `fn=` lines, each
 * followed by the lines of code that ran in it, as `<line> <instructions>`. */

/** A function, and the instructions it ran. */
export type Counted = { readonly name: string; readonly instructions: number };

/** What a build adds to a function's name, which two builds of the same code differ in. */
const BUILD_SUFFIX = /::h[0-9a-f]{16}|\.llvm\.\d+/g;

/** The functions of `out`, a cachegrind file, that ran at least `share` of all its instructions,
 * the most first. A name that comes several times, from several source files, is one function. */
export function functionsFrom(out: string, share: number): readonly Counted[] {
  const counts = new Map<string, number>();
  let name = "";
  for (const line of out.split("\n")) {
    if (line.startsWith("fn=")) {
      name = line.slice("fn=".length).replace(BUILD_SUFFIX, "");
    } else if (/^\d/.test(line)) {
      counts.set(name, (counts.get(name) ?? 0) + Number(line.split(" ")[1]));
    }
  }
  const total = [...counts.values()].reduce((sum, count) => sum + count, 0);
  return [...counts]
    .map(([name, instructions]) => ({ name, instructions }))
    .filter(({ instructions }) => instructions >= total * share)
    .sort((a, b) => b.instructions - a.instructions || (a.name < b.name ? -1 : 1));
}
