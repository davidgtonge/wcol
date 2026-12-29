/**
 * How each answer of the feature matrix is compared is what `scripts/feature-matrix-answers.ts`
 * gives for its case, so that an answer written by hand, or before the script changed, leaves no
 * order unchecked.
 */
import { strict as assert } from "node:assert";
import { it } from "node:test";
import { asked, cases, lines, type Marks } from "../scripts/feature-matrix-cases.ts";

type Answer = Marks & { id?: string; error?: string };

/** The marks of `from`, in one order. */
const marks = ({ ordered, estimates, check }: Marks): string => JSON.stringify({ ordered, estimates, check });

it("marks each answer as the script does", () => {
  const answers = new Map((lines("answers.jsonl") as Answer[]).map((answer) => [answer.id, answer]));
  const wrong = cases().flatMap((c) => {
    const answer = answers.get(c.id);
    if (!answer) return [`${c.id} has no answer`];
    // An error has no rows to compare.
    if (answer.error !== undefined) return [];
    const [file, script] = [marks(answer), marks(asked(c).marks)];
    return file === script ? [] : [`${c.id} is marked ${file} in answers.jsonl, and ${script} by the script`];
  });
  assert.equal(wrong.length, 0, `run scripts/feature-matrix-answers.ts:\n${wrong.join("\n")}`);
});
