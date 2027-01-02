/** "Snappy without unsafe": the decisions in `rust/wcol-snappy`, with its own code, and how it does beside other libraries. */

import fs from "node:fs";
import path from "node:path";
import { escaped } from "../../src/browser/highlight.ts";
import { codeBox, GITHUB, MAIN, snippet } from "../pages.ts";
import { parseCsv } from "../results.ts";
import { listed, sum, table } from "./parts.ts";

const ROOT = path.join(import.meta.dirname, "../..");
const CRATE = "rust/wcol-snappy";
const RESULTS = "docs/results/snappy-libraries.csv";

/** The lines of a source file from the one that starts with `first` to the next that starts with `last`, or to the end of the block that it opens. */
function excerpt(file: "compress.rs" | "decompress.rs", first: string, last?: string): string {
  const source = `${CRATE}/src/${file}`;
  const lines = fs.readFileSync(path.join(ROOT, source), "utf8").split("\n");
  const from = lines.findIndex((line) => line.trim().startsWith(first));
  const end = last ?? `${lines[from]?.match(/^ */)?.[0]}}`;
  const to = lines.findIndex((line, at) => at >= from && (last === undefined ? line === end : line.trim().startsWith(last)));
  if (from < 0 || to < 0) throw new Error(`${source} has no "${first}" to "${end}": read site/walkthroughs/snappy.ts again`);
  const shown = lines.slice(from, to + 1);
  const indent = Math.min(...shown.filter(Boolean).map((line) => line.search(/\S/)));
  return codeBox(`<a href="${MAIN}/${source}">${file}</a>`, escaped(shown.map((line) => line.slice(indent)).join("\n")));
}

const OURS = "wcol-snappy";
type Library = typeof OURS | "snap" | "C++ snappy" | "minlz";
type Work = "decompress" | "compress";
type Column = { readonly name: string; readonly raw: number; readonly rows: ReadonlyMap<string, { readonly decompress: number; readonly compress: number; readonly block: number }> };
/** What was run (`run` in the file). The first is the one that the page's tables show. */
type Run = "x86-64-v3" | "x86-64-v3 gcc" | "x86-64" | "blocks of 64 KiB" | "blocks of 4 KiB" | "arm64" | "decisions";
type Field = "run" | "date" | "column" | "library" | "raw_bytes" | "block_bytes" | "decompress_gb_s" | "compress_gb_s";

const all = parseCsv<Field>(fs.readFileSync(path.join(ROOT, RESULTS), "utf8"));

function columnsOf(run: Run): readonly Column[] {
  const rows = all.filter((row) => row.run === run);
  return [...new Set(rows.map(({ column }) => column))].map((name) => {
    const own = rows.filter(({ column }) => column === name);
    return {
      name,
      raw: Number(own[0]!.raw_bytes),
      rows: new Map(own.map((row) => [row.library, { decompress: Number(row.decompress_gb_s), compress: Number(row.compress_gb_s), block: Number(row.block_bytes) }])),
    };
  });
}

/** Whether Snappy finds repeats in a column: it takes at least 1% off. */
const repeats = ({ raw, rows }: Column) => rows.get(OURS)!.block < raw / 1.01;
const geomean = (values: readonly number[]) => Math.exp(sum(values.map(Math.log)) / values.length);
/** How many times `library`'s speed `name` has, over the columns with repeats. */
const over = (run: Run, work: Work, library: string, name: string = OURS) =>
  geomean(columnsOf(run).filter(repeats).map(({ rows }) => rows.get(name)![work] / rows.get(library)![work]));

/** The columns with repeats for which we are slower than `library`. */
const behind = (work: Work, library: Library) =>
  columnsOf("x86-64-v3").filter(({ rows, ...column }) => repeats({ rows, ...column }) && rows.get(OURS)![work] < rows.get(library)![work]).map(({ name }) => name);

export const speeds = { over, columnsOf, repeats, behind };

const LIBRARIES: Readonly<Record<Work, readonly Library[]>> = { decompress: [OURS, "snap", "C++ snappy", "minlz"], compress: [OURS, "snap", "C++ snappy"] };

/** GB/s of each library for each column with repeats, the fastest marked, and the means. */
function speedTable(work: Work): string {
  const libraries = LIBRARIES[work];
  const columns = columnsOf("x86-64-v3");
  const line = (name: string, speed: (library: Library) => number, digits: number) => {
    const values = libraries.map(speed);
    return [name, ...values.map((value) => (value === Math.max(...values) ? `<strong>${value.toFixed(digits)}</strong>` : value.toFixed(digits)))];
  };
  const mean = (some: readonly Column[]) => (library: Library) => geomean(some.map(({ rows }) => rows.get(library)![work]));
  const [some, none] = [columns.filter(repeats), columns.filter((column) => !repeats(column))];
  return table(["GB/s", ...libraries], [
    line(`Mean of these ${some.length}`, mean(some), 2),
    ...some.map(({ name, rows }) => line(name, (library) => rows.get(library)![work], 2)),
    line(`Mean of ${none.length} without repeats`, mean(none), 1),
  ]);
}

/** What is left of the speed of decompressing when a decision is undone, and the column that it hurts most. */
function undoneTable(): string {
  const undone = [
    ["each element's own length", "Copy each element’s own length, with <code>memmove</code>"],
    ["a branch on literal or copy", "Branch on literal or copy"],
    ["no repeated values", "No special case for a repeated value"],
    ["no numbers", "No loop for numbers"],
  ] as const;
  return table(["Decision undone", "Speed left", "Worst column"], undone.map(([name, what]) => {
    const left = columnsOf("decisions").filter(repeats).map((column) => ({ name: column.name, speed: column.rows.get(name)!.decompress / column.rows.get(OURS)!.decompress }));
    const worst = left.reduce((a, b) => (b.speed < a.speed ? b : a));
    return [what, over("decisions", "decompress", OURS, name).toFixed(2), `${worst.speed.toFixed(2)} <small>${worst.name}</small>`];
  }));
}

const times = (value: number) => value.toFixed(2);
const percent = (value: number) => `${Math.round(100 * value)}%`;

const MACHINE_CODE = `cmove    rcx, rsi                      ; the literal's address, or the copy's
vmovdqu  ymm0, ymmword ptr [rcx]       ; 32 bytes from there
vmovdqu  ymmword ptr [r8 + rbx], ymm0  ; to the output`;

export function snappyPage(): string {
  const columns = columnsOf("x86-64-v3");
  const some = columns.filter(repeats);
  const behindSnap = (work: Work) => listed(behind(work, "snap").map((name) => `<code>${name}</code>`));
  const withoutRepeats = (work: Work) => geomean(columns.filter((column) => !repeats(column)).map(({ rows }) => rows.get(OURS)![work] / rows.get("snap")![work]));
  const share = (library: Library) => sum(some.map(({ rows }) => rows.get(library)!.block)) / sum(some.map(({ raw }) => raw));
  const unchecked = (work: Work) => Math.round(100 * (over("decisions", work, OURS, "unsafe, no checks") - 1));

  return `<p>Snappy is a compression format from Google, made to be fast rather than small. Parquet files often use it, and then undoing it can be a large part of a query's time. So WCOL has a Snappy crate of its own, <a href="${GITHUB}/tree/main/${CRATE}"><code>wcol-snappy</code></a>. It is in our repository, and not yet on crates.io.</p>
<p>The fastest Snappy libraries use raw pointers, which in Rust means <code>unsafe</code>. This crate has none, and the compiler refuses any (<code>#![forbid(unsafe_code)]</code>). Here is what we did instead, and what it costs:</p>
<ul>
<li><strong>Decompressing</strong> is ${times(over("x86-64-v3", "decompress", "snap"))} times as fast as with <code>snap</code>, the usual Rust crate, on an x86-64 machine. Google's C++ library, built with Clang, is about level with us there: we were ${Math.round(100 * (over("x86-64-v3", "decompress", "C++ snappy") - 1))}% ahead on average, but it was ahead on ${behind("decompress", "C++ snappy").length} of the ${some.length} columns, and a second run had no difference. On an Apple M4 we were ahead of both.</li>
<li><strong>Compressing</strong> is ${times(over("x86-64-v3", "compress", "snap"))} times as fast as with <code>snap</code>, and at ${percent(over("x86-64-v3", "compress", "C++ snappy"))} of the C++ library's speed. The blocks are as small as theirs.</li>
<li><strong>Safety costs little.</strong> Without the checks that are left, decompressing would be about ${unchecked("decompress")}% faster, and compressing no faster that we could measure.</li>
</ul>
<p>All the numbers are <a href="#measured">further down</a>.</p>

<h2 id="format">What is in a block</h2>
<p>A Snappy block is the length of the data, and then a list of elements. There are two kinds. A <em>literal</em> is bytes to take from the block as they are. A <em>copy</em> says how far to go back in the output, and how many bytes to take from there. Each starts with a byte called its tag, which has the kind in its low two bits. Here are the 15 bytes that our compressor makes of “a rose is a rose is a rose”, which is 26:</p>
${table(["Bytes", "What they say", "Output so far"], [
    ["<code>1a</code>", "26 bytes in all", ""],
    ["<code>24</code> <code>a rose is </code>", "A literal of 10 bytes", "<mark>a rose is </mark>"],
    ["<code>3e 0a 00</code>", "A copy of 16 bytes, from 10 back", "a rose is <mark>a rose is a rose</mark>"],
  ])}
<p>This copy is longer than the way back, so it reads bytes that it has only just written. That is allowed, and it is how Snappy stores runs. A decompressor has to get it right.</p>
<p>Most elements are tiny. In 21 of the 23 columns with repeats that we measured, they average between 4 and 22 bytes of output. So the time does not go on moving bytes. It goes on everything around that: finding the next element, choosing what to do, and checking that it is allowed.</p>

<h2 id="checks">One check for many bytes</h2>
<p>Safe Rust checks each access to a slice, unless the compiler can prove that it is in bounds. With so few bytes an element, a few checks for each would be a large part of the work. So the loop checks once for a whole element, in a way that the compiler can build on. This is all of it:</p>
${excerpt("decompress.rs", "while let Some(next) = rest.first_chunk::<SLOP>()")}
<p><code>SLOP</code> is 80. The first line asks for the next 80 bytes of input, and gets a reference to an array of exactly 80, or nothing. The length is part of the type, so nothing that reads from <code>next</code> needs a check. The second line does the same for the output: <code>last</code> is the last place that has 80 bytes after it. An element that the tag describes is at most 64 bytes long, so both hold for all that follows.</p>
<p>The third check is on <code>from</code>: a copy must not start before the output does, and its offset must not be 0. Every decompressor needs that one, whatever its language, or a damaged block could read memory that is not its own. An offset that reaches too far back makes the subtraction wrap around, to a number past <code>pos</code>. So one comparison finds both faults.</p>
<p>We read the machine code, as Rust 1.94 makes it for a processor with AVX2. An element of up to 32 bytes takes five branches, which mostly go the same way each time, and moves with this:</p>
${codeBox("x86-64", escaped(MACHINE_CODE))}
<p>That is what a pointer would give. And each of the five branches asks something that has to be asked: whether there is room in the input, and in the output, whether the copy starts inside the output, whether it overlaps what it writes, and whether it is longer than 32 bytes. The compiler proved the rest from those.</p>
<p><strong>What those checks cost:</strong> we made a copy of the crate with <code>unsafe</code> in place of the checks left in its hot loops. It decompressed ${unchecked("decompress")}% faster, and compressed at the same speed, to within 1%. We leave that on the table.</p>
<p><strong>How a check is written matters.</strong> The loop used to ask whether <code>out[pos..]</code> had 80 bytes. That is two comparisons, as <code>pos</code> might be past the end. Comparing with <code>last</code> alone is one, but at first it won nothing: the compiler no longer knew that the slices were in bounds, and checked each of them. It took the third check as it is now, and slices written as <code>out[from..from + 32]</code>, for it to see that they are. With all of these the loop is 8% faster than before.</p>

<h2 id="decompressing">Decompressing</h2>

<h3>Move 32 bytes, whatever the element needs</h3>
<p>Copying exactly 7 bytes is a call to <code>memmove</code>, which has to look at the length first. Copying exactly 32 is two instructions. So an element moves as 32 bytes, or as twice 32 if it is longer:</p>
${excerpt("decompress.rs", "fn piece(")}
<p>What it writes past the element's end is rubbish, but those bytes of the output are not written yet, and the next elements write over them. <code>copy_from_slice</code> between two arrays of 32 is the safe way to say “one load, one store”. The array <code>bytes</code> in between makes sure that all 32 are read before any is written, so that this also works for a copy from nearby, as long as it does not overlap itself.</p>

<h3>Do not branch on the kind of element</h3>
<p>A processor guesses which way a branch goes, and loses ten cycles or more when it is wrong. In the web addresses and page titles that we tested, the next element is of the other kind about half the time. No processor guesses that well.</p>
<p>So the loop works out both answers, and picks one. <code>select_unpredictable</code> is a function of Rust's standard library that asks the compiler for a conditional move, which does not guess. It picks where to copy from, and it picks where the next tag is. For this, both places must be in bounds even though only one is used. A table gives each literal a made-up offset of 32 or 64, so that the one check on the offset covers literals too.</p>
<p>When we made this change, wrong guesses on web addresses fell from 43 to 9.5 for each KB on an Arm server (Neoverse N2).</p>

<h3>Read the next tag first</h3>
<p>Where an element starts depends on the one before it, so this chain from tag to tag sets the pace for short elements. The loop keeps it short. The next tag's place comes from this tag alone, and it is read before the bytes move. On an Apple M4 that took an element of a column of numbers from 8.8 cycles to 7.4.</p>

<h3>Write a repeated value, do not copy it</h3>
<p>A column with runs of the same number becomes copies from 1, 2, 4 or 8 bytes back. Each such copy reads what it has just written, and must wait for it. It is quicker to read the value once, and write it over and over into 64 bytes:</p>
${excerpt("decompress.rs", "fn repeat<const N")}
<p>The value is copied out first, so the compiler sees that what is read and what is written are apart. For 1, 2, 4 and 8 bytes alike, with AVX2 this becomes one instruction that fills a 32-byte register, and two stores.</p>

<h3>Take numbers two elements at a time</h3>
<p>Numbers in no order still share their high bytes. So each becomes a short literal, for the low bytes, and a short copy, for the rest. The two together fit in one word of 8 bytes. A second loop, for these alone, reads that word, builds the number with shifts and masks, and writes it as one word:</p>
${excerpt("decompress.rs", "let high = u64::MAX", "out[pos..][..8]")}
<p>It has to branch to see whether the next two elements are such a pair, and text would make it guess wrong. So it is tried between stretches of the main loop, and half as often each time that it finds nothing.</p>
<p>Now and then a number is the same as one shortly before it, and is a copy with no literal. This loop used to stop there. Going to the main loop and back cost several wrong guesses, and <code>snap</code> was faster on some of these columns. Now such a number costs one wrong guess, as long as they come at least 64 bytes apart. Where they are closer, the main loop is better.</p>

<h3>Do the rest exactly</h3>
<p>The fast loops stop 80 bytes before the end of the input or the output, and at anything unusual: a literal of more than 60 bytes, a copy with a four-byte offset, a damaged element. A plain function then takes one element, with every check. All errors come from there, so the fast loops need no error paths.</p>
<p>In Parquet many blocks are mostly end: the dictionary of a column with few values can be a few hundred bytes long. So even there a short element moves as 16 bytes, for as long as there is room for them.</p>

<h3>What each of these is worth</h3>
<p>We undid them one at a time, and decompressed the ${some.length} columns below again. 1.00 would be the speed of the crate as it is. The changed copies are not in the repository, but their results are in the CSV file below.</p>
${undoneTable()}

<h2 id="compressing">Compressing</h2>
<p>The method is Google's, and <code>snap</code> has it too. A table remembers where each four bytes were last seen. Where the same four come again, the compressor writes a copy, as long as the repeat goes on. Otherwise it moves ahead, a little faster for each time that it finds nothing. This is how it looks for a repeat:</p>
${excerpt("compress.rs", "fn look_up(")}
<p>The <code>slot</code> in the table says where these four bytes may have been, and now gets the place where they are.</p>
<ul>
<li><strong>The next four bytes, without reading them again.</strong> In a column of numbers, one copy comes after another, and the place to look at next is known only once the length of the last copy is. A load from there, one from the table and one from the place it names would each wait for the one before. But to find the length, the compressor has just read the bytes around the copy's end. So it shifts the next four out of those, which is sooner than a load. That made it 8% faster.</li>
<li><strong>Places of 16 bits.</strong> The input is compressed 64 KiB at a time, so a place in it fits a <code>u16</code>, and a table of 16,384 takes 32 KiB. Against 32-bit places that was 4% faster on columns with repeats, and 17% on those without.</li>
<li><strong>A table index that is always inside.</strong> The full table is passed as an array, <code>&amp;mut [u16; 1 &lt;&lt; 14]</code>. A hash has 14 bits, so the compiler sees that it is below the length, and there is no check. That was worth 6%. In a smaller table a slot is <code>hash &amp; (slots - 1)</code>, which it sees through too.</li>
<li><strong>A check that stays.</strong> The table only ever holds places before this one, but the compiler cannot know that. <code>snap</code> skips the check, with <code>unsafe</code> and a comment that says why it is sound. We ask whether <code>from &lt; at</code>, which is always so. It is one comparison, and as <code>at</code> is known to be inside, <code>from</code> then is too.</li>
<li><strong>Eight bytes at a time.</strong> To see how long a repeat is, it compares two words of 8 bytes. If they differ, the number of zero bits at the end of their XOR says at which byte.</li>
<li><strong>The short forms.</strong> A copy takes two bytes or three, depending on how long and how far it is. For numbers in no order that is a coin toss, so both are made, from one sum, and one is picked without a branch. Either is written as four bytes, where there is room. A literal of up to 16 bytes moves as 16.</li>
</ul>
<p>Together these made the crate's first, plain compressor 1.7 times as fast on columns with repeats, and 85 times on those without, where skipping ahead is everything.</p>

<h2 id="given-up">What we gave up</h2>
<ul>
<li><strong>Repeats further apart than a block.</strong> Each 64 KiB is compressed by itself, as in the other two libraries. Our trial that looked further back made blocks 1.7% smaller, and was about 3% slower.</li>
<li><strong>The framed format.</strong> Files that end in <code>.sz</code> wrap Snappy blocks in frames. The crate reads and writes bare blocks, as Parquet has them.</li>
<li><strong>A checksum.</strong> Bare blocks have none. A damaged one gives an error or the wrong bytes, but never a panic or a read outside the buffers.</li>
<li><strong>Output in parts.</strong> Input can come in pieces of any size. But a copy may reach back to the start, so the output must be one buffer, as long as the whole.</li>
<li><strong>One kind of text.</strong> The loop for numbers made some columns slower: texts that share a short start and then differ for more than 60 bytes. A filter over a million such texts took 5% longer with it.</li>
</ul>

<h2 id="tried">What we tried and did not keep</h2>
<ul>
<li><strong>64 bytes for every element.</strong> On web addresses this was faster on an Arm server, 3.31 GB/s against 3.12. On an x86-64 server (EPYC 7763) it was slower, 2.34 against 2.78. We kept 32.</li>
<li><strong>Byte shuffles.</strong> With the SIMD types of nightly Rust, one instruction can spread a short pattern over a register. That made user ids 29% faster on Arm. On x86-64 they took more than twice as long, as the standard library there did the shuffle a byte at a time. Writing a repeated value, as above, came later and needs no nightly Rust.</li>
<li><strong>Two elements for each check, or both possible next tags read at once.</strong> Both were slower.</li>
<li><strong>Remembering the last 32 elements,</strong> to know when to try the loop for numbers. Keeping that record made text 1 to 5% slower.</li>
<li><strong>No guess at all for a number that is a copy alone.</strong> The loop for numbers can take one without a branch. That was fastest on x86-64, but 10 to 20% slower on an Apple M4, where a longer chain from tag to tag costs more than the wrong guesses.</li>
<li><strong>Room after the input,</strong> so that the compressor can read 16 bytes from any place in a block. Said in a type, that removes most of its checks. It was 1% faster on x86-64 and 5% on an Apple M4, but the last block has no such room, and needs code of its own.</li>
<li><strong>One check of the output for a literal and a copy together,</strong> when compressing. It was 4% slower.</li>
</ul>

<h2 id="measured">How fast it is</h2>
<p>We took ${columns.length} columns of Parquet files, between 2 and 28 MB of each: TPC-H at scale 1, written by DuckDB 1.3.2, and a sample of ClickBench's web traffic. Each library decompresses the pages as the files have them, and compresses what is in them. All work from a whole block into a buffer that we give them, in one program, in turns. We check that every library reads every other's blocks. These are the ${some.length} columns in which Snappy finds repeats, decompressed. The means are geometric, here and above:</p>
${speedTable("decompress")}
<p>And compressed:</p>
${speedTable("compress")}
<p>The blocks are ${LIBRARIES.compress.map((library) => `${(100 * share(library)).toFixed(1)}%`).join(", ")} of the size of the data, in the same order.</p>
<ul>
<li><strong>Where <code>snap</code> decompresses faster:</strong> ${behindSnap("decompress")}. It holds times that are close to each other. Most of its elements are copies from 8 or 16 bytes back, which wait for what was written just before, and a longer copy ends the loop for numbers about every 22 numbers.</li>
<li><strong>Where <code>snap</code> compresses faster:</strong> ${behindSnap("compress")}. Their repeats are long. We measure the long ones in a function of their own, which made the short ones faster, and there are far more of those.</li>
<li><strong>Without repeats</strong> the block is one long literal, or a few. Then this measures copying memory, and all are about as fast. We are ${Math.round(100 * (1 - withoutRepeats("decompress")))}% behind <code>snap</code> there, and ${Math.round(100 * (1 - withoutRepeats("compress")))}% when compressing.</li>
<li><strong>The C++ compiler matters.</strong> These are numbers for Clang. Built with GCC 14, the C++ library decompressed at less than half that speed, and we were ${times(over("x86-64-v3 gcc", "decompress", "C++ snappy"))} times as fast.</li>
<li><strong>Older processors.</strong> Built for any x86-64 processor, without AVX2 and the like, we were ${times(over("x86-64", "decompress", "snap"))} times as fast as <code>snap</code> at decompressing, and ${times(over("x86-64", "decompress", "C++ snappy"))} times as fast as the C++ library.</li>
<li><strong>Small blocks.</strong> With the data cut into 4 KiB, we compressed as fast as <code>snap</code>, and at ${percent(over("blocks of 4 KiB", "compress", "C++ snappy"))} of the C++ library's.</li>
<li><strong>Apple M4.</strong> On a laptop that was busy with other work, so that only the ratios mean much, we decompressed ${times(over("arm64", "decompress", "snap"))} times as fast as <code>snap</code>, and ${times(over("arm64", "decompress", "C++ snappy"))} times as fast as the C++ library. We compressed ${times(over("arm64", "compress", "snap"))} times as fast as <code>snap</code>, and at ${percent(over("arm64", "compress", "C++ snappy"))} of the C++ library's speed.</li>
</ul>

<h3>The libraries</h3>
${table(["Library", "Version", "Unsafe code"], [
    ["wcol-snappy", "main, 2 January 2027", "None"],
    ["snap", "1.1.2, in Rust", "Yes, in both directions"],
    ["C++ snappy", "1.3.1, through the crate snappy_src 0.2.7", "It is C++, which has no such mark. It works with raw pointers"],
    ["minlz", "1.2.3, in Rust", "Not in the function we call, which also reads the S2 format. It only compresses into a buffer of its own, so that is not here"],
  ])}

<h3>The machine, and how to run it</h3>
<p>An AMD Ryzen 5 3600 with Debian 13, on 2 January 2027, with Rust 1.94.0 and Clang 21, both building for <code>x86-64-v3</code>. Other programs ran on the machine, so we counted only the time that our thread had a processor, and took the median round. A second run gave the same ratios to within 4%. We have not run this comparison on other x86-64 processors.</p>
<p>The program is in <a href="${GITHUB}/tree/main/scripts/snappy-bench"><code>scripts/snappy-bench</code></a>, and the results, with all ${columns.length} columns, in <a href="${MAIN}/${RESULTS}">a CSV file</a>. It takes any Parquet file with Snappy pages. This runs it on the sample in the repository:</p>
${snippet("git clone https://github.com/davidgtonge/wcol && cd wcol\nCXX=clang++ scripts/snappy-bench/run.sh 2 0 $PWD/data/hits_subset_500k.parquet URL,Title,UserID")}

<h2 id="which">Which one to use</h2>
<p>If you can have C++ in your build, Google's library, built with Clang, compresses fastest where there is something to compress. In Rust, <code>wcol-snappy</code> was faster than <code>snap</code> in both directions on the two machines we tried, for most columns with repeats. It has no <code>unsafe</code>, allocates nothing, and builds for WebAssembly and without the standard library. But <code>snap</code> has the framed format, and far more programs have relied on it.</p>
<p>Many of the ideas here are not ours. Google's decompressor also moves a fixed number of bytes and picks without a branch, and our compressor follows its plan. What we add is a way to say this in safe Rust.</p>
<p>WCOL as a whole does have some <code>unsafe</code>, and the <a href="/security/">Security page</a> lists every file. The diary has <a href="${MAIN}/docs/diary/experiments/snappy-and-nightly-simd.md">more on the experiments</a>, and the pull requests have the rest: <a href="${GITHUB}/pull/938">the decompressor's changes</a>, <a href="${GITHUB}/pull/1000">the compressor's</a>, and <a href="${GITHUB}/pull/1036">the last ones to both</a>.</p>`;
}
