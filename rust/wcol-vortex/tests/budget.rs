//! Every byte of text held, of dictionaries, of the batch and on the way to it, counts against
//! the one budget.

#[path = "support/make.rs"]
mod make;
mod support;

use make::File;
use support::{batches, columns, footer, Run};

const ENTRIES: usize = 4;
const ENTRY: usize = 100_000;
/// Room for the entries once, and not twice.
const ONCE: usize = 450_000;
const TWICE: usize = 900_000;

/// `ENTRIES` texts of `ENTRY` bytes, as a `vortex.varbin` array.
fn texts() -> (make::Fb, Vec<u8>, Vec<u8>) {
    let bytes: Vec<u8> = (0..ENTRIES)
        .flat_map(|i| vec![b'a' + i as u8; ENTRY])
        .collect();
    let offsets: Vec<u8> = (0..=ENTRIES)
        .flat_map(|i| ((i * ENTRY) as u32).to_le_bytes())
        .collect();
    let offsets_node = make::node(make::PRIMITIVE, Vec::new(), Vec::new(), &[1]);
    let node = make::node(
        make::VARBIN,
        make::message(&[(1, 2)]),
        vec![offsets_node],
        &[0],
    );
    (node, bytes, offsets)
}

fn numbers(buffer: u16) -> make::Fb {
    make::node(make::PRIMITIVE, Vec::new(), Vec::new(), &[buffer])
}

/// The rows of each batch of a file's one column, or why it does not read.
fn batch_rows(file: &[u8], run: &Run) -> Result<Vec<usize>, String> {
    let mut rows = Vec::new();
    batches(file, &[0], run, |batch| rows.push(batch.rows))
        .map(|_| rows)
        .map_err(|error| error.to_string())
}

/// The file reads in one batch with room for two of each entry, and does not with room for one:
/// what is held and what comes of it are counted together.
fn assert_counted(file: File) {
    let segments: usize = file.segments.iter().map(Vec::len).sum();
    let file = file.bytes();
    let read = |spare: usize| {
        let run = Run {
            batch_rows: ENTRIES,
            memory_bytes: segments + 5 * ENTRIES + spare,
            // No dictionary is lent in place of its batch's text.
            dictionary_bytes: 0,
            ..Run::default()
        };
        batch_rows(&file, &run)
    };
    assert_eq!(read(TWICE), Ok(vec![ENTRIES]));
    let held = "held the text twice in room for it once";
    assert_ne!(read(ONCE), Ok(vec![ENTRIES]), "{held}");
}

#[test]
fn a_dictionary_layout_and_the_batch_of_it_share_the_budget() {
    let (node, bytes, offsets) = texts();
    let values = make::segment(node, &[&bytes, &offsets]);
    let codes = make::segment(numbers(0), &[&[0, 1, 2, 3]]);
    let column = make::layout(
        make::DICTIONARY,
        ENTRIES as u64,
        Vec::new(),
        make::Fb::Vector(vec![
            make::flat(ENTRIES as u64, 0),
            make::flat(ENTRIES as u64, 1),
        ]),
    );
    assert_counted(File::of(
        make::utf8(),
        ENTRIES as u64,
        column,
        vec![values, codes],
    ));
}

#[test]
fn a_dictionary_array_and_the_batch_of_it_share_the_budget() {
    let (values, bytes, offsets) = texts();
    let root = make::node(
        make::DICT,
        make::message(&[(1, ENTRIES as u64)]),
        vec![numbers(2), values],
        &[],
    );
    let segment = make::segment(root, &[&bytes, &offsets, &[0, 1, 2, 3]]);
    let column = make::flat(ENTRIES as u64, 0);
    assert_counted(File::of(
        make::utf8(),
        ENTRIES as u64,
        column,
        vec![segment],
    ));
}

#[test]
fn the_values_of_runs_and_the_batch_of_them_share_the_budget() {
    let (values, bytes, offsets) = texts();
    let root = make::node(
        make::RUNEND,
        make::message(&[(2, ENTRIES as u64)]),
        vec![numbers(2), values],
        &[],
    );
    let segment = make::segment(root, &[&bytes, &offsets, &[1, 2, 3, 4]]);
    let column = make::flat(ENTRIES as u64, 0);
    assert_counted(File::of(
        make::utf8(),
        ENTRIES as u64,
        column,
        vec![segment],
    ));
}

/// Four rows of eight codes of `vortex.onpair`, each row `abc`: 12 bytes of text, and three
/// bytes a code while the codes become their tokens.
#[test]
fn onpairs_codes_count_against_the_budget_while_they_are_held() {
    let metadata = make::message(&[(3, 2), (4, 8)]);
    let root = make::node(
        make::ONPAIR,
        metadata,
        vec![numbers(1), numbers(2), numbers(3), numbers(4)],
        &[0],
    );
    let codes = [0, 1, 0, 1, 0, 1, 0, 1];
    let segment = make::segment(
        root,
        &[b"abc", &[0, 2, 3], &codes, &[0, 2, 4, 6, 8], &[3; 4]],
    );
    let len = segment.len();
    let file = File::of(make::utf8(), 4, make::flat(4, 0), vec![segment]).bytes();
    let read = |spare: usize| {
        let run = Run {
            batch_rows: 4,
            memory_bytes: len + 5 * 4 + spare,
            ..Run::default()
        };
        batch_rows(&file, &run)
    };
    // Two tokens of three bytes, each with an end and a presence, and what is copied past them.
    let tokens = 3 + 2 * 5 + 16;
    assert_eq!(read(tokens + 12 + 3 * 8), Ok(vec![4]));
    assert_ne!(read(tokens + 12 + 3 * 8 - 1), Ok(vec![4]));
}

/// A file of the rows of [`texts`].
fn plain_texts() -> Vec<u8> {
    let (node, bytes, offsets) = texts();
    let segment = make::segment(node, &[&bytes, &offsets]);
    let column = make::flat(ENTRIES as u64, 0);
    File::of(make::utf8(), ENTRIES as u64, column, vec![segment]).bytes()
}

/// How long a file's text is once read is not in its footer.
#[test]
fn a_batch_holds_as_many_rows_as_their_text_has_room_for() {
    let file = plain_texts();
    let segment = columns(&file)[0].chunks[0].segment;
    let fixed = segment.len as usize + 5 * ENTRIES;
    let rows = |memory_bytes, text_bytes| {
        let run = Run {
            batch_rows: ENTRIES,
            memory_bytes,
            text_bytes,
            ..Run::default()
        };
        batch_rows(&file, &run)
    };
    let much = 1 << 30;
    assert_eq!(rows(much, much), Ok(vec![4]));
    assert_eq!(rows(much, 2 * ENTRY), Ok(vec![2, 2]));
    assert_eq!(rows(fixed + 3 * ENTRY, much), Ok(vec![2, 2]));
    assert_eq!(rows(fixed + ENTRY, ENTRY), Ok(vec![1; 4]));
    for short in [rows(much, ENTRY - 1), rows(fixed + ENTRY - 1, much)] {
        assert!(
            short.as_ref().is_err_and(|error| error.contains("text")),
            "{short:?}"
        );
    }
}

#[test]
fn a_segment_that_does_not_fit_is_named() {
    let file = plain_texts();
    let whole = footer(&file, 1 << 16).expect("a footer");
    let footer = whole.only(&[0]).expect("a column read");
    let segment = footer.columns[0].chunks[0].segment.len as usize;
    let least = segment + 5 * ENTRIES;
    assert_eq!(footer.least_bytes(ENTRIES, least).ok(), Some(least));
    let error = footer
        .least_bytes(ENTRIES, least - 1)
        .map_err(|e| e.to_string());
    let why = format!(
        "has {} for it. Column c takes {least}, and its largest segment",
        least - 1
    );
    assert!(error.as_ref().is_err_and(|e| e.contains(&why)), "{error:?}");
}
