//! Every byte of text held, of dictionaries, of the batch and on the way to it, counts against
//! the one budget.

#[path = "support/make.rs"]
mod make;
mod support;

use make::File;
use support::{scan, Run};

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

/// The file reads with room for two of each entry and is refused with room for one: what is
/// held and what comes of it are counted together.
fn assert_counted(file: File) {
    let segments: usize = file.segments.iter().map(Vec::len).sum();
    let file = file.bytes();
    let read = |spare: usize| {
        let run = Run {
            batch_rows: ENTRIES,
            memory_bytes: segments + 5 * ENTRIES + spare,
            ..Run::default()
        };
        scan(&file, &[0], &run).map(|read| read[0].rows)
    };
    assert_eq!(read(TWICE).map_err(|e| e.to_string()), Ok(ENTRIES as u64));
    let error = read(ONCE).err().map(|error| error.to_string());
    assert!(
        error.as_ref().is_some_and(|e| e.contains("budget")),
        "held the text twice in room for it once: {error:?}"
    );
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
        scan(&file, &[0], &run)
            .map(|read| read[0].rows)
            .map_err(|error| error.to_string())
    };
    assert_eq!(read(12 + 3 * 8), Ok(4));
    let short = read(12 + 3 * 8 - 1);
    assert!(
        short.as_ref().is_err_and(|error| error.contains("budget")),
        "{short:?}"
    );
}
