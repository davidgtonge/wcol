//! What a file claims is bounded, so that reading it costs no more than its bytes, however its
//! parts are shared.

#[path = "support/make.rs"]
mod make;
mod support;

use make::{Fb, File};
use support::{footer, text};

const ROWS: usize = 4;

/// `ROWS` numbers of one byte each, in the segment's buffer `buffer`.
fn numbers(buffer: u16) -> Fb {
    make::node(make::PRIMITIVE, Vec::new(), Vec::new(), &[buffer])
}

/// A file of one text column whose one segment holds `root`.
fn one_segment(root: Fb, buffers: &[&[u8]]) -> File {
    let segment = make::segment(root, buffers);
    let column = make::flat(ROWS as u64, 0);
    File::of(make::utf8(), ROWS as u64, column, vec![segment])
}

/// The values `a` to `d`, as a `vortex.varbin` array of the buffers from `first`.
fn letters(first: u16) -> Fb {
    make::node(make::VARBIN, Vec::new(), vec![numbers(first + 1)], &[first])
}
const LETTERS: &[u8] = b"abcd";
const OFFSETS: &[u8] = &[0, 1, 2, 3, 4];

fn read(file: File) -> Result<Vec<String>, String> {
    let rows = text(&file.bytes()).map_err(|error| error.to_string())?;
    Ok(rows
        .into_iter()
        .map(|row| match row {
            Some(value) => String::from_utf8_lossy(&value).into_owned(),
            None => "NULL".to_string(),
        })
        .collect())
}

fn assert_refused<T: std::fmt::Debug>(read: Result<T, String>, why: &str) {
    assert!(
        read.as_ref().is_err_and(|error| error.contains(why)),
        "want {why:?}, got {read:?}"
    );
}

/// An array of `fields` fields of metadata, each of no meaning to it.
fn varbin_with_metadata(fields: usize) -> File {
    let metadata = make::message(&vec![(9, 1); fields]);
    let root = make::node(make::VARBIN, metadata, vec![numbers(1)], &[0]);
    one_segment(root, &[LETTERS, OFFSETS])
}

/// Metadata is walked for each field asked of it, by each array that shares it, in each batch.
#[test]
fn metadata_of_more_fields_than_a_writer_gives_is_refused() {
    assert_eq!(read(varbin_with_metadata(32)), Ok(words("a b c d")));
    assert_refused(read(varbin_with_metadata(33)), "fields");
}

fn words(words: &str) -> Vec<String> {
    words.split(' ').map(String::from).collect()
}

/// FSST of `symbols` symbols of one byte, whose four values are one code each.
fn fsst(symbols: usize) -> File {
    let table: Vec<u8> = (0..symbols)
        .flat_map(|i| [b'a' + (i % 26) as u8, 0, 0, 0, 0, 0, 0, 0])
        .collect();
    let root = make::node(
        make::FSST,
        Vec::new(),
        vec![numbers(3), numbers(4)],
        &[0, 1, 2],
    );
    one_segment(
        root,
        &[
            &table,
            &vec![1; symbols],
            &[0, 1, 2, 3],
            &[1; ROWS],
            OFFSETS,
        ],
    )
}

/// A symbol table is checked in each batch, and its codes name 255 symbols at most.
#[test]
fn a_symbol_table_larger_than_its_codes_can_name_is_refused() {
    assert_eq!(read(fsst(255)), Ok(words("a b c d")));
    assert_refused(read(fsst(256)), "symbol table");
}

/// Each step of a search of run ends decodes one of them, which of a dictionary is all of it.
#[test]
fn run_ends_held_in_a_dictionary_are_refused() {
    let ends = make::node(
        make::DICT,
        make::message(&[(1, ROWS as u64)]),
        vec![numbers(2), numbers(2 + 1)],
        &[],
    );
    let root = make::node(
        make::RUNEND,
        make::message(&[(2, ROWS as u64)]),
        vec![ends, letters(0)],
        &[],
    );
    let file = one_segment(root, &[LETTERS, OFFSETS, &[0, 1, 2, 3], &[1, 2, 3, 4]]);
    assert_refused(read(file), "a dictionary within a search");
}

/// The Parquet scanner's promise: a text column's bytes are lent as they are stored, and what
/// needs them to be UTF-8 checks them.
#[test]
fn text_that_is_not_utf8_is_lent_as_it_is_stored() {
    let bytes = [0xff, 0x80, b'a', 0xc3];
    let file = one_segment(letters(0), &[&bytes, OFFSETS]);
    let lent = text(&file.bytes()).expect("a scan");
    let expected: Vec<Option<Vec<u8>>> = bytes.iter().map(|&byte| Some(vec![byte])).collect();
    assert_eq!(lent, expected);
}

/// `vortex.sparse` text of six rows from the third of its patches' array, patched at rows 1
/// and 4 with `x` and `yz`, over `fill`. One patch lies before the rows.
fn sparse(fill: Option<&[u8]>) -> File {
    // The patches: how many, the offset of their indices, and the indices' type.
    let patches = make::message(&[(1, 3), (2, 2)]);
    // A scalar's string, or its NULL.
    let fill = fill.map_or(make::message(&[(1, 0)]), |fill| make::string(8, fill));
    let values = make::node(make::VARBIN, Vec::new(), vec![numbers(3)], &[2]);
    let root = make::node(
        make::SPARSE,
        make::string(1, &patches),
        vec![numbers(1), values],
        &[0],
    );
    let segment = make::segment(root, &[&fill, &[0, 3, 6], b"!xyz", &[0, 1, 2, 4]]);
    let column = make::flat(6, 0);
    File::of(make::nullable_utf8(), 6, column, vec![segment])
}

#[test]
fn sparse_text_reads_its_fill_and_its_patches() {
    assert_eq!(read(sparse(Some(b"-"))), Ok(words("- x - - yz -")));
    assert_eq!(read(sparse(None)), Ok(words("NULL x NULL NULL yz NULL")));
}

/// OnPair of four values, each the token `ab` and the token `c`, with codes of `codes_type`.
fn on_pair(codes_type: u64) -> File {
    // The lengths', the tokens' offsets', the codes' and the code offsets' types, and how many
    // tokens and codes there are.
    let metadata = make::message(&[(3, 2), (4, 8), (6, codes_type)]);
    let root = make::node(
        make::ONPAIR,
        metadata,
        vec![numbers(1), numbers(2), numbers(3), numbers(4)],
        &[0],
    );
    let width = 1 << codes_type;
    let codes: Vec<u8> = (0..8u64)
        .flat_map(|i| (i % 2).to_le_bytes()[..width].to_vec())
        .collect();
    one_segment(
        root,
        &[b"abc", &[0, 2, 3], &codes, &[0, 2, 4, 6, 8], &[3; ROWS]],
    )
}

#[test]
fn onpair_text_reads_with_codes_as_wide_as_a_token() {
    let expected = words("abc abc abc abc");
    assert_eq!(read(on_pair(0)), Ok(expected.clone()));
    assert_eq!(read(on_pair(1)), Ok(expected));
    assert_refused(read(on_pair(2)), "codes wider than a token's number");
}

/// `count` IDs, the first of `len` bytes.
fn specs(ids: &[&str], count: usize, len: usize) -> Fb {
    let mut ids: Vec<Vec<u8>> = ids.iter().map(|id| id.as_bytes().to_vec()).collect();
    ids.resize(count, b"vortex.other".to_vec());
    ids[count - 1] = vec![b'x'; len];
    Fb::Vector(ids.iter().map(|id| make::name(id)).collect())
}

#[test]
fn a_footer_may_list_so_many_ids_of_so_many_bytes_and_no_more() {
    let open = |set: &dyn Fn(&mut File, Fb), ids: &[&str], count, len| {
        let mut file = one_segment(letters(0), &[LETTERS, OFFSETS]);
        set(&mut file, specs(ids, count, len));
        let file = file.bytes();
        footer(&file, file.len())
            .map(drop)
            .map_err(|error| error.to_string())
    };
    let arrays = |file: &mut File, specs| file.array_specs = specs;
    let layouts = |file: &mut File, specs| file.layout_specs = specs;
    let flat = ["vortex.struct", "vortex.flat"];
    for (set, ids) in [
        (&arrays as &dyn Fn(&mut File, Fb), &[][..]),
        (&layouts, &flat[..]),
    ] {
        assert_eq!(open(set, ids, 1024, 64), Ok(()));
        assert_refused(open(set, ids, 1025, 64), "more than 1,024 IDs");
        assert_refused(open(set, ids, 1024, 65), "an ID of more than 64 bytes");
    }
}
