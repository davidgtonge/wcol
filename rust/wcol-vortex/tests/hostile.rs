//! What a file claims is bounded, so that reading it costs no more than its bytes, however its
//! parts are shared.

#[path = "support/make.rs"]
mod make;
mod support;

use make::{Fb, File};
use support::{batches, footer, text, Run};
use wcol_data::{FloatValues, WcolColumn};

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

/// The numbers of a file whose one segment holds `root`, of type `ty`.
fn read_numbers(ty: Fb, root: Fb, buffers: &[&[u8]]) -> Result<Vec<i64>, String> {
    let rows = read_nullable(ty, root, buffers)?;
    Ok(rows.into_iter().map(|row| row.expect("no NULL")).collect())
}

/// The same, `None` for NULL.
fn read_nullable(ty: Fb, root: Fb, buffers: &[&[u8]]) -> Result<Vec<Option<i64>>, String> {
    let segment = make::segment(root, buffers);
    let file = File::of(ty, ROWS as u64, make::flat(ROWS as u64, 0), vec![segment]).bytes();
    let mut rows = Vec::new();
    batches(&file, &[0], &Run::default(), |batch| {
        let WcolColumn::I64 {
            values, present, ..
        } = batch.column(0)
        else {
            panic!("no numbers");
        };
        rows.extend((0..batch.rows).map(|row| (present[row] != 0).then(|| values.get(row))));
    })
    .map_err(|error| error.to_string())?;
    Ok(rows)
}

/// What is added to numbers of eight bits wraps as they do, whatever they are lent as.
#[test]
fn a_frame_of_reference_wraps_at_its_types_width() {
    // -128 as `sint64`, and what a writer adds it to: up to 255, as its type has them.
    let root = make::node(
        make::FRAME,
        make::message(&[(3, 255)]),
        vec![numbers(0)],
        &[],
    );
    let read = read_numbers(make::i8_type(), root, &[&[0, 1, 128, 255]]);
    assert_eq!(read, Ok(vec![-128, -127, 0, 127]));
}

#[test]
fn a_numbers_code_past_its_dictionary_is_an_error() {
    let of = |codes: [u8; ROWS]| {
        let metadata = make::message(&[(1, 2)]);
        let root = make::node(make::DICT, metadata, vec![numbers(0), numbers(1)], &[]);
        read_numbers(make::u8_type(), root, &[&codes, &[7, 9]])
    };
    assert_eq!(of([0, 1, 1, 0]), Ok(vec![7, 9, 9, 7]));
    assert_refused(of([0, 1, 2, 0]), "a code past its dictionary");
}

#[test]
fn codes_of_64_bits_are_refused() {
    // Of type `u64`.
    let metadata = make::message(&[(1, 2), (2, 3)]);
    let root = make::node(make::DICT, metadata, vec![numbers(0), numbers(1)], &[]);
    let read = read_numbers(make::u8_type(), root, &[&[0; 8 * ROWS], &[7, 9]]);
    assert_refused(read, "a dictionary of signed or 64-bit codes");
}

/// Runs that say they start further on than a row's number can.
#[test]
fn runs_cut_past_a_rows_number_are_an_error() {
    let of = |offset: u64| {
        let metadata = make::message(&[(2, 2), (3, offset)]);
        let root = make::node(make::RUNEND, metadata, vec![numbers(0), numbers(1)], &[]);
        read_numbers(make::u8_type(), root, &[&[3, 6], &[7, 9]])
    };
    assert_eq!(of(2), Ok(vec![7, 9, 9, 9]));
    assert_refused(of(3), "run ends short of the rows");
    assert_refused(of(u64::MAX - 1), "an array cut past its rows");
}

/// OnPair of four values of `codes`, two each, which are said to have so many bytes.
fn on_pair_of(tokens: &[&str], codes: [u8; 8], lengths: [u8; ROWS]) -> File {
    let metadata = make::message(&[(3, tokens.len() as u64), (4, 8)]);
    let children = vec![numbers(1), numbers(2), numbers(3), numbers(4)];
    let root = make::node(make::ONPAIR, metadata, children, &[0]);
    let mut places = vec![0];
    for token in tokens {
        places.push(places[places.len() - 1] + token.len() as u8);
    }
    let bytes = tokens.concat();
    let buffers = [
        bytes.as_bytes(),
        &places,
        &codes,
        &[0, 2, 4, 6, 8],
        &lengths,
    ];
    one_segment(root, &buffers)
}

/// A token is copied 16 bytes at a time, which may be more than it has, or fewer.
#[test]
fn onpair_tokens_of_any_length_are_joined() {
    let long = "a token that is longer than sixteen bytes";
    let tokens = [long, "b", "exactly sixteen.", ""];
    let codes = [0, 1, 1, 0, 2, 2, 3, 1];
    let values =
        [[long, "b"], ["b", long], [tokens[2], tokens[2]], ["", "b"]].map(|of| of.concat());
    let lengths = [0, 1, 2, 3].map(|row: usize| values[row].len() as u8);
    let read_back = read(on_pair_of(&tokens, codes, lengths)).expect("the values");
    assert_eq!(read_back, values);

    for row in 0..ROWS {
        for wrong in [-1, 1] {
            let mut lengths = lengths;
            lengths[row] = lengths[row].wrapping_add_signed(wrong);
            let why = "a value of another length than said";
            assert_refused(read(on_pair_of(&tokens, codes, lengths)), why);
        }
    }
    // So short that the next token would be copied past the bytes there are.
    let mut short = lengths;
    short[2] = 2;
    short[3] = 0;
    let why = "a value of another length than said";
    assert_refused(read(on_pair_of(&tokens, codes, short)), why);

    let past = [0, 1, 1, 0, 2, 2, 4, 1];
    assert_refused(
        read(on_pair_of(&tokens, past, lengths)),
        "a code past the tokens",
    );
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

/// A file of two columns, `c` of `ty` in the layout `column` and `d` of text.
fn beside(ty: Fb, column: Fb) -> Vec<u8> {
    let mut file = one_segment(letters(0), &[LETTERS, OFFSETS]);
    file.names = Fb::Vector(vec![Fb::Bytes(b"c".to_vec()), Fb::Bytes(b"d".to_vec())]);
    file.types = Fb::Vector(vec![ty, make::utf8()]);
    file.columns = Fb::Vector(vec![column, make::flat(ROWS as u64, 0)]);
    file.bytes()
}

/// A column that is not read does not keep the others from being, and a damaged one does.
#[test]
fn a_column_not_read_is_refused_alone() {
    let read = |file: &[u8], column| {
        let read = support::scan(file, &[column], &Run::default());
        read.map(|read| read[0].rows).map_err(|e| e.to_string())
    };
    let flat = || make::flat(ROWS as u64, 0);
    let other = make::layout(make::OTHER, ROWS as u64, Vec::new(), Fb::Vector(Vec::new()));
    for (ty, column, what) in [
        (
            make::extension(b"a.type", &[], make::u8_type()),
            flat(),
            "a column of the extension type a.type",
        ),
        (
            make::extension(&[b'x'; 65], &[], make::u8_type()),
            flat(),
            "an ID of more than 64 bytes",
        ),
        (make::utf8(), other, "the layout vortex.other"),
    ] {
        let file = beside(ty, column);
        let why = format!("column c: Vortex: {what} is not read");
        assert_eq!(read(&file, 0), Err(why));
        assert_eq!(read(&file, 1), Ok(ROWS as u64));
    }
    // Both columns' rows in one segment.
    let why = "column d: damaged Vortex file: a segment in two layouts";
    assert_eq!(read(&beside(make::utf8(), flat()), 0), Err(why.into()));
}

/// The bits of the floats, `None` for NULL, of a file of `ROWS` of `width` bits that `root` holds.
fn read_floats(width: usize, root: Fb, buffers: &[&[u8]]) -> Result<Vec<Option<u64>>, String> {
    let segment = make::segment(root, buffers);
    let column = make::flat(ROWS as u64, 0);
    let file = File::of(make::float_type(width), ROWS as u64, column, vec![segment]).bytes();
    let mut rows = Vec::new();
    batches(&file, &[0], &Run::default(), |batch| {
        let WcolColumn::F64 {
            values, present, ..
        } = batch.column(0)
        else {
            panic!("no floats");
        };
        rows.extend((0..batch.rows).map(|row| {
            let bits = match values {
                FloatValues::F32(values) => u64::from(values[row].to_bits()),
                FloatValues::F64(values) => values[row].to_bits(),
            };
            (present[row] != 0).then_some(bits)
        }));
    })
    .map_err(|error| error.to_string())?;
    Ok(rows)
}

/// What a test makes of an array of floats, and what it breaks: the integers or the left parts of
/// `vortex.alp` and `vortex.alprd`, whose third row is NULL, and the patches over them.
struct Floats {
    width: usize,
    metadata: Vec<u8>,
    /// The patches there are said to be, and the rows they say they are of.
    patches: u64,
    rows: Vec<u8>,
    values: Vec<u8>,
    children: usize,
}

fn le<const N: usize>(numbers: &[u64]) -> Vec<u8> {
    let bytes = numbers.iter().flat_map(|n| n.to_le_bytes()[..N].to_vec());
    bytes.collect()
}

impl Floats {
    /// The children after the first `before`: the patches' rows and values.
    fn patched(&self, before: Vec<Fb>, first: u16) -> Vec<Fb> {
        let mut children = before;
        children.extend([numbers(first), numbers(first + 1)]);
        children.truncate(self.children);
        children
    }

    /// The metadata's own fields, and the patches' as field `number`.
    fn metadata(&self, number: u8) -> Vec<u8> {
        let patches = make::message(&[(1, self.patches)]);
        [self.metadata.clone(), make::string(number, &patches)].concat()
    }

    /// 125, 250, NULL and 500, by the exponents 2 and 0, as `vortex.alp`.
    fn alp(&self) -> Result<Vec<Option<u64>>, String> {
        let valid = make::node(make::BOOL, Vec::new(), Vec::new(), &[1]);
        let whole = make::node(make::PRIMITIVE, Vec::new(), vec![valid], &[0]);
        let children = self.patched(vec![whole], 2);
        let root = make::node(make::ALP, self.metadata(3), children, &[]);
        let whole = match self.width {
            32 => le::<4>(&[125, 250, 9, 500]),
            _ => le::<8>(&[125, 250, 9, 500]),
        };
        let buffers = [&whole[..], &[0b1011], &self.rows, &self.values];
        read_floats(self.width, root, &buffers)
    }

    /// Of `right` bits on the right and the codes 0, 1, NULL and 0 on the left, as `vortex.alprd`.
    fn alprd(&self) -> Result<Vec<Option<u64>>, String> {
        let valid = make::node(make::BOOL, Vec::new(), Vec::new(), &[1]);
        let left = make::node(make::PRIMITIVE, Vec::new(), vec![valid], &[0]);
        let children = self.patched(vec![left, numbers(2)], 3);
        let root = make::node(make::ALPRD, self.metadata(5), children, &[]);
        let right = match self.width {
            32 => le::<4>(&[1, 2, 3, 4]),
            _ => le::<8>(&[1, 2, 3, 4]),
        };
        let codes = le::<2>(&[0, 1, 99, 0]);
        let buffers = [&codes[..], &[0b1011], &right, &self.rows, &self.values];
        read_floats(self.width, root, &buffers)
    }
}

/// An `alp` array of two patches: over its second row, and over its third, which stays NULL.
fn alp(width: usize) -> Floats {
    let (bits, nan) = (f64::to_bits, f32::to_bits(f32::NAN));
    Floats {
        width,
        metadata: make::message(&[(1, 2)]),
        patches: 2,
        rows: vec![1, 2],
        values: match width {
            32 => le::<4>(&[u64::from(nan), 7]),
            _ => le::<8>(&[bits(-0.0), 7]),
        },
        children: 3,
    }
}

/// An `alprd` one of the same, whose left parts take 12 bits.
fn alprd(width: usize) -> Floats {
    Floats {
        width,
        metadata: alprd_metadata(width as u64 - 12, 2, &[0x3ff, 0x400], 1),
        patches: 2,
        rows: vec![1, 2],
        values: le::<2>(&[0xabc, 7]),
        children: 4,
    }
}

fn alprd_metadata(right: u64, len: u64, left: &[u64], ptype: u64) -> Vec<u8> {
    let entries: Vec<u8> = left
        .iter()
        .flat_map(|&entry| make::message(&[(0, entry)])[1..].to_vec())
        .collect();
    let (before, after) = (
        make::message(&[(1, right), (2, len)]),
        make::message(&[(4, ptype)]),
    );
    [before, make::string(3, &entries), after].concat()
}

#[test]
fn floats_held_as_integers_read_to_the_bit() {
    let of = |values: [f64; 2]| values.map(|value| Some(value.to_bits()));
    let [first, last] = of([1.25, 5.0]);
    let read = alp(64).alp();
    assert_eq!(
        read,
        Ok(vec![first, Some((-0.0_f64).to_bits()), None, last])
    );
    let [first, nan, last] = [1.25, f32::NAN, 5.0].map(|value| Some(u64::from(value.to_bits())));
    assert_eq!(alp(32).alp(), Ok(vec![first, nan, None, last]));
}

#[test]
fn floats_held_in_two_parts_read_to_the_bit() {
    for width in [32, 64] {
        let of = |left: u64, right: u64| Some(left << (width - 12) | right);
        let read = alprd(width).alprd();
        let want = vec![of(0x3ff, 1), of(0xabc, 2), None, of(0x3ff, 4)];
        assert_eq!(read, Ok(want), "{width}");
        // The writer's own patches have a code of the dictionary under them, and a file's may not.
        let whole = Floats {
            metadata: alprd_metadata(width as u64 - 12, 1, &[0x3ff], 1),
            ..alprd(width)
        };
        assert_refused(whole.alprd(), "a code past its dictionary");
    }
}

/// What is wrong of either encoding's patches, and of the number of its children.
#[test]
fn damaged_patches_of_floats_are_errors() {
    type Breaks = fn(Floats) -> Floats;
    let broken: [(Breaks, &str); 9] = [
        (
            |of| Floats {
                rows: vec![1, 1],
                ..of
            },
            "patches out of order",
        ),
        (
            |of| Floats {
                rows: vec![1, 4],
                ..of
            },
            "patches out of order",
        ),
        (
            |of| Floats {
                rows: vec![2, 1],
                ..of
            },
            "patches out of order",
        ),
        (
            |of| Floats { patches: 3, ..of },
            "a buffer of another length than its array",
        ),
        (
            |of| Floats {
                patches: u64::MAX,
                ..of
            },
            "a buffer of another length than its array",
        ),
        (
            |of| Floats {
                rows: vec![1],
                ..of
            },
            "a buffer of another length than its array",
        ),
        (
            |of| Floats {
                values: vec![0; 3],
                ..of
            },
            "a buffer of another length than its array",
        ),
        (
            |of| Floats {
                children: of.children - 1,
                ..of
            },
            "an array lacks a child",
        ),
        (|of| Floats { children: 0, ..of }, "an array lacks a child"),
    ];
    for width in [32, 64] {
        for (breaks, why) in &broken {
            assert_refused(breaks(alp(width)).alp(), why);
            assert_refused(breaks(alprd(width)).alprd(), why);
        }
    }
}

#[test]
fn exponents_past_a_floats_are_errors() {
    for (width, most) in [(32, 10), (64, 18)] {
        for number in [1, 2] {
            let of = |exponent| Floats {
                metadata: make::message(&[(number, exponent)]),
                ..alp(width)
            };
            assert!(of(most).alp().is_ok());
            for past in [most + 1, 256, u64::MAX] {
                assert_refused(of(past).alp(), "an exponent past its type's");
            }
        }
    }
}

#[test]
fn parts_of_floats_that_do_not_fit_are_errors() {
    for width in [32, 64] {
        let of = |right, len, left: &[u64], ptype| {
            let metadata = alprd_metadata(right, len, left, ptype);
            Floats {
                metadata,
                ..alprd(width)
            }
            .alprd()
        };
        let bits = width as u64;
        let two = [0x3ff, 0x400];
        assert!(of(bits - 12, 2, &two, 1).is_ok());
        for right in [0, bits - 17, bits, 256 + bits - 12, u64::MAX] {
            assert_refused(of(right, 2, &two, 1), "parts of an impossible width");
        }
        assert_refused(of(bits - 12, 2, &two, 2), "parts of an impossible width");
        // More entries than the writer gives, fewer than it says, and one too wide.
        assert_refused(
            of(bits - 12, 9, &[1; 9], 1),
            "parts of a dictionary of the wrong size",
        );
        assert_refused(
            of(bits - 12, 3, &two, 1),
            "parts of a dictionary of the wrong size",
        );
        assert_refused(
            of(bits - 12, 2, &[1, 1 << 12], 1),
            "a part wider than its bits",
        );
        let patch = Floats {
            values: le::<2>(&[1 << 12, 7]),
            ..alprd(width)
        };
        assert_refused(patch.alprd(), "a part wider than its bits");
    }
}

#[test]
fn integers_are_not_held_as_floats_are() {
    for encoding in [make::ALP, make::ALPRD] {
        let root = make::node(encoding, Vec::new(), vec![numbers(0), numbers(0)], &[]);
        assert_refused(
            read_numbers(make::u8_type(), root, &[&[0; ROWS]]),
            "integers held as floats",
        );
    }
}

/// A type is refused by its name, or by what of it is not read, and a file with one opens.
#[test]
fn a_type_that_is_not_read_is_named() {
    let of = |id: &str, metadata: &[u8], bits| {
        make::extension(id.as_bytes(), metadata, make::integer(bits))
    };
    let form = |id| format!("the type vortex.{id} in this form");
    let digits = |of, after| format!("decimals of {of} digits, {after} of them after the point,");
    for (ty, what) in [
        (of("vortex.date", &[2], 64), "dates in milliseconds".into()),
        (of("vortex.time", &[3], 32), "times in seconds".into()),
        (of("vortex.date", &[4], 64), form("date")),
        (of("vortex.date", &[], 32), form("date")),
        (of("vortex.time", &[1], 32), form("time")),
        (of("vortex.time", &[4], 64), form("time")),
        (of("vortex.timestamp", &[1], 64), form("timestamp")),
        (of("vortex.timestamp", &[1, 0, 0], 32), form("timestamp")),
        (of("vortex.timestamp", &[4, 0, 0], 64), form("timestamp")),
        (
            of("vortex.timestamp", b"\x01\x04\0UTC", 64),
            form("timestamp"),
        ),
        (make::decimal(19, 2), digits(19, 2)),
        (make::decimal(0, 0), digits(0, 0)),
        (make::decimal(4, 5), digits(4, 5)),
        (make::decimal(4, -1), digits(4, -1)),
    ] {
        let file = beside(ty, make::flat(ROWS as u64, 0));
        let read = |column| support::scan(&file, &[column], &Run::default());
        let why = read(0).err().map(|error| error.to_string());
        let want = format!("column c: Vortex: a column of {what} is not read");
        assert_eq!(why, Some(want));
        assert!(read(1).is_ok(), "{what}");
    }
}

fn timestamp_in_milliseconds() -> Fb {
    make::extension(b"vortex.timestamp", &[2, 0, 0], make::integer(64))
}

/// Timestamps of `days`, `seconds` and `rest`, each of its type, and with a NULL in the third row.
fn in_parts(
    types: [u64; 3],
    [days, seconds, rest]: [&[u8]; 3],
) -> Result<Vec<Option<i64>>, String> {
    let metadata = make::message(&[(1, types[0]), (2, types[1]), (3, types[2])]);
    let valid = make::node(make::BOOL, Vec::new(), Vec::new(), &[1]);
    let whole = make::node(make::PRIMITIVE, Vec::new(), vec![valid], &[0]);
    let children = vec![whole, numbers(2), numbers(3)];
    let root = make::node(make::PARTS, metadata, children, &[]);
    let buffers = [days, &[0b1011], seconds, rest];
    read_nullable(timestamp_in_milliseconds(), root, &buffers)
}

const I8: u64 = 4;
const I64: u64 = 7;

#[test]
fn timestamps_held_in_parts_are_added_up() {
    let small = [1, 2, 3, 4];
    let read = in_parts([I8, 0, 0], [&[0, 1, 9, 0xff], &small, &small]);
    let day = 86_400_000;
    let want = vec![Some(1001), Some(day + 2002), None, Some(4004 - day)];
    assert_eq!(read, Ok(want));
    // The most days that fit, and one that does not: where it is NULL it may be anything.
    let most = i64::MAX / day;
    let of = |days: [i64; 4]| {
        let days: Vec<u8> = days.iter().flat_map(|day| day.to_le_bytes()).collect();
        in_parts([I64, 0, 0], [&days, &small, &small])
    };
    let want = vec![
        Some(most * day + 1001),
        Some(2002 - most * day),
        None,
        Some(4004),
    ];
    assert_eq!(of([most, -most, i64::MAX, 0]), Ok(want));
    for past in [most + 1, -most - 2, i64::MAX, i64::MIN] {
        assert_refused(of([0, past, 0, 0]), "a time past its type's");
    }
}

#[test]
fn damaged_parts_of_timestamps_are_errors() {
    let four: &[u8] = &[1, 2, 3, 4];
    let short = "a buffer of another length than its array";
    assert_refused(in_parts([I8, 0, 0], [four, &four[1..], four]), short);
    assert_refused(in_parts([I8, 0, 0], [four, four, &[0; 5]]), short);
    // `u64` and `f32`, whose values are not those of a signed number.
    for types in [[3, 0, 0], [I8, 3, 0], [I8, 0, 9]] {
        assert_refused(in_parts(types, [four; 3]), "a time in parts of this type");
    }
    // Of a type that is not in units of a second, and within another.
    let parts = |child| {
        let metadata = make::message(&[(1, I64)]);
        make::node(
            make::PARTS,
            metadata,
            vec![child, numbers(0), numbers(0)],
            &[],
        )
    };
    let another = "a time in parts in a column of another type";
    let read = read_numbers(make::integer(64), parts(numbers(0)), &[four]);
    assert_refused(read, another);
    let nested = parts(parts(numbers(0)));
    let read = read_numbers(timestamp_in_milliseconds(), nested, &[four]);
    assert_refused(read, another);
    let root = make::node(make::PARTS, Vec::new(), vec![numbers(0), numbers(0)], &[]);
    let read = read_numbers(timestamp_in_milliseconds(), root, &[four]);
    assert_refused(read, "an array lacks a child");
}

/// Decimals of `precision` digits whose array is of `encoding` and `metadata`.
fn decimals(
    precision: u8,
    encoding: u16,
    metadata: &[(u8, u64)],
    held: &[u8],
) -> Result<Vec<i64>, String> {
    let (children, buffers): (_, &[u16]) = match encoding {
        make::DECIMAL => (Vec::new(), &[0]),
        _ => (vec![numbers(0)], &[]),
    };
    let root = make::node(encoding, make::message(metadata), children, buffers);
    read_numbers(make::decimal(precision, 2), root, &[held])
}

#[test]
fn decimals_of_every_width_read() {
    let wide = "decimals wider than their digits";
    let want = [-5_i64, 99, 0, -128];
    for precision in [4, 9, 10, 18] {
        let most = if precision > 9 { 3 } else { 2 };
        for width in 0..=most {
            let held = want
                .iter()
                .flat_map(|n| n.to_le_bytes()[..1 << width].to_vec());
            let held: Vec<u8> = held.collect();
            for (encoding, ty) in [(make::DECIMAL, width), (make::DECIMAL_PARTS, I8 + width)] {
                let read = decimals(precision, encoding, &[(1, ty)], &held);
                assert_eq!(
                    read,
                    Ok(want.to_vec()),
                    "{precision} digits of width {width}"
                );
            }
        }
        for width in most + 1..=5 {
            let read = decimals(precision, make::DECIMAL, &[(1, width)], &[0; 128]);
            assert_refused(read, wide);
        }
    }
    let read = decimals(9, make::DECIMAL_PARTS, &[(1, I64)], &[0; 32]);
    assert_refused(read, wide);
}

#[test]
fn damaged_decimals_are_errors() {
    let four = [0; 4];
    let signed = "decimals of other than signed integers";
    for (encoding, metadata, why) in [
        (make::DECIMAL, &[(1, 6)][..], "decimals of an unknown width"),
        (
            make::DECIMAL,
            &[(1, u64::MAX)],
            "decimals of an unknown width",
        ),
        (
            make::DECIMAL,
            &[(1, 1)],
            "a buffer of another length than its array",
        ),
        (make::DECIMAL_PARTS, &[(1, 0)], signed),
        (make::DECIMAL_PARTS, &[(1, 9)], signed),
        (
            make::DECIMAL_PARTS,
            &[(1, I8), (2, 1)],
            "decimals in several parts",
        ),
    ] {
        assert_refused(decimals(9, encoding, metadata, &four), why);
    }
}

/// A constant decimal is written as its bytes, of any width.
#[test]
fn constant_decimals_read_if_they_fit() {
    let constant = |precision, bytes: &[u8]| {
        let root = make::node(make::CONSTANT, Vec::new(), Vec::new(), &[0]);
        let scalar = make::string(8, bytes);
        read_numbers(make::decimal(precision, 2), root, &[&scalar])
    };
    let of = |bytes: &[u8]| constant(9, bytes);
    let wide = |n: i128| of(&n.to_le_bytes());
    assert_eq!(of(&[0xfb]), Ok(vec![-5; ROWS]));
    assert_eq!(of(&300_i16.to_le_bytes()), Ok(vec![300; ROWS]));
    assert_eq!(wide(-999_999_999), Ok(vec![-999_999_999; ROWS]));
    let past = "a decimal past its digits";
    for value in [1 << 31, -(1 << 31) - 1, 1 << 64, i128::MAX, i128::MIN] {
        assert_refused(wide(value), past);
    }
    // Past 64 bits by the sign alone.
    for value in [1_i128 << 63, -(1 << 63) - 1] {
        assert_refused(constant(18, &value.to_le_bytes()), past);
    }
    for len in [0, 3, 33] {
        assert_refused(of(&vec![0; len]), past);
    }
}
