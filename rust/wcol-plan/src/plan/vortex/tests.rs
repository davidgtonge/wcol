use wcol_vortex::{Chunk, Dictionary, PType, Span, Type};

use super::*;

/// A column of chunks of so many rows, each of a segment of so many bytes.
fn column(id: u32, chunks: &[(u64, u32)]) -> Column {
    let segment = |len| Span { offset: 0, len };
    Column {
        id,
        name: format!("c{id}"),
        ty: Type::Number(PType::I32),
        logical: Logical::None,
        nullable: false,
        chunks: (chunks.iter())
            .map(|&(rows, len)| Chunk {
                rows,
                segment: segment(len),
                dictionary: None,
            })
            .collect(),
        dictionaries: Vec::new(),
        zones: None,
    }
}

/// Where the rows of `columns` are cut.
fn cuts(columns: Vec<Column>) -> Vec<u64> {
    let rows = columns[0].chunks.iter().map(|chunk| chunk.rows).sum();
    let splits = splits(&Footer {
        rows,
        columns,
        arrays: Vec::new(),
    });
    assert_eq!(splits.first().map(|split| split.start), Some(0));
    assert_eq!(splits.last().map(|split| split.end), Some(rows));
    for pair in splits.windows(2) {
        assert_eq!(pair[0].end, pair[1].start, "rows left out or read twice");
    }
    splits[1..].iter().map(|split| split.start).collect()
}

const K: u64 = 1 << 10;

#[test]
fn a_small_file_is_one_split() {
    assert!(cuts(vec![column(0, &[(100 * K, 9), (28 * K, 9)])]).is_empty());
}

#[test]
fn a_cut_is_where_the_most_bytes_of_chunks_end() {
    let small = column(0, &[(128 * K, 10), (128 * K, 10)]);
    let large = column(1, &[(96 * K, 1000), (64 * K, 1000), (96 * K, 1000)]);
    assert_eq!(cuts(vec![small.clone()]), [128 * K]);
    assert_eq!(cuts(vec![large.clone()]), [96 * K, 160 * K]);
    // The large column's ends cut the small one's segments: 10 bytes, where 128 K cuts 1,000.
    assert_eq!(cuts(vec![small, large]), [96 * K, 160 * K]);
    // All of them end here.
    let both = column(2, &[(80 * K, 1), (40 * K, 1), (136 * K, 1)]);
    let whole = column(3, &[(120 * K, 50), (136 * K, 50)]);
    assert_eq!(cuts(vec![both, whole]), [120 * K, 248 * K]);
}

#[test]
fn a_long_chunk_is_cut_at_whole_blocks() {
    let long = column(0, &[(512 * K, 9), (100 * K, 9)]);
    assert_eq!(cuts(vec![long]), [128 * K, 256 * K, 384 * K, 512 * K]);
    // From a place that is no multiple of a block.
    let odd = column(0, &[(100_001, 9), (400_000, 9)]);
    let [first, second, ..] = cuts(vec![odd])[..] else {
        panic!("too few cuts");
    };
    assert_eq!((first, second % BLOCK_ROWS), (100_001, 0));
}

/// Chunks that share a dictionary are best read together.
#[test]
fn a_cut_between_chunks_of_one_dictionary_has_it_read_twice() {
    let mut column = column(0, &[(80 * K, 9), (20 * K, 9), (100 * K, 9)]);
    column.dictionaries = vec![
        Dictionary {
            segment: Span {
                offset: 0,
                len: 500
            },
            len: 7,
            codes: PType::U8,
        };
        2
    ];
    for (chunk, dictionary) in column.chunks.iter_mut().zip([0, 1, 1]) {
        chunk.dictionary = Some(dictionary);
    }
    assert_eq!(cuts(vec![column.clone()])[0], 80 * K);
    for (chunk, dictionary) in column.chunks.iter_mut().zip([0, 0, 1]) {
        chunk.dictionary = Some(dictionary);
    }
    assert_eq!(cuts(vec![column])[0], 100 * K);
}

/// What a file claims of its rows costs its plan nothing.
#[test]
fn a_file_has_so_many_splits_and_no_more() {
    for rows in [100_000_000, 1 << 60, u64::MAX / 2] {
        let splits = cuts(vec![column(0, &[(rows, 9)])]).len() as u64 + 1;
        assert!(
            (MAX_SPLITS / 4..=MAX_SPLITS).contains(&splits),
            "{splits} of {rows}"
        );
    }
}

#[test]
fn no_column_is_one_split() {
    let file = |rows| Footer {
        rows,
        columns: Vec::new(),
        arrays: Vec::new(),
    };
    assert_eq!(splits(&file(1 << 30)).len(), 1);
    assert!(splits(&file(0)).is_empty());
}
