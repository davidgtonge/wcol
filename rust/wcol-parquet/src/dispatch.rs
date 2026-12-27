//! Compose a [`PageKernel`](crate::PageKernel) with a decode consumer. Match happens once per
//! resume block.

use wcol_data::mask::retain_row;
use wcol_predicate::mask;
use wcol_predicate::text::{LikeMatcher, TextPred};

use crate::page::DataPage;
use crate::predicate;
use crate::selection::Selection;
use crate::Counters;
use crate::Malformed;

/// Where a fused kernel marks the rows it reads: the batch's selection, when a filter is running,
/// and the batch's row that the first row read is.
// Two words, so it is passed as the two arguments it replaces, and the kernels take it apart
// before their loops. One struct of everything the kernels share, read through `&mut self`,
// cost the PLAIN byte-array filter 10 instructions a row (Q20, +1.6%).
pub struct Mask<'a> {
    pub selection: Option<&'a mut Selection>,
    pub row_base: usize,
}

/// PLAIN integers of `W` bytes, tested by `pass` where they lie in the page → mask, a word of rows
/// at a time.
pub fn consume_plain_ints<const W: usize>(
    page: &mut DataPage,
    bytes: &[u8],
    present: &mut [u8],
    mask: Mask<'_>,
    pass: impl Fn([u8; W]) -> bool,
    counters: &mut Counters,
) -> Result<usize, Malformed> {
    let (mut selection, row_base) = (mask.selection, mask.row_base);
    let read = page.consume_plain_ints(bytes, present, pass, |row, passed, rows| {
        if let Some(selection) = selection.as_mut() {
            mask::and_bits(&mut selection.words, row_base + row, passed, rows);
        }
    })?;
    counters.plain_simd_rows += read as u64;
    Ok(read)
}

/// Dictionary ids → acceptance lookup → mask. Repeat runs update a range; packed ids a word.
pub fn consume_dict(
    page: &mut DataPage,
    bytes: &[u8],
    present: &mut [u8],
    mask: Mask<'_>,
    mut ids: Option<&mut [u32]>,
    accept: &[u8],
    counters: &mut Counters,
) -> Result<usize, Malformed> {
    let (mut selection, row_base) = (mask.selection, mask.row_base);
    let mut scratch = [0u32; 32];
    page.consume_dict(bytes, present, &mut scratch, |op| match op {
        crate::page::DictEmit::Run { row, id, count } => {
            let pass = accept.get(id as usize).copied().unwrap_or(0) != 0;
            if let Some(selection) = selection.as_mut() {
                predicate::and_dict_run(selection, row_base + row, count, pass);
            }
            if let Some(out) = ids.as_mut() {
                out[row..row + count as usize].fill(id);
            }
            counters.rle_run_rows += u64::from(count);
        }
        crate::page::DictEmit::Block { row, ids: block } => {
            if let Some(selection) = selection.as_mut() {
                predicate::and_dict_ids(selection, row_base + row, block, accept);
            }
            if let Some(out) = ids.as_mut() {
                out[row..row + block.len()].copy_from_slice(block);
            }
            counters.dict_id_rows += block.len() as u64;
        }
        crate::page::DictEmit::Null { row } => {
            if let Some(selection) = selection.as_mut() {
                selection.retain(row_base + row, false);
            }
        }
    })
}

/// Borrowed PLAIN BYTE_ARRAY slices → text predicates → mask. Does not copy into the string buffer.
pub fn consume_plain_bytes(
    page: &mut DataPage,
    bytes: &[u8],
    present: &mut [u8],
    mask: Mask<'_>,
    preds: &[TextPred],
    counters: &mut Counters,
) -> Result<usize, Malformed> {
    match preds {
        [TextPred::Eq(want)] => {
            let want = want.as_ref();
            retain_texts(page, bytes, present, mask, counters, move |text| {
                text == want
            })
        }
        [TextPred::Like {
            matcher: LikeMatcher::Contains(finder),
            negated,
        }] => {
            let (finder, negated) = (finder.as_ref(), *negated);
            retain_texts(page, bytes, present, mask, counters, move |text| {
                finder.find(text).is_some() != negated
            })
        }
        _ => retain_texts(page, bytes, present, mask, counters, move |text| {
            predicate::bytes_pass(preds, text)
        }),
    }
}

/// Keep the rows of `mask` whose text is not NULL and passes.
// A function for each test, and never part of its caller: inlined in `ChunkReader::fill`, whose
// values took the registers, the loop read its own from the stack for every row, and took a few
// instructions a row more or fewer with each change around it (Q20, up to 0.9%).
#[inline(never)]
fn retain_texts(
    page: &mut DataPage,
    bytes: &[u8],
    present: &mut [u8],
    mask: Mask<'_>,
    counters: &mut Counters,
    passes: impl Fn(&[u8]) -> bool,
) -> Result<usize, Malformed> {
    let row_base = mask.row_base;
    let words = mask.selection.map_or(&mut [][..], |s| &mut s.words[..]);
    // Counted in a local and added once: a store through `counters` for each value cost the
    // LIKE filter an instruction a row (Q20, +0.3%).
    let mut searched = 0;
    let read = page.consume_plain_bytes(bytes, present, |row, text| {
        searched += text.map_or(0, <[u8]>::len);
        retain_row(words, row_base + row, text.is_some_and(&passes));
    });
    counters.string_predicate_bytes += searched as u64;
    read
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::page::{Data, DataPage};

    #[test]
    fn plain_ints_are_filtered_in_words_and_counted() {
        let values: Vec<i32> = (0..70).collect();
        let bytes: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
        let mut page = DataPage::new(&bytes, Data::plain_required_int32(70), None).unwrap();
        let (mut present, mut mask) = (vec![0; 40], Selection::all(75));
        let mut counters = Counters::default();
        // The page's rows are the batch's from the fifth on, and its last read is cut short.
        for start in [5, 45] {
            consume_plain_ints(
                &mut page,
                &bytes,
                &mut present,
                Mask {
                    selection: Some(&mut mask),
                    row_base: start,
                },
                |v| (30..=64).contains(&i32::from_le_bytes(v)),
                &mut counters,
            )
            .unwrap();
        }
        let mut kept = Vec::new();
        wcol_data::mask::for_each_set(&mask.words, |row| kept.push(row));
        assert_eq!(kept, (0..5).chain(35..70).collect::<Vec<_>>());
        assert_eq!((counters.plain_simd_rows, counters.dict_id_rows), (70, 0));
    }
}
