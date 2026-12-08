//! Compose a [`PageKernel`] with a decode consumer. Match happens once per resume block.

use std::sync::OnceLock;

use crate::page::DataPage;
use crate::predicate;
use crate::selection::Selection;
use crate::state::PageKernel;
use crate::Counters;
use crate::Malformed;

/// Consume the next rows of a PLAIN INT32 page. The `match` on `kernel` is outside the decode loop.
pub fn consume_plain_i32(
    page: &mut DataPage,
    bytes: &[u8],
    present: &mut [u8],
    kernel: PageKernel,
    row_base: usize,
    mut mask: Option<&mut Selection>,
    mut values: Option<&mut [i64]>,
    counters: Option<&mut Counters>,
) -> Result<usize, Malformed> {
    match kernel {
        PageKernel::PlainInt32Eq {
            target, optional, ..
        } => {
            if optional || !word_level_masks() {
                page.consume_plain_i32(bytes, present, |row, value| {
                    if let Some(mask) = mask.as_mut() {
                        predicate::retain_eq(mask, row_base + row, value, target);
                    }
                    if let Some(out) = values.as_mut() {
                        out[row] = value.map(i64::from).unwrap_or(0);
                    }
                })
            } else {
                let n = page.consume_plain_i32_words(bytes, present, |row, chunk| {
                    if let Some(mask) = mask.as_mut() {
                        predicate::and_eq_i32_plain(mask, row_base + row, chunk, target);
                    }
                    if let Some(out) = values.as_mut() {
                        for (i, b) in chunk.chunks_exact(4).enumerate() {
                            let mut le = [0u8; 4];
                            le.copy_from_slice(b);
                            out[row + i] = i64::from(i32::from_le_bytes(le));
                        }
                    }
                })?;
                if let Some(c) = counters {
                    c.plain_simd_rows += n as u64;
                }
                Ok(n)
            }
        }
        PageKernel::PlainInt32Gt {
            target, optional, ..
        } => {
            if optional || !word_level_masks() {
                page.consume_plain_i32(bytes, present, |row, value| {
                    if let Some(mask) = mask.as_mut() {
                        predicate::retain_gt(mask, row_base + row, value, target);
                    }
                    if let Some(out) = values.as_mut() {
                        out[row] = value.map(i64::from).unwrap_or(0);
                    }
                })
            } else {
                let n = page.consume_plain_i32_words(bytes, present, |row, chunk| {
                    if let Some(mask) = mask.as_mut() {
                        predicate::and_gt_i32_plain(mask, row_base + row, chunk, target);
                    }
                    if let Some(out) = values.as_mut() {
                        for (i, b) in chunk.chunks_exact(4).enumerate() {
                            let mut le = [0u8; 4];
                            le.copy_from_slice(b);
                            out[row + i] = i64::from(i32::from_le_bytes(le));
                        }
                    }
                })?;
                if let Some(c) = counters {
                    c.plain_simd_rows += n as u64;
                }
                Ok(n)
            }
        }
        PageKernel::Materialize => page.consume_plain_i32(bytes, present, |row, value| {
            if let Some(out) = values.as_mut() {
                out[row] = value.map(i64::from).unwrap_or(0);
            }
        }),
        _ => panic!("PLAIN INT32 consume on {kernel:?}"),
    }
}

/// Consume the next rows of a PLAIN INT64 page.
pub fn consume_plain_i64(
    page: &mut DataPage,
    bytes: &[u8],
    present: &mut [u8],
    kernel: PageKernel,
    row_base: usize,
    mut mask: Option<&mut Selection>,
    mut values: Option<&mut [i64]>,
    _counters: Option<&mut Counters>,
) -> Result<usize, Malformed> {
    match kernel {
        PageKernel::PlainInt64Eq {
            target, optional, ..
        } => {
            if optional || !word_level_masks() {
                page.consume_plain_i64(bytes, present, |row, value| {
                    if let Some(mask) = mask.as_mut() {
                        predicate::retain_eq_i64(mask, row_base + row, value, target);
                    }
                    if let Some(out) = values.as_mut() {
                        out[row] = value.unwrap_or(0);
                    }
                })
            } else {
                page.consume_plain_i64_words(bytes, present, |row, chunk| {
                    if let Some(mask) = mask.as_mut() {
                        predicate::and_eq_i64(mask, row_base + row, chunk, target);
                    }
                    if let Some(out) = values.as_mut() {
                        out[row..row + chunk.len()].copy_from_slice(chunk);
                    }
                })
            }
        }
        PageKernel::PlainInt64Gt {
            target, optional, ..
        } => {
            if optional || !word_level_masks() {
                page.consume_plain_i64(bytes, present, |row, value| {
                    if let Some(mask) = mask.as_mut() {
                        predicate::retain_gt_i64(mask, row_base + row, value, target);
                    }
                    if let Some(out) = values.as_mut() {
                        out[row] = value.unwrap_or(0);
                    }
                })
            } else {
                page.consume_plain_i64_words(bytes, present, |row, chunk| {
                    if let Some(mask) = mask.as_mut() {
                        predicate::and_gt_i64(mask, row_base + row, chunk, target);
                    }
                    if let Some(out) = values.as_mut() {
                        out[row..row + chunk.len()].copy_from_slice(chunk);
                    }
                })
            }
        }
        PageKernel::Materialize => page.consume_plain_i64(bytes, present, |row, value| {
            if let Some(out) = values.as_mut() {
                out[row] = value.unwrap_or(0);
            }
        }),
        _ => panic!("PLAIN INT64 consume on {kernel:?}"),
    }
}

/// Dictionary ids → acceptance lookup → mask. Repeat runs update a range; packed ids a word.
pub fn consume_dict(
    page: &mut DataPage,
    bytes: &[u8],
    present: &mut [u8],
    row_base: usize,
    mut mask: Option<&mut Selection>,
    mut ids: Option<&mut [u32]>,
    accept: &[u8],
    mut counters: Option<&mut Counters>,
) -> Result<usize, Malformed> {
    let mut scratch = [0u32; 32];
    page.consume_dict(bytes, present, &mut scratch, |op| match op {
        crate::page::DictEmit::Run { row, id, count } => {
            let pass = accept.get(id as usize).copied().unwrap_or(0) != 0;
            if let Some(mask) = mask.as_mut() {
                predicate::and_dict_run(mask, row_base + row, count, pass);
            }
            if let Some(out) = ids.as_mut() {
                out[row..row + count as usize].fill(id);
            }
            if let Some(c) = counters.as_mut() {
                c.rle_run_rows += u64::from(count);
            }
        }
        crate::page::DictEmit::Block { row, ids: block } => {
            if let Some(mask) = mask.as_mut() {
                predicate::and_dict_ids(mask, row_base + row, block, accept);
            }
            if let Some(out) = ids.as_mut() {
                out[row..row + block.len()].copy_from_slice(block);
            }
            if let Some(c) = counters.as_mut() {
                c.dict_id_rows += block.len() as u64;
            }
        }
        crate::page::DictEmit::Null { row } => {
            if let Some(mask) = mask.as_mut() {
                mask.retain(row_base + row, false);
            }
        }
    })
}

/// Borrowed PLAIN BYTE_ARRAY slices → text predicates → mask. Does not copy into the string buffer.
pub fn consume_plain_bytes(
    page: &mut DataPage,
    bytes: &[u8],
    present: &mut [u8],
    row_base: usize,
    mut mask: Option<&mut Selection>,
    preds: &[wcol_predicate::CompiledPredicate],
    mut counters: Option<&mut Counters>,
) -> Result<usize, Malformed> {
    use wcol_predicate::text::{LikeMatcher, TextPred};
    use wcol_predicate::CompiledPredicate;
    let mut searched = |slice: Option<&[u8]>| {
        if let (Some(c), Some(s)) = (counters.as_mut(), slice) {
            c.string_predicate_bytes += s.len() as u64;
        }
    };
    match preds {
        [CompiledPredicate::Text(TextPred::Eq(want))] => {
            let want = want.as_ref();
            page.consume_plain_bytes(bytes, present, |row, slice| {
                searched(slice);
                if let Some(mask) = mask.as_mut() {
                    mask.retain(row_base + row, slice == Some(want));
                }
            })
        }
        [CompiledPredicate::Text(TextPred::Like {
            matcher: LikeMatcher::Contains(finder),
            negated,
        })] => {
            let negated = *negated;
            page.consume_plain_bytes(bytes, present, |row, slice| {
                searched(slice);
                if let Some(mask) = mask.as_mut() {
                    let hit = slice.is_some_and(|s| finder.find(s).is_some());
                    mask.retain(
                        row_base + row,
                        if negated {
                            slice.is_some() && !hit
                        } else {
                            hit
                        },
                    );
                }
            })
        }
        _ => page.consume_plain_bytes(bytes, present, |row, slice| {
            searched(slice);
            if let Some(mask) = mask.as_mut() {
                mask.retain(
                    row_base + row,
                    slice.is_some_and(|s| predicate::bytes_pass(preds, s)),
                );
            }
        }),
    }
}

/// `WCOL_SCAN_FUSION_WORDS=0` keeps per-row bitmap updates for the fusion-off / per-row / word-level comparison.
fn word_level_masks() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| match std::env::var("WCOL_SCAN_FUSION_WORDS") {
        Ok(value) => !matches!(value.as_str(), "0" | "off" | "false" | "no"),
        Err(_) => true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::page::{Data, DataPage};

    #[test]
    fn plain_int32_word_kernel_counts_simd_rows() {
        let values: Vec<i32> = (0..32).collect();
        let bytes: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
        let mut page = DataPage::new(&bytes, Data::plain_required_int32(32), None).unwrap();
        let mut present = vec![1u8; 32];
        let mut counters = Counters::default();
        let n = consume_plain_i32(
            &mut page,
            &bytes,
            &mut present,
            PageKernel::PlainInt32Eq {
                target: 7,
                optional: false,
                materialize: false,
            },
            0,
            None,
            None,
            Some(&mut counters),
        )
        .unwrap();
        assert_eq!(n, 32);
        assert_eq!(counters.plain_simd_rows, 32);
        assert_eq!(counters.dict_id_rows, 0);
    }
}
