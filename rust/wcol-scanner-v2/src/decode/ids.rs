//! Dictionary-id consumers over the existing hybrid decoder. Adding a consumer does not change
//! [`crate::encoding::Ids`].

use crate::encoding::Ids;
use crate::Malformed;

/// Decode the next `n` ids in blocks of `block` (last block may be shorter).
pub fn blocks(
    ids: &mut Ids,
    input: &[u8],
    n: usize,
    block: usize,
    scratch: &mut [u32],
    mut emit: impl FnMut(&[u32]),
) -> Result<usize, Malformed> {
    let block = block.clamp(1, scratch.len().max(1));
    let mut remaining = n;
    while remaining > 0 {
        let take_n = remaining.min(block).min(scratch.len());
        ids.decode(input, &mut scratch[..take_n])?;
        emit(&scratch[..take_n]);
        remaining -= take_n;
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encoding::Ids;
    use crate::testing::uleb;

    #[test]
    fn blocks_cover_repeated_ids() {
        let mut input = Vec::new();
        input.push(8); // bit width
        uleb(4u64 << 1, &mut input);
        input.push(2);
        let mut ids = Ids::new(&input, 0, input.len(), 8).unwrap();
        let mut scratch = [0u32; 2];
        let mut got = Vec::new();
        blocks(&mut ids, &input, 4, 2, &mut scratch, |chunk| {
            got.extend_from_slice(chunk);
        })
        .unwrap();
        assert_eq!(got, vec![2, 2, 2, 2]);
    }
}
