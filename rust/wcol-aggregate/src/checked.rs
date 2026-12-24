//! Checked sizes and fallible allocation.

use crate::ConfigError;

pub(super) fn add(a: usize, b: usize) -> Result<usize, ConfigError> {
    a.checked_add(b).ok_or(ConfigError::TooLarge)
}

pub(super) fn mul(a: usize, b: usize) -> Result<usize, ConfigError> {
    a.checked_mul(b).ok_or(ConfigError::TooLarge)
}

/// An empty vector with room for exactly `capacity` items. Every allocation goes through
/// here, so running out of memory is an error rather than an abort.
pub(crate) fn vec_with<T>(capacity: usize) -> Result<Vec<T>, ConfigError> {
    let mut v = Vec::new();
    v.try_reserve_exact(capacity)
        .map_err(|_| ConfigError::OutOfMemory)?;
    Ok(v)
}

/// Room for exactly `cap` items in `v`, keeping its items; unchanged if it has the room or the
/// allocator refuses. Every growing buffer grows through here.
///
/// Natively a new buffer takes a copy of the items, then the old one is freed, rather than
/// `realloc`: macOS's allocator reallocs a buffer of a few MiB through `vm_copy` and `madvise`,
/// at 15 to 50 ms a call once several threads grow at once, and slower with each run in a
/// process. The old buffer is held beside the new one meanwhile, as a growth's temporary bytes
/// count. Wasm keeps `realloc`, which dlmalloc extends in place: the copy measured worse on
/// local ClickBench (500k rows, 2 reducers, two rounds each), the largest task's Wasm memory
/// 1.1 MiB higher on Q9 and 0.5 MiB on Q33, and the node Wasm 1.3 KB larger.
pub(crate) fn regrow<T: Clone>(v: &mut Vec<T>, cap: usize) -> Result<(), ConfigError> {
    if v.capacity() >= cap {
        return Ok(());
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        let mut grown = vec_with(cap)?;
        grown.extend_from_slice(v);
        *v = grown;
        Ok(())
    }
    // `try_reserve_exact` counts from the length: a key arena that grows is rarely full.
    #[cfg(target_arch = "wasm32")]
    {
        v.try_reserve_exact(cap - v.len())
            .map_err(|_| ConfigError::OutOfMemory)
    }
}

/// Lengthen `buf` to `len`, the new items `value`, keeping what it holds ([`regrow`]);
/// unchanged if the allocator refuses.
pub(crate) fn lengthen<T: Clone>(
    buf: &mut Box<[T]>,
    len: usize,
    value: T,
) -> Result<(), ConfigError> {
    let mut v = std::mem::take(buf).into_vec();
    let grown = regrow(&mut v, len);
    if grown.is_ok() {
        v.resize(len.max(v.len()), value);
    }
    *buf = v.into_boxed_slice();
    grown
}

/// `len` copies of `value`.
pub(crate) fn filled<T: Clone>(len: usize, value: T) -> Result<Box<[T]>, ConfigError> {
    let mut v = vec_with(len)?;
    v.resize(len, value);
    Ok(v.into_boxed_slice())
}
