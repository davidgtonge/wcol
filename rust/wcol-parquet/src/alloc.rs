//! The scan's buffers, allocated exactly and fallibly when the scanner is built: a budget too
//! large for memory is an error, not an abort.

use std::alloc::{alloc_zeroed, Layout};
use std::collections::TryReserveError;

use crate::Error;

/// An empty vector with room for exactly `len` items.
pub(crate) fn room<T>(len: usize) -> Result<Vec<T>, TryReserveError> {
    let mut vec = Vec::new();
    vec.try_reserve_exact(len)?;
    Ok(vec)
}

/// `len` copies of `value`, allocated exactly and fallibly: the scanner allocates only when it is
/// built, and a budget too large for memory is an error, not an abort.
pub(crate) fn filled<T: Clone>(len: usize, value: T) -> Result<Vec<T>, TryReserveError> {
    let mut vec = room(len)?;
    vec.resize(len, value);
    Ok(vec)
}

/// Numbers and `bool`, for which all-zero bytes are a value: [`zeroed`] hands out zeroed memory
/// as values of these types, so nothing else may implement it.
pub(crate) trait Zeroable: Copy {}

impl Zeroable for bool {}
impl Zeroable for u8 {}
impl Zeroable for u32 {}
impl Zeroable for i32 {}
impl Zeroable for i64 {}
impl Zeroable for u64 {}
impl Zeroable for f32 {}
impl Zeroable for f64 {}

/// `len` zeros, allocated exactly and fallibly, as memory the allocator zeroed. A large buffer
/// then comes as pages the OS has not touched, and a scan faults in only the pages it writes:
/// writing zeros over its whole budget at open cost 24 ms a scan on 16 threads of Linux (Q3 on
/// full hits). `vec![0; len]` asks for zeroed memory too, but aborts if the allocator refuses.
#[expect(
    unsafe_code,
    reason = "no safe call asks for zeroed memory and fails when refused"
)]
pub(crate) fn zeroed<T: Zeroable>(len: usize) -> Result<Vec<T>, Error> {
    let layout = Layout::array::<T>(len).map_err(|_| Error::OutOfMemory)?;
    if layout.size() == 0 {
        return Ok(Vec::new());
    }
    // SAFETY: `layout` is not zero-sized, as `alloc_zeroed` requires.
    let ptr = unsafe { alloc_zeroed(layout) }.cast::<T>();
    if ptr.is_null() {
        return Err(Error::OutOfMemory);
    }
    // SAFETY: `ptr` holds `len` values of `T`, since all-zero bytes are one, allocated by the
    // global allocator with the layout a `Vec<T>` of capacity `len` frees with.
    Ok(unsafe { Vec::from_raw_parts(ptr, len, len) })
}

/// `window` buffers of `read_bytes` each, and the list of them, allocated exactly.
pub(crate) fn read_buffers(window: usize, read_bytes: usize) -> Result<Vec<Box<[u8]>>, Error> {
    let mut buffers = room(window)?;
    for _ in 0..window {
        buffers.push(zeroed(read_bytes)?.into_boxed_slice());
    }
    Ok(buffers)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_buffer_too_large_for_memory_is_an_error() {
        assert_eq!(zeroed::<u8>(isize::MAX as usize), Err(Error::OutOfMemory));
        assert_eq!(zeroed::<i64>(usize::MAX), Err(Error::OutOfMemory));
        assert!(filled(usize::MAX, Some(7u8)).is_err());
    }

    #[test]
    fn zeroed_buffers_hold_exactly_their_length_in_zeros() {
        let empty = zeroed::<u32>(0).unwrap();
        assert_eq!((empty.len(), empty.capacity()), (0, 0));
        let doubles = zeroed::<f64>(3).unwrap();
        assert_eq!((doubles.as_slice(), doubles.capacity()), (&[0.0; 3][..], 3));
        assert_eq!(filled(3, 7u8), Ok(vec![7; 3]));
        // Memory freed holding values, and handed out again, reads zero. (20 KB: macOS clears
        // smaller blocks when they are freed, and glibc maps much larger ones afresh.)
        drop(vec![u32::MAX; 5000]);
        assert!(zeroed::<u32>(5000).unwrap().iter().all(|&v| v == 0));
    }
}
