//! Snapshots taken when Wasm linear memory grows.
//!
//! Wasm memory does not shrink after a free. `wasm_linear_bytes` is the
//! high-water mark of the instance. `rust_live_bytes` is what the tracking
//! allocator still holds. A sample whose Wasm figure is far above its live
//! figure is retained address space, not retained objects.

use std::cell::RefCell;

const WORDS: usize = 11;

thread_local! {
    static SAMPLES: RefCell<Vec<[u64; WORDS]>> = const { RefCell::new(Vec::new()) };
    static WIRE: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Little-endian `WORDS` u64s per sample. The pointer is valid until the next read.
pub fn published_words() -> *const u8 {
    SAMPLES.with(|samples| {
        let samples = samples.borrow();
        WIRE.with(|wire| {
            let mut wire = wire.borrow_mut();
            wire.clear();
            wire.reserve(samples.len() * WORDS * 8);
            for sample in samples.iter() {
                for word in sample {
                    wire.extend_from_slice(&word.to_le_bytes());
                }
            }
            wire.as_ptr()
        })
    })
}

pub fn published_len() -> u32 {
    SAMPLES.with(|cell| (cell.borrow().len() * WORDS * 8) as u32)
}
