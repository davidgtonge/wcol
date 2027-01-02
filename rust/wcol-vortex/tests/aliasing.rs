//! FlatBuffers offsets may point many children at one. What is read of such a file costs no more
//! than its bytes.

#[path = "support/make.rs"]
mod make;
mod support;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use make::{Fb, File};
use support::{footer, scan, Run};

thread_local! {
    static LIVE: Cell<usize> = const { Cell::new(0) };
    static PEAK: Cell<usize> = const { Cell::new(0) };
}

/// Counts each thread's allocations.
struct Counting;

// SAFETY: every call goes to `System`, which this only counts.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let live = LIVE.get().wrapping_add(layout.size());
        LIVE.set(live);
        PEAK.set(PEAK.get().max(live));
        // SAFETY: the caller's contract is `System`'s.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        LIVE.set(LIVE.get().wrapping_sub(layout.size()));
        // SAFETY: the caller's contract is `System`'s.
        unsafe { System.dealloc(at, layout) };
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// The most bytes `run` held beyond those held before it.
fn peak<T>(run: impl FnOnce() -> T) -> (T, usize) {
    let before = LIVE.get();
    PEAK.set(before);
    let out = run();
    (out, PEAK.get() - before)
}

const SHARED: usize = 1000;
const LARGE: usize = 64 << 10;

fn one_byte_column(segment: Vec<u8>) -> File {
    File::of(make::u8_type(), 1, make::flat(1, 0), vec![segment])
}

fn assert_small(held: usize, file: &[u8]) {
    assert!(
        held < 8 * file.len(),
        "held {held} bytes of a file of {}",
        file.len()
    );
}

#[test]
fn a_node_that_many_children_share_is_not_copied_for_each() {
    let shared = make::node(
        make::PRIMITIVE,
        vec![0; LARGE],
        Vec::new(),
        &vec![0; LARGE / 2],
    );
    let root = Fb::Table(vec![
        (0, Fb::U16(make::PRIMITIVE)),
        (2, Fb::Shared(SHARED, Box::new(shared))),
        (3, Fb::Records(1, vec![0; 2])),
    ]);
    let file = one_byte_column(make::segment(root, &[&[7]])).bytes();
    let (read, held) = peak(|| scan(&file, &[0], &Run::default()).map(|read| read[0].rows));
    assert_eq!(read.ok(), Some(1));
    assert_small(held, &file);
}

#[test]
fn an_array_id_that_many_specs_share_is_not_copied_for_each() {
    let mut file = one_byte_column(Vec::new());
    let spec = Fb::Table(vec![(0, Fb::Bytes(vec![b'a'; LARGE]))]);
    file.array_specs = Fb::Shared(SHARED, Box::new(spec));
    let file = file.bytes();
    let (_, held) = peak(|| footer(&file, file.len()).map(drop));
    assert_small(held, &file);
}

#[test]
fn a_name_that_many_columns_share_is_not_copied_for_each() {
    let mut file = one_byte_column(Vec::new());
    file.names = Fb::Shared(SHARED, Box::new(Fb::Bytes(vec![b'a'; LARGE])));
    file.types = Fb::Shared(SHARED, Box::new(make::u8_type()));
    file.columns = Fb::Shared(SHARED, Box::new(make::flat(0, 0)));
    file.rows = 0;
    let file = file.bytes();
    let (_, held) = peak(|| footer(&file, file.len()).map(drop));
    assert_small(held, &file);
}

#[test]
fn a_layout_that_many_children_share_is_not_a_chunk_for_each() {
    let chunks = 100_000;
    let column = make::layout(
        make::CHUNKED,
        chunks as u64,
        Vec::new(),
        Fb::Shared(chunks, Box::new(make::flat(1, 0))),
    );
    let file = File::of(make::u8_type(), chunks as u64, column, vec![Vec::new()]).bytes();
    let (read, held) = peak(|| footer(&file, file.len()).map(drop));
    let error = read.err().map(|error| error.to_string());
    assert!(
        error.as_ref().is_some_and(|e| e.contains("two layouts")),
        "{error:?} after holding {held} bytes of a file of {}",
        file.len()
    );
}
