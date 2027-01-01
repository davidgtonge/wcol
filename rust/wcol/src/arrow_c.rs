//! An answer, or a table a query reads ([`ArrowTable`]), through
//! [Arrow's C interface](https://arrow.apache.org/docs/format/CDataInterface.html), which every
//! version of every Arrow library reads: [the guide][guide] has examples. It is five structs of
//! plain fields, so it takes no Arrow crate. The types follow from the columns'
//! ([`ResultType`](crate::ResultType)), never from the rows. Vectors that are already as Arrow has
//! them are lent as they are: 64-bit numbers, and text with its offsets. NULLs, a byte a row, are
//! packed to bits.
//!
//! [guide]: https://github.com/davidgtonge/wcol/blob/main/docs/arrow.md
//!
//! Who frees what is the interface's rule: a struct whose `release` is set is live, and whoever
//! holds it calls that once. Dropping one of these does.

#![expect(
    unsafe_code,
    reason = "structs that another library reads and frees through pointers"
)]

use std::ffi::{c_char, c_int, c_void};
use std::ptr::null_mut;

mod reader;
mod table;
mod types;
mod values;
mod writer;

pub use table::ArrowTable;

/// `ARROW_FLAG_NULLABLE`.
const NULLABLE: i64 = 2;
/// The `errno` values a stream's reader is given: the message says the rest.
const EINVAL: c_int = 22;
const EIO: c_int = 5;

/// Arrow's `ArrowSchema`: a type, its name and its children's.
#[derive(Debug)]
#[repr(C)]
pub struct ArrowSchema {
    format: *const c_char,
    name: *const c_char,
    metadata: *const c_char,
    flags: i64,
    n_children: i64,
    children: *mut *mut ArrowSchema,
    dictionary: *mut ArrowSchema,
    release: Option<unsafe extern "C" fn(*mut ArrowSchema)>,
    private_data: *mut c_void,
}

/// Arrow's `ArrowArray`: a column's buffers, or the columns of a batch.
#[repr(C)]
pub struct ArrowArray {
    length: i64,
    null_count: i64,
    offset: i64,
    n_buffers: i64,
    n_children: i64,
    buffers: *mut *const c_void,
    children: *mut *mut ArrowArray,
    dictionary: *mut ArrowArray,
    release: Option<unsafe extern "C" fn(*mut ArrowArray)>,
    private_data: *mut c_void,
}

/// Arrow's `ArrowArrayStream`: an answer's schema, then its batches. To read one, give a pointer to
/// it to any Arrow library, which takes it over.
#[derive(Debug)]
#[repr(C)]
pub struct ArrowArrayStream {
    get_schema: Option<unsafe extern "C" fn(*mut ArrowArrayStream, *mut ArrowSchema) -> c_int>,
    get_next: Option<unsafe extern "C" fn(*mut ArrowArrayStream, *mut ArrowArray) -> c_int>,
    get_last_error: Option<unsafe extern "C" fn(*mut ArrowArrayStream) -> *const c_char>,
    release: Option<unsafe extern "C" fn(*mut ArrowArrayStream)>,
    private_data: *mut c_void,
}

// SAFETY: what each points to is its own: made by this module of vectors and an `Answer`, which may
// all move between threads, or taken over by `from_raw`, whose caller says as much of it.
unsafe impl Send for ArrowSchema {}
// SAFETY: as above.
unsafe impl Send for ArrowArray {}
// SAFETY: as above.
unsafe impl Send for ArrowArrayStream {}
// SAFETY: the interface has what an array points to never change until it is released, which takes
// it whole, so threads that share one only read.
unsafe impl Sync for ArrowArray {}

/// Drop `$struct` by its own `release`, if it is still live.
macro_rules! released_once {
    ($struct:ty) => {
        impl Drop for $struct {
            fn drop(&mut self) {
                if let Some(release) = self.release {
                    // SAFETY: it is live, so `release` has not run, and it is this struct's.
                    unsafe { release(self) }
                }
            }
        }
    };
}
released_once!(ArrowSchema);
released_once!(ArrowArray);
released_once!(ArrowArrayStream);

/// Take `$struct` over from any library's of the same name.
macro_rules! taken_over {
    ($struct:ty) => {
        impl $struct {
            /// Take over what `from`, any library's struct of this name, holds: it is left as one
            /// that was released.
            ///
            /// # Safety
            /// `from` points to one that is live, or released, and that keeps to Arrow's C
            /// interface, as does all it gives; it may be used and released on another thread;
            /// and nothing else uses it.
            pub unsafe fn from_raw(from: *mut c_void) -> Self {
                // SAFETY: the caller's. The interface lets a struct move if its old place is
                // marked released, as this does.
                let taken = unsafe { from.cast::<Self>().replace(Self::NONE) };
                match taken.release {
                    Some(_) => taken,
                    // What else a released one holds may be anything.
                    None => Self::NONE,
                }
            }
        }
    };
}
taken_over!(ArrowSchema);
taken_over!(ArrowArray);
taken_over!(ArrowArrayStream);

impl ArrowArrayStream {
    /// One that is not live.
    const NONE: Self = Self {
        get_schema: None,
        get_next: None,
        get_last_error: None,
        release: None,
        private_data: null_mut(),
    };
}

impl ArrowSchema {
    const NONE: Self = Self {
        format: std::ptr::null(),
        name: std::ptr::null(),
        metadata: std::ptr::null(),
        flags: 0,
        n_children: 0,
        children: std::ptr::null_mut(),
        dictionary: std::ptr::null_mut(),
        release: None,
        private_data: std::ptr::null_mut(),
    };
}

impl ArrowArray {
    /// One that is not live: a stream's end.
    const NONE: Self = Self {
        length: 0,
        null_count: 0,
        offset: 0,
        n_buffers: 0,
        n_children: 0,
        buffers: null_mut(),
        children: null_mut(),
        dictionary: null_mut(),
        release: None,
        private_data: null_mut(),
    };
}
