//! For tests, behind the `test-support` feature: a file's footer plan, read from disk, for the
//! crates that plan and scan files, as this one is sans-I/O and a host reads its own footers; and
//! this crate's inner modules, for its own.

use std::error::Error;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use crate::footer::metadata_range;
use crate::footer_plan::{plan_footer, Plan};

/// Modules this crate keeps to itself, which its own tests and examples read by themselves.
pub mod internals {
    pub use crate::budget::string_share;

    pub mod arena {
        pub use crate::arena::*;
    }
    pub mod codec {
        pub use crate::codec::*;
    }
    pub mod column {
        pub use crate::column::*;
    }
    pub mod delta {
        pub use crate::delta::*;
    }
    pub mod encoding {
        pub use crate::encoding::*;
    }
    pub mod fusion {
        pub use crate::fusion::*;
    }
    pub mod levels {
        pub use crate::levels::*;
    }
    pub mod page {
        pub use crate::page::*;
    }
    pub mod predicate {
        pub use crate::predicate::*;
    }
    pub mod selection {
        pub use crate::selection::*;
    }
}

/// A file's footer plan, and the file.
pub fn open_plan(path: &Path) -> Result<(File, Plan), Box<dyn Error>> {
    let mut file = File::open(path)?;
    let size = file.metadata()?.len();
    let mut tail = [0u8; 8];
    file.seek(SeekFrom::End(-8))?;
    file.read_exact(&mut tail)?;
    let range = metadata_range(size, &tail).map_err(|error| format!("{error:?}"))?;
    let mut metadata = vec![0u8; usize::try_from(range.end - range.start)?];
    file.seek(SeekFrom::Start(range.start))?;
    file.read_exact(&mut metadata)?;
    let plan = plan_footer(&metadata, size)?;
    Ok((file, plan))
}
