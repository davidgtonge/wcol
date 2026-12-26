//! For the tests of the crates that plan and scan files: a file's footer plan, read from disk.
//! Behind the `test-support` feature, as this crate is sans-I/O and a host reads its own
//! footers.

use std::error::Error;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use crate::footer::metadata_range;
use crate::footer_plan::{plan_footer, Plan};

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
