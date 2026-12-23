//! Reads and writes at an offset of a file that threads share: `pread` and `pwrite` on Unix,
//! and on Windows calls that carry their offset too, so no thread depends on the file's cursor.
//! The temporary files a run writes ([`temp_file`]), the class of a failed operation
//! ([`storage_failed`]), and what keeps a run under a memory limit alive as it writes
//! ([`count_file_pages`]).

use std::fmt::Display;
use std::fs::File;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

use wcol_data::error::{ErrorClass, WcolError};

use crate::usable_memory::limiting_cgroup;

/// A new file in the system's temporary directory (`TMPDIR`, made if missing) that goes with its
/// last handle, however the process ends: on Unix it has no name once it is open, and Windows
/// deletes it when it is closed. So no run cleans up after itself, and one that is killed leaves
/// nothing.
pub(crate) fn temp_file() -> io::Result<File> {
    // Files are made at once by several threads and runs: a count is the one shared state that
    // names them apart.
    static FILES: AtomicU64 = AtomicU64::new(0);
    let file = FILES.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir();
    std::fs::create_dir_all(&dir)?;
    let path = dir.join(format!("wcol-temp-{}-{file}", std::process::id()));
    let mut options = File::options();
    options.read(true).write(true).create_new(true);
    // Its owner's alone: it holds the query's data, and has a name until the line below.
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    #[cfg(windows)]
    {
        const FILE_FLAG_DELETE_ON_CLOSE: u32 = 0x0400_0000;
        std::os::windows::fs::OpenOptionsExt::custom_flags(&mut options, FILE_FLAG_DELETE_ON_CLOSE);
    }
    let file = options.open(&path)?;
    #[cfg(unix)]
    std::fs::remove_file(&path)?;
    Ok(file)
}

/// Have the kernel count now what the cgroup that limits this process holds; nothing without one.
/// Called after each write to what may be a file.
///
/// Linux slows a process that writes faster than the disk by its cgroup's count of pages not yet
/// written, but each CPU counts its own and the sum may be seconds old. By then the pages can fill
/// the limit, and the kernel kills the process, however little memory of its own it has (Linux
/// 6.12). Reading `memory.stat` sums the counts at once.
pub(crate) fn count_file_pages() {
    // The cgroup is the process's, so one open file serves every run and thread.
    static COUNTS: OnceLock<Option<File>> = OnceLock::new();
    let counts = COUNTS.get_or_init(|| {
        let (_, cgroup) = limiting_cgroup()?;
        File::open(cgroup.join("memory.stat")).ok()
    });
    if let Some(counts) = counts {
        // Read for its effect alone: if it fails, the counts are as late as without it.
        let _ = read_exact_at(counts, &mut [0], 0);
    }
}

/// `what` failed with `err`: the system's failure, not the engine's, so another attempt may
/// succeed.
pub(crate) fn storage_failed(what: impl Display, err: io::Error) -> WcolError {
    WcolError::new(ErrorClass::Retryable, format!("{what}: {err}"))
}

/// Fill `buf` with `file`'s bytes from `offset`; past its end is `UnexpectedEof`.
#[cfg(unix)]
pub(crate) fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
}

/// Write all of `bytes` to `file` at `offset`.
#[cfg(unix)]
pub(crate) fn write_all_at(file: &File, bytes: &[u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, bytes, offset)?;
    count_file_pages();
    Ok(())
}

#[cfg(windows)]
pub(crate) fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0;
    while done < buf.len() {
        match file.seek_read(&mut buf[done..], offset + done as u64)? {
            0 => return Err(io::ErrorKind::UnexpectedEof.into()),
            read => done += read,
        }
    }
    Ok(())
}

#[cfg(windows)]
pub(crate) fn write_all_at(file: &File, bytes: &[u8], offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0;
    while done < bytes.len() {
        match file.seek_write(&bytes[done..], offset + done as u64)? {
            0 => return Err(io::ErrorKind::WriteZero.into()),
            written => done += written,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A run killed at any moment runs no clean-up, so the file must have no name already.
    #[test]
    fn a_temporary_file_has_no_name_and_lives_as_long_as_a_handle() {
        let file = temp_file().unwrap();
        #[cfg(unix)]
        assert_eq!(
            std::os::unix::fs::MetadataExt::nlink(&file.metadata().unwrap()),
            0
        );
        #[cfg(unix)]
        assert_eq!(
            std::os::unix::fs::PermissionsExt::mode(&file.metadata().unwrap().permissions())
                & 0o777,
            0o600
        );
        let other = file.try_clone().unwrap();
        write_all_at(&file, b"spilled", 3).unwrap();
        drop(file);
        let mut back = [0; 7];
        read_exact_at(&other, &mut back, 3).unwrap();
        assert_eq!(&back, b"spilled");
    }
}
