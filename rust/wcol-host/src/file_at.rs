//! Reads and writes at an offset of a file that threads share: `pread` and `pwrite` on Unix,
//! and on Windows calls that carry their offset too, so no thread depends on the file's cursor.
//! The temporary files a run writes ([`temp_file`]), the class of a failed operation
//! ([`storage_failed`]), and what keeps a run under a memory limit alive as it writes
//! ([`keep_pace`]).

use std::fmt::Display;
use std::fs::File;
use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

use wcol_data::error::{ErrorClass, WcolError};

use crate::usable_memory::limiting_cgroup;

/// A new file in the system's temporary directory (`TMPDIR`, made if missing) that goes with its
/// last handle, however the process ends: on Unix it has no name once it is open, and Windows
/// deletes it when it is closed. So no run cleans up after itself, and one that is killed leaves
/// nothing.
pub fn temp_file() -> io::Result<File> {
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

/// Wait until the disk has the pages of `file` where it is far behind: where pages it has yet to
/// take hold over an eighth of the limit of the cgroup that limits this process. Called after
/// each write to a file; does nothing where nothing limits the process.
///
/// Such pages count towards the limit, and none can be dropped before the disk has it. Linux slows
/// a process that writes faster than the disk, but not always enough: beside a budget of three
/// quarters of the limit they have filled the rest, and the kernel then killed the process rather
/// than wait for the disk (seen on a server with Linux 6.12).
///
/// To read `memory.stat` also has the kernel sum at once its counts of those pages, which each CPU
/// keeps for itself. It slows a writer by that sum, which may otherwise be seconds old.
pub(crate) fn keep_pace(file: &File) -> io::Result<()> {
    // The cgroup is the process's, so one open file serves every run and thread.
    static COUNTS: OnceLock<Option<(u64, File)>> = OnceLock::new();
    let counts = COUNTS.get_or_init(|| {
        let (limit, cgroup) = limiting_cgroup()?;
        Some((limit, File::open(cgroup.join("memory.stat")).ok()?))
    });
    let Some((limit, counts)) = counts else {
        return Ok(());
    };
    match unwritten(counts) {
        Ok(bytes) if bytes > limit / 8 => file.sync_data(),
        // Counts that cannot be read fail no write: the disk is taken to keep up.
        Ok(_) | Err(_) => Ok(()),
    }
}

/// The bytes of file pages the disk has yet to take, by the cgroup's `memory.stat`, open as
/// `counts`: its first lines hold both counts. All of it may be less than is read here, 877 to 951
/// bytes in a small container.
fn unwritten(counts: &File) -> io::Result<u64> {
    let mut start = [0; 1024];
    let read = read_at(counts, &mut start, 0)?;
    let bytes = |line: &str| match line.split_once(' ')? {
        ("file_dirty" | "file_writeback", bytes) => bytes.parse::<u64>().ok(),
        _ => None,
    };
    Ok(String::from_utf8_lossy(&start[..read])
        .lines()
        .filter_map(bytes)
        .sum())
}

/// Write all of `bytes` at `file`'s cursor.
pub fn write_next(file: &mut File, bytes: &[u8]) -> io::Result<()> {
    file.write_all(bytes)?;
    keep_pace(file)
}

/// `what` failed with `err`: the system's failure, not the engine's, so another attempt may
/// succeed. A `WcolError` inside `err`, as of a writer with a limit of its own, is what it is.
pub fn storage_failed(what: impl Display, err: io::Error) -> WcolError {
    match err.downcast::<WcolError>() {
        Ok(own) => own,
        Err(err) => WcolError::new(ErrorClass::Retryable, format!("{what}: {err}")),
    }
}

/// Read `file`'s bytes from `offset` into `buf`, as many as one call gives: how many.
#[cfg(unix)]
fn read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    std::os::unix::fs::FileExt::read_at(file, buf, offset)
}

#[cfg(windows)]
fn read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    std::os::windows::fs::FileExt::seek_read(file, buf, offset)
}

/// Fill `buf` with `file`'s bytes from `offset`; past its end is `UnexpectedEof`.
#[cfg(unix)]
pub fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
}

/// Write all of `bytes` to `file` at `offset`.
#[cfg(unix)]
pub fn write_all_at(file: &File, bytes: &[u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, bytes, offset)?;
    keep_pace(file)
}

#[cfg(windows)]
pub fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    let mut done = 0;
    while done < buf.len() {
        match read_at(file, &mut buf[done..], offset + done as u64)? {
            0 => return Err(io::ErrorKind::UnexpectedEof.into()),
            read => done += read,
        }
    }
    Ok(())
}

#[cfg(windows)]
pub fn write_all_at(file: &File, bytes: &[u8], offset: u64) -> io::Result<()> {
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

    /// A small container's `memory.stat` is shorter than what is read of it, a busy one's longer.
    #[test]
    fn the_pages_the_disk_has_yet_to_take_are_the_dirty_and_those_being_written() {
        let counts = |stat: &str| {
            let mut file = temp_file().unwrap();
            file.write_all(stat.as_bytes()).unwrap();
            unwritten(&file).unwrap()
        };
        let start = "anon 365690880\nfile 163385344\nfile_mapped 7\nfile_dirty 163373056\n\
            file_writeback 4096\nswapcached 0\n";
        assert_eq!(counts(start), 163_373_056 + 4096);
        assert_eq!(
            counts(&format!("{start}{}", "pgscan 0\n".repeat(200))),
            163_373_056 + 4096
        );
        assert_eq!(counts(""), 0);
    }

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
