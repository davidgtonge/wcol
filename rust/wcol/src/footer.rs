//! What planning reads of a file: a Parquet or Vortex file's footer, or samples of a CSV file.

use std::fs::File;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use compact_parquet_thrift::parquet::scan_footer;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_parquet::footer::metadata_range;
use wcol_parquet::{plan_footer, Plan};
#[cfg(feature = "csv")]
use wcol_plan::plan::csv::CsvFile;
#[cfg(feature = "vortex")]
use wcol_plan::plan::vortex::VortexFile;
use wcol_plan::plan::TableFile;

use wcol_host::file_at::{read_exact_at, storage_failed};

/// What planning reads of a table's `file`, at `path`: samples of a CSV file, by its name, or else
/// a Parquet file's footer or a Vortex file's.
pub fn table_file(path: &Path, file: &File) -> WcolResult<TableFile> {
    #[cfg(feature = "csv")]
    if is_csv(path) {
        let about = file.metadata().map_err(|err| storage_failed("CSV", err))?;
        if !about.is_file() {
            let why = "CSV: a pipe is not read, only a file";
            return Err(WcolError::new(ErrorClass::Refused, why));
        }
        let csv = CsvFile::open(about.len(), |offset, len| {
            let mut bytes = vec![0; len];
            read_exact_at(file, &mut bytes, offset).map_err(|err| storage_failed("CSV", err))?;
            Ok(bytes)
        })?;
        return Ok(TableFile::Csv(Arc::new(csv)));
    }
    #[cfg(not(feature = "csv"))]
    let _ = path;
    match footer(file) {
        Ok(footer) => Ok(TableFile::Parquet(footer)),
        Err(_) if starts_as_vortex(|first| read_exact_at(file, first, 0)) => vortex_file(file),
        Err(why) => Err(why),
    }
}

/// Whether a file that is not of Parquet is a Vortex file, by its first bytes, which `read` reads.
pub(crate) fn starts_as_vortex<E>(read: impl FnOnce(&mut [u8]) -> Result<(), E>) -> bool {
    let mut first = [0; 4];
    read(&mut first).is_ok() && first == *b"VTXF"
}

#[cfg(feature = "vortex")]
fn vortex_file(file: &File) -> WcolResult<TableFile> {
    let failed = |err| storage_failed("Vortex", err);
    let bytes = file.metadata().map_err(failed)?.len();
    let vortex = VortexFile::open(bytes, |offset, len| {
        let mut bytes = vec![0; len];
        read_exact_at(file, &mut bytes, offset).map_err(failed)?;
        Ok(bytes)
    })?;
    Ok(TableFile::Vortex(Arc::new(vortex)))
}

#[cfg(not(feature = "vortex"))]
fn vortex_file(_: &File) -> WcolResult<TableFile> {
    let why = "a Vortex file, which this build does not read: its feature `vortex` is off";
    Err(WcolError::new(ErrorClass::Refused, why))
}

/// Whether `path` names a CSV file, or a compressed one, which is then refused as such.
#[cfg(feature = "csv")]
pub(crate) fn is_csv(path: &Path) -> bool {
    let name = path.to_string_lossy().to_ascii_lowercase();
    let compressed = name.strip_suffix(".gz").or(name.strip_suffix(".zst"));
    let plain = compressed.unwrap_or(&name);
    plain.ends_with(".csv") || plain.ends_with(".tsv")
}

/// A Parquet file's footer, read from its tail and parsed: its length and magic, then the
/// footer itself. A failure keeps its class: a read's may pass, a file that WCOL does not read
/// is refused, and one that is damaged is its sender's.
pub fn footer(file: &File) -> WcolResult<Arc<Plan>> {
    let (n, bytes) = footer_bytes(file)?;
    Ok(Arc::new(plan_footer(&bytes, n)?))
}

/// What a Parquet file's footer counts.
pub(crate) struct FooterCounts {
    pub rows: u64,
    pub chunks: u64,
    /// The footer's own bytes.
    pub bytes: u64,
}

/// What the footer of `file` counts, without its plan, which takes several times its bytes. For
/// a file this process wrote: one that is not Parquet is then WCOL's fault, and no sender's.
pub(crate) fn footer_counts(file: &File) -> WcolResult<FooterCounts> {
    let ours = |why: WcolError| match why.class() {
        ErrorClass::BadInput => WcolError::from(why.to_string()),
        _ => why,
    };
    let (_, bytes) = footer_bytes(file).map_err(ours)?;
    let footer = scan_footer(&bytes, |_| Ok(())).map_err(|err| format!("footer: {err}"))?;
    let rows = footer.num_rows.and_then(|rows| u64::try_from(rows).ok());
    Ok(FooterCounts {
        rows: rows.ok_or("a footer without its rows")?,
        chunks: footer.columns,
        bytes: bytes.len() as u64,
    })
}

/// Where the footer lies in a Parquet file of `size` bytes that ends in `trailer`, which says how
/// long the footer before it is.
pub(crate) fn footer_range(trailer: &[u8; 8], size: u64) -> WcolResult<Range<u64>> {
    metadata_range(size, trailer).map_err(|_| not_parquet())
}

pub(crate) fn not_parquet() -> WcolError {
    WcolError::new(ErrorClass::BadInput, "not a Parquet file")
}

/// A Parquet file's size and footer bytes, read from its tail.
pub(crate) fn footer_bytes(file: &File) -> WcolResult<(u64, Vec<u8>)> {
    let failed = |err| storage_failed("footer", err);
    let n = file.metadata().map_err(failed)?.len();
    let read = |buf: &mut [u8], offset: u64| read_exact_at(file, buf, offset).map_err(failed);
    Ok((n, footer_of(n, read)?))
}

/// The footer bytes of a Parquet file of `n` bytes, which `read` fills a buffer with from an offset.
pub(crate) fn footer_of(
    n: u64,
    read: impl Fn(&mut [u8], u64) -> WcolResult<()>,
) -> WcolResult<Vec<u8>> {
    let mut trailer = [0u8; 8];
    let Some(trailer_at) = n.checked_sub(trailer.len() as u64) else {
        return Err(not_parquet());
    };
    read(&mut trailer, trailer_at)?;
    let at = footer_range(&trailer, n)?;
    let mut bytes = vec![0; (at.end - at.start) as usize];
    read(&mut bytes, at.start)?;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use compact_parquet_thrift::{SliceSink, WireType, Writer};

    use super::*;
    use wcol_host::file_at::temp_file;

    /// A file of `tail`'s bytes after the magic a Parquet file starts with.
    fn file_ending(tail: &[u8]) -> File {
        let mut file = temp_file().unwrap();
        file.write_all(&[b"PAR1", tail].concat()).unwrap();
        file
    }

    /// A Parquet file of `metadata`, with no pages.
    fn file_of(metadata: &[u8]) -> File {
        let len = (metadata.len() as u32).to_le_bytes();
        file_ending(&[metadata, &len, b"PAR1"].concat())
    }

    /// The metadata of a file of one column, whose one chunk is in another file.
    fn chunk_elsewhere() -> Vec<u8> {
        let mut buffer = [0u8; 256];
        let mut w = Writer::new(SliceSink::new(&mut buffer));
        w.structure(|w| {
            w.field_i32(1, 2)?;
            w.field_header(2, WireType::List)?;
            w.list_header(WireType::Struct, 2)?;
            w.structure(|w| {
                w.field_binary(4, b"schema")?;
                w.field_i32(5, 1)
            })?;
            w.structure(|w| {
                w.field_i32(1, 2)?;
                w.field_i32(3, 0)?;
                w.field_binary(4, b"id")
            })?;
            w.field_i64(3, 1)?;
            w.field_header(4, WireType::List)?;
            w.list_header(WireType::Struct, 1)?;
            w.structure(|w| {
                w.field_header(1, WireType::List)?;
                w.list_header(WireType::Struct, 1)?;
                w.structure(|w| {
                    w.field_binary(1, b"other.parquet")?;
                    w.field_i64(2, 0)
                })?;
                w.field_i64(2, 0)?;
                w.field_i64(3, 1)
            })
        })
        .unwrap();
        w.into_inner().as_written().to_vec()
    }

    fn classed<T>(failed: WcolResult<T>) -> (ErrorClass, String) {
        let why = failed.err().expect("a failure");
        (why.class(), why.to_string())
    }

    fn table(file: &File) -> WcolResult<TableFile> {
        table_file(Path::new("x.parquet"), file)
    }

    #[test]
    fn a_file_that_is_not_parquet_is_bad_input_and_a_bug_if_wcol_wrote_it() {
        let bad = (ErrorClass::BadInput, "not a Parquet file".to_string());
        let ours = (ErrorClass::Bug, "not a Parquet file".to_string());
        let trailer = |len: u32, magic: &[u8; 4]| [len.to_le_bytes(), *magic].concat();
        let files = [
            file_ending(b""),
            file_ending(b"some words, and no trailer"),
            file_ending(&trailer(0, b"PAR2")),
            // A footer longer than the file, and one that would hold the file's first magic.
            file_ending(&trailer(100, b"PAR1")),
            file_ending(&trailer(1, b"PAR1")),
        ];
        for (at, file) in files.iter().enumerate() {
            assert_eq!(classed(table(file)), bad, "file {at}");
            assert_eq!(classed(footer_counts(file)), ours, "file {at}");
        }
    }

    #[test]
    fn a_damaged_footer_is_bad_input_and_a_bug_if_wcol_wrote_it() {
        let file = file_of(&[0xff; 16]);
        let (class, why) = classed(table(&file));
        assert_eq!(class, ErrorClass::BadInput, "{why}");
        // In words, and not as Rust prints the error's parts (`Footer(Thrift(..))`).
        assert!(
            why.starts_with("Parquet footer: its Thrift is not well-formed: "),
            "{why}"
        );
        assert!(!why.contains(['(', '{']), "{why}");
        let (class, why) = classed(footer_counts(&file));
        assert_eq!(class, ErrorClass::Bug, "{why}");
        assert!(why.starts_with("footer: "), "{why}");
    }

    #[test]
    fn chunks_in_another_file_are_refused() {
        let why = "Parquet footer: column chunks are stored in another file";
        let refused = (ErrorClass::Refused, why.to_string());
        assert_eq!(classed(table(&file_of(&chunk_elsewhere()))), refused);
    }

    /// No read succeeds of a file that is open only to be written.
    #[test]
    fn a_read_that_fails_is_retryable() {
        let name = format!("wcol-test-unread-{}", std::process::id());
        let path = std::env::temp_dir().join(name);
        let mut unread = (File::options().write(true).create_new(true).open(&path)).unwrap();
        std::fs::remove_file(&path).unwrap();
        unread.write_all(&[0; 16]).unwrap();
        let (class, why) = classed(table(&unread));
        assert_eq!(class, ErrorClass::Retryable, "{why}");
        assert!(why.starts_with("footer: "), "{why}");
        assert_eq!(classed(footer_counts(&unread)).0, class);
    }
}
