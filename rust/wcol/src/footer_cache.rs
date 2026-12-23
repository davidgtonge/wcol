//! The parsed footers a host that answers many jobs keeps between them ([`FooterCache`]).

use std::collections::VecDeque;
use std::fs::File;
use std::mem::size_of_val;
use std::os::unix::fs::MetadataExt;
use std::sync::Arc;

use wcol_parquet::Plan;

use crate::native_job::footer;

/// The bytes of parsed footers a long-lived host keeps: full hits' 2.4 MB footer, of 23,730
/// column chunks, parses to 3.3 MiB, so this holds 19 such files, or thousands of small ones.
pub const FOOTER_CACHE_BYTES: u64 = 64 << 20;

/// The parsed footers a long-lived host keeps between its jobs, so that a warm job neither
/// reads nor parses its files' footers; planning, which depends on the query, still runs for
/// each. The host session owns it and hands it to each job. A host resource: derived from the
/// files alone, it holds nothing of any job.
///
/// Each footer is kept for one version of its file (`FileKey`), so a changed file misses and
/// is read again, and its newer footer replaces the older. At most `max_bytes` of parsed
/// footers are held, by `plan_bytes`: past that the oldest go first, and a footer larger than
/// all of it is not kept.
pub struct FooterCache {
    max_bytes: u64,
    kept: VecDeque<(FileKey, u64, Arc<Plan>)>,
}

/// A file's version as its open handle sees it. A write changes its size or modification time,
/// and its change time even when the modification time is set back; a file renamed over the
/// path is another inode. The path is not part of it: the handle is what the scans read.
#[derive(Clone, Copy, PartialEq, Eq)]
struct FileKey {
    device: u64,
    inode: u64,
    size: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl FileKey {
    fn of(file: &File) -> Result<Self, String> {
        let m = file.metadata().map_err(|err| err.to_string())?;
        Ok(Self {
            device: m.dev(),
            inode: m.ino(),
            size: m.size(),
            modified: (m.mtime(), m.mtime_nsec()),
            changed: (m.ctime(), m.ctime_nsec()),
        })
    }
}

impl FooterCache {
    pub fn new(max_bytes: u64) -> Self {
        Self {
            max_bytes,
            kept: VecDeque::new(),
        }
    }

    /// `file`'s footer: the one kept for its current version, else read, parsed and kept. The
    /// version is taken before the read: a file that changes while its footer is read leaves
    /// the newer footer under the older version, which no later lookup can match.
    pub fn footer(&mut self, file: &File) -> Result<Arc<Plan>, String> {
        let key = FileKey::of(file)?;
        if let Some(plan) = self.get(key) {
            return Ok(plan);
        }
        let plan = footer(file)?;
        self.keep(key, &plan);
        Ok(plan)
    }

    fn get(&self, key: FileKey) -> Option<Arc<Plan>> {
        let (_, _, plan) = self.kept.iter().find(|(kept, ..)| *kept == key)?;
        Some(Arc::clone(plan))
    }

    /// Keep `plan` as `key`'s footer, in place of its file's older one, dropping the oldest
    /// others until it fits.
    fn keep(&mut self, key: FileKey, plan: &Arc<Plan>) {
        let file = (key.device, key.inode);
        self.kept
            .retain(|(kept, ..)| (kept.device, kept.inode) != file);
        let bytes = plan_bytes(plan);
        if bytes > self.max_bytes {
            return;
        }
        while self.kept.iter().map(|(_, held, _)| held).sum::<u64>() + bytes > self.max_bytes {
            self.kept.pop_front();
        }
        self.kept.push_back((key, bytes, Arc::clone(plan)));
    }
}

/// The heap a parsed footer holds, near enough to bound the cache by: its column chunks, row
/// groups, leaves and each leaf's statistic bounds.
fn plan_bytes(plan: &Plan) -> u64 {
    let bounds = |bounds: &[Option<Vec<u8>>]| -> usize {
        let bytes: usize = bounds.iter().flatten().map(Vec::len).sum();
        size_of_val(bounds) + bytes
    };
    let names: usize = plan.leaves.iter().map(|leaf| leaf.name.len()).sum();
    let bytes = size_of_val(plan.chunks.as_slice())
        + size_of_val(plan.row_groups.as_slice())
        + size_of_val(plan.leaves.as_slice())
        + size_of_val(plan.field_ids.as_slice())
        + names
        + bounds(&plan.min_bytes)
        + bounds(&plan.max_bytes);
    bytes as u64
}

#[cfg(test)]
mod tests {
    use std::fs::{self, File, OpenOptions};
    use std::io::Write;
    use std::path::PathBuf;
    use std::sync::Arc;

    use super::{plan_bytes, FooterCache, FOOTER_CACHE_BYTES};

    fn fixture(name: &str) -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures")
            .join(name)
    }

    /// A copy of fixture `name` at a path of the test's own, which it may change.
    fn copy(name: &str, test: &str) -> PathBuf {
        let id = std::process::id();
        let path = std::env::temp_dir().join(format!("wcol-footer-cache-{id}-{test}.parquet"));
        fs::copy(fixture(name), &path).unwrap();
        path
    }

    fn footer(cache: &mut FooterCache, path: &PathBuf) -> Arc<wcol_parquet::Plan> {
        cache.footer(&File::open(path).unwrap()).unwrap()
    }

    #[test]
    fn a_warm_lookup_shares_the_footer_kept_for_the_file() {
        let path = copy("flat.parquet", "warm");
        let mut cache = FooterCache::new(FOOTER_CACHE_BYTES);
        let first = footer(&mut cache, &path);
        assert!(Arc::ptr_eq(&first, &footer(&mut cache, &path)));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_file_written_again_misses_even_at_its_old_size_and_time() {
        let path = copy("flat.parquet", "written");
        let mut cache = FooterCache::new(FOOTER_CACHE_BYTES);
        let first = footer(&mut cache, &path);
        let bytes = fs::read(&path).unwrap();
        let modified = fs::metadata(&path).unwrap().modified().unwrap();
        let mut file = OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all(&bytes).unwrap();
        file.set_modified(modified).unwrap();
        let now = fs::metadata(&path).unwrap();
        assert_eq!(
            (now.len(), now.modified().unwrap()),
            (bytes.len() as u64, modified)
        );
        let again = footer(&mut cache, &path);
        assert!(!Arc::ptr_eq(&first, &again));
        assert_eq!(
            cache.kept.len(),
            1,
            "a file's newer footer replaces its older one"
        );
        // Another file's bytes at the same path: its footer, not the one kept before.
        fs::write(
            &path,
            fs::read(fixture("legacy_encodings.parquet")).unwrap(),
        )
        .unwrap();
        assert_ne!(footer(&mut cache, &path).leaves, first.leaves);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn the_oldest_footers_go_first_and_none_is_kept_past_the_cap() {
        let (a, b) = (
            copy("flat.parquet", "a"),
            copy("legacy_encodings.parquet", "b"),
        );
        let mut none = FooterCache::new(0);
        let first = footer(&mut none, &a);
        assert!(!Arc::ptr_eq(&first, &footer(&mut none, &a)));
        // Room for either footer alone, not both.
        let sizes = [&a, &b].map(|path| plan_bytes(&footer(&mut none, path)));
        let mut one = FooterCache::new(sizes[0].max(sizes[1]));
        let first = footer(&mut one, &a);
        let second = footer(&mut one, &b);
        assert!(Arc::ptr_eq(&second, &footer(&mut one, &b)));
        assert!(!Arc::ptr_eq(&first, &footer(&mut one, &a)));
        fs::remove_file(a).unwrap();
        fs::remove_file(b).unwrap();
    }
}
