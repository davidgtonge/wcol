//! The scanner, driven by a simulated host. The host completes reads late and out of order,
//! repeats completions and sends stale ones, and gives row groups in random units, sometimes
//! late. Reads are small, so pages and headers straddle them; every bound is checked at every
//! step.
//!
//! - Synthetic files of several row groups, given in any order, some columns planned and some
//!   not: every planned column of every row group matches the values it was written from.
//! - Every column of every test file, each scanned alone: against its goldens (DuckDB's answers
//!   and recorded digests).
//! - Every test file cut short, its footer intact and the bytes past the cut read as zeros,
//!   ends in rows or an error, never a panic or a hang.
//! - Settings that cannot work, unsupported columns, and row groups given wrongly are errors.

#[expect(dead_code, reason = "only a part of it is used here")]
mod oracle;
#[expect(dead_code, reason = "only a part of it is used here")]
mod rows;
#[expect(dead_code, reason = "only a part of it is used here")]
mod support;

use std::path::{Path, PathBuf};

use oracle::{first_difference, Column as Rows, Values};
use support::Value;
use support::{file, watchdog, Pages, Rng};
use support::{DELTA_BYTE_ARRAY, DELTA_LENGTH_BYTE_ARRAY, PLAIN};
use wcol_data::{Entries, WcolColumn};
use wcol_parquet::footer;
use wcol_parquet::footer::{Footer, Unsupported};
use wcol_parquet::internals::selection::GAP_WORDS;
use wcol_parquet::{
    bytes_for, footer_budgets, Action, Batch, Budgets, ColumnError, ColumnRole, Config, Counters,
    Error, Event, Fusion, Listed, Op, Physical, Problem, Scanner, Setting, Shortage, TooLarge,
};
use wcol_predicate::{CmpOp, Literal, Predicate};

/// The header buffer: room for every test file's page headers, the largest 70 bytes.
const HEADER_BYTES: usize = 128;

/// What scans did, to show the tests reach every case.
#[derive(Debug, Default)]
struct Seen {
    scans: usize,
    batches: usize,
    /// Batches byte arrays cut short.
    short: usize,
    /// Batch columns of dictionary ids: byte arrays', and numbers'.
    ids: usize,
    number_ids: usize,
    reads: usize,
    /// Reads issued that filled the window.
    full: usize,
    /// Completions repeated or for reads no longer in flight, and row groups given late.
    stale: usize,
    late: usize,
    drops: u64,
    /// Batches taken again with `Scanner::lent`, a read's bytes filled in between.
    relent: usize,
}

/// The host's next event, owning what it refers to.
#[derive(Clone, Copy)]
enum Next {
    Poll,
    Done(Op),
    Give,
    End,
}

/// Scan `bytes`, the file `footer` describes, through a simulated host that gives row groups
/// `order` in random units. Each batch goes to `to`.
fn scan(
    bytes: &[u8],
    footer: Footer,
    config: Config,
    order: &[usize],
    rng: &mut Rng,
    seen: &mut Seen,
    to: impl FnMut(&Batch),
) -> Result<(), Error> {
    let fusion = Fusion::default();
    scan_fused(bytes, footer, config, fusion, order, rng, seen, to).map(drop)
}

/// [`scan`], the scanner evaluating `fusion`'s predicates: what it counted.
#[expect(clippy::too_many_arguments, reason = "each is one thing a test varies")]
fn scan_fused(
    bytes: &[u8],
    footer: Footer,
    config: Config,
    fusion: Fusion,
    order: &[usize],
    rng: &mut Rng,
    seen: &mut Seen,
    mut to: impl FnMut(&Batch),
) -> Result<Counters, Error> {
    let to = |batch: &Batch| {
        to(batch);
        None
    };
    scan_bounded(bytes, footer, config, fusion, order, rng, seen, to)
}

/// [`scan_fused`], each batch's `to` giving the scanner a bound ([`Scanner::bound`]) or not.
#[expect(clippy::too_many_arguments, reason = "each is one thing a test varies")]
fn scan_bounded(
    bytes: &[u8],
    footer: Footer,
    config: Config,
    fusion: Fusion,
    order: &[usize],
    rng: &mut Rng,
    seen: &mut Seen,
    mut to: impl FnMut(&Batch) -> Option<Predicate>,
) -> Result<Counters, Error> {
    let (window, batch_rows, columns) = (config.window, config.batch_rows, config.columns.len());
    let rows_of = footer.row_groups().to_vec();
    let mut scanner = Scanner::new(footer, config, fusion)?;
    let (mut in_flight, mut finished) = (Vec::new(), Vec::new());
    let (mut asked, mut given, mut answer) = (None, 0, Vec::new());
    let mut batched = vec![0u64; rows_of.len()];
    let mut next = Next::Poll;
    seen.scans += 1;
    loop {
        let event = match next {
            Next::Poll => Event::Poll,
            Next::Done(op) => Event::Done(op),
            Next::Give => Event::RowGroups(&answer),
            Next::End => Event::NoMoreRowGroups,
        };
        let action = scanner.step(event);
        let wait = matches!(action, Action::Wait);
        let lent = matches!(action, Action::Batch(_));
        let mut relend = false;
        let mut bound = None;
        match action {
            Action::Read { op, offset, len } => {
                assert!(in_flight.len() < window, "more than {window} reads");
                // Filled when the read completes, which may be many steps later.
                in_flight.push((op, &bytes[offset as usize..][..len]));
                seen.reads += 1;
                seen.full += usize::from(in_flight.len() == window);
            }
            Action::Batch(batch) => {
                let g = batch.row_group;
                let asked_rows = (rows_of[g] - batched[g]).min(batch_rows as u64) as usize;
                assert!(batch.rows > 0 && batch.rows <= asked_rows, "{batch:?}");
                batched[g] += batch.rows as u64;
                seen.batches += 1;
                seen.short += usize::from(batch.rows < asked_rows);
                for k in 0..columns {
                    if let WcolColumn::DictId { dictionary, .. } = batch.column(k, k as u32) {
                        match dictionary.as_entries() {
                            Entries::Bytes(..) => seen.ids += 1,
                            _ => seen.number_ids += 1,
                        }
                    }
                }
                match rng.one_in(2) {
                    true => relend = true,
                    false => bound = to(&batch),
                }
            }
            Action::NeedRowGroups { room } => {
                assert!(room > 0);
                asked = Some((room, 0));
            }
            Action::Wait => {}
            Action::Done => {
                assert_eq!(given, order.len(), "done before every row group was given");
                assert!(in_flight.is_empty());
                for &g in order {
                    assert_eq!(batched[g], rows_of[g], "row group {g}");
                }
                seen.drops += scanner.drops();
                return Ok(scanner.counters());
            }
            Action::NeedRoom(need) => {
                assert!(
                    scanner.lent().is_none(),
                    "a scan short of room lends a batch"
                );
                return Err(need.into());
            }
            Action::Failed(error) => {
                assert!(scanner.lent().is_none(), "a failed scan lends a batch");
                let again = scanner.step(Event::Poll);
                assert!(
                    matches!(again, Action::Failed(e) if e == error),
                    "{again:?}"
                );
                return Err(error);
            }
        }
        // A batch is lent until the next step, so a host may take it again after other work:
        // here, filling a read's buffer early.
        if relend {
            if let Some(&(op, read)) = in_flight.first() {
                let buf = scanner
                    .read_buffer(op)
                    .expect("a read in flight has its buffer");
                buf.copy_from_slice(read);
            }
            seen.relent += 1;
            bound = to(&scanner.lent().expect("the batch just lent"));
        }
        assert_eq!(
            scanner.lent().is_some(),
            lent,
            "lent exactly when the step lent a batch"
        );
        if let Some(bound) = bound {
            scanner.bound(bound);
        }
        // Row groups are given when the scan waits on them, or at random; reads complete when
        // it waits on them, or at random.
        next = if let Some((room, steps)) = asked {
            match wait || rng.one_in(3) {
                true => {
                    asked = None;
                    seen.late += usize::from(steps > 0);
                    let n = (1 + rng.below(room as u64) as usize).min(order.len() - given);
                    answer.clear();
                    answer.extend(&order[given..given + n]);
                    given += n;
                    match n {
                        0 => Next::End,
                        _ => Next::Give,
                    }
                }
                false => {
                    asked = Some((room, steps + 1));
                    Next::Poll
                }
            }
        } else if !in_flight.is_empty() && (wait || rng.one_in(2)) {
            let (op, read) = in_flight.swap_remove(rng.below(in_flight.len() as u64) as usize);
            let buf = scanner
                .read_buffer(op)
                .expect("a read in flight has its buffer");
            buf.copy_from_slice(read);
            finished.push(op);
            Next::Done(op)
        } else if !finished.is_empty() && rng.one_in(6) {
            seen.stale += 1;
            let op = finished[rng.below(finished.len() as u64) as usize];
            assert!(scanner.read_buffer(op).is_none(), "a done read's buffer");
            Next::Done(op)
        } else {
            assert!(!wait, "the scan waits on nothing");
            Next::Poll
        };
    }
}

/// Settings for a scan of `columns` with random windows and small reads.
fn config(
    rng: &mut Rng,
    columns: Vec<usize>,
    (page_bytes, dictionary_bytes, string_bytes): (usize, usize, usize),
) -> Config {
    let window = 1 + rng.below(6) as usize;
    Config {
        columns,
        batch_rows: 1 + rng.below(400) as usize,
        page_bytes,
        dictionary_bytes,
        string_bytes,
        window,
        ahead: rng.below(window as u64) as usize,
        read_bytes: [7, 64, 500, 4096, 1 << 16][rng.below(5) as usize],
        gap_bytes: rng.below(64),
        header_bytes: HEADER_BYTES,
        queued_row_groups: 1 + rng.below(3) as usize,
    }
}

/// A synthetic file, settings for a scan of a random subset of its columns, and its row
/// groups in a random order.
fn synthetic(rng: &mut Rng) -> (file::File, Config, Vec<usize>) {
    let file = file::file(rng);
    let n = file.footer.leaves().len();
    let mut columns: Vec<usize> = (0..n).filter(|_| !rng.one_in(4)).collect();
    if columns.is_empty() {
        columns.push(0);
    }
    let strings = file.string_bytes(&columns, rng.below(2000) as usize);
    let budgets = (file.page_bytes(), file.dictionary_bytes(), strings);
    let config = config(rng, columns, budgets);
    let mut order: Vec<usize> = (0..file.row_groups.len()).collect();
    for i in (1..order.len()).rev() {
        order.swap(i, rng.below(i as u64 + 1) as usize);
    }
    (file, config, order)
}

/// No rows yet of each of `planned`'s columns, in each of `file`'s row groups.
fn no_rows(file: &file::File, planned: &[usize]) -> Vec<Vec<Rows>> {
    let empty = |&c: &usize| rows::empty(file.footer.layout(c).unwrap().physical);
    let group = |_| planned.iter().map(empty).collect();
    file.row_groups.iter().map(group).collect()
}

/// `batch`'s rows after those `results` holds of its row group.
fn append_batch(results: &mut [Vec<Rows>], batch: &Batch) {
    for (k, ours) in results[batch.row_group].iter_mut().enumerate() {
        rows::append(ours, batch.column(k, k as u32));
    }
}

/// `results`, a scan of `planned`'s columns of the `f`th file, are the rows it was written from.
fn assert_written(f: usize, file: &file::File, planned: &[usize], results: &[Vec<Rows>]) {
    for (g, group) in file.row_groups.iter().enumerate() {
        for (k, &c) in planned.iter().enumerate() {
            let physical = file.footer.layout(c).unwrap().physical;
            let want = rows::expected(physical, &group.truths[c]);
            if let Some(diff) = first_difference(&results[g][k], &want) {
                panic!("file {f}, row group {g}, column {c}: {diff}");
            }
        }
    }
}

#[test]
fn synthetic_files_decode_to_what_was_written() {
    let _watchdog = watchdog();
    let mut rng = Rng(31);
    let mut seen = Seen::default();
    for f in 0..300 {
        let (file, config, order) = synthetic(&mut rng);
        let planned = config.columns.clone();
        let mut results = no_rows(&file, &planned);
        let footer = file.footer.clone();
        scan(
            &file.bytes,
            footer,
            config,
            &order,
            &mut rng,
            &mut seen,
            |batch| append_batch(&mut results, batch),
        )
        .unwrap();
        assert_written(f, &file, &planned, &results);
    }
    println!("{seen:?}");
    let Seen {
        batches,
        short,
        ids,
        number_ids,
        full,
        stale,
        late,
        drops,
        relent,
        ..
    } = seen;
    assert!(
        batches > 3000 && short > 500 && ids > 500 && number_ids > 500 && relent > 1000,
        "{seen:?}"
    );
    assert!(
        full > 1000 && stale > 1000 && late > 50 && drops > 0,
        "{seen:?}"
    );
}

/// Every column of `path`, each scanned alone over every row group, against its goldens.
fn check_file(path: &Path, rng: &mut Rng, seen: &mut Seen) {
    let (bytes, footer) = read_file(path);
    let mut goldens = oracle::Goldens::of(path);
    let order: Vec<usize> = (0..footer.row_groups().len()).collect();
    for leaf in 0..footer.leaves().len() {
        let longest = goldens.longest(leaf);
        let largest = order
            .iter()
            .map(|&g| footer.chunk(g, leaf).largest_page())
            .max();
        let largest = largest.unwrap_or(0) as usize;
        let strings = longest.max(1) + rng.below(4 * longest as u64 + 64) as usize;
        let config = config(rng, vec![leaf], (2 * largest, 8 * largest + 64, strings));
        let config = Config {
            read_bytes: config.read_bytes.max(1 << 10) * [1, 16][rng.below(2) as usize],
            ..config
        };
        let mut ours = rows::empty(footer.layout(leaf).unwrap().physical);
        ours.name.clone_from(&footer.leaves()[leaf].name);
        scan(&bytes, footer.clone(), config, &order, rng, seen, |batch| {
            rows::append(&mut ours, batch.column(0, 0));
        })
        .unwrap();
        goldens.check(leaf, &ours);
    }
}

fn fixtures() -> Vec<PathBuf> {
    let here = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let files: Vec<PathBuf> = [
        here.join("../../tests/fixtures"),
        here.join("tests/fixtures"),
    ]
    .iter()
    .flat_map(|dir| std::fs::read_dir(dir).unwrap())
    .map(|entry| entry.unwrap().path())
    .filter(|path| path.extension().is_some_and(|e| e == "parquet"))
    .collect();
    assert_eq!(files.len(), 8);
    files
}

#[test]
fn every_fixture_column_matches_its_goldens() {
    let _watchdog = watchdog();
    let (mut rng, mut seen) = (Rng(32), Seen::default());
    for path in fixtures() {
        check_file(&path, &mut rng, &mut seen);
    }
    println!("{seen:?}");
}

#[test]
fn every_hits_column_matches_its_goldens() {
    let _watchdog = watchdog();
    let here = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let path = here.join("../../data/hits_subset_500k.parquet");
    let (mut rng, mut seen) = (Rng(33), Seen::default());
    check_file(&path, &mut rng, &mut seen);
    println!("{seen:?}");
}

/// A test file's bytes and footer.
fn read_file(path: &Path) -> (Vec<u8>, Footer) {
    let bytes = std::fs::read(path).unwrap();
    let tail: &[u8; 8] = bytes[bytes.len() - 8..].try_into().unwrap();
    let range = footer::metadata_range(bytes.len() as u64, tail).unwrap();
    let metadata = &bytes[range.start as usize..range.end as usize];
    let footer = footer::read(metadata, range.start).unwrap();
    (bytes, footer)
}

/// Each test file cut short, its footer intact and the bytes past the cut zeros. The small
/// files are cut at every byte, all their columns scanned; the others at the first 100 bytes of
/// every chunk, where headers are cut, its column scanned alone, and at 200 places at random,
/// all their columns scanned.
#[test]
fn truncated_files_end_in_rows_or_an_error() {
    let _watchdog = watchdog();
    let (mut rng, mut seen) = (Rng(37), Seen::default());
    let (mut scans, mut errors) = (0, 0);
    for path in fixtures() {
        let (file, footer) = read_file(&path);
        let (columns, groups) = (footer.leaves().len(), footer.row_groups().len());
        let chunks = || (0..groups).flat_map(|g| (0..columns).map(move |c| (g, c)));
        let end = |(g, c)| footer.chunk(g, c).start + footer.chunk(g, c).len;
        let data_end = chunks().map(end).max().unwrap();
        let all: Vec<usize> = (0..columns).collect();
        // Where to cut, and the columns to scan.
        let cuts: Vec<(u64, Vec<usize>)> = match data_end < 2048 {
            true => (4..data_end).map(|cut| (cut, all.clone())).collect(),
            false => chunks()
                .flat_map(|(g, c)| {
                    let start = footer.chunk(g, c).start;
                    (0..100).map(move |d| (start + d, vec![c]))
                })
                .chain((0..200).map(|_| (4 + rng.below(data_end - 4), all.clone())))
                .collect(),
        };
        let largest = |c| {
            (0..groups)
                .map(|g| footer.chunk(g, c).largest_page() as usize)
                .max()
        };
        let largest = |c| largest(c).unwrap();
        let page_bytes = (0..columns).map(|c| 2 * largest(c)).sum();
        let dictionary_bytes = (0..columns).map(|c| 8 * largest(c) + 64).sum();
        let budgets = (page_bytes, dictionary_bytes, 1 << 16);
        let base = config(&mut rng, Vec::new(), budgets);
        let order: Vec<usize> = (0..groups).collect();
        let mut cut_file = file.clone();
        for (cut, planned) in cuts {
            let cut = cut as usize;
            let config = Config {
                columns: planned,
                read_bytes: base.read_bytes.max(1 << 10),
                ..base.clone()
            };
            cut_file[cut..].fill(0);
            let footer = footer.clone();
            let scanned = scan(
                &cut_file,
                footer,
                config,
                &order,
                &mut rng,
                &mut seen,
                |_| {},
            );
            cut_file[cut..].copy_from_slice(&file[cut..]);
            scans += 1;
            errors += usize::from(scanned.is_err());
        }
    }
    println!("{scans} scans, {errors} errors");
    assert!(
        scans > 5000 && errors * 10 > scans * 9,
        "{scans} scans, {errors} errors"
    );
}

/// A footer whose row group has a row more or fewer than its pages hold, as a writer can give
/// while keeping the file's total, ends the scan in an error naming that row group: a row more
/// is `Rows`; a row fewer is `Rows`, or `Bytes` if a page lies wholly past the rows; a row
/// group that had none fails on its one empty page.
#[test]
fn rows_the_pages_do_not_hold_are_errors() {
    let _watchdog = watchdog();
    let mut rng = Rng(38);
    let mut seen = Seen::default();
    let (mut more, mut fewer, mut empty) = (0, 0, 0);
    for _ in 0..300 {
        let (file, config, order) = synthetic(&mut rng);
        let g = order[rng.below(order.len() as u64) as usize];
        let (leaves, mut rows, chunks) = file.footer.into_parts();
        let written = rows[g];
        let fewer_rows = written > 1 && rng.one_in(2);
        rows[g] = match fewer_rows {
            true => written - 1,
            false => written + 1,
        };
        let footer = Footer::new(leaves, rows, chunks).unwrap();
        let expected = |problem| match (written, fewer_rows) {
            (0, _) => true,
            (_, true) => matches!(problem, Problem::Rows | Problem::Bytes),
            (_, false) => problem == Problem::Rows,
        };
        (more, fewer, empty) = match (written, fewer_rows) {
            (0, _) => (more, fewer, empty + 1),
            (_, true) => (more, fewer + 1, empty),
            (_, false) => (more + 1, fewer, empty),
        };
        let scanned = scan(
            &file.bytes,
            footer,
            config,
            &order,
            &mut rng,
            &mut seen,
            |_| {},
        );
        match scanned {
            Err(Error::Column(ColumnError {
                row_group, problem, ..
            })) if row_group == g && expected(problem) => {}
            other => panic!("row group {g} of {written} rows: {other:?}"),
        }
    }
    assert!(
        more > 100 && fewer > 50 && empty > 5,
        "{more} more, {fewer} fewer, {empty} empty"
    );
}

/// A page wholly past the footer's rows is `Bytes` even when the batch ending on the page
/// before it lends that page's values, which keeps the page until its row group ends. The error
/// says where the page before it starts.
#[test]
fn a_page_past_the_rows_after_lent_values_is_an_error() {
    let _watchdog = watchdog();
    let mut rng = Rng(43);
    let truth: Vec<Option<Value>> = (0..40)
        .map(|i| Some(Value::Bytes(format!("value {i}").into_bytes())))
        .collect();
    let layouts = [(Physical::ByteArray, false)];
    let pages = Pages::Fixed(&[(20, PLAIN), (19, PLAIN), (1, PLAIN)]);
    let file = file::file_of(&mut rng, &layouts, vec![truth], pages);
    let budgets = (
        file.page_bytes(),
        file.dictionary_bytes(),
        file.string_bytes(&[0], 0),
    );
    let (leaves, _, chunks) = file.footer.clone().into_parts();
    let footer = Footer::new(leaves, vec![39], chunks).unwrap();
    let config = Config {
        batch_rows: 1000,
        ..config(&mut rng, vec![0], budgets)
    };
    let mut seen = Seen::default();
    let scanned = scan(
        &file.bytes,
        footer,
        config,
        &[0],
        &mut rng,
        &mut seen,
        |_| {},
    );
    let start = file.row_groups[0].starts[0];
    let (first, len) = wcol_parquet::internals::page::header(
        &file.bytes[start as usize..],
        file.row_groups[0].types[0],
    )
    .unwrap()
    .unwrap();
    let bytes = Error::Column(ColumnError {
        column: 0,
        row_group: 0,
        page: start + (len + first.stored) as u64,
        problem: Problem::Bytes,
    });
    assert_eq!(scanned, Err(bytes));
}

/// One optional byte-array column of 40 non-empty values, every fifth NULL, in `pages`, its
/// footer listing `listing`, scanned in batches of up to 1000 rows, so a batch crosses pages:
/// how the scan ended, the rows it gave before that, and the values it was written from. A
/// footer listing only ids gives the column no string region; any other gives it room for its
/// longest value.
fn scan_pages(
    pages: &[(usize, i32)],
    listing: file::Listing,
) -> (Result<(), Error>, Rows, Vec<Option<Value>>) {
    let mut rng = Rng(42);
    let truth: Vec<Option<Value>> = (0..40)
        .map(|i| (i % 5 != 4).then(|| Value::Bytes(format!("value {i}").into_bytes())))
        .collect();
    let layouts = [(Physical::ByteArray, true)];
    let mut file = file::file_of(&mut rng, &layouts, vec![truth.clone()], Pages::Fixed(pages));
    file.row_groups[0].listings[0] = listing;
    file.footer = file::footer(&file);
    let budgets = (
        file.page_bytes(),
        file.dictionary_bytes(),
        file.string_bytes(&[0], 0),
    );
    let config = Config {
        batch_rows: 1000,
        ..config(&mut rng, vec![0], budgets)
    };
    let mut got = rows::empty(Physical::ByteArray);
    let scanned = scan(
        &file.bytes,
        file.footer.clone(),
        config,
        &[0],
        &mut rng,
        &mut Seen::default(),
        |batch| rows::append(&mut got, batch.column(0, 0)),
    );
    (scanned, got, truth)
}

fn assert_rows(got: &Rows, truth: &[Option<Value>]) {
    if let Some(diff) = first_difference(got, &rows::expected(Physical::ByteArray, truth)) {
        panic!("{diff}");
    }
}

/// The column, row group and problem a scan ended with.
fn problem(scanned: Result<(), Error>) -> Option<(usize, usize, Problem)> {
    match scanned {
        Err(Error::Column(ColumnError {
            column,
            row_group,
            problem,
            ..
        })) => Some((column, row_group, problem)),
        _ => None,
    }
}

const TOO_LONG: Option<(usize, usize, Problem)> = Some((0, 0, Problem::ValueTooLong));

/// PLAIN values are lent from their page: a column whose footer leaves it no string region,
/// listing only ids or only PLAIN, still holds them all.
#[test]
fn lent_plain_values_need_no_string_room() {
    let _watchdog = watchdog();
    let pages = [(13, PLAIN), (27, PLAIN)];
    for listing in [file::Listing::Ids, file::Listing::Values] {
        let (scanned, got, truth) = scan_pages(&pages, listing);
        assert_eq!(scanned, Ok(()));
        assert_rows(&got, &truth);
    }
}

/// Delta-encoded values are packed into the string region: with none, as when the footer lists
/// only ids or only PLAIN, a value that is not empty is too long, an error naming the column
/// and row group.
#[test]
fn packed_values_past_their_room_are_too_long() {
    let _watchdog = watchdog();
    let listings = [file::Listing::Ids, file::Listing::Values];
    for (encoding, listing) in [DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY]
        .into_iter()
        .flat_map(|e| listings.map(|l| (e, l)))
    {
        let (scanned, got, _) = scan_pages(&[(40, encoding)], listing);
        assert_eq!(problem(scanned), TOO_LONG, "encoding {encoding}");
        assert_rows(&got, &[]);
    }
}

/// A chunk that goes from lent pages to packed ones and back, within one batch, decodes to what
/// was written when its footer gives it room. Listing only ids, its lent first page is still
/// given, a batch of its own, and its first packed page is too long.
#[test]
fn lent_and_packed_pages_alternate_within_a_batch() {
    let _watchdog = watchdog();
    let pages = [
        (8, PLAIN),
        (7, DELTA_LENGTH_BYTE_ARRAY),
        (9, PLAIN),
        (6, DELTA_BYTE_ARRAY),
        (10, PLAIN),
    ];
    let (scanned, got, truth) = scan_pages(&pages, file::Listing::Every);
    assert_eq!(scanned, Ok(()));
    assert_rows(&got, &truth);
    let (scanned, got, truth) = scan_pages(&pages, file::Listing::Ids);
    assert_eq!(problem(scanned), TOO_LONG);
    assert_rows(&got, &truth[..8]);
}

/// A footer saying a column's pages hold no dictionary ids in any row group, when some do: the
/// scan asks once for room for them, at the first page of them it comes to, and goes on to
/// every row as written.
#[test]
fn a_dictionary_its_footer_does_not_list_asks_for_room_for_its_ids() {
    let _watchdog = watchdog();
    let mut rng = Rng(41);
    let mut scans = 0;
    while scans < 100 {
        let (mut file, mut config, _) = synthetic(&mut rng);
        let groups = &file.row_groups;
        // Values the scan packs need string room the PLAIN listing does not give, which would
        // fail first (`ValueTooLong`): this test is about ids, so its column has none.
        let packs = |c: usize| {
            let fixed = matches!(
                file.footer.layout(c).map(|l| l.physical),
                Ok(Physical::FixedLenByteArray(_))
            );
            groups.iter().any(|g| {
                let pages = &g.chunks[c].pages;
                g.rows > 0 && (pages[5] + pages[6] > 0 || fixed && pages[1] > 0)
            })
        };
        let ids = |c: usize| {
            groups
                .iter()
                .any(|g| g.rows > 0 && g.chunks[c].pages[2] > 0)
        };
        let unlisted = config
            .columns
            .iter()
            .copied()
            .filter(|&c| !packs(c) && ids(c));
        let unlisted: Vec<usize> = unlisted.collect();
        let Some(&c) = unlisted.get(rng.below(unlisted.len().max(1) as u64) as usize) else {
            continue;
        };
        for group in &mut file.row_groups {
            group.listings[c] = file::Listing::Values;
        }
        file.footer = file::footer(&file);
        config.string_bytes = file.string_bytes(&config.columns, 0);
        scans += 1;
        let planned = config.columns.clone();
        let needs = 4 * config.batch_rows;
        let fusion = Fusion::default();
        let mut scanner = Scanner::new(file.footer.clone(), config, fusion).unwrap();
        let (mut groups, mut results) = (0..file.row_groups.len(), no_rows(&file, &planned));
        let mut to = |batch: &Batch| append_batch(&mut results, batch);
        let short = drive(&mut scanner, &file, &mut groups, &mut to);
        let Err(Error::Column(ColumnError {
            column, problem, ..
        })) = short
        else {
            panic!("{short:?}");
        };
        assert_eq!(
            (column, problem),
            (c, Problem::Room(Shortage::Ids { needs }))
        );
        scanner.hold_ids(c).unwrap();
        assert_eq!(drive(&mut scanner, &file, &mut groups, &mut to), Ok(()));
        assert_written(scans, &file, &planned, &results);
    }
}

/// Settings that cannot work are errors when the scanner is built, and from `bytes_for`.
#[test]
fn settings_that_cannot_work_are_errors() {
    let _watchdog = watchdog();
    let mut rng = Rng(35);
    let (file, config, _) = synthetic(&mut rng);
    let footer = &file.footer;
    let n = footer.leaves().len();
    let cases = [
        (
            Config {
                batch_rows: 0,
                ..config.clone()
            },
            Setting::BatchRows,
        ),
        (
            Config {
                window: 0,
                ahead: 0,
                ..config.clone()
            },
            Setting::Window,
        ),
        (
            Config {
                ahead: config.window,
                ..config.clone()
            },
            Setting::Ahead,
        ),
        (
            Config {
                read_bytes: 0,
                ..config.clone()
            },
            Setting::ReadBytes,
        ),
        (
            Config {
                header_bytes: 0,
                ..config.clone()
            },
            Setting::HeaderBytes,
        ),
        (
            Config {
                string_bytes: u32::MAX as usize + 1,
                ..config.clone()
            },
            Setting::StringBytes,
        ),
        (
            Config {
                queued_row_groups: 0,
                ..config.clone()
            },
            Setting::QueuedRowGroups,
        ),
        (
            Config {
                columns: vec![n],
                ..config.clone()
            },
            Setting::Columns,
        ),
        (
            Config {
                columns: vec![0, 0],
                ..config.clone()
            },
            Setting::Columns,
        ),
    ];
    for (config, setting) in cases {
        assert_eq!(bytes_for(footer, &config), Err(Error::Config(setting)));
        let built = Scanner::new(footer.clone(), config, Fusion::default()).map(|_| ());
        assert_eq!(built, Err(Error::Config(setting)));
    }
    assert!(bytes_for(footer, &config).is_ok());
}

/// A predicate the scanner cannot evaluate is an error, fused or as a bound, though the predicate
/// kernels compile it: left unevaluated on a page, it would keep or drop every row there.
#[test]
fn predicates_the_scanner_cannot_evaluate_are_errors() {
    let _watchdog = watchdog();
    let mut rng = Rng(7);
    let layouts = [Physical::Int64, Physical::Double, Physical::ByteArray].map(|p| (p, true));
    let truths = layouts.map(|(physical, _)| {
        (0..100)
            .map(|r| (r % 3 != 0).then(|| support::value(&mut rng, physical, 10)))
            .collect()
    });
    let file = file::file_of(&mut rng, &layouts, truths.into(), Pages::Random);
    let budgets = footer_budgets(&file.footer, &[0, 1, 2]).unwrap();
    let budgets = (
        budgets.page_bytes,
        budgets.dictionary_bytes,
        budgets.string_bytes,
    );
    let config = config(&mut rng, vec![0, 1, 2], budgets);
    let compare = |column, op, value| Predicate::Compare { column, op, value };
    let is_null = |column| Predicate::IsNull {
        column,
        negated: false,
    };
    let refused = Err(Error::Config(Setting::Fusion));
    for spec in [
        is_null(0),
        is_null(2),
        compare(0, CmpOp::Lt, Literal::float(5.0)),
        compare(1, CmpOp::Lt, Literal::float(5.0)),
        compare(2, CmpOp::Eq, Literal::Int(5)),
        Predicate::In {
            column: 2,
            values: vec![Literal::Text("5".into())],
            negated: false,
        },
        compare(3, CmpOp::Eq, Literal::Int(5)),
    ] {
        let fused = Fusion {
            specs: vec![compare(0, CmpOp::Gt, Literal::Int(0)), spec.clone()],
            ..Fusion::default()
        };
        let built = Scanner::new(file.footer.clone(), config.clone(), fused);
        assert_eq!(built.map(drop), refused, "{spec:?}");
        let fused = Fusion::default();
        let mut scanner = Scanner::new(file.footer.clone(), config.clone(), fused).unwrap();
        scanner.bound(spec.clone());
        let scanned = drive(&mut scanner, &file, &mut (0..1), |_| {});
        assert_eq!(scanned, refused, "{spec:?} as a bound");
    }
}

/// A role is for each planned column, or for none: with fewer or more, one would be a guess.
#[test]
fn roles_for_some_of_the_columns_are_an_error() {
    let mut rng = Rng(35);
    let (file, config, _) = synthetic(&mut rng);
    let n = config.columns.len();
    for roles in 0..n + 2 {
        let fusion = Fusion {
            roles: vec![ColumnRole::Materialize; roles],
            ..Fusion::default()
        };
        let built = Scanner::new(file.footer.clone(), config.clone(), fusion).map(drop);
        let expected = match roles == 0 || roles == n {
            true => Ok(()),
            false => Err(Error::Config(Setting::Fusion)),
        };
        assert_eq!(built, expected, "{roles} roles for {n} columns");
    }
}

/// A planned column the scanner cannot decode, or one of its chunks, is an error naming it, found
/// before anything is allocated; planning the other columns alone works.
#[test]
fn unsupported_columns_and_chunks_are_errors() {
    let _watchdog = watchdog();
    let mut rng = Rng(37);
    for _ in 0..50 {
        let (file, config, _) = synthetic(&mut rng);
        let planned = &config.columns;
        let column = planned[rng.below(planned.len() as u64) as usize];
        let row_group = rng.below(file.row_groups.len() as u64) as usize;
        let cases = [
            (
                file::Unreadable::Physical { column, code: 3 },
                None,
                Unsupported::Int96,
            ),
            (
                file::Unreadable::Codec {
                    row_group,
                    column,
                    code: 7,
                },
                Some(row_group),
                Unsupported::Codec(7),
            ),
        ];
        for (unreadable, row_group, why) in cases {
            let footer = file::footer_with(&file, unreadable);
            let error = Err(Error::Unsupported {
                column,
                row_group,
                why,
            });
            assert_eq!(bytes_for(&footer, &config).map(|_| ()), error);
            assert_eq!(
                Scanner::new(footer.clone(), config.clone(), Fusion::default()).map(|_| ()),
                error
            );
            let others = Config {
                columns: planned.iter().filter(|&&c| c != column).copied().collect(),
                ..config.clone()
            };
            if !others.columns.is_empty() {
                assert!(Scanner::new(footer, others, Fusion::default()).is_ok());
            }
        }
    }
}

/// The scanner asks for the next row group as soon as it has room and nothing left to read, not
/// once decoding waits, so that reads go on while it decodes. With two row groups queued and
/// one read for both, it asks the moment the first one's last batch is out.
#[test]
fn row_groups_are_asked_for_as_soon_as_there_is_room() {
    let _watchdog = watchdog();
    let mut rng = Rng(39);
    let mut checked = 0;
    while checked < 100 {
        let (file, config, _) = synthetic(&mut rng);
        let rows_of = file.footer.row_groups().to_vec();
        let groups = rows_of.len();
        if groups < 3 || rows_of.contains(&0) {
            continue;
        }
        let config = Config {
            batch_rows: 1 + rng.below(100) as usize,
            window: 2,
            ahead: 1,
            read_bytes: file.bytes.len(),
            gap_bytes: file.bytes.len() as u64,
            queued_row_groups: 2,
            ..config
        };
        let mut scanner = Scanner::new(file.footer.clone(), config, Fusion::default()).unwrap();
        let (mut given, mut answer) = (0, Vec::new());
        let mut batched = vec![0u64; groups];
        // A row group has ended, others are left, and the scanner has not yet asked.
        let mut owed = false;
        let mut next = Next::Poll;
        loop {
            let event = match next {
                Next::Poll => Event::Poll,
                Next::Done(op) => Event::Done(op),
                Next::Give => Event::RowGroups(&answer),
                Next::End => Event::NoMoreRowGroups,
            };
            next = match scanner.step(event) {
                Action::Read { op, offset, len } => {
                    let buf = scanner.read_buffer(op).expect("a read just asked for");
                    buf.copy_from_slice(&file.bytes[offset as usize..][..len]);
                    Next::Done(op)
                }
                Action::NeedRowGroups { room } => {
                    checked += usize::from(owed);
                    owed = false;
                    let n = room.min(groups - given);
                    answer.clear();
                    answer.extend(given..given + n);
                    given += n;
                    match n {
                        0 => Next::End,
                        _ => Next::Give,
                    }
                }
                Action::Batch(batch) => {
                    let g = batch.row_group;
                    assert!(!owed, "row group {g} decoded before the next was asked for");
                    batched[g] += batch.rows as u64;
                    owed = batched[g] == rows_of[g] && given < groups;
                    Next::Poll
                }
                Action::Done => break,
                other => panic!("{other:?}"),
            };
        }
    }
}

/// The scanner of `file` with `config`, having asked for row groups.
fn asking(file: &file::File, config: Config) -> (Scanner, usize) {
    let mut scanner = Scanner::new(file.footer.clone(), config, Fusion::default()).unwrap();
    match scanner.step(Event::Poll) {
        Action::NeedRowGroups { room } => (scanner, room),
        other => panic!("{other:?}"),
    }
}

/// Row groups beyond the room asked for, none, not in the file, or after there were to be no
/// more are errors.
#[test]
fn row_groups_given_wrongly_are_errors() {
    let _watchdog = watchdog();
    let mut rng = Rng(36);
    let (file, config, _) = synthetic(&mut rng);
    let groups = file.row_groups.len();
    let failed = |action: Action<'_>| matches!(action, Action::Failed(Error::RowGroups));
    let (mut scanner, room) = asking(&file, config.clone());
    let too_many: Vec<usize> = (0..room + 1).map(|g| g % groups).collect();
    assert!(failed(scanner.step(Event::RowGroups(&too_many))));
    let (mut scanner, _) = asking(&file, config.clone());
    assert!(failed(scanner.step(Event::RowGroups(&[]))));
    let (mut scanner, _) = asking(&file, config.clone());
    assert!(failed(scanner.step(Event::RowGroups(&[groups]))));
    let (mut scanner, _) = asking(&file, config.clone());
    assert!(matches!(scanner.step(Event::NoMoreRowGroups), Action::Done));
    assert!(failed(scanner.step(Event::RowGroups(&[0]))));
    // Given none at all, the scan is done at once.
    let (mut scanner, _) = asking(&file, config);
    assert!(matches!(scanner.step(Event::NoMoreRowGroups), Action::Done));
}

/// Drive `scanner` over `file`, reads completed at once, each batch going to `to`, until it is
/// done, fails or needs room. `groups` are the row groups it has yet to be given, so that a scan
/// that goes on with more room is not given one twice.
fn drive(
    scanner: &mut Scanner,
    file: &file::File,
    groups: &mut impl Iterator<Item = usize>,
    mut to: impl FnMut(&Batch),
) -> Result<(), Error> {
    let mut event = Event::Poll;
    let mut group;
    loop {
        event = match scanner.step(event) {
            Action::Read { op, offset, len } => {
                let buf = scanner.read_buffer(op).expect("a read just asked for");
                buf.copy_from_slice(&file.bytes[offset as usize..][..len]);
                Event::Done(op)
            }
            Action::NeedRowGroups { .. } => match groups.next() {
                Some(g) => {
                    group = [g];
                    Event::RowGroups(&group)
                }
                None => Event::NoMoreRowGroups,
            },
            Action::Batch(batch) => {
                to(&batch);
                Event::Poll
            }
            Action::Done => return Ok(()),
            Action::NeedRoom(need) => return Err(need.into()),
            Action::Failed(error) => return Err(error),
            Action::Wait => panic!("waiting with every read done"),
        };
    }
}

/// A dictionary too large for its room is asked room for before its page is taken, at every step
/// until the room grows ([`Scanner::grow`]), and the scan then goes on from that page. A dictionary
/// page that decompresses past the size its header gives, which the room was checked against,
/// is malformed: growing the room leaves that failure as it is.
#[test]
fn only_a_dictionary_refused_before_its_page_is_taken_goes_on_with_more_room() {
    let _watchdog = watchdog();
    let mut rng = Rng(42);
    let layouts = [(Physical::ByteArray, false)];
    let file = loop {
        let truth: Vec<Option<Value>> = (0..1000)
            .map(|_| Some(support::value(&mut rng, Physical::ByteArray, 20)))
            .collect();
        let file = file::file_of(&mut rng, &layouts, vec![truth], Pages::Random);
        let chunk = &file.row_groups[0].chunks[0];
        // A dictionary whose room is its page, not 4 bytes an entry.
        if chunk.dictionary && chunk.dictionary_room == chunk.dictionary_size {
            break file;
        }
    };
    let room = file.row_groups[0].chunks[0].dictionary_room;
    let config = Config {
        columns: vec![0],
        batch_rows: 100,
        page_bytes: file.page_bytes(),
        dictionary_bytes: room - 1,
        string_bytes: file.string_bytes(&[0], 0),
        window: 2,
        ahead: 1,
        read_bytes: 64,
        gap_bytes: 0,
        header_bytes: HEADER_BYTES,
        queued_row_groups: 1,
    };
    let start = file.row_groups[0].starts[0];
    let refused = |problem| {
        Err(Error::Column(ColumnError {
            column: 0,
            row_group: 0,
            page: start,
            problem,
        }))
    };
    let short = Problem::Room(Shortage::Dictionary {
        needs: room,
        free: room - 1,
    });
    let grown = |dictionary_bytes: usize| Budgets {
        page_bytes: config.page_bytes,
        dictionary_bytes,
        string_bytes: config.string_bytes,
    };
    // Asked for until it is given: then every row, as written.
    let mut scanner = Scanner::new(file.footer.clone(), config.clone(), Fusion::default()).unwrap();
    let (mut groups, mut results) = (0..1, no_rows(&file, &[0]));
    let mut to = |batch: &Batch| append_batch(&mut results, batch);
    for _ in 0..3 {
        let first = drive(&mut scanner, &file, &mut groups, &mut to);
        assert_eq!(first, refused(short));
    }
    scanner.grow(grown(room)).unwrap();
    assert_eq!(drive(&mut scanner, &file, &mut groups, &mut to), Ok(()));
    assert_written(0, &file, &[0], &results);
    // The dictionary page's header says one byte less than it decompresses to, so its room
    // passes the check before the page is taken.
    let start = start as usize;
    let column = file.row_groups[0].types[0];
    let (header, len) = wcol_parquet::internals::page::header(&file.bytes[start..], column)
        .unwrap()
        .unwrap();
    let wcol_parquet::internals::page::Kind::Dictionary { entries } = header.kind else {
        panic!("{header:?}");
    };
    let size = (header.size - 1) as i32;
    let short = support::dictionary_header(size, header.stored as i32, entries as i32, PLAIN);
    assert_eq!(short.len(), len, "the header keeps its length");
    let mut bad = file;
    bad.bytes[start..start + len].copy_from_slice(&short);
    let mut scanner = Scanner::new(bad.footer.clone(), config.clone(), Fusion::default()).unwrap();
    let malformed = Problem::Malformed(wcol_parquet::Malformed::PageSize);
    let first = drive(&mut scanner, &bad, &mut (0..1), |_| {});
    assert_eq!(first, refused(malformed));
    scanner.grow(grown(2 * room)).unwrap();
    let again = scanner.step(Event::Poll);
    assert!(
        matches!(again, Action::Failed(e) if Err(e) == first),
        "{again:?}"
    );
}

/// A page its room does not hold is asked room for before any of it is taken, wherever in its
/// chunk it is, and the scan goes on from it once the room grows: a scan that opens with no room
/// for pages or dictionaries, and is given what each ask names, returns every row and never needs
/// more than the footer's bounds.
#[test]
fn a_scan_given_the_room_it_asks_for_returns_every_row() {
    let _watchdog = watchdog();
    let mut rng = Rng(43);
    let (mut pages, mut dictionaries) = (0, 0);
    for f in 0..300 {
        let (file, config, order) = synthetic(&mut rng);
        let planned = config.columns.clone();
        let bound = footer_budgets(&file.footer, &planned).unwrap();
        let mut room = Budgets {
            page_bytes: 0,
            dictionary_bytes: 0,
            string_bytes: config.string_bytes,
        };
        let config = Config {
            page_bytes: 0,
            dictionary_bytes: 0,
            ..config
        };
        let mut scanner = Scanner::new(file.footer.clone(), config, Fusion::default()).unwrap();
        let (mut groups, mut results) = (order.iter().copied(), no_rows(&file, &planned));
        while let Err(error) = drive(&mut scanner, &file, &mut groups, |batch| {
            append_batch(&mut results, batch)
        }) {
            match error {
                Error::Column(ColumnError {
                    problem: Problem::Room(Shortage::Page(TooLarge { page, held, arena })),
                    ..
                }) => {
                    assert!(arena == room.page_bytes && held + page > arena, "{error:?}");
                    room.page_bytes = held + page;
                    pages += 1;
                }
                Error::Column(ColumnError {
                    problem: Problem::Room(Shortage::Dictionary { needs, free }),
                    ..
                }) => {
                    room.dictionary_bytes += needs - free;
                    dictionaries += 1;
                }
                other => panic!("file {f}: {other:?}"),
            }
            scanner.grow(room).unwrap();
        }
        assert_written(f, &file, &planned, &results);
        assert!(
            room.page_bytes <= bound.page_bytes && room.dictionary_bytes <= bound.dictionary_bytes,
            "file {f}: {room:?} past {bound:?}"
        );
    }
    assert!(pages > 1000 && dictionaries > 300, "{pages} {dictionaries}");
}

/// A column's fused predicates keep exactly the rows that pass all of them, however its pages
/// are encoded, whether or not its values are kept, and beside a string column that may end
/// batches early. Several predicates on one column are one conjunction, which every page
/// evaluates whole.
#[test]
fn fused_predicates_keep_the_rows_that_pass_all_of_them() {
    let _watchdog = watchdog();
    for seed in 1..=400u64 {
        let mut rng = Rng(seed);
        let physical = [Physical::Int32, Physical::Int64, Physical::ByteArray][seed as usize % 3];
        let optional = rng.one_in(2);
        let rows = 1 + rng.below(2000) as usize;
        let truth: Vec<Option<Value>> = (0..rows)
            .map(|_| match optional && rng.one_in(5) {
                true => None,
                false if physical == Physical::ByteArray => {
                    Some(Value::Bytes(format!("v{}", rng.below(40)).into_bytes()))
                }
                false => Some(support::value(&mut rng, physical, 40)),
            })
            .collect();
        // Another string column, kept, whose lent pages and room can end a batch before the
        // filtered column's rows do.
        let beside = rng.one_in(2).then(|| {
            let other: Vec<Option<Value>> = (0..rows)
                .map(|_| {
                    let len = 1 + rng.below(30) as usize;
                    Some(Value::Bytes(vec![b'a' + rng.below(26) as u8; len]))
                })
                .collect();
            (rng.below(2) as u32, other)
        });
        let column = beside.as_ref().map_or(0, |(other, _)| 1 - other);
        let (specs, pass) = predicates(&mut rng, column, physical, &truth);
        let expected: Vec<bool> = truth
            .iter()
            .map(|v| v.as_ref().is_some_and(&pass))
            .collect();
        let role = match rng.one_in(2) {
            true => ColumnRole::FilterOnly,
            false => ColumnRole::Materialize,
        };
        let (layouts, truths, roles) = match beside {
            None => (vec![(physical, optional)], vec![truth], vec![role]),
            Some((0, other)) => (
                vec![(Physical::ByteArray, false), (physical, optional)],
                vec![other, truth],
                vec![ColumnRole::Materialize, role],
            ),
            Some((_, other)) => (
                vec![(physical, optional), (Physical::ByteArray, false)],
                vec![truth, other],
                vec![role, ColumnRole::Materialize],
            ),
        };
        let columns: Vec<usize> = (0..layouts.len()).collect();
        let file = file::file_of(&mut rng, &layouts, truths, Pages::Random);
        let budgets = footer_budgets(&file.footer, &columns).unwrap();
        let config = config(
            &mut rng,
            columns,
            (
                budgets.page_bytes,
                budgets.dictionary_bytes,
                budgets.string_bytes,
            ),
        );
        let mut kept = Vec::with_capacity(rows);
        scan_fused(
            &file.bytes,
            file.footer.clone(),
            config,
            Fusion {
                roles,
                specs,
                rows: Listed::All,
            },
            &[0],
            &mut rng,
            &mut Seen::default(),
            |batch| {
                let words = batch.selection().expect("a fused scan selects");
                kept.extend((0..batch.rows).map(|r| words[r / 32] >> (r % 32) & 1 == 1));
            },
        )
        .unwrap_or_else(|error| panic!("seed {seed}: {error:?}"));
        let first = kept.iter().zip(&expected).position(|(k, e)| k != e);
        assert_eq!(
            first,
            None,
            "seed {seed}, {physical:?} {role:?}, {} kept of {} expected",
            kept.iter().filter(|&&k| k).count(),
            expected.iter().filter(|&&e| e).count()
        );
    }
}

/// Columns filled after a batch's filters read only the rows those keep: each kept row of every
/// type and encoding holds what was written, rows dropped outside a kept span are passed over
/// unread, and pages wholly within them are never decompressed, as are gaps between the runs
/// of rows it keeps that hold `GAP_WORDS` words of dropped rows. A filter that keeps no row
/// leaves the other columns untouched: the scan decodes and decompresses what a scan of the
/// filtered column alone does, which, its dictionaries accepting no entry, reads none of its
/// pages of ids, nor of the pages whose headers bound their values. Row groups end with pages
/// passed over in part, and the next ones' pages still fit.
#[test]
fn columns_after_the_filters_read_only_the_rows_they_keep() {
    let _watchdog = watchdog();
    let (mut decoded, mut every, mut none) = (0, 0, 0);
    for seed in 1..=300u64 {
        let mut rng = Rng(seed);
        let rows = 1 + rng.below(1500) as usize;
        // The filtered column runs through its values in order, so a range keeps a run of rows;
        // or, for a third of the seeds, through them again and again, so it keeps runs apart.
        let (run, period) = match seed % 3 {
            0 => (1 + rng.below(200) as usize, 2 + rng.below(5) as i64),
            _ => (1 + rng.below(60) as usize, i64::MAX),
        };
        let value = |row: usize| (row / run) as i64 % period;
        let top = (0..rows).map(value).max().unwrap_or(0) as u64;
        let (lo, hi) = match seed % 4 {
            0 => (top as i64 + 1, top as i64 + 2),
            _ => {
                let lo = rng.below(top + 1) as i64;
                (lo, lo + 1 + rng.below(top / 2 + 1) as i64)
            }
        };
        let keep: Vec<bool> = (0..rows).map(|r| (lo..hi).contains(&value(r))).collect();
        let specs = vec![
            Predicate::Compare {
                column: 0,
                op: CmpOp::GtEq,
                value: Literal::Int(lo),
            },
            Predicate::Compare {
                column: 0,
                op: CmpOp::Lt,
                value: Literal::Int(hi),
            },
        ];
        let mut layouts = vec![(Physical::Int64, false)];
        let mut truths: Vec<Vec<Option<Value>>> =
            vec![(0..rows).map(|r| Some(Value::Int64(value(r)))).collect()];
        for _ in 0..1 + rng.below(4) {
            let (physical, optional) = (file::physical(&mut rng), rng.one_in(2));
            let distinct = 1 + rng.below(100);
            layouts.push((physical, optional));
            truths.push(
                (0..rows)
                    .map(|_| match optional && rng.one_in(4) {
                        true => None,
                        false => Some(support::value(&mut rng, physical, distinct)),
                    })
                    .collect(),
            );
        }
        // Up to three row groups, cut at random rows.
        let mut cuts: Vec<usize> = (0..rng.below(3))
            .map(|_| rng.below(rows as u64) as usize)
            .collect();
        cuts.extend([0, rows]);
        cuts.sort_unstable();
        cuts.dedup();
        let groups = cuts
            .windows(2)
            .map(|cut| truths.iter().map(|t| t[cut[0]..cut[1]].to_vec()).collect());
        let listing = file::listing(&mut rng);
        let file = file::groups_of(&mut rng, &layouts, groups.collect(), Pages::Random, listing);
        let order: Vec<usize> = (0..cuts.len() - 1).collect();
        let filter = match rng.one_in(2) {
            true => ColumnRole::FilterOnly,
            false => ColumnRole::Materialize,
        };
        let fused = |rng: &mut Rng, columns: usize, to: &mut dyn FnMut(&Batch)| {
            let columns: Vec<usize> = (0..columns).collect();
            let budgets = footer_budgets(&file.footer, &columns).unwrap();
            let budgets = (
                file.group_page_bytes(&columns),
                budgets.dictionary_bytes,
                budgets.string_bytes,
            );
            let mut roles = vec![filter];
            roles.resize(columns.len(), ColumnRole::Materialize);
            let fusion = Fusion {
                roles,
                specs: specs.clone(),
                rows: Listed::All,
            };
            let config = config(rng, columns, budgets);
            // Runs kept apart need batches long enough to hold a gap of `GAP_WORDS` words.
            let config = match period {
                i64::MAX => config,
                _ => Config {
                    batch_rows: 600 + 4 * config.batch_rows,
                    ..config
                },
            };
            let mut seen = Seen::default();
            scan_fused(
                &file.bytes,
                file.footer.clone(),
                config,
                fusion,
                &order,
                rng,
                &mut seen,
                to,
            )
            .unwrap_or_else(|error| panic!("seed {seed}: {error:?}"))
        };
        let mut got: Vec<Rows> = layouts.iter().map(|&(p, _)| rows::empty(p)).collect();
        let mut kept = Vec::with_capacity(rows);
        // The filtered column's values are kept only when it is materialized too.
        let filtered_only = usize::from(filter == ColumnRole::FilterOnly);
        let counters = fused(&mut rng, layouts.len(), &mut |batch| {
            let words = batch.selection().expect("a fused scan selects");
            kept.extend((0..batch.rows).map(|r| words[r / 32] >> (r % 32) & 1 == 1));
            for (k, ours) in got.iter_mut().enumerate().skip(filtered_only) {
                rows::append(ours, batch.column(k, k as u32));
            }
        });
        assert_eq!(kept, keep, "seed {seed}");
        for (k, &(physical, _)) in layouts.iter().enumerate().skip(filtered_only) {
            let truth = &truths[k];
            let truth: Vec<Option<Value>> = (0..rows)
                .filter(|&r| keep[r])
                .map(|r| truth[r].clone())
                .collect();
            let want = rows::expected(physical, &truth);
            if let Some(diff) = first_difference(&kept_rows(&got[k], &keep), &want) {
                panic!("seed {seed}, column {k} {physical:?}: {diff}");
            }
        }
        if !keep.contains(&true) {
            let alone = fused(&mut rng, 1, &mut |_| {});
            let read = |c: Counters| (c.rows_decoded, c.decompressed_bytes);
            assert_eq!(read(counters), read(alone), "seed {seed}");
            let (pages, unread) = page_sizes(&file, 0);
            assert_eq!(
                alone.decompressed_bytes,
                (pages - unread) as u64,
                "seed {seed}"
            );
            assert_eq!(alone.dict_id_rows + alone.rle_run_rows, 0, "seed {seed}");
            none += 1;
        }
        // The filtered column reads at most every row; the others, the kept rows and at most
        // the gaps between them too short to hold `GAP_WORDS` whole words of dropped rows.
        let kept_rows = keep.iter().filter(|&&k| k).count();
        let kept_at: Vec<usize> = (0..rows).filter(|&r| keep[r]).collect();
        let short_gaps: usize = kept_at
            .windows(2)
            .map(|w| w[1] - w[0] - 1)
            .filter(|&gap| gap <= (GAP_WORDS + 1) * 32 - 2)
            .sum();
        let bound = rows + (layouts.len() - 1) * (kept_rows + short_gaps);
        assert!(
            counters.rows_decoded <= bound as u64,
            "seed {seed}: {} rows decoded, at most {bound}",
            counters.rows_decoded
        );
        decoded += counters.rows_decoded;
        every += (rows * layouts.len()) as u64;
    }
    assert!(
        none > 50 && decoded < every * 3 / 4,
        "{none}, {decoded} of {every}"
    );
}

/// Column `c`'s pages' decompressed bytes in `file`, and those of the pages a filter keeping
/// none of their rows leaves unread when its predicates' range lies past every value: pages of
/// dictionary ids, and pages whose headers bound their values.
fn page_sizes(file: &file::File, c: usize) -> (usize, usize) {
    let chunks = file.row_groups.iter().map(|g| &g.chunks[c]);
    let pages = chunks.flat_map(|k| k.encodings.iter().zip(&k.sizes).zip(&k.bounds));
    let unread = |&((&(kind, encoding), _), bounds): &((&(i32, i32), &usize), _)| {
        let ids = kind != support::DICTIONARY_PAGE && matches!(encoding, 2 | 8);
        ids || Option::is_some(bounds)
    };
    let bytes = |((_, &size), _)| size;
    (
        pages.clone().map(bytes).sum(),
        pages.filter(unread).map(bytes).sum(),
    )
}

/// A page whose every row fails its column's predicates is taken unread, its rows dropped after
/// those passed over: with two filtered columns, the second's dictionary accepting no entry in
/// some row groups, each row group keeps the rows passing both, every kept row holds what was
/// written, and every column ends each row group with no row left (as the scanner checks). A
/// column that reaches the last rows of the last row group by dropping and passing over rows,
/// while still queued for a page, ends the scan cleanly (seed 269 did not).
#[test]
fn pages_failing_every_row_drop_their_rows_after_those_passed_over() {
    let _watchdog = watchdog();
    let mut reached = 0;
    for seed in 1..=400u64 {
        let mut rng = Rng(seed);
        let rows = 1 + rng.below(2000) as usize;
        // The first filter drops a run of rows in three, so the second passes over them.
        let run = 1 + rng.below(100) as usize;
        let first = |row: usize| (row / run % 3) as i64;
        let mut cuts: Vec<usize> = (0..rng.below(4))
            .map(|_| rng.below(rows as u64) as usize)
            .collect();
        cuts.extend([0, rows]);
        cuts.sort_unstable();
        cuts.dedup();
        // The second filter keeps values under 10: in row groups that fail, it has none.
        let (physical, optional) = match rng.one_in(2) {
            true => (Physical::Int32, rng.one_in(2)),
            false => (Physical::Int64, rng.one_in(2)),
        };
        let fails: Vec<bool> = cuts.windows(2).map(|_| rng.one_in(2)).collect();
        let second: Vec<Option<i64>> = cuts
            .windows(2)
            .zip(&fails)
            .flat_map(|(cut, &fails)| {
                let base = if fails { 10 } else { 0 };
                (cut[0]..cut[1])
                    .map(|_| match optional && rng.one_in(5) {
                        true => None,
                        false => Some(base + rng.below(20) as i64),
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        let written = |v: i64| match physical {
            Physical::Int32 => Value::Int32(v as i32),
            _ => Value::Int64(v),
        };
        let mut layouts = vec![(Physical::Int64, false), (physical, optional)];
        let mut truths: Vec<Vec<Option<Value>>> = vec![
            (0..rows).map(|r| Some(Value::Int64(first(r)))).collect(),
            second.iter().map(|v| v.map(written)).collect(),
        ];
        for _ in 0..rng.below(3) {
            let (physical, optional) = (file::physical(&mut rng), rng.one_in(2));
            layouts.push((physical, optional));
            truths.push(
                (0..rows)
                    .map(|_| match optional && rng.one_in(4) {
                        true => None,
                        false => Some(support::value(&mut rng, physical, 50)),
                    })
                    .collect(),
            );
        }
        let keep: Vec<bool> = (0..rows)
            .map(|r| first(r) >= 1 && second[r].is_some_and(|v| v < 10))
            .collect();
        let groups = cuts
            .windows(2)
            .map(|cut| truths.iter().map(|t| t[cut[0]..cut[1]].to_vec()).collect());
        let listing = file::listing(&mut rng);
        let file = file::groups_of(&mut rng, &layouts, groups.collect(), Pages::Random, listing);
        // Row groups where the second column passes over the first filter's dropped rows into a
        // dictionary that accepts nothing.
        reached += (0..cuts.len() - 1)
            .filter(|&g| fails[g] && file.row_groups[g].chunks[1].dictionary)
            .filter(|&g| first(cuts[g]) == 0)
            .count();
        let mut roles: Vec<ColumnRole> = (0..2)
            .map(|_| match rng.one_in(2) {
                true => ColumnRole::FilterOnly,
                false => ColumnRole::Materialize,
            })
            .collect();
        roles.resize(layouts.len(), ColumnRole::Materialize);
        let fusion = Fusion {
            roles: roles.clone(),
            specs: vec![
                Predicate::Compare {
                    column: 0,
                    op: CmpOp::GtEq,
                    value: Literal::Int(1),
                },
                Predicate::Compare {
                    column: 1,
                    op: CmpOp::Lt,
                    value: Literal::Int(10),
                },
            ],
            rows: Listed::All,
        };
        let columns: Vec<usize> = (0..layouts.len()).collect();
        let budgets = footer_budgets(&file.footer, &columns).unwrap();
        let budgets = (
            file.group_page_bytes(&columns),
            budgets.dictionary_bytes,
            budgets.string_bytes,
        );
        let config = config(&mut rng, columns, budgets);
        let order: Vec<usize> = (0..cuts.len() - 1).collect();
        let mut got: Vec<Rows> = layouts.iter().map(|&(p, _)| rows::empty(p)).collect();
        let mut kept = Vec::with_capacity(rows);
        scan_fused(
            &file.bytes,
            file.footer.clone(),
            config,
            fusion,
            &order,
            &mut rng,
            &mut Seen::default(),
            |batch| {
                let words = batch.selection().expect("a fused scan selects");
                kept.extend((0..batch.rows).map(|r| words[r / 32] >> (r % 32) & 1 == 1));
                for (k, ours) in got.iter_mut().enumerate() {
                    if roles[k] != ColumnRole::FilterOnly {
                        rows::append(ours, batch.column(k, k as u32));
                    }
                }
            },
        )
        .unwrap_or_else(|error| panic!("seed {seed}: {error:?}"));
        assert_eq!(kept, keep, "seed {seed}");
        for (k, &(physical, _)) in layouts.iter().enumerate() {
            if roles[k] == ColumnRole::FilterOnly {
                continue;
            }
            let truth: Vec<Option<Value>> = (0..rows)
                .filter(|&r| keep[r])
                .map(|r| truths[k][r].clone())
                .collect();
            let want = rows::expected(physical, &truth);
            if let Some(diff) = first_difference(&kept_rows(&got[k], &keep), &want) {
                panic!("seed {seed}, column {k} {physical:?}: {diff}");
            }
        }
    }
    assert!(reached > 50, "{reached} row groups reached");
}

/// A scan told which rows to keep drops the rest before any column reads them: each kept row
/// of every type and encoding holds what was written, every column decodes the kept rows and
/// at most the gaps between them too short to hold `GAP_WORDS` words of dropped rows, and a
/// scan keeping none decompresses nothing.
#[test]
fn a_scan_keeps_only_the_rows_it_is_given() {
    let _watchdog = watchdog();
    for seed in 1..=200u64 {
        let mut rng = Rng(seed);
        let rows = 1 + rng.below(3000) as usize;
        let mut layouts = Vec::new();
        let mut truths: Vec<Vec<Option<Value>>> = Vec::new();
        for _ in 0..1 + rng.below(4) {
            let (physical, optional) = (file::physical(&mut rng), rng.one_in(2));
            let distinct = 1 + rng.below(100);
            layouts.push((physical, optional));
            truths.push(
                (0..rows)
                    .map(|_| match optional && rng.one_in(4) {
                        true => None,
                        false => Some(support::value(&mut rng, physical, distinct)),
                    })
                    .collect(),
            );
        }
        // A few rows apart, runs of rows, none, or all but a few.
        let keep: Vec<bool> = match seed % 4 {
            0 => (0..rows).map(|_| rng.one_in(200)).collect(),
            1 => {
                let run = 1 + rng.below(300) as usize;
                (0..rows).map(|r| (r / run).is_multiple_of(3)).collect()
            }
            2 => vec![false; rows],
            _ => (0..rows).map(|_| !rng.one_in(50)).collect(),
        };
        let mut cuts: Vec<usize> = (0..rng.below(3))
            .map(|_| rng.below(rows as u64) as usize)
            .collect();
        cuts.extend([0, rows]);
        cuts.sort_unstable();
        cuts.dedup();
        let groups = cuts
            .windows(2)
            .map(|cut| truths.iter().map(|t| t[cut[0]..cut[1]].to_vec()).collect());
        let file = file::groups_of(
            &mut rng,
            &layouts,
            groups.collect(),
            Pages::Random,
            file::Listing::Nothing,
        );
        // The same rows, listed as those to keep or those to drop.
        let marked = &keep;
        let by_group = |listed: bool| {
            cuts.windows(2).map(move |cut| {
                let (from, to) = (cut[0], cut[1]);
                (from..to)
                    .filter(move |&r| marked[r] == listed)
                    .map(move |r| r - from)
            })
        };
        let listed = match rng.one_in(2) {
            true => Listed::Only(
                by_group(true)
                    .map(|g| g.map(|r| r as u64).collect())
                    .collect(),
            ),
            false => Listed::AllBut(
                by_group(false)
                    .map(|g| g.map(|r| r as u32).collect())
                    .collect(),
            ),
        };
        let order: Vec<usize> = (0..cuts.len() - 1).collect();
        let columns: Vec<usize> = (0..layouts.len()).collect();
        let budgets = footer_budgets(&file.footer, &columns).unwrap();
        let budgets = (
            file.group_page_bytes(&columns),
            budgets.dictionary_bytes,
            budgets.string_bytes,
        );
        let config = config(&mut rng, columns, budgets);
        let config = Config {
            batch_rows: 300 + 4 * config.batch_rows,
            ..config
        };
        let fusion = Fusion {
            roles: Vec::new(),
            specs: Vec::new(),
            rows: listed,
        };
        let mut got: Vec<Rows> = layouts.iter().map(|&(p, _)| rows::empty(p)).collect();
        let mut kept = Vec::with_capacity(rows);
        let counters = scan_fused(
            &file.bytes,
            file.footer.clone(),
            config,
            fusion,
            &order,
            &mut rng,
            &mut Seen::default(),
            |batch| {
                let words = batch.selection().expect("a scan keeping some rows selects");
                kept.extend((0..batch.rows).map(|r| words[r / 32] >> (r % 32) & 1 == 1));
                for (k, ours) in got.iter_mut().enumerate() {
                    rows::append(ours, batch.column(k, k as u32));
                }
            },
        )
        .unwrap_or_else(|error| panic!("seed {seed}: {error:?}"));
        assert_eq!(kept, keep, "seed {seed}");
        for (k, &(physical, _)) in layouts.iter().enumerate() {
            let truth: Vec<Option<Value>> = (0..rows)
                .filter(|&r| keep[r])
                .map(|r| truths[k][r].clone())
                .collect();
            let want = rows::expected(physical, &truth);
            if let Some(diff) = first_difference(&kept_rows(&got[k], &keep), &want) {
                panic!("seed {seed}, column {k} {physical:?}: {diff}");
            }
        }
        let kept_at: Vec<usize> = (0..rows).filter(|&r| keep[r]).collect();
        let short_gaps: usize = kept_at
            .windows(2)
            .map(|w| w[1] - w[0] - 1)
            .filter(|&gap| gap <= (GAP_WORDS + 1) * 32 - 2)
            .sum();
        let bound = layouts.len() * (kept_at.len() + short_gaps);
        assert!(
            counters.rows_decoded <= bound as u64,
            "seed {seed}: {} rows decoded, at most {bound}",
            counters.rows_decoded
        );
        if kept_at.is_empty() {
            assert_eq!(counters.decompressed_bytes, 0, "seed {seed}");
        }
    }
}

/// A bound joins the fused predicates in the row groups begun after it is given, never in the
/// one being decoded, whose pages chose their kernels by the predicates it began with: each row
/// group keeps the rows that pass the fused predicates and the last bound given before it
/// began, of any encoding, NULLs failing the bound; each kept row holds what was written.
#[test]
fn a_bound_filters_the_row_groups_begun_after_it() {
    let _watchdog = watchdog();
    let (mut dropped, mut bounded) = (0, 0);
    for seed in 1..=200u64 {
        let mut rng = Rng(seed);
        let rows = 1 + rng.below(3000) as usize;
        let top = 1 + rng.below(40);
        let (physical, optional) = match rng.one_in(2) {
            true => (Physical::Int32, rng.one_in(2)),
            false => (Physical::Int64, rng.one_in(2)),
        };
        let values: Vec<Option<i64>> = (0..rows)
            .map(|_| match optional && rng.one_in(5) {
                true => None,
                false => Some(rng.below(top) as i64),
            })
            .collect();
        let written = |v: i64| match physical {
            Physical::Int32 => Value::Int32(v as i32),
            _ => Value::Int64(v),
        };
        let mut layouts = vec![(physical, optional)];
        let mut truths: Vec<Vec<Option<Value>>> =
            vec![values.iter().map(|v| v.map(written)).collect()];
        for _ in 0..rng.below(3) {
            let (physical, optional) = (file::physical(&mut rng), rng.one_in(2));
            let distinct = 1 + rng.below(100);
            layouts.push((physical, optional));
            truths.push(
                (0..rows)
                    .map(|_| match optional && rng.one_in(4) {
                        true => None,
                        false => Some(support::value(&mut rng, physical, distinct)),
                    })
                    .collect(),
            );
        }
        let mut cuts: Vec<usize> = (0..1 + rng.below(4))
            .map(|_| rng.below(rows as u64) as usize)
            .collect();
        cuts.extend([0, rows]);
        cuts.sort_unstable();
        cuts.dedup();
        let groups = cuts
            .windows(2)
            .map(|cut| truths.iter().map(|t| t[cut[0]..cut[1]].to_vec()).collect());
        let listing = file::listing(&mut rng);
        let file = file::groups_of(&mut rng, &layouts, groups.collect(), Pages::Random, listing);
        let order: Vec<usize> = (0..cuts.len() - 1).collect();
        // Half the scans also fuse a predicate of their own on the bounded column.
        let skipped = rng.below(top) as i64;
        let (roles, specs) = match rng.one_in(2) {
            true => (Vec::new(), Vec::new()),
            false => {
                let mut roles = vec![ColumnRole::Materialize];
                roles.resize(layouts.len(), ColumnRole::Materialize);
                let spec = Predicate::Compare {
                    column: 0,
                    op: CmpOp::NotEq,
                    value: Literal::Int(skipped),
                };
                (roles, vec![spec])
            }
        };
        let fused = !specs.is_empty();
        let op = match rng.one_in(2) {
            true => CmpOp::LtEq,
            false => CmpOp::GtEq,
        };
        // A comparison fails NULLs: the bound's, and the scan's own.
        let passes = |bound: Option<i64>, value: Option<i64>| match value {
            None => !fused && bound.is_none(),
            Some(v) => {
                let within = |bound| match op {
                    CmpOp::LtEq => v <= bound,
                    _ => v >= bound,
                };
                (!fused || v != skipped) && bound.is_none_or(within)
            }
        };
        let columns: Vec<usize> = (0..layouts.len()).collect();
        let budgets = footer_budgets(&file.footer, &columns).unwrap();
        let budgets = (
            file.group_page_bytes(&columns),
            budgets.dictionary_bytes,
            budgets.string_bytes,
        );
        let config = config(&mut rng, columns, budgets);
        let mut bounds = Rng(seed ^ 0x5eed);
        // The last bound given, the one in force in the row group being decoded, and each
        // batch's row group, the bound in force in it and the rows it selected.
        let (mut given, mut in_force, mut group) = (None, None, None);
        let mut batches: Vec<(usize, Option<i64>, Vec<bool>)> = Vec::new();
        let mut got: Vec<Rows> = layouts.iter().map(|&(p, _)| rows::empty(p)).collect();
        scan_bounded(
            &file.bytes,
            file.footer.clone(),
            config,
            Fusion {
                roles,
                specs,
                rows: Listed::All,
            },
            &order,
            &mut rng,
            &mut Seen::default(),
            |batch| {
                if group != Some(batch.row_group) {
                    group = Some(batch.row_group);
                    in_force = given;
                }
                let selected = (0..batch.rows).map(|r| match batch.selection() {
                    Some(words) => words[r / 32] >> (r % 32) & 1 == 1,
                    None => true,
                });
                batches.push((batch.row_group, in_force, selected.collect()));
                for (k, ours) in got.iter_mut().enumerate() {
                    rows::append(ours, batch.column(k, k as u32));
                }
                // Mostly a new bound, sometimes the same again, sometimes none.
                match bounds.below(3) {
                    0 => None,
                    _ => {
                        if given.is_none() || bounds.one_in(2) {
                            given = Some(bounds.below(top) as i64);
                        }
                        given.map(|bound| Predicate::Compare {
                            column: 0,
                            op,
                            value: Literal::Int(bound),
                        })
                    }
                }
            },
        )
        .unwrap_or_else(|error| panic!("seed {seed}: {error:?}"));
        let mut keep = Vec::with_capacity(rows);
        let mut row = 0;
        for (g, bound, selected) in &batches {
            assert!((cuts[*g]..cuts[g + 1]).contains(&row), "seed {seed}");
            for &kept in selected {
                assert_eq!(kept, passes(*bound, values[row]), "seed {seed}, row {row}");
                dropped += usize::from(bound.is_some() && !kept);
                keep.push(kept);
                row += 1;
            }
        }
        assert_eq!(row, rows, "seed {seed}");
        bounded += usize::from(batches.iter().any(|(_, bound, _)| bound.is_some()));
        for (k, &(physical, _)) in layouts.iter().enumerate() {
            let truth: Vec<Option<Value>> = (0..rows)
                .filter(|&r| keep[r])
                .map(|r| truths[k][r].clone())
                .collect();
            let want = rows::expected(physical, &truth);
            if let Some(diff) = first_difference(&kept_rows(&got[k], &keep), &want) {
                panic!("seed {seed}, column {k} {physical:?}: {diff}");
            }
        }
    }
    assert!(bounded > 100 && dropped > 10_000, "{bounded} {dropped}");
}

/// The rows of `column` that `keep` keeps.
fn kept_rows(column: &Rows, keep: &[bool]) -> Rows {
    let rows = || (0..keep.len()).filter(|&r| keep[r]);
    let values = match &column.values {
        Values::Int(v) => Values::Int(rows().map(|r| v[r]).collect()),
        Values::Float(v) => Values::Float(rows().map(|r| v[r]).collect()),
        Values::Bytes { offsets, bytes } => {
            let (mut kept, mut ends) = (Vec::new(), vec![0]);
            for r in rows() {
                kept.extend(&bytes[offsets[r] as usize..offsets[r + 1] as usize]);
                ends.push(kept.len() as u32);
            }
            Values::Bytes {
                offsets: ends,
                bytes: kept,
            }
        }
    };
    Rows {
        name: column.name.clone(),
        values,
        present: rows().map(|r| column.present[r]).collect(),
    }
}

/// Whether a value passes a column's predicates.
type Passes = Box<dyn Fn(&Value) -> bool>;

/// Predicates on planned column `column` of `physical` type, and the test they make, with
/// thresholds among `truth`'s values: ranges that merge into one, pairs that do not, one
/// value, and an integer list in or not in.
fn predicates(
    rng: &mut Rng,
    column: u32,
    physical: Physical,
    truth: &[Option<Value>],
) -> (Vec<Predicate>, Passes) {
    let compare = |op, value| Predicate::Compare { column, op, value };
    let like = |pattern: &str| Predicate::Like {
        column,
        pattern: pattern.to_string(),
        negated: false,
    };
    let bytes = |v: &Value| match v {
        Value::Bytes(b) => b.clone(),
        _ => unreachable!("a string column"),
    };
    let int = |v: &Value| match v {
        Value::Int32(v) => i64::from(*v),
        Value::Int64(v) => *v,
        _ => unreachable!("an integer column"),
    };
    if physical == Physical::ByteArray {
        return match rng.below(2) {
            0 => (
                vec![like("%1%"), like("%2%")],
                Box::new(move |v| bytes(v).contains(&b'1') && bytes(v).contains(&b'2')),
            ),
            _ => (
                vec![
                    compare(CmpOp::NotEq, Literal::Text("v12".into())),
                    like("%1%"),
                ],
                Box::new(move |v| bytes(v) != b"v12" && bytes(v).contains(&b'1')),
            ),
        };
    }
    let mut present: Vec<i64> = truth.iter().flatten().map(int).collect();
    present.sort_unstable();
    present.dedup();
    let at = |q: usize| present.get(present.len() * q / 4).copied().unwrap_or(0);
    let (lo, hi) = (at(1), at(3));
    let (lo_, hi_) = (Literal::Int(lo), Literal::Int(hi));
    let listed = |negated| Predicate::In {
        column,
        values: vec![lo_.clone(), hi_.clone()],
        negated,
    };
    match rng.below(6) {
        0 => (
            vec![compare(CmpOp::Gt, lo_), compare(CmpOp::Lt, hi_)],
            Box::new(move |v| int(v) > lo && int(v) < hi),
        ),
        1 => (
            vec![compare(CmpOp::GtEq, lo_), compare(CmpOp::LtEq, hi_)],
            Box::new(move |v| int(v) >= lo && int(v) <= hi),
        ),
        2 => (
            vec![compare(CmpOp::Gt, lo_), compare(CmpOp::NotEq, hi_)],
            Box::new(move |v| int(v) > lo && int(v) != hi),
        ),
        3 => (
            vec![listed(false)],
            Box::new(move |v| int(v) == lo || int(v) == hi),
        ),
        4 => (
            vec![listed(true)],
            Box::new(move |v| int(v) != lo && int(v) != hi),
        ),
        _ => (
            vec![compare(CmpOp::Eq, hi_)],
            Box::new(move |v| int(v) == hi),
        ),
    }
}

/// A short string column beside a long one, sized by `footer_budgets` as the scan task sizes a
/// scan: the short column's region still holds its longest value, however the buffer splits.
#[test]
fn footer_budgets_hold_a_short_column_beside_a_long_one() {
    let _watchdog = watchdog();
    let bytes = |byte: u8, len: usize| Some(Value::Bytes(vec![byte; len]));
    for seed in 1..=8 {
        let mut rng = Rng(seed);
        let long = vec![bytes(b'a', 3 << 20), bytes(b'b', 3 << 20)];
        let short = vec![bytes(b'c', 1000), bytes(b'd', 10)];
        let layouts = [(Physical::ByteArray, false); 2];
        let file = file::file_of(&mut rng, &layouts, vec![long, short], Pages::Random);
        let budgets = footer_budgets(&file.footer, &[0, 1]).unwrap();
        let config = Config {
            header_bytes: wcol_parquet::HEADER_BYTES,
            ..config(
                &mut rng,
                vec![0, 1],
                (
                    budgets.page_bytes,
                    budgets.dictionary_bytes,
                    budgets.string_bytes,
                ),
            )
        };
        let mut seen = Seen::default();
        let mut rows = 0;
        scan(
            &file.bytes,
            file.footer.clone(),
            config,
            &[0],
            &mut rng,
            &mut seen,
            |batch| rows += batch.rows,
        )
        .unwrap_or_else(|error| panic!("seed {seed}: {error:?}"));
        assert_eq!(rows, 2, "seed {seed}");
    }
}
