//! The scanner's room for pages and dictionaries, which grows as the host grants it.

use wcol_data::error::{WcolError, WcolResult};
use wcol_parquet::arena::TooLarge;
use wcol_parquet::column::{ColumnError, Problem};
use wcol_parquet::{Budgets, Error};

use crate::transport::spill::{Grant, Room};

/// The room the columns' pages and a row group's dictionaries take, which grows as the host
/// grants it, up to the footer's bounds. A scan reserves what they likely need (`size_scan`),
/// not those bounds, so a larger page or dictionary asks its host for the rest rather than
/// failing the scan.
pub(super) struct ScannerRoom {
    /// The scanner's room, and the most it grows to.
    now: Budgets,
    bound: Budgets,
    /// What the room takes, as its floor charged it and as each growth granted.
    held: Room,
    /// Bytes a rows scan's copy of the dictionaries takes for a byte of room: its widest
    /// type's growth ([`dictionary_copy_bytes`]), none when they are lent.
    ///
    /// [`dictionary_copy_bytes`]: crate::tasks::scan::program::scanner::dictionary_copy_bytes
    copy: usize,
    /// The room to grow to once `held` is granted it, and the failure a refusal fails the scan
    /// with: some while `held` asks.
    wanted: Option<(Budgets, Error)>,
}

impl ScannerRoom {
    pub(super) fn new(now: Budgets, bound: Budgets, copy: usize) -> Self {
        let mut room = Self {
            now,
            bound,
            held: Room::new(0),
            copy,
            wanted: None,
        };
        room.held = Room::new(room.charge(now));
        room
    }

    /// What `room` takes: the scanner's pages and dictionaries, and the copy's growth.
    fn charge(&self, room: Budgets) -> usize {
        room.page_bytes
            .saturating_add(wcol_parquet::column::Dictionaries::bytes_for(
                room.dictionary_bytes,
            ))
            .saturating_add(room.dictionary_bytes.saturating_mul(self.copy))
    }

    /// The growth the host has yet to answer, encoded.
    pub(super) fn asking(&self) -> Option<&[u8]> {
        self.held.asking()
    }

    /// The host granted the growth asked for: the room the scanner grows to. Refused, the
    /// failure that asked for it, as `describe` says it.
    pub(super) fn answer(
        &mut self,
        grant: Grant,
        describe: impl Fn(Error) -> WcolError,
    ) -> WcolResult<Budgets> {
        let (room, error) =
            (self.wanted.take()).ok_or("a scan's growth answered with none asked for")?;
        self.held
            .answer(grant)
            .map_err(|refused| describe(error).context(refused))?;
        self.now = room;
        Ok(room)
    }

    /// Whether a scan that failed with `error` asks its host for more room ([`room_for`]). If not,
    /// the scan fails.
    pub(super) fn ask(&mut self, error: Error) -> bool {
        let Error::Column(ColumnError { problem, .. }) = error else {
            return false;
        };
        let Some(wanted) = room_for(problem, self.now, self.bound) else {
            return false;
        };
        // The pages move to a new buffer.
        let moved = match wanted.page_bytes > self.now.page_bytes {
            true => self.now.page_bytes,
            false => 0,
        };
        self.held.ask_to_move(self.charge(wanted), moved);
        self.wanted = Some((wanted, error));
        true
    }
}

/// The room a scanner with room `now` needs to go on from `problem`: for a page or a dictionary
/// past what is free of it, room for it beside the others held. `None` past `bound`, the footer's,
/// and for any other failure. The pages' room at least doubles, up to `bound`: a scan of a hundred
/// columns, each a page too many, would else move all its pages a hundred times.
pub(super) fn room_for(problem: Problem, now: Budgets, bound: Budgets) -> Option<Budgets> {
    match problem {
        Problem::PageTooLarge(TooLarge { page, held, .. }) => {
            let needs = held.saturating_add(page);
            let page_bytes = needs.max(now.page_bytes.saturating_mul(2).min(bound.page_bytes));
            (needs <= bound.page_bytes).then_some(Budgets { page_bytes, ..now })
        }
        Problem::DictionaryTooLarge { needs, free } => {
            let dictionary_bytes = (now.dictionary_bytes - free).saturating_add(needs);
            (dictionary_bytes <= bound.dictionary_bytes).then_some(Budgets {
                dictionary_bytes,
                ..now
            })
        }
        _ => None,
    }
}
