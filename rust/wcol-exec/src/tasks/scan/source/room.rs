//! The scanner's room for pages and dictionaries, which grows as the host grants it.

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_parquet::{Budgets, Error, NeedRoom, Shortage, TooLarge};

use crate::transport::spill::{Grant, GrowPlan, Room};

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
    /// The same for a dictionary of any type: for one the footer does not list.
    unlisted_copy: usize,
    /// Bytes of dictionary ids granted to columns whose footer lists no dictionary.
    ids: usize,
    /// The room to grow to once `held` is granted it, and what needs it, which a refusal fails the
    /// scan with: some while `held` asks.
    wanted: Option<(Budgets, NeedRoom)>,
}

impl ScannerRoom {
    pub(super) fn new(now: Budgets, bound: Budgets, copy: usize, unlisted_copy: usize) -> Self {
        let mut room = Self {
            now,
            bound,
            held: Room::new(0),
            copy,
            unlisted_copy,
            ids: 0,
            wanted: None,
        };
        room.held = Room::new(room.charge(now));
        room
    }

    /// What `room` takes: the scanner's pages, dictionaries and ids, and the copy's growth.
    fn charge(&self, room: Budgets) -> usize {
        room.page_bytes
            .saturating_add(room.dictionary_room())
            .saturating_add(room.dictionary_bytes.saturating_mul(self.copy))
            .saturating_add(self.ids)
    }

    /// The growth the host has yet to answer.
    pub(super) fn asking(&self) -> Option<GrowPlan> {
        self.held.asking()
    }

    /// The host granted the growth asked for: the room the scanner grows to, and what needs it.
    /// Refused, that is the error, as `describe` says it.
    pub(super) fn answer(
        &mut self,
        grant: Grant,
        describe: impl Fn(Error) -> WcolError,
    ) -> WcolResult<(Budgets, NeedRoom)> {
        let (room, need) =
            (self.wanted.take()).ok_or("a scan's growth answered with none asked for")?;
        self.held
            .answer(grant)
            .map_err(|refused| describe(need.into()).context(refused))?;
        self.now = room;
        Ok((room, need))
    }

    /// Whether a scan asks its host for the room it needs ([`room_for`]). If not, the scan
    /// fails.
    pub(super) fn ask(&mut self, need: NeedRoom) -> bool {
        let Some(wanted) = room_for(need.shortage, self.now, self.bound) else {
            return false;
        };
        if let Shortage::Ids { needs } = need.shortage {
            self.ids = self.ids.saturating_add(needs);
            self.copy = self.copy.max(self.unlisted_copy);
        }
        // The pages move to a new buffer.
        let moved = match wanted.page_bytes > self.now.page_bytes {
            true => self.now.page_bytes,
            false => 0,
        };
        self.held.ask_to_move(self.charge(wanted), moved);
        self.wanted = Some((wanted, need));
        true
    }
}

/// The scan's error for a page or dictionary that `lacks` room and that [`ScannerRoom::ask`] does
/// not ask for: the footer's bounds hold every one of the sizes it gives, so the file contradicts
/// itself, and no more memory would mend it.
pub(super) fn past_footer(lacks: WcolError) -> WcolError {
    let message =
        format!("{lacks}: more than the file's footer says its pages and dictionaries take");
    let error = WcolError::new(ErrorClass::BadInput, message);
    match lacks.source_index() {
        Some(source) => error.of_source(source),
        None => error,
    }
}

/// The room for pages and dictionaries that a scanner with room `now` needs to go on from
/// `shortage`: for one past what is free of it, room for it beside the others held. `None` past
/// `bound`, the footer's. The pages' room at least doubles, up to `bound`: a scan of a hundred
/// columns, each a page too many, would else move all its pages a hundred times.
pub(super) fn room_for(shortage: Shortage, now: Budgets, bound: Budgets) -> Option<Budgets> {
    match shortage {
        Shortage::Page(TooLarge { page, held, .. }) => {
            let needs = held.saturating_add(page);
            let page_bytes = needs.max(now.page_bytes.saturating_mul(2).min(bound.page_bytes));
            (needs <= bound.page_bytes).then_some(Budgets { page_bytes, ..now })
        }
        Shortage::Dictionary { needs, free } => {
            let dictionary_bytes = (now.dictionary_bytes - free).saturating_add(needs);
            (dictionary_bytes <= bound.dictionary_bytes).then_some(Budgets {
                dictionary_bytes,
                ..now
            })
        }
        Shortage::Ids { .. } => Some(now),
    }
}
