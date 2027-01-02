//! What a scan reads next: a Parquet scan's row groups, a CSV or Vortex file's splits or the parts
//! of a table in memory, all of them, or those of the units it claims of its coordinator.

use std::collections::{HashMap, VecDeque};

use wcol_data::error::WcolResult;

use super::source::Next;
use crate::program::types::{ticket_after, ClaimUnit, CLAIM_SOURCE, CLAIM_TICKETS, NO_UNIT};

/// The members a scan reads (its row groups, splits or parts), each by its place in the plan, and
/// the units of them it may be given.
pub(super) struct Claims {
    /// Members at hand and not yet read: all, or those of units claimed.
    pub(super) ready: VecDeque<usize>,
    /// The members of each unit not yet given.
    units: HashMap<u32, Vec<usize>>,
    pub(super) more: More,
    next_ticket: u32,
}

/// What may come besides the members at hand.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum More {
    /// The scan claims nothing, or the coordinator said no unit is left.
    Nothing,
    Claimable,
    /// The claim of this ticket is unanswered.
    Claiming(u32),
}

impl Claims {
    /// All of a scan's `members` members, or, where it claims, `units` of them.
    pub(super) fn open(units: &[ClaimUnit], members: usize) -> WcolResult<Self> {
        let (ready, units, more) = match units {
            [] => ((0..members).collect(), HashMap::new(), More::Nothing),
            units => (VecDeque::new(), places(units, members)?, More::Claimable),
        };
        Ok(Self {
            ready,
            units,
            more,
            next_ticket: CLAIM_TICKETS.start,
        })
    }

    /// Ask the host for a unit.
    pub(super) fn ask(&mut self) -> Next<'static> {
        let ticket = self.next_ticket;
        self.next_ticket = ticket_after(ticket, CLAIM_TICKETS);
        self.more = More::Claiming(ticket);
        Next::Read {
            ticket,
            source: CLAIM_SOURCE,
            offset: 0,
            length: 4,
        }
    }

    /// The host's answer to claim `ticket`: the id of a unit, whose members are at hand from now
    /// on, or [`NO_UNIT`] when none is left, in 4 bytes.
    pub(super) fn answer(&mut self, ticket: u32, bytes: &[u8]) -> WcolResult<()> {
        if self.more != More::Claiming(ticket) {
            return Err(format!("unknown claim ticket {ticket}").into());
        }
        self.more = More::Claimable;
        let id = u32::from_le_bytes(
            bytes
                .try_into()
                .map_err(|_| format!("a unit answer is 4 bytes, got {}", bytes.len()))?,
        );
        if id == NO_UNIT {
            self.more = More::Nothing;
            self.units.clear();
            return Ok(());
        }
        let unit = self
            .units
            .remove(&id)
            .ok_or_else(|| format!("unit {id} is not in this scan's plan, or was given twice"))?;
        self.ready.extend(unit);
        Ok(())
    }
}

/// The places of each of `units`' members, all within a scan's `members`.
fn places(units: &[ClaimUnit], members: usize) -> WcolResult<HashMap<u32, Vec<usize>>> {
    let place = |unit: u32, member: u32| {
        let place = member as usize;
        (place < members).then_some(place).ok_or_else(|| {
            format!("claim unit {unit} names member {member} of the {members} this scan reads")
        })
    };
    let units = units.iter().map(|unit| {
        let members = unit.members.iter().map(|&member| place(unit.id, member));
        Ok((unit.id, members.collect::<Result<_, String>>()?))
    });
    units.collect()
}

#[cfg(test)]
mod tests;
