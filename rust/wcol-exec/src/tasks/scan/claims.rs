//! The units a claiming scan asks its coordinator for: a Parquet scan's row groups, or a CSV
//! scan's splits.

use std::collections::HashMap;

use wcol_data::error::WcolResult;

use super::source::Next;
use crate::program::types::{ClaimUnit, CLAIM_SOURCE, CLAIM_TICKETS, NO_UNIT};

/// The units a claiming scan may be given.
pub(super) struct Claims {
    /// Each unit's row groups, by footer index.
    units: HashMap<u32, Vec<usize>>,
    pub(super) more: More,
    next_ticket: u32,
}

/// What may come besides the row groups at hand.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum More {
    /// The scan claims nothing, or the coordinator said no unit is left.
    Nothing,
    Claimable,
    /// The claim of this ticket is unanswered.
    Claiming(u32),
}

pub(super) fn more(claims: Option<&Claims>) -> More {
    claims.map_or(More::Nothing, |claims| claims.more)
}

impl Claims {
    /// `units` by the place in `members` of each row group or split they name.
    pub(super) fn new(units: &[ClaimUnit], members: &[u32]) -> WcolResult<Self> {
        let index: HashMap<u32, usize> = members
            .iter()
            .enumerate()
            .map(|(at, &member)| (member, at))
            .collect();
        let units = units
            .iter()
            .map(|unit| {
                let groups = unit
                    .row_groups
                    .iter()
                    .map(|group| {
                        index.get(group).copied().ok_or_else(|| {
                            format!(
                                "claim unit {} names row group {group} this scan has no plan for",
                                unit.id
                            )
                            .into()
                        })
                    })
                    .collect::<WcolResult<Vec<_>>>()?;
                Ok((unit.id, groups))
            })
            .collect::<WcolResult<_>>()?;
        Ok(Self {
            units,
            more: More::Claimable,
            next_ticket: CLAIM_TICKETS.start,
        })
    }

    /// Ask the host for a unit.
    pub(super) fn ask(&mut self) -> Next<'static> {
        let ticket = self.next_ticket;
        self.next_ticket = if ticket + 1 == CLAIM_TICKETS.end {
            CLAIM_TICKETS.start
        } else {
            ticket + 1
        };
        self.more = More::Claiming(ticket);
        Next::Read {
            ticket,
            source: CLAIM_SOURCE,
            offset: 0,
            length: 4,
        }
    }

    /// The host's answer to claim `ticket`: a unit's row groups, by footer index, or none when
    /// no unit is left.
    pub(super) fn answer(&mut self, ticket: u32, bytes: &[u8]) -> WcolResult<Vec<usize>> {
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
            return Ok(Vec::new());
        }
        self.units.remove(&id).ok_or_else(|| {
            format!("unit {id} is not in this scan's plan, or was given twice").into()
        })
    }
}

#[cfg(test)]
mod tests;
