//! The units a claiming scan asks its coordinator for: a Parquet scan's row groups, or a CSV
//! scan's splits.

use std::collections::BTreeMap;

use wcol_data::error::WcolResult;

use super::source::Next;
use crate::program::types::{ClaimUnit, CLAIM_SOURCE, CLAIM_TICKETS, NO_UNIT};

/// The units a claiming scan may be given.
pub(super) struct Claims {
    /// Each unit's row groups, by footer index.
    units: BTreeMap<u32, Vec<usize>>,
    asking: Option<u32>,
    next_ticket: u32,
    /// The coordinator said no unit is left.
    ended: bool,
}

/// What may come besides the row groups at hand.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum More {
    Nothing,
    Claimable,
    Claiming,
}

pub(super) fn more(claims: Option<&Claims>) -> More {
    match claims {
        None => More::Nothing,
        Some(claims) if claims.asking.is_some() => More::Claiming,
        Some(claims) if claims.ended => More::Nothing,
        Some(_) => More::Claimable,
    }
}

impl Claims {
    /// `units` by the place in `members` of each row group or split they name.
    pub(super) fn new(units: &[ClaimUnit], members: &[u32]) -> WcolResult<Self> {
        let index: BTreeMap<u32, usize> = members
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
            asking: None,
            next_ticket: CLAIM_TICKETS.start,
            ended: false,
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
        self.asking = Some(ticket);
        Next::Read {
            ticket,
            source: CLAIM_SOURCE,
            offset: 0,
            length: 4,
        }
    }

    /// The host gave up on claim `ticket`, which may be asked again.
    pub(super) fn cancel(&mut self, ticket: u32) -> WcolResult<()> {
        if self.asking != Some(ticket) {
            return Err(format!("unknown claim ticket {ticket}").into());
        }
        self.asking = None;
        Ok(())
    }

    /// The host's answer to claim `ticket`: a unit's row groups, by footer index, or none when
    /// no unit is left.
    pub(super) fn answer(&mut self, ticket: u32, bytes: &[u8]) -> WcolResult<Vec<usize>> {
        self.cancel(ticket)?;
        let id = u32::from_le_bytes(
            bytes
                .try_into()
                .map_err(|_| format!("a unit answer is 4 bytes, got {}", bytes.len()))?,
        );
        if id == NO_UNIT {
            self.ended = true;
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
