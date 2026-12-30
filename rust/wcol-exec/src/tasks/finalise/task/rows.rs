//! The row finaliser: its producers' row frames, decoded or passed on, and the room its tail's
//! rows take.

use wcol_data::error::{WcolError, WcolResult};
use wcol_data::{OwnedWcolBatch, RowBatchWcsIngress, RowFrameForward};

use super::FinaliseError;
use crate::tasks::finalise::tail::Tail;
use crate::tasks::row_spill::{Holding, Needs, RowSpill, Step};
use crate::transport::spill::{Grant, GrowPlan, HostAnswer, Room};

/// A row finaliser: each producer's stream, the scope its rows leave in, and the room for what
/// it holds past a slot's rows, which its host grants as they arrive: it reads no more, and
/// does not end, until what they need fits ([`Rows::held`]) or, refused, they have spilled.
pub(crate) struct Rows {
    pub(super) ports: Vec<RowPort>,
    pub(super) room: Room,
    /// Where the rows go that its host has no room for, if its tail takes them in parts.
    pub(super) spill: Option<RowSpill>,
    pub(super) scopes: Scopes,
    /// Bytes the decoders of ended ports copied.
    pub(super) copied: u64,
}

/// The scope rows from several producers leave in. Producers number their scopes from their
/// own row groups, so two can send the same scope with different dictionaries: rows leave in a
/// fresh scope each time the (port, scope) they arrive in changes. An output stream and its
/// reader keep only the current scope's dictionaries (`RowBatchWcsEgress`), so a (port, scope)
/// that returns starts over either way, and a fresh scope needs no table of those seen.
#[derive(Default)]
pub(crate) struct Scopes {
    /// The (port, scope) the last rows arrived in, and the scope they left in.
    last: Option<((usize, u32), u32)>,
    /// The first scope nothing has left in, which frames passed on take theirs from too
    /// ([`RowFrameForward::feed`]).
    next: u32,
}

impl Scopes {
    /// The scope that rows arrived on `port` in `scope` leave in.
    pub(crate) fn leaving(&mut self, port: usize, scope: u32) -> WcolResult<u32> {
        let arrived = (port, scope);
        let left = match self.last {
            Some((from, left)) if from == arrived => left,
            _ => {
                let left = self.next;
                self.next = left.checked_add(1).ok_or("more scopes than a u32 holds")?;
                left
            }
        };
        self.last = Some((arrived, left));
        Ok(left)
    }
}

pub(super) enum RowPort {
    /// Nothing has arrived.
    Waiting,
    /// Its decoder, with the producer's dictionaries.
    Reading(RowBatchWcsIngress),
    /// Its frames pass on whole: the reader decodes them.
    PassingOn(RowFrameForward),
    /// Its dictionaries are gone.
    Ended,
}

impl Rows {
    /// The growth it waits on its host for: room for the rows its tail holds.
    pub(crate) fn growth(&self) -> Option<GrowPlan> {
        self.room.asking()
    }

    /// Its spill, once it waits on its host for a run operation.
    pub(crate) fn spilling(&self) -> Option<&RowSpill> {
        (self.spill.as_ref()).filter(|spill| spill.host().waits())
    }

    pub(crate) fn spill_mut(&mut self) -> Option<&mut RowSpill> {
        self.spill.as_mut()
    }

    /// The host has answered the growth it waited on, or run the run operation.
    pub(crate) fn complete(&mut self, answer: HostAnswer, tail: &mut Tail) -> WcolResult<()> {
        match (answer, &mut self.spill) {
            (HostAnswer::Growth(grant), _) => self.grown(grant, tail).map_err(WcolError::from),
            (HostAnswer::Run(ran), Some(spill)) => spill.complete(ran),
            (HostAnswer::Run(_), None) => Err("a run operation no spill asked for".into()),
        }
    }

    /// The host granted the growth asked for, or refused it: then the rows `tail` holds spill,
    /// if it asked for room it can do without, or the task fails.
    pub(crate) fn grown(&mut self, grant: Grant, tail: &mut Tail) -> Result<(), FinaliseError> {
        let Err(refused) = self.room.answer(grant) else {
            self.ask(tail);
            return Ok(());
        };
        match (self.needs(tail), &mut self.spill) {
            (Needs::RoomOrSpill(_), Some(spill)) => spill.start(tail.take_held()),
            _ => return Err(FinaliseError::tail(refused)),
        }
        .map_err(FinaliseError::tail)
    }

    /// Go on with a spill under way, before any more rows come: whether there is one.
    pub(crate) fn write_spill(&mut self) -> Result<bool, FinaliseError> {
        match &mut self.spill {
            Some(spill) => spill.write().map_err(FinaliseError::tail),
            None => Ok(false),
        }
    }

    /// Every port has ended: send the rows `tail` holds on, those that spilled a part at a time,
    /// then end it. Whether it ended: until it has, finish again once its sink's bytes are
    /// written.
    pub(crate) fn finish(&mut self, tail: &mut Tail) -> Result<bool, FinaliseError> {
        let Some(spill) = &mut self.spill else {
            return tail.end();
        };
        match spill.next_step().map_err(FinaliseError::Rows)? {
            Step::Wait => {}
            Step::Take(rows) => {
                tail.cut()?;
                self.take(rows, tail)?;
            }
            Step::SpillRest => {
                let rest = tail.take_held();
                spill.spill_rest(rest).map_err(FinaliseError::tail)?;
            }
            Step::Send => {
                // A limit that has its rows needs no other part.
                if tail.send()?
                    && (tail.full() || !spill.next_part().map_err(FinaliseError::tail)?)
                {
                    return tail.close().map(|()| true);
                }
            }
        }
        Ok(false)
    }

    /// Hand `rows` to `tail`, then ask for the room they need.
    fn take(&mut self, rows: Vec<OwnedWcolBatch>, tail: &mut Tail) -> Result<(), FinaliseError> {
        for rows in rows {
            tail.push(rows)?;
        }
        self.ask(tail);
        Ok(())
    }

    /// Ask for the room it needs, if that is more than it has.
    fn ask(&mut self, tail: &Tail) {
        match self.needs(tail) {
            Needs::Nothing => {}
            Needs::Room(bytes) => self.room.ask(bytes),
            Needs::RoomOrSpill(bytes) => self.room.ask_or_spill(bytes, 0),
        }
    }

    /// What it needs for the rows `tail` holds. Those that may spill do unless there is room for
    /// their copy too ([`Tail::copied`]); for others, which would fail, it asks no more than the
    /// task allocates.
    fn needs(&self, tail: &Tail) -> Needs {
        let splits = self.spill.as_ref().is_some_and(RowSpill::splits);
        let copied = if splits { tail.copied() } else { 0 };
        let holding = Holding {
            held: self.held(tail).saturating_add(copied),
            besides: self.held_besides(),
            room: self.room.bytes(),
            splits,
        };
        holding.needs()
    }

    /// What it holds past a slot's rows, decoded, that the next slot's must find room beside:
    /// the rows `tail` holds ([`Tail::held`]), and what it holds besides.
    fn held(&self, tail: &Tail) -> usize {
        tail.held().saturating_add(self.held_besides())
    }

    /// What it holds but its rows: twice the dictionaries its ports keep, the room their tables
    /// may have grown to ([`RowBatchWcsIngress::dictionary_bytes`]), and what a spill takes. Those
    /// of frames it passes on count too, though the root's reader keeps them: no other task does.
    fn held_besides(&self) -> usize {
        let dictionaries: usize = self
            .ports
            .iter()
            .map(|port| match port {
                RowPort::Reading(ingress) => ingress.dictionary_bytes(),
                RowPort::PassingOn(frames) => frames.dictionary_bytes(),
                RowPort::Waiting | RowPort::Ended => 0,
            })
            .sum();
        let spill = self.spill.as_ref().map_or(0, RowSpill::held);
        dictionaries.saturating_mul(2).saturating_add(spill)
    }

    /// Whether every port has ended.
    pub(crate) fn ports_ended(&self) -> bool {
        self.ports.iter().all(|port| matches!(port, RowPort::Ended))
    }

    /// Decode `bytes`, the next of `port`'s stream, its rows to `tail`, which first cuts those it
    /// holds: what it holds is granted by now. Or pass its frames on, if `tail` changes no row.
    pub(crate) fn feed(
        &mut self,
        port: usize,
        bytes: &[u8],
        tail: &mut Tail,
    ) -> Result<(), FinaliseError> {
        tail.cut()?;
        let Self { ports, scopes, .. } = self;
        let state = &mut ports[port];
        if matches!(state, RowPort::Waiting) {
            *state = match tail.passes_on() {
                true => RowPort::PassingOn(RowFrameForward::default()),
                false => RowPort::Reading(RowBatchWcsIngress::new()),
            };
        }
        let ingress = match state {
            RowPort::Reading(ingress) => ingress,
            RowPort::PassingOn(frames) => {
                let mut wire = Vec::with_capacity(bytes.len());
                frames
                    .feed(bytes, port as u32, &mut scopes.next, &mut wire)
                    .map_err(FinaliseError::Rows)?;
                tail.pass_on(wire)?;
                self.ask(tail);
                return Ok(());
            }
            RowPort::Waiting | RowPort::Ended => {
                return Err(FinaliseError::Rows("row frames after their end".into()));
            }
        };
        // Each frame is read where it lies in the slot; one after the end frame fails.
        ingress.feed(bytes).map_err(FinaliseError::Rows)?;
        let mut batches = ingress.take_batches();
        for rows in &mut batches {
            let scope = scopes.leaving(port, rows.dict_scope());
            rows.set_scope(scope.map_err(FinaliseError::Rows)?);
        }
        self.take(batches, tail)
    }

    /// Bytes the ports' decoders copied from their input slots.
    pub(crate) fn copied(&self) -> u64 {
        let reading = self.ports.iter().map(|port| match port {
            RowPort::Reading(ingress) => ingress.copied(),
            RowPort::PassingOn(frames) => frames.copied(),
            RowPort::Waiting | RowPort::Ended => 0,
        });
        self.copied + reading.sum::<u64>()
    }

    /// `port`'s stream has ended: after its end frame, or with nothing at all, as a range no
    /// row reaches sends.
    pub(crate) fn end(&mut self, port: usize) -> Result<(), FinaliseError> {
        let state = std::mem::replace(&mut self.ports[port], RowPort::Ended);
        match state {
            RowPort::Waiting => {}
            RowPort::Reading(ingress) => {
                ingress.finish_feed().map_err(FinaliseError::Rows)?;
                self.copied += ingress.copied();
            }
            RowPort::PassingOn(frames) => {
                frames.finish_feed().map_err(FinaliseError::Rows)?;
                self.copied += frames.copied();
            }
            RowPort::Ended => return Err(FinaliseError::Rows("row frames ended twice".into())),
        }
        Ok(())
    }
}
