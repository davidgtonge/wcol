//! A JOIN's logical plan split where it runs: its key, each side's scan, what a pair must pass
//! to match, and what the join's tasks run over the joined rows.

use std::collections::BTreeSet;

use crate::plan::logical::{Body, WcolLogicalPlan};
use crate::plan::refusal::refused;
use crate::plan::sql_parser::{JoinKind as Kind, JoinOn, OnKey};
use wcol_data::error::WcolResult;
use wcol_exec::program::compute::{ColumnExpr, Computed, Value};
use wcol_exec::program::types::{SortTarget, Window};
use wcol_exec::tasks::join::Renamed;
use wcol_predicate::{CmpOp, Literal, Predicate};

/// A JOIN's plan split where it runs.
pub(super) struct Split {
    pub(super) sides: [Side; 2],
    pub(super) keys: Vec<Key>,
    /// What a pair of equal keys must pass to match, of a join that keeps unmatched rows: its
    /// ON's predicates of both sides, or of the left side's alone but in a SEMI JOIN.
    pub(super) residual: Vec<Predicate>,
    /// What the join's tasks run over the joined rows: the rest of the query.
    pub(super) joined: WcolLogicalPlan,
}

/// A side of a join: its scan, and what the join makes of the columns it sends.
pub(super) struct Side {
    /// In the side's own numbering: the predicates of its columns alone, the columns computed for
    /// those and for its key, and the columns it sends, its key first.
    pub(super) plan: WcolLogicalPlan,
    /// Its key parts, the columns its scan hashes, in its own numbering.
    pub(super) hashed: Vec<u32>,
    /// The columns it sends, in the joined rows' numbering.
    pub(super) renamed: Vec<Renamed>,
}

/// A part of a join's key: its column of each side, in the joined rows' numbering, and whether
/// two NULLs are equal.
pub(super) struct Key {
    columns: [u32; 2],
    /// The columns the joined rows hold it as ([`Joining::sent`]).
    pub(super) sent: [u32; 2],
    pub(super) null_safe: bool,
    pub(super) typed: Option<Typed>,
}

/// A computed column of a key, as the joined rows hold it, and the table's column that a
/// comparison put in one unit with it, whose type it then has.
#[derive(Clone, Copy)]
pub(super) struct Typed {
    pub(super) computed: u32,
    pub(super) stored: u32,
}

/// Which side's columns a column of a join's plan is made of: none (a constant), one, or both.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Of {
    Neither,
    Side(usize),
    Both,
}

impl Of {
    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::Neither, of) | (of, Self::Neither) => of,
            (Self::Side(a), Self::Side(b)) if a == b => Self::Side(a),
            _ => Self::Both,
        }
    }
}

/// The columns of a join's plan, its two tables' `widths` wide, left then right, then those it
/// computes, in the order they are made.
struct Joining<'a> {
    widths: [u32; 2],
    computed: &'a [Computed],
}

impl Joining<'_> {
    /// The tables' columns are numbered below it.
    fn base(&self) -> u32 {
        self.widths[0] + self.widths[1]
    }

    /// The column the joined rows hold key column `id` as: a table's as it is, and one its side
    /// computes as another than theirs, which they compute where they read it. In a row of no
    /// match on that side the key sent is NULL, where an expression of NULLs may not be.
    fn sent(&self, id: u32) -> u32 {
        match id < self.base() {
            true => id,
            false => id + self.computed.len() as u32,
        }
    }

    fn computed(&self, id: u32) -> Option<&Computed> {
        self.computed.iter().find(|column| column.id == id)
    }

    fn of(&self, id: u32) -> Of {
        match self.computed(id) {
            Some(column) => (column.expr.inputs().map(|id| self.of(id))).fold(Of::Neither, Of::and),
            None => Of::Side(usize::from(id >= self.widths[0])),
        }
    }

    /// `columns` and all they are computed from.
    fn needs(&self, columns: impl IntoIterator<Item = u32>) -> BTreeSet<u32> {
        let mut needs: BTreeSet<u32> = columns.into_iter().collect();
        for column in self.computed.iter().rev() {
            if needs.contains(&column.id) {
                needs.extend(column.expr.inputs());
            }
        }
        needs
    }

    /// The two columns, left then right, that `predicate` finds equal, one of each side.
    fn pair(&self, predicate: &Predicate) -> Option<[u32; 2]> {
        let Predicate::Compare {
            column,
            op: CmpOp::Eq,
            value: Literal::Int(1),
        } = *predicate
        else {
            return None;
        };
        let ColumnExpr::Compare {
            op: CmpOp::Eq,
            left,
            right,
        } = self.computed(column)?.expr
        else {
            return None;
        };
        match (self.of(left), self.of(right)) {
            (Of::Side(0), Of::Side(1)) => Some([left, right]),
            (Of::Side(1), Of::Side(0)) => Some([right, left]),
            _ => None,
        }
    }

    /// Which column of a [`Self::pair`] takes the other's type: the one that is computed.
    fn typed(&self, pair: [u32; 2]) -> Option<Typed> {
        let typed = |computed, stored| {
            let computed = self.sent(computed);
            Some(Typed { computed, stored })
        };
        match pair.map(|id| id < self.base()) {
            [false, true] => typed(pair[0], pair[1]),
            [true, false] => typed(pair[1], pair[0]),
            [true, true] | [false, false] => None,
        }
    }

    /// The side whose scan can test `predicate`: it is of that side's columns alone, and of what
    /// can be computed of them there, for rows that the join drops too.
    fn tests(&self, predicate: &Predicate) -> Option<usize> {
        let needs = self.needs(predicate.columns());
        let moves = |column: &Computed| {
            never_fails(&column.expr) && column.expr.renumbered(|id| id).is_some()
        };
        let mut computed = (self.computed.iter()).filter(|column| needs.contains(&column.id));
        let of = (predicate.columns().map(|id| self.of(id))).fold(Of::Neither, Of::and);
        match of {
            Of::Side(side) if computed.all(moves) => Some(side),
            _ => None,
        }
    }
}

/// Gives `logical`'s join a key where it has none ([`keys`]): the NULL-safe equalities of an INNER
/// JOIN's WHERE, or else one that every pair of rows has, the number 1, which each side computes.
/// Whether it is that one.
pub(super) fn pair_every_row(
    logical: &mut WcolLogicalPlan,
    on: &mut JoinOn,
    kind: Kind,
    widths: [u32; 2],
) -> bool {
    let joining = Joining {
        widths,
        computed: &logical.computed,
    };
    if !keys(&joining, logical, on, kind).is_empty() {
        return false;
    }
    if kind == Kind::Inner && !on.where_keys.is_empty() {
        on.keys.append(&mut on.where_keys);
        return false;
    }
    // Past the tables' columns, a row id's place, and the columns computed.
    let next = joining.base() + 1 + logical.computed.len() as u32;
    let columns = [next, next + 1];
    logical.computed.extend(columns.map(|id| Computed {
        id,
        expr: ColumnExpr::Constant(Value::Int(1)),
    }));
    on.keys.push(OnKey {
        columns,
        null_safe: false,
    });
    true
}

/// `logical`, a query of the columns of two sides, tables `tables` `widths` wide, left then
/// right, joined by `kind` on `on`, split: its key ([`keys`]); each predicate where it runs
/// ([`place`]); what the joined rows need of each side; and each side's scan ([`side`]).
pub(super) fn split(
    logical: &WcolLogicalPlan,
    on: &JoinOn,
    kind: Kind,
    widths: [u32; 2],
    tables: [&str; 2],
) -> WcolResult<Split> {
    let joining = Joining {
        widths,
        computed: &logical.computed,
    };
    let keys = keys(&joining, logical, on, kind);
    let Placed {
        sides: [left, right],
        residual,
        filter,
    } = place(&joining, logical, on, kind);

    let reads = filter.iter().flat_map(Predicate::columns);
    let after = joining.needs(reads.chain(body_reads(logical)));
    if matches!(kind, Kind::Semi | Kind::Anti) {
        let left_alone = |id: &u32| matches!(joining.of(*id), Of::Side(0) | Of::Neither);
        if !after.iter().all(left_alone) {
            return Err(refused(
                "a column of a SEMI or ANTI JOIN's right side after the join",
            ));
        }
    }
    let matching = residual.iter().flat_map(Predicate::columns);
    let used = joining.needs(after.into_iter().chain(matching));
    let computed = |column: &&Computed| used.contains(&column.id);
    let columns: Vec<u32> = (used.iter().copied())
        .filter(|&id| id < joining.base())
        .collect();
    let side = |at: usize, filter| {
        let own = |id: &u32| joining.of(*id) == Of::Side(at);
        let key = keys.iter().map(|key| key.columns[at]).collect();
        let after = columns.iter().copied().filter(own).collect();
        side(&joining, at, tables[at], key, after, filter)
    };
    Ok(Split {
        sides: [side(0, left)?, side(1, right)?],
        residual,
        joined: WcolLogicalPlan {
            table: String::new(),
            computed: logical.computed.iter().filter(computed).cloned().collect(),
            columns: columns.clone(),
            filter,
            ..logical.clone()
        },
        keys,
    })
}

/// The key of `logical`'s join: each equality of a column of each side in its ON, or in the WHERE
/// of an INNER JOIN, whose ON keeps rows as its WHERE does.
fn keys(joining: &Joining<'_>, logical: &WcolLogicalPlan, on: &JoinOn, kind: Kind) -> Vec<Key> {
    let wheres = match kind {
        Kind::Inner => &logical.filter[..],
        Kind::Left | Kind::Full | Kind::Semi | Kind::Anti => &[],
    };
    let named = on.keys.iter().map(|key| {
        let [a, b] = key.columns;
        let columns = match joining.of(a) {
            Of::Side(0) => [a, b],
            _ => [b, a],
        };
        (columns, key.null_safe, None)
    });
    let pairs = (on.predicates.iter().chain(wheres)).filter_map(|p| joining.pair(p));
    named
        .chain(pairs.map(|columns| (columns, false, joining.typed(columns))))
        .map(|(columns, null_safe, typed)| Key {
            columns,
            sent: columns.map(|id| joining.sent(id)),
            null_safe,
            typed,
        })
        .collect()
}

/// Where each predicate of a join runs.
#[derive(Default)]
struct Placed {
    /// Each side's scan's, in the joined rows' numbering.
    sides: [Vec<Predicate>; 2],
    /// What a pair must pass to match.
    residual: Vec<Predicate>,
    /// What a joined row must pass.
    filter: Vec<Predicate>,
}

/// Whether `expr` has a value for every row: a sum that overflows or a text that is no number may
/// be of a row that the join drops, and would fail the scan.
fn never_fails(expr: &ColumnExpr) -> bool {
    matches!(
        expr,
        ColumnExpr::Constant(_)
            | ColumnExpr::Compare { .. }
            | ColumnExpr::Like { .. }
            | ColumnExpr::DatePart { .. }
            | ColumnExpr::ByteLength { .. }
            | ColumnExpr::CharLength { .. }
            | ColumnExpr::Place { .. }
            | ColumnExpr::Found { .. }
    )
}

/// Each predicate of `logical`'s join but its key, where it keeps the same rows: on one side's
/// columns alone, or what is computed of them, in that side's scan, where a row it drops there
/// leaves nothing the join keeps.
fn place(joining: &Joining<'_>, logical: &WcolLogicalPlan, on: &JoinOn, kind: Kind) -> Placed {
    let mut placed = Placed::default();
    let wheres = logical.filter.iter().map(|p| (kind == Kind::Inner, p));
    for (in_on, predicate) in on.predicates.iter().map(|p| (true, p)).chain(wheres) {
        if in_on && joining.pair(predicate).is_some() {
            continue;
        }
        let to = match (kind, in_on, joining.tests(predicate)) {
            (Kind::Inner, _, Some(side)) => &mut placed.sides[side],
            (Kind::Inner, ..) => &mut placed.filter,
            // A row of either side that fails keeps its place, paired with none.
            (Kind::Full, true, _) => &mut placed.residual,
            (Kind::Full, false, _) => &mut placed.filter,
            // The right side's ON predicates choose which of its rows pair; a left row they
            // all fail keeps no pair, as a SEMI JOIN's left ON predicate would.
            (_, true, Some(1)) => &mut placed.sides[1],
            (Kind::Semi, true, Some(0)) => &mut placed.sides[0],
            (_, true, _) => &mut placed.residual,
            (_, false, Some(0)) => &mut placed.sides[0],
            (_, false, _) => &mut placed.filter,
        };
        to.push(predicate.clone());
    }
    placed
}

/// Side `at` of a join, table `table`: it sends its key's columns `key` and those of its table
/// `after`, which the joined rows read, of the rows that pass `filter`, all in the joined rows'
/// numbering.
fn side(
    joining: &Joining<'_>,
    at: usize,
    table: &str,
    key: Vec<u32>,
    after: Vec<u32>,
    filter: Vec<Predicate>,
) -> WcolResult<Side> {
    let own =
        joining.needs((key.iter().copied()).chain(filter.iter().flat_map(Predicate::columns)));
    let computed: Vec<&Computed> = (joining.computed.iter())
        .filter(|column| own.contains(&column.id))
        .collect();
    // The side's table's columns, a row id's place, then those it computes, its inputs' first.
    let (width, offset) = (joining.widths[at], [0, joining.widths[0]][at]);
    let local = |id: u32| match computed.iter().position(|column| column.id == id) {
        Some(at) => width + 1 + at as u32,
        None => id - offset,
    };
    let mut renamed: Vec<Renamed> = Vec::new();
    let keys = key.iter().map(|&id| (id, joining.sent(id)));
    for (id, to) in keys.chain(after.iter().map(|&id| (id, id))) {
        let from = local(id);
        if renamed.iter().all(|sent| sent.from != from) {
            renamed.push(Renamed { from, to });
        }
    }
    let filter: Vec<Predicate> = (filter.into_iter())
        .map(|mut predicate| {
            predicate.map_columns(&local);
            predicate
        })
        .collect();
    let read: BTreeSet<u32> = (renamed.iter().map(|sent| sent.from))
        .chain(filter.iter().flat_map(Predicate::columns))
        .chain(own.iter().map(|&id| local(id)))
        .filter(|&id| id < width)
        .collect();
    let computed = (computed.iter())
        .map(|column| {
            let expr = (column.expr.renumbered(local))
                .ok_or_else(|| refused("a JOIN key of a CASE of several columns"))?;
            let id = local(column.id);
            Ok(Computed { id, expr })
        })
        .collect::<WcolResult<_>>()?;
    Ok(Side {
        hashed: key.iter().map(|&id| local(id)).collect(),
        plan: WcolLogicalPlan {
            table: table.to_string(),
            columns: read.into_iter().collect(),
            computed,
            filter,
            body: Body::Rows {
                project: Some(renamed.iter().map(|sent| sent.from).collect()),
                windows: Vec::new(),
            },
            sort: Vec::new(),
            limit: None,
        },
        renamed,
    })
}

/// The columns `logical` reads after its filter: its projection (its columns without one) and
/// windows', or its keys and aggregates'; and those it sorts by. A window's own column is none: it
/// is made of the joined rows.
fn body_reads(logical: &WcolLogicalPlan) -> Vec<u32> {
    let mut reads = Vec::new();
    let mut made: &[Window] = &[];
    match &logical.body {
        Body::Rows { project, windows } => {
            reads.extend(project.as_deref().unwrap_or(&logical.columns));
            reads.extend(windows.iter().flat_map(Window::inputs));
            made = windows;
        }
        Body::Aggregate(aggregate) => {
            reads.extend(&aggregate.group_by);
            reads.extend(aggregate.aggregates.iter().filter_map(|agg| agg.column()));
        }
    }
    reads.extend(logical.sort.iter().filter_map(|key| match key.target {
        SortTarget::Column(column) => Some(column),
        SortTarget::Aggregate(_) => None,
    }));
    reads.retain(|id| made.iter().all(|window| window.column != *id));
    reads
}
