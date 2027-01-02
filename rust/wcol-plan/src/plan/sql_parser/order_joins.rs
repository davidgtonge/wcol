//! The order a query's INNER JOINs run in, where it joins three or more tables: each join is a
//! step that writes its rows for the next, so the smallest go first. Rows are estimated from the
//! tables' footers alone. What every branch of an OR has is first taken out of it, for the equality
//! of two tables there to join them, and what its branches ask of one table is asked of that table
//! too, for its scan to drop rows before any join. A table small enough for the others' scans to
//! look its rows up in is no step of that order ([`super::looked_up`]). A pure rewrite of the syntax
//! tree, after [`super::qualify`] has named each column's table and before [`super::nest_join`]
//! makes each inner join a step.

use super::fuse::{conjunction, conjuncts};
use super::group_first::{as_inner, group_first};
use super::groups_once::groups_once;
use super::implied::{implied, GROUPED, JOINED};
use super::inline::grouped;
use super::keys_within;
use super::looked_up;
use super::lower::same_name;
use super::nest_join::{names_tables, reads_only, tables, tables_of};
use super::walk::{children, exprs_mut, ons_mut, visit_mut};
use super::{
    Expr, Ident, Join, JoinKind, Joined, MadeRows, Name, Names, SetOpKind, Source, TableShape,
    Written,
};
use wcol_predicate::CmpOp;

/// The part of a table's rows an equality with a constant is taken to keep, and any other
/// predicate.
const EQUAL_KEEPS: f64 = 0.1;
pub(in crate::plan) const FILTER_KEEPS: f64 = 0.3;
/// The rows a grouped query is taken to have for each it reads.
const GROUPS: f64 = 0.1;

/// What is known of a table, or of a WITH query, whose `shape` is `None`.
#[derive(Clone, Copy)]
struct Known<'s> {
    name: Ident<'s>,
    rows: f64,
    shape: Option<&'s TableShape<'s>>,
}

/// What the joins of a query are ordered by.
#[derive(Clone)]
struct Scope<'a, 's> {
    names: &'a Names,
    known: Vec<Known<'s>>,
    /// What one more graph is worth, in rows sent to a join.
    graph_rows: Option<u64>,
}

/// `query`, a job's, of `tables`, its INNER JOINs of three or more tables in the order their
/// rows are fewest, and those of each query nested in it.
pub(super) fn order_joins<'a>(
    query: &mut Written<'a>,
    tables: &[TableShape<'_>],
    names: &'a Names,
    graph_rows: Option<u64>,
) {
    let known = (tables.iter())
        .map(|table| Known {
            name: Ident(table.name),
            rows: table.rows as f64,
            shape: Some(table),
        })
        .collect();
    let scope = Scope {
        names,
        known,
        graph_rows,
    };
    order(query, &scope);
}

/// [`order_joins`] of `query`: the rows it is estimated to have.
fn order<'a: 's, 's>(query: &mut Written<'a>, scope: &Scope<'a, 's>) -> f64 {
    let mut scope = scope.clone();
    let makes_steps = scope.graph_rows.is_some();
    if let Some(once) = makes_steps
        .then(|| groups_once(query, scope.names))
        .flatten()
    {
        *query = once;
    }
    for cte in &mut query.from.with {
        let rows = order(&mut cte.query, &scope);
        scope.known.push(Known {
            name: cte.name,
            rows,
            shape: None,
        });
    }
    order_nested(query, &scope);
    let is_joined = matches!(query.from.source, Source::Join(_));
    if is_joined {
        let tables = tables_of(&query.from.source, None);
        let ons = ons_mut(&mut query.from.source);
        factor(ons.into_iter().chain(&mut query.where_).collect(), &tables);
    }
    if let Some((graph_rows, inner)) = scope.graph_rows.zip(as_inner(query)) {
        let joins = JoinGraph::of(&inner, &scope);
        if let Some(grouped) = group_first(query, joins, graph_rows, scope.names) {
            *query = grouped;
        }
    }
    // Before an OR is asked of each table, as what it then asks keeps no fewer rows than it does.
    let filter = query.where_.clone().map_or_else(Vec::new, conjuncts);
    if is_joined {
        let joined = tables_of(&query.from.source, None);
        let ons = ons_mut(&mut query.from.source);
        (ons.into_iter().chain(&mut query.where_)).for_each(|on| ask_each_table(on, &joined));
    }
    let joined = leaves(&query.from.source);
    if let Some(graph_rows) = scope.graph_rows {
        narrow_nested(query, &scope, graph_rows);
    }
    let mut joins = (joined > 1).then(|| JoinGraph::of(query, &scope));
    let (mut sets, mut reorders) = (Vec::new(), joined > 2);
    if let (Some(graph_rows), Some(joins)) = (scope.graph_rows, &mut joins) {
        let by = match names_tables(query) {
            true => joins.look_up(graph_rows),
            false => vec![None; joins.leaves.len()],
        };
        sets = implied(joins, 0..joins.leaves.len(), JOINED, graph_rows);
        if by.iter().any(Option::is_some) {
            reorders = true;
            joins.fold(&by);
        }
    }
    let joins = joins.filter(|_| reorders);
    let reordered = joins.and_then(|joins| reorder(query, joins));
    let rows = reordered.unwrap_or_else(|| {
        rows_of(&mut query.from.source, &scope) * filter.iter().map(keeps).product::<f64>()
    });
    // No fewer rows are estimated for them: the joins drop as many.
    if !sets.is_empty() {
        query.where_ = conjunction(query.where_.take().into_iter().chain(sets).collect());
    }
    let rows = match (grouped(query), query.group_by.is_empty()) {
        (true, true) => 1.0,
        (true, false) => rows * GROUPS,
        (false, _) => rows,
    };
    query
        .limit
        .map_or(rows, |limit| rows.min(limit as f64))
        .max(1.0)
}

/// Each value's subquery and EXISTS in `query`'s WHERE tested for the keys it is correlated on that
/// `query`'s other predicates keep ([`keys_within`]), where that pays.
fn narrow_nested<'a: 's, 's>(query: &mut Written<'a>, scope: &Scope<'a, 's>, graph_rows: u64) {
    let outer = query.clone();
    let names = keys_within::names_of(&outer, scope.names);
    if let Some(expr) = &mut query.where_ {
        visit_mut(expr, &mut |expr| {
            let inner = match expr {
                Expr::Subquery(value) => &mut value.query,
                Expr::Exists { query, .. }
                    if keys_within::finds_keys_apart(&query.query, &outer) =>
                {
                    &mut query.query
                }
                Expr::Exists { .. } | Expr::InQuery { .. } => return false,
                _ => return true,
            };
            if let Some(both) = keys_within::joined(inner, &outer, &names, scope.names) {
                let mut joins = JoinGraph::of(&both, scope);
                let own = leaves(&inner.from.source);
                // What the inner tables imply of each other is asked already, and the set of an outer
                // one's keys is of what the others keep of it.
                (joins.links).retain(|link| link.leaves.iter().any(|&at| at >= own));
                joins.equated.clear();
                let sets = implied(&joins, 0..own, GROUPED, graph_rows);
                inner.where_ = conjunction(inner.where_.take().into_iter().chain(sets).collect());
            }
            false
        });
    }
}

/// Orders the joins of the queries in `query`'s expressions, an ON's among them.
fn order_nested<'a: 's, 's>(query: &mut Written<'a>, scope: &Scope<'a, 's>) {
    for expr in exprs_mut(query) {
        visit_mut(expr, &mut |expr| {
            if let Expr::Subquery(query)
            | Expr::InQuery { query, .. }
            | Expr::Exists { query, .. } = expr
            {
                order(&mut query.query, scope);
            }
            true
        });
    }
}

/// `conditions`, the ONs and the WHERE of a query that joins `tables`, each OR among their
/// conjuncts with what each of its branches has taken out of it, `(k AND a) OR (k AND b)` as
/// `k AND (a OR b)`: an equality of two tables joins them, and a test of one table is that table's.
///
/// An OR beside other conditions gives only an equality of columns of two tables that nothing else
/// joins, as the query may have no other key for them. Any more would change queries that run
/// without it: TPC-DS's 85 joins two tables to a third and compares them in an OR, and is slower
/// where that comparison joins them.
fn factor<'a>(conditions: Vec<&mut Expr<'a>>, tables: &[Ident<'a>]) {
    let names: Vec<_> = tables.iter().map(std::slice::from_ref).collect();
    // The set of joined tables each is in, named by one of them.
    let mut sets: Vec<usize> = (0..tables.len()).collect();
    let join = |sets: &mut Vec<usize>, one: &Expr<'a>| {
        if let Some([(a, _), (b, _)]) = equates(one, &names) {
            let (from, to) = (sets[a], sets[b]);
            sets.iter_mut()
                .filter(|set| **set == from)
                .for_each(|set| *set = to);
        }
    };
    for condition in &conditions {
        (conjuncts((**condition).clone()).iter()).for_each(|one| join(&mut sets, one));
    }
    for condition in conditions {
        let is_whole = matches!(condition, Expr::Or(..));
        let mut made = Vec::new();
        for one in conjuncts(condition.clone()) {
            let taken = take_shared(one, |shared| {
                is_whole
                    || equates(shared, &names).is_some_and(|sides| {
                        let [(a, _), (b, _)] = sides;
                        let is_column =
                            |(_, side)| matches!(side, &Expr::Name(Name::Column { .. }));
                        sets[a] != sets[b] && sides.into_iter().all(is_column)
                    })
            });
            taken.iter().for_each(|one| join(&mut sets, one));
            made.extend(taken);
        }
        if let Some(made) = conjunction(made) {
            *condition = made;
        }
    }
}

/// The conjuncts that `one` is, where it is an OR, with those that each of its branches has, and
/// `takes` is true of, taken out of it.
fn take_shared<'a>(one: Expr<'a>, takes: impl Fn(&Expr<'a>) -> bool) -> Vec<Expr<'a>> {
    let mut branches = branches(&one);
    let ([first, others @ ..], true) = (&branches[..], matches!(one, Expr::Or(..))) else {
        return vec![one];
    };
    let shared = |one: &&Expr<'a>| others.iter().all(|branch| branch.contains(one)) && takes(one);
    let shared: Vec<_> = first.iter().filter(shared).cloned().collect();
    if shared.is_empty() {
        return vec![one];
    }
    for branch in &mut branches {
        branch.retain(|one| !shared.contains(one));
    }
    // A branch of those alone holds wherever they do.
    let rest: Option<Vec<_>> = branches.into_iter().map(conjunction).collect();
    let either = rest.and_then(|rest| {
        (rest.into_iter()).reduce(|left, right| Expr::Or(Box::new(left), Box::new(right)))
    });
    shared.into_iter().chain(either).collect()
}

/// The conjuncts of each branch of `expr`, an OR, or of `expr` alone.
fn branches<'a>(expr: &Expr<'a>) -> Vec<Vec<Expr<'a>>> {
    match expr {
        Expr::Or(left, right) => [branches(left), branches(right)].concat(),
        expr => vec![conjuncts(expr.clone())],
    }
}

/// `predicate`, each of its ORs with what it asks of each of `tables` alone after it ([`asked_of`]):
/// `(a.x AND b.y) OR (a.z AND b.w)` also `(a.x OR a.z) AND (b.y OR b.w)`. The OR stays, as those
/// two hold of more rows.
fn ask_each_table<'a>(predicate: &mut Expr<'a>, tables: &[Ident<'a>]) {
    let asked = conjuncts(predicate.clone()).into_iter().flat_map(|one| {
        let own = (tables.iter())
            .filter_map(|table| asked_of(*table, &one))
            .collect::<Vec<_>>();
        [one].into_iter().chain(own)
    });
    if let Some(asked) = conjunction(asked.collect()) {
        *predicate = asked;
    }
}

/// What `either`, an OR, asks of `table` alone: the OR of the plain tests ([`is_plain`]) each of
/// its branches has of it. `None` where a branch has none, whose rows may then be any, or `either`
/// reads no other table.
fn asked_of<'a>(table: Ident<'a>, either: &Expr<'a>) -> Option<Expr<'a>> {
    if !matches!(either, Expr::Or(..)) || reads_only(either, &[table]) {
        return None;
    }
    let own = |one: &Expr<'a>| {
        let of_table = reads_only(one, &[table]) && !reads_only(one, &[]);
        of_table && is_plain(one)
    };
    let asked: Option<Vec<_>> = (branches(either).into_iter())
        .map(|branch| conjunction(branch.into_iter().filter(own).collect()))
        .collect();
    (asked?.into_iter()).reduce(|left, right| Expr::Or(Box::new(left), Box::new(right)))
}

/// Whether `test` computes nothing of the columns it compares: it can't fail on a row, which it
/// is now asked of before a join that may drop that row, and a scan can run it.
pub(super) fn is_plain(test: &Expr<'_>) -> bool {
    match test {
        Expr::Name(Name::Column { .. }) | Expr::Int(_) | Expr::Number(_) | Expr::Str(_) => true,
        // `DATE '1994-01-01'`: a constant, which planning folds or refuses.
        Expr::Cast { expr, .. } => matches!(**expr, Expr::Int(_) | Expr::Number(_) | Expr::Str(_)),
        Expr::Compare { .. }
        | Expr::Like { .. }
        | Expr::Between { .. }
        | Expr::In { .. }
        | Expr::IsNull { .. }
        | Expr::Not(_)
        | Expr::And(..)
        | Expr::Or(..) => children(test).into_iter().all(is_plain),
        _ => false,
    }
}

/// How many tables and queries the INNER JOINs at the top of `source` join.
fn leaves(source: &Source<'_>) -> usize {
    match source {
        Source::Join(join) if join.kind == JoinKind::Inner => {
            leaves(&join.left.source) + leaves(&join.right.source)
        }
        _ => 1,
    }
}

/// The rows `source` is estimated to have, the joins of the queries in it ordered: a join's, those
/// of its larger side, as where each of its rows matches one of the other.
fn rows_of<'a: 's, 's>(source: &mut Source<'a>, scope: &Scope<'a, 's>) -> f64 {
    match source {
        Source::OneRow => 1.0,
        Source::Made(MadeRows::Values(rows)) => rows.len() as f64,
        // Of a few years' days: its values are not counted yet.
        Source::Made(MadeRows::Series(_)) => 1000.0,
        Source::Named(name) => find(*name, &scope.known).map_or(1.0, |table| table.rows),
        Source::Nested { query, .. } => order(query, scope),
        Source::Join(join) => {
            let left = rows_of(&mut join.left.source, scope);
            left.max(rows_of(&mut join.right.source, scope))
        }
        Source::SetOp(set_op) => {
            let operands = set_op.operands.iter_mut();
            let rows = operands.map(|operand| order(&mut operand.query, scope));
            match set_op.op {
                SetOpKind::Union | SetOpKind::UnionAll => rows.sum(),
                SetOpKind::Intersect | SetOpKind::Except => rows.fold(1.0, f64::max),
            }
        }
    }
}

fn find<'s>(name: Ident<'_>, known: &[Known<'s>]) -> Option<Known<'s>> {
    known.iter().rfind(|own| same_name(own.name, name)).copied()
}

/// The part of its rows `predicate` is taken to keep.
pub(super) fn keeps(predicate: &Expr<'_>) -> f64 {
    match predicate {
        Expr::Compare { op: CmpOp::Eq, .. } => EQUAL_KEEPS,
        _ => FILTER_KEEPS,
    }
}

/// A table or query the INNER JOINs of a query join.
pub(super) struct Leaf<'a, 's> {
    pub joined: Joined<'a>,
    /// The names that qualify its columns: several of an outer join's.
    pub names: Vec<Ident<'a>>,
    pub shape: Option<&'s TableShape<'s>>,
    /// Its rows, and those its own predicates are taken to keep.
    pub rows: f64,
    pub kept: f64,
}

/// An equality of a column or expression of one leaf with one of another.
pub(super) struct Link<'a> {
    pub leaves: [usize; 2],
    /// At most how many values the side of fewer has, each taken to be among the other's.
    values: f64,
    pub on: Expr<'a>,
    /// Whether one leaf looks the other's rows up by it ([`super::looked_up`]).
    pub looked_up: bool,
}

impl<'a> Link<'a> {
    /// The leaf that leaf `at` is joined to by this, and what of `at` and of that one it compares:
    /// `None` of a link of two others, or one that finds NULLs equal.
    pub fn from(&self, at: usize) -> Option<(usize, &Expr<'a>, &Expr<'a>)> {
        let Expr::Compare { left, right, .. } = &self.on else {
            return None;
        };
        match self.leaves {
            [a, b] if a == at => Some((b, left, right)),
            [a, b] if b == at => Some((a, right, left)),
            _ => None,
        }
    }
}

/// The INNER JOINs at the top of a query: what they join, the equalities of two of those, and
/// every other predicate.
pub(super) struct JoinGraph<'a, 's> {
    pub leaves: Vec<Leaf<'a, 's>>,
    pub links: Vec<Link<'a>>,
    /// The equalities that two of `links` imply, which no join has to ask ([`equated`]).
    pub equated: Vec<Link<'a>>,
    pub rest: Vec<Expr<'a>>,
}

/// What two of `links` that compare one column of a leaf equate of two others: of `a.k = b.k AND
/// b.k = c.k` that `a.k = c.k`, but for those that `links` have.
fn equated<'a>(links: &[Link<'a>]) -> Vec<Link<'a>> {
    let asked = |found: &Link<'a>| {
        let same = |link: &Link<'a>| {
            let [a, _] = found.leaves;
            link.from(a) == found.from(a)
        };
        links.iter().any(same)
    };
    let mut equated = Vec::new();
    for (at, one) in links.iter().enumerate() {
        for other in &links[at + 1..] {
            for shared in one.leaves {
                let Some(((a, own, left), (c, same, right))) =
                    one.from(shared).zip(other.from(shared))
                else {
                    continue;
                };
                let found = Link {
                    leaves: [a, c],
                    values: one.values.min(other.values),
                    on: Expr::compare(CmpOp::Eq, left.clone(), right.clone()),
                    looked_up: false,
                };
                if own == same && a != c && !asked(&found) {
                    equated.push(found);
                }
            }
        }
    }
    equated
}

impl<'a: 's, 's> JoinGraph<'a, 's> {
    fn of(query: &Written<'a>, scope: &Scope<'a, 's>) -> Self {
        let mut predicates = query.where_.clone().map_or_else(Vec::new, conjuncts);
        let mut leaves = Vec::new();
        let joined = Joined {
            source: query.from.source.clone(),
            alias: query.alias,
        };
        flatten(joined, scope, &mut leaves, &mut predicates);
        for leaf in &mut leaves {
            let own = predicates.iter().filter(|p| reads_only(p, &leaf.names));
            leaf.kept = (leaf.rows * own.map(keeps).product::<f64>()).max(1.0);
        }
        let (mut links, mut rest) = (Vec::new(), Vec::new());
        for predicate in predicates {
            match link(&predicate, &leaves) {
                Some((at, values)) => links.push(Link {
                    leaves: at,
                    values,
                    on: predicate,
                    looked_up: false,
                }),
                None => rest.push(predicate),
            }
        }
        Self {
            leaves,
            equated: equated(&links),
            links,
            rest,
        }
    }

    /// The leaves that another looks up ([`looked_up::trees`]), their links marked.
    fn look_up(&mut self, graph_rows: u64) -> Vec<Option<(usize, usize)>> {
        let by = looked_up::trees(self, graph_rows);
        for (_, link) in by.iter().flatten() {
            self.links[*link].looked_up = true;
        }
        by
    }

    /// Each leaf and those it looks up made one, as `by` has it: an equality of two in one is then
    /// asked of its rows.
    fn fold(&mut self, by: &[Option<(usize, usize)>]) {
        let root = |mut at: usize| {
            while let Some((from, _)) = by[at] {
                at = from;
            }
            at
        };
        let roots: Vec<_> = (0..by.len()).filter(|&at| by[at].is_none()).collect();
        let place = |at: usize| roots.partition_point(|&before| before < root(at));
        let folded = |&at: &usize| {
            let (joined, keeps) = looked_up::joined(at, self, by);
            let Leaf { shape, rows, .. } = self.leaves[at];
            Leaf {
                names: tables(&joined),
                joined,
                shape,
                rows,
                kept: (rows * keeps).max(1.0),
            }
        };
        self.leaves = roots.iter().map(folded).collect();
        for mut link in std::mem::take(&mut self.links) {
            link.leaves = link.leaves.map(place);
            match link {
                link if link.looked_up => {}
                link if link.leaves[0] == link.leaves[1] => self.rest.push(link.on),
                link => self.links.push(link),
            }
        }
    }
}

/// `query`'s INNER JOINs, those of `joins`, as one after another, in the order whose joins make the
/// fewest rows ([`sequence`]). Each equality of two leaves is in the ON of the join that first
/// has both, every other predicate in the WHERE. An outer join comes first, as it is a step wherever
/// it is, and a join of leaves before it would be one more. A leaf that nothing equates with those
/// before it comes last, unless every join has an ON as written, which may equate it with several:
/// `None` then, and `query` as it was. The rows it is estimated to have.
fn reorder<'a>(query: &mut Written<'a>, joins: JoinGraph<'a, '_>) -> Option<f64> {
    let on_each = on_each(&query.from.source);
    let JoinGraph {
        leaves,
        links,
        equated: _,
        rest,
    } = joins;

    let (sequence, rows) = sequence(&leaves, &links, on_each)?;
    if let Some(joined) = joined_in(&sequence, leaves, links) {
        query.from.source = joined.source;
    }
    query.where_ = conjunction(rest);
    Some(rows)
}

/// The places of `leaves` in the order whose joins should make the fewest rows in all, by `links`:
/// of the orders from each leaf ([`sequence_from`]), or from a side that is a JOIN already. The
/// smallest join of two is no guide by itself: TPC-H's nations and suppliers make the fewest rows,
/// and leave no way on but every row of lineitem. A leaf without a link is first only where none has
/// one, as every row of the next would be joined to it. With it, the rows it makes; `None` where a
/// leaf is linked to none of those before it and `on_each` asks that each is. Of orders that make as
/// many, it is the one from the leaf written first.
fn sequence(
    leaves: &[Leaf<'_, '_>],
    links: &[Link<'_>],
    on_each: bool,
) -> Option<(Vec<usize>, f64)> {
    let joins = |leaf: &Leaf<'_, '_>, looks_up: bool| matches!(&leaf.joined.source, Source::Join(join) if join.looked_up == looks_up);
    let outer = leaves.iter().position(|leaf| joins(leaf, false));
    // Equated with others already, if with none of these.
    let looks_up = |at: usize| joins(&leaves[at], true);
    let is_linked = |at: usize| links.iter().any(|link| link.leaves.contains(&at)) || looks_up(at);
    let none_is = !(0..leaves.len()).any(is_linked);
    let is_first = |&at: &usize| match outer {
        Some(outer) => at == outer,
        None => none_is || is_linked(at),
    };
    (0..leaves.len())
        .filter(is_first)
        .filter_map(|first| sequence_from(first, leaves, links, on_each))
        .min_by(|a, b| a.made.total_cmp(&b.made))
        .map(|best| (best.places, best.rows))
}

/// An order of joins: its leaves' places, the rows its last join makes, and those all of its joins
/// do.
struct Sequence {
    places: Vec<usize>,
    rows: f64,
    made: f64,
}

/// The order of `leaves` from `first`, each next one that which makes the fewest rows with those
/// before it, as [`sequence`] has it.
fn sequence_from(
    first: usize,
    leaves: &[Leaf<'_, '_>],
    links: &[Link<'_>],
    on_each: bool,
) -> Option<Sequence> {
    // The rows of a join of `rows` rows of the leaves `before` with leaf `at`: `None` where
    // nothing equates the two.
    let joined_rows = |rows: f64, before: &[usize], at: usize| -> Option<f64> {
        let between = links.iter().filter_map(|link| match link.leaves {
            [a, b] if a == at && before.contains(&b) => Some((b, link.values)),
            [a, b] if b == at && before.contains(&a) => Some((a, link.values)),
            _ => None,
        });
        let (values, other) = between.fold((None, 1.0), |(values, other), (leaf, own)| {
            let values: f64 = values.unwrap_or(1.0) * own;
            (Some(values), leaves[leaf].rows.max(other))
        });
        // Keys of several parts have no more values than the smaller table has rows.
        let values = values?.min(other).min(leaves[at].rows).max(1.0);
        Some((rows * leaves[at].kept / values).max(1.0))
    };
    let mut found = Sequence {
        places: vec![first],
        rows: leaves[first].kept,
        made: 0.0,
    };
    while found.places.len() < leaves.len() {
        let left = || (0..leaves.len()).filter(|at| !found.places.contains(at));
        let linked =
            left().filter_map(|at| Some((at, joined_rows(found.rows, &found.places, at)?)));
        let next = linked.min_by(|a, b| a.1.total_cmp(&b.1));
        if next.is_none() && on_each {
            return None;
        }
        let next = next.or_else(|| left().next().map(|at| (at, found.rows * leaves[at].kept)));
        let Some((at, joined)) = next else { break };
        found.places.push(at);
        found.rows = joined;
        found.made += joined;
    }
    Some(found)
}

/// `leaves` joined in the order of `sequence`, each link the ON of the first JOIN that has both
/// its leaves; `None` of no leaf.
fn joined_in<'a>(
    sequence: &[usize],
    leaves: Vec<Leaf<'a, '_>>,
    mut links: Vec<Link<'a>>,
) -> Option<Joined<'a>> {
    let mut leaves: Vec<_> = leaves.into_iter().map(|leaf| Some(leaf.joined)).collect();
    let mut source: Option<Joined<'a>> = None;
    for (count, &at) in sequence.iter().enumerate() {
        let Some(right) = leaves[at].take() else {
            continue;
        };
        let (own, others): (Vec<_>, Vec<_>) = (links.into_iter()).partition(|link| {
            link.leaves
                .iter()
                .all(|leaf| sequence[..=count].contains(leaf))
        });
        links = others;
        source = Some(match source {
            None => right,
            Some(left) => Joined {
                source: Source::Join(Box::new(Join {
                    using: Vec::new(),
                    kind: JoinKind::Inner,
                    left,
                    right,
                    on: conjunction(own.into_iter().map(|link| link.on).collect()),
                    swapped: false,
                    looked_up: false,
                })),
                alias: None,
            },
        });
    }
    source
}

/// Whether each of the INNER JOINs at the top of `source` has an ON.
fn on_each(source: &Source<'_>) -> bool {
    match source {
        Source::Join(join) if join.kind == JoinKind::Inner => {
            join.on.is_some() && on_each(&join.left.source) && on_each(&join.right.source)
        }
        _ => true,
    }
}

/// The leaves of the INNER JOINs at the top of `joined`, in the order written, onto `found`, and
/// the predicates of their ONs onto `predicates`.
fn flatten<'a: 's, 's>(
    mut joined: Joined<'a>,
    scope: &Scope<'a, 's>,
    found: &mut Vec<Leaf<'a, 's>>,
    predicates: &mut Vec<Expr<'a>>,
) {
    match joined.source {
        Source::Join(join) if join.kind == JoinKind::Inner => {
            predicates.extend(join.on.map_or_else(Vec::new, conjuncts));
            flatten(join.left, scope, found, predicates);
            flatten(join.right, scope, found, predicates);
        }
        _ => {
            let rows = rows_of(&mut joined.source, scope);
            let shape = match joined.source {
                Source::Named(name) => find(name, &scope.known).and_then(|table| table.shape),
                _ => None,
            };
            found.push(Leaf {
                names: tables(&joined),
                joined,
                shape,
                rows,
                kept: rows,
            });
        }
    }
}

/// The two of `leaves` that `predicate` equates, and [`Link::values`].
fn link(predicate: &Expr<'_>, leaves: &[Leaf<'_, '_>]) -> Option<([usize; 2], f64)> {
    let names: Vec<_> = leaves.iter().map(|leaf| &leaf.names[..]).collect();
    let [(a, left), (b, right)] = equates(predicate, &names)?;
    let values = values(left, &leaves[a]).min(values(right, &leaves[b]));
    Some(([a, b], values))
}

/// The two of `tables`, the names of each, that `predicate` equates, and its side of each.
fn equates<'e, 'a>(
    predicate: &'e Expr<'a>,
    tables: &[&[Ident<'a>]],
) -> Option<[(usize, &'e Expr<'a>); 2]> {
    let (Expr::Compare {
        op: CmpOp::Eq,
        left,
        right,
    }
    | Expr::Distinct {
        left,
        right,
        negated: true,
    }) = predicate
    else {
        return None;
    };
    let of = |expr: &Expr<'_>| {
        let at = tables.iter().position(|names| reads_only(expr, names));
        // An expression of no column is of every table.
        at.filter(|_| !reads_only(expr, &[]))
    };
    let (a, b) = (of(left)?, of(right)?);
    (a != b).then_some([(a, &**left), (b, &**right)])
}

/// At most how many values `expr`, of `leaf` alone, has.
fn values(expr: &Expr<'_>, leaf: &Leaf<'_, '_>) -> f64 {
    let bound = match (expr, leaf.shape) {
        (Expr::Name(Name::Column { column, .. }), Some(shape)) => (shape.columns.iter())
            .position(|name| same_name(Ident(name), *column))
            .and_then(|at| (shape.values)(at)),
        _ => None,
    };
    bound.map_or(leaf.rows, |bound| leaf.rows.min(bound as f64))
}

#[cfg(test)]
pub(super) mod tests;
