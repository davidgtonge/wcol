//! A table named with its schema, `staging.orders`, as the one name `"staging"."orders"`, however
//! the query spells it. No table, WITH query or alias named alone has that name, as the lexer gives
//! no name with a quote in it. So what follows the parser tells tables apart as it always does.

use super::lower::same_name;
use super::walk::nested_mut;
use super::{Ident, Source, Written};

const SEPARATOR: &str = "\".\"";

/// The name of the table whose own name is the last of `parts`, after those of what it is in.
pub(super) fn with_schema(parts: &[&str]) -> String {
    format!("\"{}\"", parts.join(SEPARATOR))
}

/// The name of `table` in the schema `home`, which starts with its catalog: its own if that is empty.
pub fn at_home(home: &[String], table: &str) -> String {
    if home.is_empty() {
        return table.into();
    }
    let parts: Vec<_> = home.iter().map(String::as_str).chain([table]).collect();
    with_schema(&parts)
}

/// Whether `path` is `home`, or the last of it.
pub(super) fn is_end_of(path: &[&str], home: &[String]) -> bool {
    (home.len().checked_sub(path.len())).is_some_and(|from| {
        (home[from..].iter().zip(path)).all(|(home, name)| home.eq_ignore_ascii_case(name))
    })
}

/// Calls `visit` on the name of each table that `query`, and each query in it, reads: not on a name
/// that is a WITH query's there, of those `around` it or its own.
pub(super) fn visit_tables<'a>(
    query: &mut Written<'a>,
    around: &[Ident<'a>],
    visit: &mut impl FnMut(&mut Ident<'a>),
) {
    let own: Vec<_> = query.from.with.iter().map(|cte| cte.name).collect();
    let mut with = around.to_vec();
    // Its WITH queries come first, and each sees those before it.
    for (at, (_, nested)) in nested_mut(query).into_iter().enumerate() {
        visit_tables(nested, &with, visit);
        with.extend(own.get(at));
    }
    let mut sources = vec![&mut query.from.source];
    while let Some(source) = sources.pop() {
        match source {
            Source::Named(name) if !with.iter().any(|with| same_name(*with, *name)) => visit(name),
            Source::Join(join) => sources.extend([&mut join.left.source, &mut join.right.source]),
            _ => {}
        }
    }
}

/// Whether `name` is a table's with its schema's.
pub(super) fn is_with_schema(name: &str) -> bool {
    name.starts_with('"')
}

/// The parts of `name`, a table's own the last.
pub(super) fn parts(name: &str) -> impl Iterator<Item = &str> {
    name.trim_matches('"').split(SEPARATOR)
}

/// The table's own name, of its `name` with its schema's or alone.
pub(super) fn own_name(name: Ident<'_>) -> Ident<'_> {
    match is_with_schema(name.0) {
        true => parts(name.0).last().map_or(name, Ident),
        false => name,
    }
}
