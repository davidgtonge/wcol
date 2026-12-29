//! A table named with its schema, `staging.orders`, as the one name `"staging"."orders"`, however
//! the query spells it. No table, WITH query or alias named alone has that name, as the lexer gives
//! no name with a quote in it. So what follows the parser tells tables apart as it always does.

use super::Ident;

const SEPARATOR: &str = "\".\"";

/// The name of the table whose own name is the last of `parts`, after those of what it is in.
pub fn with_schema(parts: &[&str]) -> String {
    format!("\"{}\"", parts.join(SEPARATOR))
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
