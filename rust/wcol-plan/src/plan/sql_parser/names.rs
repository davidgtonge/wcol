//! The names the rewrites make up, which no query may write.

use super::Ident;
use std::cell::OnceCell;

/// Names the rewrites make up (`#g0`, `#w0`, `#0`), kept beside the SQL so that a syntax tree
/// borrows them as it borrows the SQL: a list of cells, as a name handed out must stay put
/// while the next is added.
#[derive(Default)]
pub struct Names {
    name: OnceCell<Box<str>>,
    rest: OnceCell<Box<Names>>,
}

impl Names {
    /// `names`, kept so too, as one: a table may have thousands.
    pub(super) fn add_all(&self, names: &[Ident<'_>]) -> impl Iterator<Item = Ident<'_>> {
        let mut rest = self.add(names.iter().map(|name| name.0).collect()).0;
        let lengths: Vec<_> = names.iter().map(|name| name.0.len()).collect();
        lengths.into_iter().map(move |length| {
            let (name, after) = rest.split_at(length);
            rest = after;
            Ident(name)
        })
    }

    /// `name`, kept as long as these names are.
    pub(super) fn add(&self, name: String) -> Ident<'_> {
        if self.name.get().is_some() {
            return self.rest.get_or_init(Box::default).add(name);
        }
        Ident(self.name.get_or_init(|| name.into()))
    }

    /// [`Self::add`] of a `name` the rewrites make up, which a query may not write
    /// ([`is_made_up`]).
    pub(super) fn made_up(&self, name: String) -> Ident<'_> {
        debug_assert!(is_made_up(&name), "{name} is not one of MADE_UP");
        self.add(name)
    }

    /// A name no other here is: `stem` and how many names there are. No name [`Self::add`]ed is
    /// such a stem and a number, so a table or column named so is told from any other.
    pub(super) fn fresh(&self, stem: &str) -> Ident<'_> {
        self.made_up(format!("{stem}{}", self.len()))
    }

    fn len(&self) -> usize {
        let rest = self.rest.get().map_or(0, |rest| rest.len());
        usize::from(self.name.get().is_some()) + rest
    }
}

/// What the names the rewrites make up begin with, past their `#`: most then have a number, or
/// two with a point between them.
const MADE_UP: [&str; 18] = [
    "", "a", "all", "between", "g", "high", "j", "k", "o", "q", "r", "s", "side", "t", "u", "upto",
    "v", "w",
];

/// Whether `name`, in either case, is one that the rewrites make up. Any other of `#`, such as
/// `# of rows`, is a query's to write.
pub(super) fn is_made_up(name: &str) -> bool {
    name.strip_prefix('#').is_some_and(|name| {
        let stem = name.trim_end_matches(|c: char| c.is_ascii_digit() || c == '.');
        !name.is_empty() && MADE_UP.iter().any(|own| own.eq_ignore_ascii_case(stem))
    })
}
