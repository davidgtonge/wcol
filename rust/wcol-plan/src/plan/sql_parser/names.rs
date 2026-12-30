//! The names the rewrites make up, which no query may write.

use super::Ident;
use std::cell::OnceCell;
use std::fmt::Display;

/// Defines [`Stem`], so that none can be left out of what [`is_made_up`] knows.
macro_rules! stems {
    ($($stem:ident = $text:literal,)*) => {
        /// What a name the rewrites make up begins with: most then have a number, or two with a
        /// point between them.
        #[derive(Clone, Copy)]
        pub(super) enum Stem {
            $($stem,)*
        }

        impl Stem {
            const ALL: &[Self] = &[$(Self::$stem,)*];

            pub(super) const fn text(self) -> &'static str {
                match self {
                    $(Self::$stem => $text,)*
                }
            }
        }
    };
}

stems! {
    Column = "#",
    Apart = "#a",
    All = "#all",
    Between = "#between",
    Group = "#g",
    High = "#high",
    Join = "#j",
    Key = "#k",
    One = "#one",
    Outer = "#o",
    Qualify = "#q",
    Row = "#r",
    Subquery = "#s",
    Side = "#side",
    Table = "#t",
    Unnamed = "#u",
    Unnest = "#unnest",
    UpTo = "#upto",
    Value = "#v",
    Window = "#w",
}

impl Stem {
    /// The name that is the stem alone.
    pub(super) const fn name(self) -> Ident<'static> {
        Ident(self.text())
    }
}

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

    /// The name of `stem` and `number`, or two numbers with a point between them.
    pub(super) fn made_up(&self, stem: Stem, number: impl Display) -> Ident<'_> {
        self.add(format!("{}{number}", stem.text()))
    }

    /// A name no other here is: `stem` and how many names there are. No name [`Self::add`]ed is
    /// such a stem and a number, so a table or column named so is told from any other.
    pub(super) fn fresh(&self, stem: Stem) -> Ident<'_> {
        self.made_up(stem, self.len())
    }

    fn len(&self) -> usize {
        let rest = self.rest.get().map_or(0, |rest| rest.len());
        usize::from(self.name.get().is_some()) + rest
    }
}

/// Whether `name`, in either case, is one that the rewrites make up. Any other of `#`, such as
/// `# of rows`, is a query's to write.
pub(super) fn is_made_up(name: &str) -> bool {
    let stem = name.trim_end_matches(|c: char| c.is_ascii_digit() || c == '.');
    name != "#"
        && Stem::ALL
            .iter()
            .any(|own| own.text().eq_ignore_ascii_case(stem))
}
