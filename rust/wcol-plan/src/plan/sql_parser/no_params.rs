//! `params` in a Wasm host, which takes none: there is no such thing as one, so the compiler leaves
//! out what would read it.

use std::convert::Infallible;
use std::marker::PhantomData;

use super::{Ident, Names, Sql, Value, Written};
use wcol_data::error::WcolResult;

pub type Params = Infallible;

/// As on a native host, but that nothing makes one.
#[derive(Debug, Clone, PartialEq)]
pub struct Param<'a> {
    pub(super) at: usize,
    pub(super) name: Ident<'a>,
    pub(super) value: &'a Value,
    none: Infallible,
}

/// No parameters.
#[derive(Clone, Default)]
pub struct Bound<'a>(PhantomData<Param<'a>>);

impl<'a> Bound<'a> {
    pub fn at(&self, _: usize) -> Option<Param<'a>> {
        None
    }
}

pub(crate) fn bind<'a>(_: Sql<'a>, _: &'a Names) -> WcolResult<Bound<'a>> {
    Ok(Bound::default())
}

pub(crate) fn set_params<'a>(_: &mut Written<'a>, _: Option<&'a Names>) {}
