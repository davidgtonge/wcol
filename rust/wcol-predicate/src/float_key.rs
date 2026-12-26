//! DuckDB's DOUBLE total order, which is `wcol-data`'s ([`wcol_data::float_key`]), under the
//! path the kernels' callers name; and the floats a text literal names.

pub use wcol_data::float_key::{canonical_f64, float_key, key_to_f64, CANON_NAN_BITS};

#[inline]
/// The float a text literal names (`'NaN'`, `'inf'`, `'-Infinity'`), as DuckDB reads them.
pub fn float_text_literal(text: &str) -> Option<f64> {
    match text.trim().to_ascii_lowercase().as_str() {
        "nan" => Some(f64::NAN),
        "inf" | "+inf" | "infinity" | "+infinity" => Some(f64::INFINITY),
        "-inf" | "-infinity" => Some(f64::NEG_INFINITY),
        _ => None,
    }
}
