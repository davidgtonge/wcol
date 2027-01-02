//! Plain values on the wire, each as one byte.

/// A function that writes a value of a type as its tag, and one that reads it, from one list of
/// the two. The writer matches every value, so that one without a tag does not compile.
macro_rules! tagged {
    (
        $vis:vis $push:ident, $read:ident: $of:ty, $what:literal {
            $($tag:literal => $($value:ident)::+ $(($inner:path))?),+ $(,)?
        }
    ) => {
        $vis fn $push(out: &mut Vec<u8>, value: $of) {
            out.push(match value {
                $($($value)::+ $(($inner))? => $tag,)+
            });
        }

        $vis fn $read(
            cur: &mut $crate::program::cursor::Cursor<'_>,
        ) -> Result<$of, $crate::program::error::Malformed> {
            Ok(match cur.u8()? {
                $($tag => $($value)::+ $(($inner))?,)+
                tag => return $crate::program::error::unknown($what, tag),
            })
        }
    };
}
pub(crate) use tagged;
