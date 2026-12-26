use super::*;
use wcol_data::error::{ErrorClass, WcolResult};

/// `bytes` damaged: cut short anywhere they are refused, and with any byte changed they are read
/// as something else or refused. Each refusal is a bug that says it is of `program`, or of the
/// header before its kind is known.
pub(crate) fn assert_refuses_damage<T>(
    program: &str,
    bytes: &[u8],
    decode: impl Fn(&[u8]) -> WcolResult<T>,
) {
    let named = |error: WcolError| {
        let text = error.as_str();
        assert!(
            text.contains(program) || text.starts_with("program header: "),
            "{text}"
        );
        assert_eq!(error.class(), ErrorClass::Bug, "{text}");
    };
    assert!(decode(bytes).is_ok());
    for len in 0..bytes.len() {
        named(decode(&bytes[..len]).err().expect("read, though cut short"));
    }
    for at in 0..bytes.len() {
        for flip in [1, 0x80, 0xff] {
            let mut damaged = bytes.to_vec();
            damaged[at] ^= flip;
            if let Err(error) = decode(&damaged) {
                named(error);
            }
        }
    }
}

#[test]
fn an_error_names_its_program_and_what_was_wrong_with_it() {
    let said = |program: ProgramKind, why| WcolError::from(program.malformed(why)).to_string();
    let tag = Malformed::UnknownTag {
        what: "scan output",
        tag: 9,
    };
    assert_eq!(
        said(ProgramKind::Scan, tag),
        "scan program: 9 is no scan output"
    );
    assert_eq!(
        said(ProgramKind::Join, Malformed::CutShort),
        "join program: cut short"
    );
    assert_eq!(
        said(ProgramKind::Finalise, Malformed::Version(3)),
        "finaliser program: version 3 is not the one read here"
    );
}
