use super::*;
use crate::program::stream_program::plan_header;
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
    for damaged in changed(bytes, 0) {
        if let Err(error) = decode(&damaged) {
            named(error);
        }
    }
}

/// `bytes`, a whole `program`, written in the next version is refused as that, whatever its
/// layout would be: the version comes before anything it speaks for.
pub(crate) fn assert_refuses_version<T>(
    program: &str,
    bytes: &[u8],
    decode: impl Fn(&[u8]) -> WcolResult<T>,
) {
    let header = plan_header(bytes[5], bytes[6]);
    assert_eq!(bytes[..header.len()], header);
    let (written, expected) = (bytes[6] + 1, bytes[6]);
    let refused = decode(&[&bytes[..6], &[written]].concat());
    let why = format!("{program}: version {written}, expected {expected}");
    assert_eq!(refused.err().unwrap().as_str(), why);
}

/// `bytes` with one byte changed, for each at `from` or past it.
pub(crate) fn changed(bytes: &[u8], from: usize) -> impl Iterator<Item = Vec<u8>> + '_ {
    let flips = |at| [1, 0x80, 0xff].map(|flip| (at, flip));
    (from..bytes.len()).flat_map(flips).map(|(at, flip)| {
        let mut damaged = bytes.to_vec();
        damaged[at] ^= flip;
        damaged
    })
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
        said(
            ProgramKind::Finalise,
            Malformed::Version {
                written: 3,
                expected: 12
            }
        ),
        "finaliser program: version 3, expected 12"
    );
}
