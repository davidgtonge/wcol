use super::*;

/// One of another width, read as if it were of 128 bits, would give other values.
#[test]
fn a_decimal_is_read_only_if_its_width_is_none_or_128() {
    let read = |format| parameterised(format).map(|(layout, ..)| layout);
    for format in ["d:10,2", "d:10,2,128"] {
        assert_eq!(read(format), Some(Layout::I128), "{format}");
    }
    for format in [
        "d:10,2,256",
        "d:10,2,64",
        "d:10,2,",
        "d:10,2,wide",
        "d:10,2,128,1",
    ] {
        assert_eq!(read(format), None, "{format}");
    }
}
