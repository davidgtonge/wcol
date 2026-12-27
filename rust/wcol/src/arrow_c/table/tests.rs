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

/// A table of two columns, the second of `name`, null if there is none, and `format`.
fn table_of(name: Option<&CStr>, format: &CStr) -> WcolResult<ArrowTable> {
    let field = |name: Option<&CStr>, format: &CStr| ArrowSchema {
        format: format.as_ptr(),
        name: name.map_or(std::ptr::null(), CStr::as_ptr),
        ..ArrowSchema::NONE
    };
    let mut fields = [field(Some(c"n"), c"l"), field(name, format)];
    let mut children = fields.each_mut().map(|field| field as *mut ArrowSchema);
    ArrowTable::empty(&ArrowSchema {
        n_children: 2,
        children: children.as_mut_ptr(),
        ..field(None, c"+s")
    })
}

#[test]
fn a_name_that_is_not_utf_8_is_refused() {
    let why = table_of(Some(c"caf\xe9"), c"l").err().expect("refused");
    assert_eq!(why.class(), ErrorClass::BadInput);
    assert!(why.as_str().starts_with("column 2 of 2: "), "{why}");
    assert!(why.as_str().ends_with("not UTF-8"), "{why}");
    // The interface lets a name be null.
    for name in [Some(c"caf\u{e9}"), Some(c""), None] {
        assert!(table_of(name, c"l").is_ok(), "{name:?}");
    }
}

/// Unlike one that WCOL does not know, which is refused once a query reads the column.
#[test]
fn a_type_that_is_not_utf_8_is_refused() {
    let why = table_of(Some(c"a"), c"\xe9").err().expect("refused");
    assert_eq!(why.class(), ErrorClass::BadInput);
    assert!(why.as_str().starts_with("column 2 of 2: "), "{why}");
    assert!(table_of(Some(c"a"), c"unknown").is_ok());
}
