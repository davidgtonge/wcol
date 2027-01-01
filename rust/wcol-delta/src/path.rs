//! The paths a log names files by: URIs, whose escapes stand for bytes of the name.

use crate::{malformed, unsupported, Error};

/// The file that `uri`, as an action holds it, names within the table's folder. One outside it is
/// refused: a table would else have its reader open any file of the machine.
pub(crate) fn within_table(uri: &str) -> Result<String, Error> {
    if uri.starts_with('/') || has_scheme(uri) {
        return Err(unsupported(
            "a file named by its whole path, as a shallow clone names another table's",
        ));
    }
    if uri.contains(['?', '#']) {
        return Err(malformed("a file's path with a query or a fragment"));
    }
    let path = unescaped(uri)?;
    if path.contains('\0') {
        return Err(malformed("a file's path with a NUL"));
    }
    // A backslash separates names on Windows alone, where no name may have one.
    let names = || path.split(['/', '\\']);
    if path.starts_with(['/', '\\']) || names().any(|name| name == "..") {
        return Err(unsupported("a file outside the table's folder"));
    }
    if names().any(|name| matches!(name, "" | ".")) {
        return Err(malformed("a file's path without a name in it"));
    }
    Ok(path)
}

/// Whether `uri` starts with a scheme, as `s3://bucket/key` and `file:/key` do.
fn has_scheme(uri: &str) -> bool {
    let Some((scheme, _)) = uri.split_once(':') else {
        return false;
    };
    let in_scheme = |byte: u8| byte.is_ascii_alphanumeric() || b"+-.".contains(&byte);
    scheme.starts_with(|first: char| first.is_ascii_alphabetic()) && scheme.bytes().all(in_scheme)
}

fn unescaped(uri: &str) -> Result<String, Error> {
    let wrong = || malformed("a file's path with a wrong escape");
    let mut parts = uri.as_bytes().split(|&byte| byte == b'%');
    let mut bytes = parts.next().unwrap_or_default().to_vec();
    for part in parts {
        let (digits, rest) = part.split_first_chunk::<2>().ok_or_else(wrong)?;
        let digit = |byte: u8| char::from(byte).to_digit(16).ok_or_else(wrong);
        bytes.push((digit(digits[0])? * 16 + digit(digits[1])?) as u8);
        bytes.extend_from_slice(rest);
    }
    String::from_utf8(bytes).map_err(|_| wrong())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_path_is_what_its_escapes_stand_for() {
        for (uri, path) in [
            ("part-0.parquet", "part-0.parquet"),
            ("a%20b/c%2Bd.parquet", "a b/c+d.parquet"),
            ("a+b.parquet", "a+b.parquet"),
            // A folder of a partition, whose name has escapes of its own.
            (
                "at=2026-01-01%2010%253A00/p.parquet",
                "at=2026-01-01 10%3A00/p.parquet",
            ),
            ("caf%C3%A9.parquet", "café.parquet"),
            ("t=a:b/p.parquet", "t=a:b/p.parquet"),
            ("..a/b..parquet", "..a/b..parquet"),
        ] {
            assert_eq!(within_table(uri).as_deref(), Ok(path), "{uri}");
        }
    }

    #[test]
    fn a_path_out_of_the_tables_folder_is_refused() {
        for uri in [
            "/etc/passwd",
            "%2Fetc/passwd",
            "../other/p.parquet",
            "a/../../p.parquet",
            "%2e%2E/p.parquet",
            "a/..",
            "..%5Cp.parquet",
            "s3://bucket/p.parquet",
            "file:/p.parquet",
            "C:/p.parquet",
        ] {
            let read = within_table(uri);
            assert!(
                matches!(read, Err(Error::Unsupported(_))),
                "{uri}: {read:?}"
            );
        }
    }

    #[test]
    fn a_path_that_names_no_file_is_malformed() {
        for uri in [
            "", "a//b", "./a", "a/", "a%", "a%2", "a%zz", "a%+1", "a%ff", "a%00", "a?b", "a#b",
        ] {
            let read = within_table(uri);
            assert!(matches!(read, Err(Error::Malformed(_))), "{uri}: {read:?}");
        }
    }
}
