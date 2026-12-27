//! What the command is asked for ([`Args`]), and what that takes of the machine ([`Takes`]).

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf, MAIN_SEPARATOR};
use std::thread;
use std::time::Duration;

use wcol_data::catalog::Logical;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::job::{source_type, SOURCE_TYPES};

use crate::export::{Options, Target};
use crate::query::is_elsewhere;
use wcol_host::usable_memory::{budget_of, usable_memory};

/// Rows an answer may hold before it is cut short and marked truncated, unless `--row-cap` says.
const ROW_CAP: u32 = 100_000;
pub(super) const USAGE: &str =
    "usage: wcol <file.parquet | file.csv> | --source NAME=FILE,... <sql> \
                     [--threads N] [--nodes N] [--table NAME] [--memory BYTES] [--share N] \
                     [--row-cap N] [--timeout SECONDS] [--types COLUMN=TYPE,...] \
                     [--output FILE | --output FOLDER/ [--partition-by COLUMN,...] \
                     [--target-file-bytes N]] [--target-row-group-rows N]
       wcol --help | --version";
/// The release's tag, which its workflow gives the build: no file here holds a version.
const VERSION: &str = match option_env!("WCOL_VERSION") {
    Some(tag) => tag,
    None => "development build",
};

pub(super) struct Args {
    /// Each table's files, by its name.
    pub tables: BTreeMap<String, Vec<PathBuf>>,
    pub sql: String,
    pub table: String,
    /// None is this process's share of the cores.
    pub threads: Option<usize>,
    /// How many such processes run at once: at least one.
    pub share: usize,
    /// None is as many as suit the files ([`Tables::scans`](crate::query::Tables::scans)).
    pub nodes: Option<u32>,
    /// None is this process's share of the memory.
    pub memory: Option<u64>,
    pub row_cap: u32,
    /// How long the process may run, if it is limited.
    pub timeout: Option<Duration>,
    pub types: BTreeMap<String, Logical>,
    /// Where the answer goes as Parquet; none prints it as JSON.
    pub output: Option<(Target, Options)>,
}

impl Args {
    /// Whether a CSV file is read as one split: `--nodes 1` asks for it, one thread does not.
    pub fn uncut(&self) -> bool {
        self.nodes == Some(1)
    }
}

/// What a query takes of the machine.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Takes {
    /// Its workers; 0 runs the single-thread executor.
    pub threads: usize,
    /// Bytes each of its graphs runs within.
    pub budget: u64,
}

/// What `args` take of the machine: what they ask for, or else their share of its cores and of
/// `budget_of` the memory this process may use. The machine is asked only what they do not say.
pub(super) fn takes(args: &Args) -> WcolResult<Takes> {
    let cores = || thread::available_parallelism().map_or(1, |n| n.get());
    let budget = match args.memory {
        Some(bytes) => bytes,
        None => {
            let why = "cannot read the machine's memory: give --memory";
            let unknown = || WcolError::new(ErrorClass::BadInput, why);
            budget_of(usable_memory().ok_or_else(unknown)?, args.share as u64)
        }
    };
    Ok(Takes {
        threads: (args.threads).unwrap_or_else(|| (cores() / args.share).max(1)),
        budget,
    })
}

/// The answer when `args` ask of the command itself.
pub(super) fn about(args: &[OsString]) -> Option<String> {
    let [flag] = args else {
        return None;
    };
    match flag.to_str() {
        Some("--help" | "-h") => Some(USAGE.into()),
        Some("--version") => Some(format!("wcol {VERSION}")),
        _ => None,
    }
}

/// The arguments, of which the name of a file may be any bytes, as on Unix it may, and no other.
pub(super) fn parse_args(mut args: impl Iterator<Item = OsString>) -> Result<Args, String> {
    let mut positional = Vec::new();
    let mut table = "hits".to_string();
    let mut tables = BTreeMap::new();
    let mut threads = None;
    let mut share = 1;
    let mut nodes = None;
    let mut memory = None;
    let mut row_cap = ROW_CAP;
    let mut timeout = None;
    let mut types = BTreeMap::new();
    let mut output = None;
    let mut options = Options::default();
    let number = |value: Option<OsString>, flag: &str| {
        value
            .and_then(|v| v.to_str()?.parse::<usize>().ok())
            .ok_or(format!("{flag} needs a number"))
    };
    let small = |value: Option<OsString>, flag: &str| {
        u32::try_from(number(value, flag)?).map_err(|_| format!("{flag} is at most {}", u32::MAX))
    };
    while let Some(arg) = args.next() {
        match arg.to_str().unwrap_or_default() {
            "--threads" => threads = Some(number(args.next(), "--threads")?),
            "--share" => share = number(args.next(), "--share")?,
            "--nodes" => nodes = Some(small(args.next(), "--nodes")?),
            "--table" => table = text(args.next().ok_or("--table needs a name")?)?,
            "--memory" => memory = Some(number(args.next(), "--memory")? as u64),
            "--row-cap" => row_cap = small(args.next(), "--row-cap")?,
            "--timeout" => {
                let seconds = number(args.next(), "--timeout")? as u64;
                if seconds == 0 {
                    return Err("--timeout must be positive".into());
                }
                timeout = Some(Duration::from_secs(seconds));
            }
            "--source" => {
                let source = args.next().ok_or("--source needs NAME=FILE,...")?;
                let (name, files) = parse_source(&source)?;
                if tables.insert(name.clone(), files).is_some() {
                    return Err(format!("--source: table {name} is given twice"));
                }
            }
            "--types" => {
                types = parse_types(&text(args.next().ok_or("--types needs a list")?)?)?;
            }
            "--output" => output = Some(args.next().ok_or("--output needs a file or folder")?),
            "--partition-by" => {
                let list = text(args.next().ok_or("--partition-by needs a list")?)?;
                options.partition_by = list.split(',').map(str::to_string).collect();
            }
            "--target-file-bytes" => {
                options.target_file_bytes =
                    Some(number(args.next(), "--target-file-bytes")? as u64);
            }
            "--target-row-group-rows" => {
                options.target_row_group_rows =
                    Some(small(args.next(), "--target-row-group-rows")?);
            }
            "--help" | "-h" | "--version" => return Err(USAGE.into()),
            _ => match unknown_option(&arg) {
                Some(why) => return Err(why),
                None => positional.push(arg),
            },
        }
    }
    let mut positional = positional.into_iter();
    let given = [positional.next(), positional.next(), positional.next()];
    let sql = text(match (given, tables.is_empty()) {
        ([Some(path), Some(sql), None], true) => {
            tables.insert(table.clone(), vec![path.into()]);
            sql
        }
        ([Some(sql), None, None], false) => sql,
        _ => return Err(USAGE.to_string()),
    })?;
    if !types.is_empty() && !tables.contains_key(&table) {
        return Err(format!(
            "--types types table {table}, which no --source names"
        ));
    }
    if sql.trim().is_empty() {
        return Err("the query is empty".into());
    }
    if nodes == Some(0) {
        return Err("--nodes must be positive".into());
    }
    if share == 0 {
        return Err("--share must be positive".into());
    }
    Ok(Args {
        tables,
        sql,
        table,
        threads,
        share,
        nodes,
        memory,
        row_cap,
        timeout,
        types,
        output: parse_output(output, options)?,
    })
}

/// Why `arg`, which is no option there is, is refused if it was meant as one: what starts with `-`
/// and has a space in it is a query, which starts with a comment. A value after `=` is not
/// repeated, as it may be a URL with a signature.
fn unknown_option(arg: &OsStr) -> Option<String> {
    let arg = arg.to_str()?;
    if !arg.starts_with('-') || arg == "-" || arg.contains(char::is_whitespace) {
        return None;
    }
    Some(match arg.split_once('=') {
        Some((option, _)) => format!("{option}=…: an option's value comes after a space, not ="),
        None => format!("unknown option {arg}"),
    })
}

/// An argument that is no file's name.
fn text(arg: OsString) -> Result<String, String> {
    arg.into_string()
        .map_err(|arg| format!("not UTF-8: {}", arg.display()))
}

/// `text` cut at each `at` into at most `most` parts, as [`str::splitn`] cuts one.
#[expect(unsafe_code, reason = "std cuts no `OsStr`")]
fn cut(text: &OsStr, most: usize, at: char) -> impl Iterator<Item = &OsStr> {
    assert!(at.is_ascii());
    let parts = text
        .as_encoded_bytes()
        .splitn(most, move |byte| char::from(*byte) == at);
    // SAFETY: an `OsStr`'s encoding may be cut before and after a character of ASCII, whose byte
    // is no part of another.
    parts.map(|part| unsafe { OsStr::from_encoded_bytes_unchecked(part) })
}

/// `orders=a.parquet,b.parquet` as a table's name and its files. A failure does not say what was
/// given, which may be a signed URL.
pub fn parse_source(source: &OsStr) -> Result<(String, Vec<PathBuf>), String> {
    let mut parts = cut(source, 2, '=');
    let name = parts.next().and_then(OsStr::to_str);
    let name = name.filter(|name| !name.is_empty() && !name.contains("://"));
    let files = parts.next().map(|files| cut(files, usize::MAX, ','));
    let files: Vec<PathBuf> = files.into_iter().flatten().map(PathBuf::from).collect();
    match name {
        Some(name) if !files.is_empty() && files.iter().all(|file| *file != *"") => {
            Ok((name.into(), files))
        }
        _ => Err("--source takes NAME=FILE,...: a table's name, then its files".into()),
    }
}

/// Where `--output` sends the answer: a folder if its name ends in a separator or its files are
/// split by `--partition-by`, else one file.
fn parse_output(
    output: Option<OsString>,
    options: Options,
) -> Result<Option<(Target, Options)>, String> {
    let Some(name) = output else {
        return match options {
            Options {
                target_file_bytes: None,
                target_row_group_rows: None,
                partition_by,
            } if partition_by.is_empty() => Ok(None),
            _ => Err("--partition-by and the --target options are --output's".into()),
        };
    };
    if is_elsewhere(Path::new(&name)) {
        return Err("--output writes to this machine only, not to S3 or a URL".into());
    }
    if options.target_file_bytes == Some(0) || options.target_row_group_rows == Some(0) {
        return Err("--target-file-bytes and --target-row-group-rows must be positive".into());
    }
    let end = name.as_encoded_bytes().last().copied().map(char::from);
    let ends_a_folder = end.is_some_and(|end| end == '/' || end == MAIN_SEPARATOR);
    let folder = ends_a_folder || !options.partition_by.is_empty();
    if !folder && options.target_file_bytes.is_some() {
        return Err(
            "--target-file-bytes is for a folder of files: end --output's name in /".into(),
        );
    }
    let target = match folder {
        true => Target::Folder(name.into()),
        false => Target::File(name.into()),
    };
    Ok(Some((target, options)))
}

/// `EventDate=DATE,EventTime=TIMESTAMP_S` as a source's `types`.
pub fn parse_types(list: &str) -> Result<BTreeMap<String, Logical>, String> {
    let typed = |item: &str| {
        let (column, ty) = item
            .split_once('=')
            .ok_or_else(|| format!("--types takes COLUMN=TYPE, not {item:?}"))?;
        let ty =
            source_type(ty).ok_or_else(|| format!("--types: {column} must be {SOURCE_TYPES}"))?;
        Ok((column.to_string(), ty))
    };
    list.split(',').map(typed).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parsing_asks_the_machine_nothing_and_what_is_asked_for_is_taken() {
        let parse = |more: &[&str]| {
            let args = [&["a.parquet", "SELECT 1"], more].concat();
            parse_args(args.into_iter().map(OsString::from)).unwrap()
        };
        let unsaid = parse(&["--share", "4"]);
        assert_eq!(
            (unsaid.threads, unsaid.share, unsaid.memory),
            (None, 4, None)
        );
        assert!(!unsaid.uncut());

        let said = parse(&["--threads", "3", "--memory", "1000", "--nodes", "1"]);
        let taken = Takes {
            threads: 3,
            budget: 1000,
        };
        assert_eq!(takes(&said).unwrap(), taken);
        assert!(said.uncut());
    }

    #[test]
    fn an_option_that_there_is_not_is_named_and_its_value_is_not() {
        let refused = |arg: &str| {
            let args = ["a.parquet", "SELECT 1", arg, "3"].map(OsString::from);
            parse_args(args.into_iter()).err().unwrap()
        };
        assert_eq!(refused("--thread"), "unknown option --thread");
        assert_eq!(refused("-t"), "unknown option -t");
        let equals = "--source=…: an option's value comes after a space, not =";
        assert_eq!(refused("--source=t=https://a.b/c?signature=d"), equals);
        for usage in ["--help", "--version", "-"] {
            assert_eq!(refused(usage), USAGE);
        }
    }

    #[test]
    fn a_query_may_start_with_a_comment() {
        for sql in ["-- all of them\nSELECT 1", "--all\nSELECT 1"] {
            let args = ["a.parquet", sql].map(OsString::from);
            assert_eq!(parse_args(args.into_iter()).unwrap().sql, sql);
        }
    }

    #[test]
    fn a_count_past_32_bits_is_refused() {
        for flag in ["--nodes", "--row-cap", "--target-row-group-rows"] {
            let args = ["a.parquet", "SELECT 1", flag, "4294967297"].map(OsString::from);
            let why = parse_args(args.into_iter()).err();
            assert_eq!(why, Some(format!("{flag} is at most 4294967295")));
        }
    }

    #[test]
    fn none_of_what_must_be_some_is_refused() {
        for flag in ["--share", "--nodes", "--timeout"] {
            let args = ["a.parquet", "SELECT 1", flag, "0"].map(OsString::from);
            let why = parse_args(args.into_iter()).err();
            assert_eq!(why, Some(format!("{flag} must be positive")));
        }
    }

    #[test]
    fn a_source_is_a_table_and_its_files() {
        let files = ["a.parquet", "b=1/c.parquet"].map(PathBuf::from).to_vec();
        let source = parse_source(OsStr::new("orders=a.parquet,b=1/c.parquet"));
        assert_eq!(source, Ok(("orders".to_string(), files)));
        for wrong in ["orders", "=a.parquet", "orders=", "orders=a.parquet,"] {
            assert!(parse_source(OsStr::new(wrong)).is_err(), "{wrong}");
        }
    }

    #[test]
    fn types_are_a_list_of_columns_and_their_types() {
        let types = parse_types("EventDate=DATE,EventTime=TIMESTAMP_S").unwrap();
        assert_eq!(types["EventDate"], source_type("DATE").unwrap());
        assert_eq!(types["EventTime"], source_type("TIMESTAMP_S").unwrap());
        assert!(parse_types("EventDate").is_err());
        assert!(parse_types("EventDate=TIME").is_err());
    }
}
