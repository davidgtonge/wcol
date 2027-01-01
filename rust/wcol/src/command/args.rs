//! What the command is asked for ([`Args`]), and what that takes of the machine ([`Takes`]).

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::fmt::{self, Display, Formatter};
use std::mem::size_of;
use std::num::{IntErrorKind, NonZeroU32, NonZeroU64, NonZeroUsize, ParseIntError};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::thread;
use std::time::Duration;

use wcol_data::catalog::Logical;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::job::{source_type, SOURCE_TYPES};

use crate::export::{Folder, Target};
use crate::open_file::{check_written_here, is_elsewhere};
use crate::query::Table;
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
/// The release's tag, which its workflow gives the build, or else the package's version. The tree's
/// own is no release's: no file here holds a version.
const VERSION: &str = match (
    option_env!("WCOL_VERSION"),
    env!("CARGO_PKG_VERSION").as_bytes(),
) {
    (Some(tag), _) => tag,
    (None, b"0.1.0") => "development build",
    (None, _) => concat!("v", env!("CARGO_PKG_VERSION")),
};

pub(super) struct Args {
    pub tables: Vec<Table>,
    pub sql: String,
    pub settings: Settings,
    /// Where the answer goes as Parquet; none prints it as JSON.
    pub output: Option<Output>,
}

/// What `--output` and the options that go with it ask for.
pub(super) struct Output {
    pub target: Target,
    pub row_group_rows: Option<NonZeroU32>,
}

/// How a query runs, whatever it is.
pub(super) struct Settings {
    /// None is a worker for each of this process's share of the cores.
    pub on: Option<On>,
    /// How many such processes run at once.
    pub share: NonZeroUsize,
    /// None is as many as suit the files ([`Tables::scans`](crate::query::Tables::scans)).
    pub nodes: Option<NonZeroU32>,
    /// None is this process's share of the memory.
    pub memory: Option<u64>,
    pub row_cap: u32,
    /// How long the process may run, if it is limited.
    pub timeout: Option<Duration>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            on: None,
            share: NonZeroUsize::MIN,
            nodes: None,
            memory: None,
            row_cap: ROW_CAP,
            timeout: None,
        }
    }
}

/// What the arguments say, each read alone.
#[derive(Default)]
struct Given {
    positional: Vec<OsString>,
    sources: BTreeMap<String, Vec<PathBuf>>,
    table: Option<String>,
    types: BTreeMap<String, Logical>,
    settings: Settings,
    output: GivenOutput,
}

/// What they say of the answer's files.
#[derive(Default, PartialEq, Eq)]
struct GivenOutput {
    name: Option<OsString>,
    partition_by: Vec<String>,
    file_bytes: Option<NonZeroU64>,
    row_group_rows: Option<NonZeroU32>,
}

/// The threads a query's tasks run on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum On {
    /// The command's own, and no other: `--threads 0`.
    Own,
    Workers(NonZeroUsize),
}

impl On {
    fn of(threads: usize) -> Self {
        NonZeroUsize::new(threads).map_or(Self::Own, Self::Workers)
    }

    /// How many workers there are beside the command's own thread.
    pub fn workers(self) -> usize {
        match self {
            Self::Own => 0,
            Self::Workers(workers) => workers.get(),
        }
    }
}

impl Display for On {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Own => f.write_str("one thread"),
            Self::Workers(workers) => write!(f, "{workers} workers"),
        }
    }
}

/// What a query takes of the machine.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Takes {
    pub on: On,
    /// Bytes each of its graphs runs within.
    pub budget: u64,
}

/// What a query with `settings` takes of the machine: what they ask for, or else their share of its
/// cores and of `budget_of` the memory this process may use. The machine is asked only what they do
/// not say.
pub(super) fn takes(settings: &Settings) -> WcolResult<Takes> {
    let cores = || thread::available_parallelism().map_or(1, |n| n.get());
    let budget = match settings.memory {
        Some(bytes) => bytes,
        None => {
            let why = "cannot read the machine's memory: give --memory";
            let unknown = || WcolError::new(ErrorClass::BadInput, why);
            budget_of(usable_memory().ok_or_else(unknown)?, settings.share)
        }
    };
    Ok(Takes {
        on: (settings.on).unwrap_or_else(|| On::of((cores() / settings.share).max(1))),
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
pub(super) fn parse_args(args: impl Iterator<Item = OsString>) -> Result<Args, String> {
    checked(given(args)?)
}

fn given(mut args: impl Iterator<Item = OsString>) -> Result<Given, String> {
    let mut given = Given::default();
    let (settings, output) = (&mut given.settings, &mut given.output);
    while let Some(arg) = args.next() {
        let flag = arg.to_str().unwrap_or_default();
        match flag {
            "--threads" => settings.on = Some(On::of(number(args.next(), flag)?)),
            "--share" => settings.share = number(args.next(), flag)?,
            "--nodes" => settings.nodes = Some(number(args.next(), flag)?),
            "--memory" => settings.memory = Some(number(args.next(), flag)?),
            "--row-cap" => settings.row_cap = number(args.next(), flag)?,
            "--timeout" => {
                let seconds: NonZeroU64 = number(args.next(), flag)?;
                settings.timeout = Some(Duration::from_secs(seconds.get()));
            }
            "--table" => given.table = Some(text(args.next().ok_or("--table needs a name")?)?),
            "--source" => {
                let source = args.next().ok_or("--source needs NAME=FILE,...")?;
                let (name, files) = parse_source(&source)?;
                if given.sources.insert(name.clone(), files).is_some() {
                    return Err(format!("--source: table {name} is given twice"));
                }
            }
            "--types" => {
                given.types = parse_types(&text(args.next().ok_or("--types needs a list")?)?)?;
            }
            "--output" => {
                output.name = Some(args.next().ok_or("--output needs a file or folder")?);
            }
            "--partition-by" => {
                let list = text(args.next().ok_or("--partition-by needs a list")?)?;
                output.partition_by = list.split(',').map(str::to_string).collect();
            }
            "--target-file-bytes" => {
                output.file_bytes = Some(number(args.next(), flag)?);
            }
            "--target-row-group-rows" => {
                output.row_group_rows = Some(number(args.next(), flag)?);
            }
            "--help" | "-h" | "--version" => return Err(USAGE.into()),
            _ => match unknown_option(&arg) {
                Some(why) => return Err(why),
                None => given.positional.push(arg),
            },
        }
    }
    Ok(given)
}

/// What was `given`, if all of it goes together.
fn checked(given: Given) -> Result<Args, String> {
    let table = given.table.unwrap_or_else(|| "hits".to_string());
    let mut sources = given.sources;
    let mut positional = given.positional.into_iter();
    let positional = [positional.next(), positional.next(), positional.next()];
    let sql = text(match (positional, sources.is_empty()) {
        ([Some(path), Some(sql), None], true) => {
            sources.insert(table.clone(), vec![path.into()]);
            sql
        }
        ([Some(sql), None, None], false) => sql,
        _ => return Err(USAGE.to_string()),
    })?;
    let mut types = given.types;
    let tables = sources.into_iter().map(|(name, files)| {
        let own = name == table;
        let mut table = Table::new(name, files);
        if own {
            table.types = std::mem::take(&mut types).into_iter().collect();
        }
        // One scan asks for it, and one thread does not.
        table.uncut = given.settings.nodes == Some(NonZeroU32::MIN);
        table
    });
    let tables = tables.collect();
    // No table took them.
    if !types.is_empty() {
        return Err(format!(
            "--types types table {table}, which no --source names"
        ));
    }
    if sql.trim().is_empty() {
        return Err("the query is empty".into());
    }
    Ok(Args {
        tables,
        sql,
        settings: given.settings,
        output: parse_output(given.output)?,
    })
}

/// The number that `flag` is given as its `value`.
fn number<N: FromStr<Err = ParseIntError>>(
    value: Option<OsString>,
    flag: &str,
) -> Result<N, String> {
    let value = value.and_then(|value| value.into_string().ok());
    let number = value.unwrap_or_default().parse();
    number.map_err(|why: ParseIntError| match why.kind() {
        IntErrorKind::Zero => format!("{flag} must be positive"),
        // Every `N` here is unsigned: at most, all its bits are set.
        IntErrorKind::PosOverflow => {
            let most = u64::MAX >> (u64::BITS as usize - 8 * size_of::<N>());
            format!("{flag} is at most {most}")
        }
        _ => format!("{flag} needs a number"),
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
    // The rest of a signature, which would be told as the name of a file that is not here.
    let is_cut = |pair: &[PathBuf]| {
        is_elsewhere(&pair[0])
            && pair[0].as_os_str().as_encoded_bytes().contains(&b'?')
            && !is_elsewhere(&pair[1])
    };
    match name {
        Some(name) if files.windows(2).any(is_cut) => Err(format!(
            "--source {name}: write a comma in a URL as %2C, and give files on this machine first"
        )),
        Some(name) if !files.is_empty() && files.iter().all(|file| *file != *"") => {
            Ok((name.into(), files))
        }
        _ => Err("--source takes NAME=FILE,...: a table's name, then its files".into()),
    }
}

/// Where `--output` sends the answer: a folder if its name ends in a separator or its files are
/// split by `--partition-by`, else one file.
fn parse_output(given: GivenOutput) -> Result<Option<Output>, String> {
    let Some(name) = given.name else {
        return match given == GivenOutput::default() {
            true => Ok(None),
            false => Err("--partition-by and the --target options are --output's".into()),
        };
    };
    check_written_here(Path::new(&name)).map_err(|why| format!("--output: {why}"))?;
    let target = match Target::named(name.into()) {
        Target::File(path) if given.partition_by.is_empty() => match given.file_bytes {
            None => Target::File(path),
            Some(_) => {
                return Err(
                    "--target-file-bytes is for a folder of files: end --output's name in /".into(),
                )
            }
        },
        Target::File(path) | Target::Folder(Folder { path, .. }) => Target::Folder(Folder {
            path,
            partition_by: given.partition_by,
            file_bytes: given.file_bytes,
        }),
    };
    Ok(Some(Output {
        target,
        row_group_rows: given.row_group_rows,
    }))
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
        let Args {
            tables,
            settings: unsaid,
            ..
        } = parse(&["--share", "4"]);
        assert_eq!(
            (unsaid.on, unsaid.share.get(), unsaid.memory),
            (None, 4, None)
        );
        assert!(!tables[0].uncut);

        let said = parse(&["--threads", "3", "--memory", "1000", "--nodes", "1"]);
        let taken = Takes {
            on: On::Workers(NonZeroUsize::new(3).unwrap()),
            budget: 1000,
        };
        assert_eq!(takes(&said.settings).unwrap(), taken);
        assert!(said.tables[0].uncut);
        assert_eq!(parse(&["--threads", "0"]).settings.on, Some(On::Own));
    }

    #[test]
    fn types_are_those_of_the_table_that_is_named() {
        let parse = |named: &[&str]| {
            let args = ["--source", "a=a.csv", "--source", "b=b.csv", "SELECT 1"];
            let types = ["--types", "day=DATE"];
            let args = [&args, named, &types].concat();
            parse_args(args.into_iter().map(OsString::from))
        };
        let day = vec![("day".to_string(), source_type("DATE").unwrap())];
        let types = |args: Args| {
            args.tables
                .into_iter()
                .map(|table| (table.name, table.types))
        };
        let typed: Vec<_> = types(parse(&["--table", "b"]).unwrap()).collect();
        assert_eq!(typed, [("a".into(), Vec::new()), ("b".into(), day)]);
        // The table that is meant where none is named.
        let why = "--types types table hits, which no --source names";
        assert_eq!(parse(&[]).err().unwrap(), why);
    }

    #[test]
    fn the_rest_of_a_cut_url_is_not_told() {
        let source = |files: &str| parse_source(OsStr::new(&format!("t={files}")));
        let cut = source("https://a.b/c.parquet?signature=d,hush").unwrap_err();
        assert!(cut.starts_with("--source t: write a comma"), "{cut}");
        assert!(!cut.contains("hush") && !cut.contains("a.b"), "{cut}");
        let whole = [
            "https://a.b/c.parquet?signature=d%2Ce",
            "here.parquet,https://a.b/c.parquet?d,https://a.b/e.parquet",
            "https://a.b/c.parquet,here.parquet",
        ];
        for files in whole {
            assert!(source(files).is_ok(), "{files}");
        }
    }

    #[test]
    fn an_answer_is_written_only_to_this_machine() {
        for name in ["s3://b/k.parquet", "https://a.b/c/?signature=d"] {
            let args = ["a.parquet", "SELECT 1", "--output", name].map(OsString::from);
            let why = parse_args(args.into_iter()).err().unwrap();
            let expected = "--output: answers are written to this machine only, not to S3 or a \
                            URL: write it here, then copy it";
            assert_eq!(why, expected);
        }
    }

    #[test]
    fn a_folder_is_named_so_or_is_split_and_only_it_has_files_of_a_size() {
        let parse = |more: &[&str]| {
            let args = [&["a.parquet", "SELECT 1"], more].concat();
            let args = parse_args(args.into_iter().map(OsString::from))?;
            Ok::<_, String>(args.output.map(|output| output.target))
        };
        let folder = |path: &str, by: &[&str], bytes| {
            Target::Folder(Folder {
                path: path.into(),
                partition_by: by.iter().map(|&column| column.into()).collect(),
                file_bytes: NonZeroU64::new(bytes),
            })
        };
        let (by, bytes) = (["--partition-by", "a,b"], ["--target-file-bytes", "9"]);
        let to = |name, more: &[&str]| parse(&[&["--output", name], more].concat());
        assert_eq!(to("x", &[]), Ok(Some(Target::File("x".into()))));
        assert_eq!(to("x/", &[]), Ok(Some(folder("x/", &[], 0))));
        assert_eq!(to("x/", &bytes), Ok(Some(folder("x/", &[], 9))));
        for name in ["x", "x/"] {
            assert_eq!(to(name, &by), Ok(Some(folder(name, &["a", "b"], 0))));
            let both = to(name, &[by, bytes].concat());
            assert_eq!(both, Ok(Some(folder(name, &["a", "b"], 9))));
        }
        let why = "--target-file-bytes is for a folder of files: end --output's name in /";
        assert_eq!(to("x", &bytes), Err(why.into()));

        assert_eq!(parse(&[]), Ok(None));
        let why = "--partition-by and the --target options are --output's";
        for alone in [by, bytes, ["--target-row-group-rows", "9"]] {
            assert_eq!(parse(&alone), Err(why.into()));
        }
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
        const POSITIVE: [&str; 5] = [
            "--share",
            "--nodes",
            "--timeout",
            "--target-file-bytes",
            "--target-row-group-rows",
        ];
        for flag in POSITIVE {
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
