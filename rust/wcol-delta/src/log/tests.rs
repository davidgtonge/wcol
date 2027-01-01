use super::*;

fn of(names: &[&str], version: Option<u64>) -> Result<Vec<u64>, Error> {
    commits(names.iter().copied(), version)
}

fn named(versions: impl IntoIterator<Item = u64>) -> Vec<String> {
    versions.into_iter().map(commit_name).collect()
}

fn read(names: &[String], version: Option<u64>) -> Result<Vec<u64>, Error> {
    commits(names.iter().map(String::as_str), version)
}

#[test]
fn a_version_is_every_commit_up_to_it_whatever_order_they_are_listed_in() {
    let names = named([2, 0, 11, 1, 3, 4, 5, 6, 7, 8, 9, 10, 2]);
    assert_eq!(read(&names, None), Ok((0..=11).collect()));
    assert_eq!(read(&names, Some(11)), Ok((0..=11).collect()));
    assert_eq!(read(&names, Some(2)), Ok(vec![0, 1, 2]));
    assert_eq!(read(&names, Some(0)), Ok(vec![0]));
    let none = Error::NoVersion {
        asked: 12,
        newest: 11,
    };
    assert_eq!(read(&names, Some(12)), Err(none));
}

#[test]
fn what_is_no_commit_makes_no_version() {
    let first = commit_name(0);
    assert_eq!(first, "00000000000000000000.json");
    let others = [
        "_last_checkpoint",
        "_staged_commits",
        "00000000000000000000.crc",
        "00000000000000000001.json.tmp",
        "0000000000000000001.json",
        "+0000000000000000001.json",
        "00000000000000000000.00000000000000000004.compacted.json",
        "99999999999999999999.json",
        "",
        "é000000000000000000.json",
    ];
    let names = [&[&first[..]], &others[..]].concat();
    assert_eq!(of(&names, None), Ok(vec![0]));
    assert!(matches!(of(&others, None), Err(Error::Malformed(_))));
    assert!(matches!(of(&[], None), Err(Error::Malformed(_))));
}

#[test]
fn a_gap_is_an_error_and_is_never_read_over() {
    let lacks = |names: &[u64], version, commit: u64| {
        let why = malformed(format!("its log lacks commit {commit}"));
        assert_eq!(read(&named(names.iter().copied()), version), Err(why));
    };
    lacks(&[0, 1, 3], None, 2);
    lacks(&[1, 2], None, 0);
    lacks(&[0, 2], Some(1), 1);
    lacks(&[3], Some(0), 0);
    lacks(&[u64::MAX / 2], None, 0);
    // One after the version asked for is not its own.
    assert_eq!(read(&named([0, 1, 3]), Some(1)), Ok(vec![0, 1]));
}

#[test]
fn a_version_that_needs_a_checkpoint_is_refused_and_one_that_does_not_is_read() {
    let with = |commits: std::ops::RangeInclusive<u64>, checkpoint: &str| {
        let mut names = named(commits);
        names.push(checkpoint.to_string());
        names
    };
    for checkpoint in [
        "00000000000000000010.checkpoint.parquet",
        "00000000000000000010.checkpoint.0000000001.0000000002.parquet",
        "00000000000000000010.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json",
    ] {
        let refused = |names: &[String], version| match read(names, version) {
            Err(Error::Unsupported(why)) => {
                assert!(why.contains("the checkpoint of version 10"), "{why}");
            }
            read => panic!("{checkpoint}: {read:?}"),
        };
        refused(&with(10..=12, checkpoint), None);
        // The newest version may be a checkpoint's alone.
        refused(&with(0..=8, checkpoint), None);
        let whole = with(0..=12, checkpoint);
        assert_eq!(read(&whole, None), Ok((0..=12).collect()));
        // Of a version before it, it says nothing.
        let before = read(&with(10..=12, checkpoint), Some(9));
        assert_eq!(before, Err(malformed("its log lacks commit 0")));
    }
}

#[test]
fn a_log_of_very_many_commits_is_listed() {
    let names = named((0..200_000).rev());
    assert_eq!(read(&names, None).map(|read| read.len()), Ok(200_000));
}

fn action(text: &str) -> Result<(Action, Json), Error> {
    let line = Line {
        version: 0,
        number: 1,
        text: text.as_bytes(),
    };
    line.action(Room::WHOLE)
}

#[test]
fn a_line_is_one_action_that_is_known() {
    let (kind, holds) = action(r#"{"add":{"path":"p"}}"#).unwrap();
    assert_eq!((kind, text(&holds, "path")), (Action::Add, Ok("p")));
    for other in ["commitInfo", "txn", "cdc", "domainMetadata"] {
        let (kind, _) = action(&format!("{{\"{other}\":{{}}}}")).unwrap();
        assert_eq!(kind, Action::Other);
    }
    for unknown in ["sidecar", "checkpointMetadata", "Add", "merge"] {
        let read = action(&format!("{{\"{unknown}\":{{}}}}"));
        assert!(
            matches!(read, Err(Error::Unsupported(_))),
            "{unknown}: {read:?}"
        );
    }
    let deep = "[".repeat(100_000);
    for wrong in [
        "{",
        "add",
        "[]",
        "{}",
        r#"{"add":{},"remove":{}}"#,
        r#"{"add":null}"#,
        r#"{"add":[]}"#,
        r#"{"add":{}} {"add":{}}"#,
        "{\"add\":{\"path\":\"\u{1}\"}}",
        &deep,
    ] {
        let read = action(wrong);
        assert!(matches!(read, Err(Error::Malformed(_))), "{read:?}");
    }
}

#[test]
fn an_error_says_which_line_of_which_commit() {
    let commits = [
        Commit {
            version: 6,
            bytes: b"{}\r\n\n",
        },
        Commit {
            version: 7,
            bytes: b"\n {} \n{}",
        },
    ];
    let at: Vec<_> = lines(&commits)
        .map(|line| (line.version, line.number))
        .collect();
    assert_eq!(at, [(6, 1), (7, 2), (7, 3)]);
    let error = lines(&commits).nth(1).unwrap().of(malformed("wrong"));
    assert_eq!(
        error.to_string(),
        "malformed Delta table: commit 7, line 2: wrong"
    );
}
