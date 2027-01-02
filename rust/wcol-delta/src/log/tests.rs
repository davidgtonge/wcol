use super::*;

fn read(names: &[String], version: Option<u64>) -> Result<Log, Error> {
    log(names.iter().map(String::as_str), version)
}

fn named(versions: impl IntoIterator<Item = u64>) -> Vec<String> {
    versions.into_iter().map(commit_name).collect()
}

/// `names` and those of commits of `versions`.
fn with(names: &[&str], versions: impl IntoIterator<Item = u64>) -> Vec<String> {
    let names = names.iter().map(|&name| name.to_owned());
    names.chain(named(versions)).collect()
}

/// What is read where no checkpoint is.
fn commits(commits: Range<u64>) -> Result<Log, Error> {
    Ok(Log {
        checkpoint: None,
        commits,
    })
}

/// What is read from the checkpoint of `version`, of so many `parts`.
fn from(version: u64, parts: Option<u64>, commits: Range<u64>) -> Result<Log, Error> {
    Ok(Log {
        checkpoint: Some(Checkpoint { version, parts }),
        commits,
    })
}

#[test]
fn a_version_is_every_commit_up_to_it_whatever_order_they_are_listed_in() {
    let names = named([2, 0, 11, 1, 3, 4, 5, 6, 7, 8, 9, 10, 2]);
    assert_eq!(read(&names, None), commits(0..12));
    assert_eq!(read(&names, None).unwrap().version(), 11);
    assert_eq!(read(&names, Some(11)), commits(0..12));
    assert_eq!(read(&names, Some(2)), commits(0..3));
    assert_eq!(read(&names, Some(0)), commits(0..1));
    let none = Error::NoVersion {
        asked: 12,
        newest: 11,
    };
    assert_eq!(read(&names, Some(12)), Err(none));
}

#[test]
fn what_is_no_commit_makes_no_version() {
    assert_eq!(commit_name(0), "00000000000000000000.json");
    let others = [
        "_last_checkpoint",
        "_staged_commits",
        "00000000000000000000.crc",
        "00000000000000000001.json.tmp",
        "0000000000000000001.json",
        "+0000000000000000001.json",
        "00000000000000000000.00000000000000000004.compacted.json",
        ".00000000000000000001.checkpoint.parquet.crc",
        "99999999999999999999.json",
        "18446744073709551615.json",
        "",
        "é000000000000000000.json",
    ];
    assert_eq!(read(&with(&others, [0]), None), commits(0..1));
    for none in [&with(&others, [])[..], &[]] {
        assert!(matches!(read(none, None), Err(Error::Malformed(_))));
    }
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
    assert_eq!(read(&named([0, 1, 3]), Some(1)), commits(0..2));
}

const WHOLE: &str = "00000000000000000010.checkpoint.parquet";
const PARTS: [&str; 2] = [
    "00000000000000000010.checkpoint.0000000001.0000000002.parquet",
    "00000000000000000010.checkpoint.0000000002.0000000002.parquet",
];

#[test]
fn a_version_is_read_from_the_newest_checkpoint_and_the_commits_since() {
    for (files, parts) in [(&[WHOLE][..], None), (&PARTS, Some(2))] {
        let saved = |commits| from(10, parts, commits);
        assert_eq!(saved(11..11).unwrap().checkpoint.unwrap().names(), files);
        for first in [0, 7, 10, 11] {
            assert_eq!(read(&with(files, first..13), None), saved(11..13));
            assert_eq!(read(&with(files, first..13), Some(11)), saved(11..12));
            assert_eq!(read(&with(files, first..13), Some(10)), saved(11..11));
        }
        // The newest version may be a checkpoint's alone.
        let alone = read(&with(files, 0..8), None);
        assert_eq!(alone, saved(11..11));
        assert_eq!(alone.unwrap().version(), 10);
        // Of a version before it, it says nothing.
        assert_eq!(read(&with(files, 0..13), Some(9)), commits(0..10));
        let before = read(&with(files, 10..13), Some(9));
        assert_eq!(before, Err(malformed("its log lacks commit 0")));
        // A gap since is no less of one.
        let gap = read(&with(files, [0, 11, 13]), None);
        assert_eq!(gap, Err(malformed("its log lacks commit 12")));
    }
    let older = "00000000000000000004.checkpoint.parquet";
    assert_eq!(
        read(&with(&[older, WHOLE], 5..12), None),
        from(10, None, 11..12)
    );
    assert_eq!(
        read(&with(&[older, WHOLE], 5..12), Some(8)),
        from(4, None, 5..9)
    );
}

#[test]
fn a_checkpoint_without_a_part_is_passed_over_for_what_is_whole() {
    let other = "00000000000000000010.checkpoint.0000000002.0000000003.parquet";
    for parts in [
        &PARTS[..1],
        &PARTS[1..],
        &[PARTS[0], other],
        &[PARTS[1], PARTS[1]],
    ] {
        assert_eq!(read(&with(parts, 0..12), None), commits(0..12));
        let older = [parts, &["00000000000000000004.checkpoint.parquet"]].concat();
        assert_eq!(read(&with(&older, 5..12), None), from(4, None, 5..12));
        // Nor is the version before it taken for the newest.
        for left in [10..12, 0..8] {
            match read(&with(parts, left), None) {
                Err(Error::Malformed(why)) => {
                    assert!(
                        why.contains("parts of the checkpoint of version 10"),
                        "{why}"
                    );
                }
                read => panic!("{parts:?}: {read:?}"),
            }
        }
    }
}

#[test]
fn a_version_that_needs_a_checkpoint_of_another_kind_is_refused() {
    for other in [
        "00000000000000000010.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json",
        "00000000000000000010.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.parquet",
        // No part of two, and so of a kind not known.
        "00000000000000000010.checkpoint.0000000003.0000000002.parquet",
        "00000000000000000010.checkpoint.0000000000.0000000000.parquet",
    ] {
        for left in [10..13, 0..8] {
            match read(&with(&[other], left), None) {
                Err(Error::Unsupported(why)) => {
                    assert!(why.contains("the checkpoint of version 10"), "{why}");
                }
                read => panic!("{other}: {read:?}"),
            }
        }
        assert_eq!(read(&with(&[other], 0..13), None), commits(0..13));
        let older = [other, "00000000000000000004.checkpoint.parquet"];
        assert_eq!(read(&with(&older, 5..13), None), from(4, None, 5..13));
    }
}

#[test]
fn a_log_of_very_many_commits_is_listed() {
    let names = named((0..200_000).rev());
    assert_eq!(read(&names, None), commits(0..200_000));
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
        "malformed Delta table: the actions of version 7, line 2: wrong"
    );
}
