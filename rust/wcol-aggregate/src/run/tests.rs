use super::*;
use crate::testutil::Rng;

const MAX_KEY: usize = 40;
/// Widths of three state columns: a count, a sum and a float state.
const WIDTHS: [u8; 3] = [2, 8, 16];
const STATE: usize = 26;
/// Room for a block of many of the largest groups.
const ROOM: usize = 1 << 21;

/// A group: its key, its states at [`WIDTHS`] end to end, and its sketches' bytes.
type Group = (Vec<u8>, Vec<u8>, Vec<u8>);

fn shape(key: Key, sketches: usize) -> Shape {
    Shape {
        key,
        state: STATE,
        sketches,
    }
}

/// The four framings: keys fixed or varying, with and without two sketches.
fn shapes() -> [Shape; 4] {
    let (fixed, varies) = (Key::Fixed(12), Key::Varies { max: MAX_KEY });
    [
        shape(fixed, 0),
        shape(varies, 0),
        shape(fixed, 2),
        shape(varies, 2),
    ]
}

/// A sparse sketch of `n` entries, and a dense one.
fn sparse(n: u16) -> Vec<u8> {
    let mut out = vec![sketch::SPARSE];
    out.extend(u32::from(n).to_le_bytes());
    (0..n).for_each(|r| out.extend([(r * 3).to_le_bytes()[0], (r * 3).to_le_bytes()[1], 1]));
    out
}

fn dense() -> Vec<u8> {
    [vec![sketch::DENSE], vec![2; crate::agg::REGISTERS]].concat()
}

/// `n` groups of `shape`, in key order: keys of every length up to [`MAX_KEY`] when they vary,
/// and sketches of a few entries, or with `large` up to the longest.
fn groups(shape: Shape, n: usize, seed: u64, large: bool) -> Vec<Group> {
    let mut rng = Rng::new(seed);
    let sketches = match large {
        true => vec![
            sparse(0),
            sparse(3),
            dense(),
            sparse(sketch::SPARSE_MAX as u16),
        ],
        false => vec![sparse(0), sparse(3), sparse(1)],
    };
    let mut out: Vec<Group> = (0..n)
        .map(|i| {
            let x = rng.next();
            let key = match shape.key {
                Key::Fixed(len) => (x ^ i as u64).to_le_bytes().repeat(2)[..len].to_vec(),
                Key::Varies { max } => (0..x as usize % (max + 1)).map(|b| (b + i) as u8).collect(),
            };
            let state = (0..STATE).map(|b| (x >> (b % 8)) as u8 ^ b as u8).collect();
            let sketches = (0..shape.sketches)
                .flat_map(|s| sketches[(x as usize + s) % sketches.len()].clone())
                .collect();
            (key, state, sketches)
        })
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

fn varying_of(shape: Shape, g: &Group) -> usize {
    varying(shape, g.0.len(), g.2.len())
}

/// `groups` as a block laid out for `cap` groups, a group at a time, as a pass writes one.
fn put_each(shape: Shape, groups: &[Group], cap: usize, room: usize) -> Vec<u8> {
    let (mut block, mut fill) = (vec![0xa5; room], Fill::new(cap));
    for g in groups {
        assert!(fill.fits(shape, room, varying_of(shape, g)));
        let sketches = core::iter::once(&g.2[..]);
        put(&mut block, shape, &WIDTHS, &mut fill, &g.0, &g.1, sketches);
    }
    let len = finish(&mut block, shape, &WIDTHS, fill);
    block.truncate(len);
    block
}

/// `groups` as a block, keys and sketches a group at a time and states a column at a time, as a
/// spill writes one.
fn gathered(shape: Shape, groups: &[Group], room: usize) -> Vec<u8> {
    let (mut block, mut fill, n) = (vec![0x5a; room], Fill::new(groups.len()), groups.len());
    for g in groups {
        put_key(
            &mut block,
            shape,
            &mut fill,
            &g.0,
            core::iter::once(&g.2[..]),
        );
    }
    let mut from = 0;
    for (c, &w) in WIDTHS.iter().enumerate() {
        let w = usize::from(w);
        let region = column_mut(&mut block, shape, &WIDTHS, n, c);
        for (to, g) in region.chunks_exact_mut(w).zip(groups) {
            to.copy_from_slice(&g.1[from..from + w]);
        }
        from += w;
    }
    let len = finish(&mut block, shape, &WIDTHS, fill);
    block.truncate(len);
    block
}

/// The groups of a whole block of `n` at the start of `b`, as a reader takes them.
fn taken(b: &[u8], shape: Shape, n: usize) -> Vec<Group> {
    (0..n)
        .map(|i| {
            let mut state = vec![0; STATE];
            super::state(b, shape, &WIDTHS, n, i, &mut state);
            let key = b[key(b, shape, n, i)].to_vec();
            (key, state, b[sketches(b, shape, n, i)].to_vec())
        })
        .collect()
}

#[test]
fn a_block_holds_its_groups_however_it_was_written() {
    for shape in shapes() {
        for n in [1, 2, 7, 60] {
            let groups = groups(shape, n, n as u64, true);
            let exact = gathered(shape, &groups, ROOM);
            for cap in [n, n + 1, 3 * n + 5] {
                let each = put_each(shape, &groups, cap, ROOM);
                assert_eq!(each, exact, "{shape:?} {n} in room for {cap}");
            }
            let len = exact.len();
            assert_eq!(
                next(&exact, false, shape, ROOM),
                Next::Block(Block { n, len })
            );
            assert_eq!(taken(&exact, shape, n), groups, "{shape:?} {n}");
            let var: usize = groups.iter().map(|g| varying_of(shape, g)).sum();
            assert_eq!(
                len,
                HEAD + n * shape.fixed() + var,
                "no byte but the groups'"
            );
        }
    }
}

#[test]
fn every_prefix_of_a_block_needs_more_or_is_corrupt() {
    for shape in shapes() {
        let block = gathered(shape, &groups(shape, 5, 3, false), ROOM);
        for len in 0..block.len() {
            let unread = &block[..len];
            assert_eq!(next(unread, true, shape, ROOM), Next::Refill, "{len} bytes");
            let ended = match len {
                0 => Next::Exhausted,
                _ => Next::Corrupt,
            };
            assert_eq!(
                next(unread, false, shape, ROOM),
                ended,
                "{len} bytes, run over"
            );
        }
    }
}

#[test]
fn any_changed_bit_of_a_block_is_corrupt() {
    for shape in shapes() {
        let block = gathered(shape, &groups(shape, 3, 9, false), ROOM);
        assert!(matches!(next(&block, false, shape, ROOM), Next::Block(_)));
        for byte in 0..block.len() {
            for bit in 0..8 {
                let mut changed = block.clone();
                changed[byte] ^= 1 << bit;
                let got = next(&changed, false, shape, ROOM);
                assert_eq!(got, Next::Corrupt, "{shape:?} byte {byte} bit {bit}");
            }
        }
    }
}

#[test]
fn a_block_longer_than_the_room_is_corrupt_from_its_head_alone() {
    let shape = shape(Key::Fixed(12), 0);
    let block = gathered(shape, &groups(shape, 3, 1, false), ROOM);
    let len = block.len();
    assert!(matches!(next(&block, false, shape, len), Next::Block(_)));
    assert_eq!(next(&block[..HEAD], true, shape, len - 1), Next::Corrupt);
    assert_eq!(next(&block[..HEAD], true, shape, len), Next::Refill);
}

/// The block of `groups`, which checks whatever its bytes say.
fn checked(shape: Shape, groups: &[Group]) -> Next {
    next(
        &put_each(shape, groups, groups.len(), ROOM),
        false,
        shape,
        ROOM,
    )
}

#[test]
fn varying_bytes_not_framed_as_a_runs_are_corrupt_though_they_check() {
    let varies = shape(Key::Varies { max: 8 }, 0);
    let group = |key: usize, sketches: Vec<u8>| vec![(vec![1; key], vec![0; STATE], sketches)];
    assert_eq!(checked(varies, &group(9, Vec::new())), Next::Corrupt);
    assert!(matches!(
        checked(varies, &group(8, Vec::new())),
        Next::Block(_)
    ));
    let sketched = shape(Key::Fixed(2), 1);
    assert!(matches!(
        checked(sketched, &group(2, sparse(1))),
        Next::Block(_)
    ));
    let mut too_many = sparse(0);
    too_many[1..5].copy_from_slice(&(sketch::SPARSE_MAX as u32 + 1).to_le_bytes());
    let mut no_tag = sparse(0);
    no_tag[0] = 2;
    let two = [sparse(1), sparse(2)].concat();
    for bad in [too_many, no_tag, two, sparse(1)[..4].to_vec()] {
        assert_eq!(checked(sketched, &group(2, bad)), Next::Corrupt);
    }
}

#[test]
fn a_laid_out_block_takes_groups_until_their_room_runs_out() {
    for shape in shapes() {
        let groups = groups(shape, 400, 4, false);
        let room = 3 * block_len(shape, MAX_KEY, 2 * sketch::MAX_SKETCH);
        for average in [0, 1, 30, 1000] {
            let cap = cap(shape, room, varying_of(shape, &groups[0]), average);
            let (mut fill, mut block) = (Fill::new(cap), vec![0; room]);
            for g in &groups {
                if !fill.fits(shape, room, varying_of(shape, g)) {
                    break;
                }
                let sketches = core::iter::once(&g.2[..]);
                put(&mut block, shape, &WIDTHS, &mut fill, &g.0, &g.1, sketches);
            }
            assert!(fill.n >= 1, "{shape:?}: the first group fits");
            let len = finish(&mut block, shape, &WIDTHS, fill);
            let n = fill.n;
            assert_eq!(
                next(&block[..len], false, shape, room),
                Next::Block(Block { n, len })
            );
            assert_eq!(taken(&block, shape, n), groups[..n], "{shape:?} {average}");
        }
    }
}

/// `groups` as a run: a header, then blocks of as many as fit `room` bytes.
fn run_of(shape: Shape, groups: &[Group], room: usize) -> Vec<u8> {
    let mut run = vec![0; header_len(WIDTHS.len())];
    put_header(&mut run, shape.key, &[1, 2, 2, 8, 9, 16]);
    let mut rest = groups;
    while !rest.is_empty() {
        let mut used = HEAD;
        let n = rest
            .iter()
            .take_while(|g| {
                used += shape.fixed() + varying_of(shape, g);
                used <= room
            })
            .count();
        run.extend(gathered(shape, &rest[..n], room));
        rest = &rest[n..];
    }
    run
}

/// Read `run`'s groups through a buffer of `buf` bytes as a merge input does, its blocks at
/// most `room` bytes, until it is exhausted or found corrupt.
fn read(run: &[u8], shape: Shape, room: usize, buf: usize) -> (Vec<Group>, Next) {
    let header = header_len(WIDTHS.len());
    let (mut b, mut c, mut out) = (vec![0; buf], Cursor::default(), Vec::new());
    let mut opened = false;
    loop {
        // The first read holds the header.
        if c.fetched > 0 && !opened {
            assert!(super::header(&b, shape.key, WIDTHS.len()).is_some());
            (c.pos, opened) = (header, true);
        }
        match next(&b[c.pos..c.end], c.fetched < run.len() as u64, shape, room) {
            Next::Block(block) => {
                out.extend(taken(&b[c.pos..], shape, block.n));
                c.pos += block.len;
            }
            Next::Refill => {
                let (keep, len) = refill(&mut b, c, run.len() as u64);
                assert!(len > 0, "a refill that reads nothing");
                let at = c.fetched as usize;
                b[keep..keep + len].copy_from_slice(&run[at..at + len]);
                c = after_read(c, keep, len);
            }
            done => return (out, done),
        }
    }
}

#[test]
fn a_run_reads_whole_through_any_buffer_that_holds_a_longest_block() {
    for shape in shapes() {
        let groups = groups(shape, 300, 7, false);
        let longest = block_len(shape, MAX_KEY, 2 * sparse(3).len());
        let header = header_len(WIDTHS.len());
        for room in [longest, longest + 1, 3 * longest + 7] {
            let run = run_of(shape, &groups, room);
            for buf in [
                header + room,
                header + room + 5,
                run.len().max(header + room),
            ] {
                let got = read(&run, shape, buf - header, buf);
                assert_eq!(
                    got,
                    (groups.clone(), Next::Exhausted),
                    "{shape:?} {room} {buf}"
                );
            }
        }
    }
}

#[test]
fn a_run_cut_inside_a_block_is_corrupt() {
    let shape = shape(Key::Varies { max: MAX_KEY }, 0);
    let groups = groups(shape, 40, 2, false);
    let room = 3 * block_len(shape, MAX_KEY, 0);
    let (run, header) = (run_of(shape, &groups, room), header_len(WIDTHS.len()));
    assert_eq!(read(&run, shape, room, header + room).0, groups);
    for cut in header + 1..run.len() {
        let (got, done) = read(&run[..cut], shape, room, header + room);
        assert!(groups.starts_with(&got), "cut at {cut}");
        match done {
            Next::Exhausted => {
                let ends = run_of(shape, &groups[..got.len()], room).len();
                assert_eq!(ends, cut, "a clean end only between blocks");
            }
            _ => assert_eq!(done, Next::Corrupt, "cut at {cut}"),
        }
    }
}

#[test]
fn a_header_reads_back_only_whole_and_for_its_framing() {
    let columns = [1, 1, 2, 16, 5, 16];
    for key in [Key::Fixed(12), Key::Varies { max: MAX_KEY }] {
        let len = header_len(3);
        let mut out = vec![0xaa; len + 2];
        assert_eq!(put_header(&mut out, key, &columns), len);
        assert_eq!(out[len..], [0xaa; 2]);
        assert_eq!(header(&out, key, 3), Some(&columns[..]));
        assert_eq!(header(&out[..len - 1], key, 3), None);
        assert_eq!(header(&out, Key::Fixed(11), 3), None);
        assert_eq!(header(&out, key, 2), None);
        for byte in 0..len {
            for bit in 0..8 {
                let mut changed = out.clone();
                changed[byte] ^= 1 << bit;
                assert_eq!(header(&changed, key, 3), None, "byte {byte} bit {bit}");
            }
        }
    }
}
