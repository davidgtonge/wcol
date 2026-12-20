use super::*;
use crate::sketch;
use crate::testutil::Rng;

const MAX_KEY: usize = 40;
/// Widths of three state columns: a count, a sum and a float state.
const WIDTHS: [u8; 3] = [2, 8, 16];
const STATE: usize = 26;
/// Room for a block of many of the largest groups.
const ROOM: usize = 1 << 21;

/// A group: its key, its states at [`WIDTHS`] end to end, and its sketches' bytes. Its hash is
/// its key's.
type Group = (Vec<u8>, Vec<u8>, Vec<u8>);

fn shape(key: Key, sketches: usize) -> Shape {
    Shape {
        key,
        state: STATE,
        sketches,
        texts: 0,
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

/// `n` groups of keys that vary and no sketches, their keys and states random bytes: a block of
/// them never saves a sixteenth.
fn random_groups(n: usize, seed: u64) -> Vec<Group> {
    let mut rng = Rng::new(seed);
    let mut bytes = |len: usize| (0..len).map(|_| rng.next() as u8).collect::<Vec<_>>();
    let mut out: Vec<Group> = (0..n)
        .map(|i| (bytes(i % (MAX_KEY + 1)), bytes(STATE), Vec::new()))
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

fn varying_of(shape: Shape, g: &Group) -> usize {
    shape.key_bytes(g.0.len()) + g.2.len()
}

/// `groups` as a block stored raw, keys and hashes at once, sketches a group at a time and states
/// a column at a time, as a spill writes one.
fn gathered(shape: Shape, groups: &[Group], room: usize, place: u64) -> Vec<u8> {
    gathered_through(shape, groups, room, place, None)
}

/// [`gathered`], its payload stored as LZ4 when that saves a sixteenth of it.
fn zipped(shape: Shape, groups: &[Group], place: u64) -> Vec<u8> {
    gathered_through(
        shape,
        groups,
        ROOM,
        place,
        Some(&mut vec![0; zip_bytes(ROOM)]),
    )
}

fn gathered_through(
    shape: Shape,
    groups: &[Group],
    room: usize,
    place: u64,
    zip: Option<&mut [u8]>,
) -> Vec<u8> {
    let n = groups.len();
    let key_bytes = groups.iter().map(|g| shape.key_bytes(g.0.len())).sum();
    let (mut block, mut fill) = (vec![0x5a; room], Fill::new(n, key_bytes));
    let keys = keys_mut(&mut block, shape, fill);
    let (mut end, mut ends) = (0, keys.ends.chunks_exact_mut(4));
    for (g, hash) in groups.iter().zip(keys.hashes.chunks_exact_mut(8)) {
        keys.bytes[end..][..g.0.len()].copy_from_slice(&g.0);
        end += g.0.len();
        if let Some(to) = ends.next() {
            to.copy_from_slice(&(end as u32).to_le_bytes());
        }
        hash.copy_from_slice(&hash_of(g).to_le_bytes());
    }
    if shape.sketches > 0 {
        for g in groups {
            put_sketches(&mut block, shape, &mut fill, core::iter::once(&g.2[..]));
        }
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
    let (len, _) = finish(&mut block, place, shape, fill, zip);
    block.truncate(len);
    block
}

fn hash_of(g: &Group) -> u64 {
    crate::testutil::hash(&g.0)
}

/// The groups of a whole block of `n` at the start of `b`, as a reader takes them.
fn taken(b: &[u8], shape: Shape, n: usize) -> Vec<Group> {
    let (keys, sketches) = (&b[keys(b, shape, n)], &b[sketch_bytes(b, shape, n)]);
    (0..n)
        .map(|i| {
            let state: Vec<u8> = (0..WIDTHS.len())
                .flat_map(|c| {
                    let w = usize::from(WIDTHS[c]);
                    super::column(b, shape, &WIDTHS, n, c)[i * w..][..w].to_vec()
                })
                .collect();
            let key = keys[key_in(b, shape, n, i)].to_vec();
            assert_eq!(
                hash(b, shape, n, i),
                crate::testutil::hash(&key),
                "its hash"
            );
            (key, state, sketches[sketches_in(b, shape, n, i)].to_vec())
        })
        .collect()
}

#[test]
fn a_block_holds_its_groups() {
    for shape in shapes() {
        for n in [1, 2, 7, 60] {
            let groups = groups(shape, n, n as u64, true);
            let exact = gathered(shape, &groups, ROOM, 0);
            let len = exact.len();
            assert_eq!(
                next(&exact, 0, false, shape, ROOM, &mut []),
                Next::Block(Block {
                    n,
                    len,
                    decoded: None
                })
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
        let block = gathered(shape, &groups(shape, 5, 3, false), ROOM, 0);
        for len in 0..block.len() {
            let unread = &block[..len];
            assert_eq!(
                next(unread, 0, true, shape, ROOM, &mut []),
                Next::Refill,
                "{len} bytes"
            );
            let ended = match len {
                0 => Next::Exhausted,
                _ => Next::Corrupt,
            };
            assert_eq!(
                next(unread, 0, false, shape, ROOM, &mut []),
                ended,
                "{len} bytes, run over"
            );
        }
    }
}

#[test]
fn any_changed_bit_of_a_block_is_corrupt() {
    for shape in shapes() {
        let block = gathered(shape, &groups(shape, 3, 9, false), ROOM, 0);
        assert!(matches!(
            next(&block, 0, false, shape, ROOM, &mut []),
            Next::Block(_)
        ));
        for byte in 0..block.len() {
            for bit in 0..8 {
                let mut changed = block.clone();
                changed[byte] ^= 1 << bit;
                let got = next(&changed, 0, false, shape, ROOM, &mut []);
                assert_eq!(got, Next::Corrupt, "{shape:?} byte {byte} bit {bit}");
            }
        }
    }
}

#[test]
fn a_block_longer_than_the_room_is_corrupt_from_its_head_alone() {
    let shape = shape(Key::Fixed(12), 0);
    let block = gathered(shape, &groups(shape, 3, 1, false), ROOM, 0);
    let len = block.len();
    assert!(matches!(
        next(&block, 0, false, shape, len, &mut []),
        Next::Block(_)
    ));
    assert_eq!(
        next(&block[..HEAD], 0, true, shape, len - 1, &mut []),
        Next::Corrupt
    );
    assert_eq!(
        next(&block[..HEAD], 0, true, shape, len, &mut []),
        Next::Refill
    );
}

#[test]
fn a_block_read_at_another_place_in_its_segment_is_corrupt() {
    // Segments hold groups in no order: only the check tells a copied or misplaced block.
    let shape = shape(Key::Fixed(12), 0);
    let block = gathered(shape, &groups(shape, 3, 1, false), ROOM, 40);
    assert!(matches!(
        next(&block, 40, false, shape, ROOM, &mut []),
        Next::Block(_)
    ));
    for place in [0, 39, 41, 40 + (1 << 32)] {
        let got = next(&block, place, false, shape, ROOM, &mut []);
        assert_eq!(got, Next::Corrupt, "at {place}");
    }
}

/// The block of `groups`, which checks whatever its bytes say.
fn checked(shape: Shape, groups: &[Group]) -> Next {
    next(
        &gathered(shape, groups, ROOM, 0),
        0,
        false,
        shape,
        ROOM,
        &mut [],
    )
}

#[test]
fn key_or_sketch_bytes_not_framed_as_a_segments_are_corrupt_though_they_check() {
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

/// `groups` as a segment: a header, then blocks of as many as fit `room` bytes, each stored as
/// LZ4 when that saves a sixteenth of it, as a spill stores them.
fn run_of(shape: Shape, groups: &[Group], room: usize) -> Vec<u8> {
    let (mut run, mut zip) = (vec![0; header_len(WIDTHS.len())], vec![0; zip_bytes(room)]);
    put_header(&mut run, shape.key, None, &[1, 2, 2, 8, 9, 16]);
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
        let place = run.len() as u64;
        run.extend(gathered_through(
            shape,
            &rest[..n],
            room,
            place,
            Some(&mut zip),
        ));
        rest = &rest[n..];
    }
    run
}

/// Read `run`'s groups through a buffer of `buf` bytes as a rebuild does, its blocks at
/// most `room` bytes, until it is exhausted or found corrupt.
fn read(run: &[u8], shape: Shape, room: usize, buf: usize) -> (Vec<Group>, Next) {
    let header = header_len(WIDTHS.len());
    let (mut b, mut c, mut out) = (vec![0; buf], Cursor::default(), Vec::new());
    let mut decoded = vec![0; room];
    let mut opened = false;
    loop {
        // The first read holds the header.
        if c.fetched > 0 && !opened {
            assert!(super::header(&b, shape.key, WIDTHS.len()).is_some());
            (c.pos, opened) = (header, true);
        }
        match next(
            &b[c.pos..c.end],
            place(c),
            c.fetched < run.len() as u64,
            shape,
            room,
            &mut decoded,
        ) {
            Next::Block(block) => {
                let laid = match block.decoded {
                    Some(len) => &decoded[..len],
                    None => &b[c.pos..],
                };
                out.extend(taken(laid, shape, block.n));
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
fn a_segment_reads_whole_through_any_buffer_that_holds_a_longest_block() {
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
fn a_segment_cut_inside_a_block_is_corrupt() {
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
    let previous = Segment {
        run: 7,
        offset: 1 << 33,
        bytes: 4096,
        memory: 512,
    };
    for (key, previous) in [
        (Key::Fixed(12), Some(previous)),
        (Key::Varies { max: MAX_KEY }, None),
    ] {
        let len = header_len(3);
        let mut out = vec![0xaa; len + 2];
        assert_eq!(put_header(&mut out, key, previous, &columns), len);
        assert_eq!(out[len..], [0xaa; 2]);
        assert_eq!(header(&out, key, 3), Some((previous, &columns[..])));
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

#[test]
fn held_bytes_frame_as_their_kinds_a_text_where_the_shape_has_one() {
    let mut text = vec![crate::text::TEXT];
    text.extend(2u32.to_le_bytes());
    text.extend(b"ab");
    // A sketch, then a text MIN or MAX.
    let shape = Shape {
        texts: 0b10,
        ..shape(Key::Fixed(2), 2)
    };
    let group = |held: Vec<u8>| vec![(vec![1; 2], vec![0; STATE], held)];
    let good = [sparse(1), text.clone()].concat();
    assert!(matches!(checked(shape, &group(good)), Next::Block(_)));
    let mut longer = text.clone();
    longer[1] = 3;
    for bad in [
        [text.clone(), sparse(1)].concat(),
        [sparse(1), sparse(2)].concat(),
        [sparse(1), longer].concat(),
    ] {
        assert_eq!(checked(shape, &group(bad)), Next::Corrupt);
    }
}

#[test]
fn an_lz4_block_holds_the_groups_of_its_raw_one() {
    let longest = |room: usize| lz4_flex::block::get_maximum_output_size(room - HEAD);
    for room in [HEAD, HEAD + 9, 1 << 18, ROOM] {
        assert_eq!(zip_bytes(room), longest(room));
    }
    let (mut decoded, mut zipped_any) = (vec![0; ROOM], false);
    for shape in shapes() {
        for n in [1, 7, 60] {
            let groups = groups(shape, n, n as u64, true);
            let (raw, lz4) = (gathered(shape, &groups, ROOM, 5), zipped(shape, &groups, 5));
            match next(&lz4, 5, false, shape, ROOM, &mut decoded) {
                Next::Block(b) if b.decoded.is_some() => {
                    assert!(16 * (lz4.len() - HEAD) <= 15 * (raw.len() - HEAD));
                    assert_eq!((b.n, b.len, b.decoded), (n, lz4.len(), Some(raw.len())));
                    assert_eq!(decoded[HEAD..raw.len()], raw[HEAD..], "{shape:?} {n}");
                    assert_eq!(taken(&decoded[..raw.len()], shape, n), groups);
                    zipped_any = true;
                }
                Next::Block(b) => assert_eq!((b.decoded, &lz4), (None, &raw)),
                got => panic!("{shape:?} {n}: {got:?}"),
            }
            let elsewhere = next(&lz4, 6, false, shape, ROOM, &mut decoded);
            assert_eq!(elsewhere, Next::Corrupt);
        }
    }
    assert!(zipped_any, "no block saved a sixteenth");
}

#[test]
fn any_changed_bit_of_an_lz4_block_is_corrupt_before_it_is_decoded() {
    let shape = shape(Key::Varies { max: MAX_KEY }, 2);
    let block = zipped(shape, &groups(shape, 12, 4, false), 0);
    assert_eq!(block[12], LZ4);
    // A decode buffer of the block's length as laid out, which nothing refused writes to.
    let room = HEAD + le_u32(&block, HEAD) as usize;
    let mut decoded = vec![0xaa; room];
    for byte in 0..block.len() {
        for bit in 0..8 {
            let mut changed = block.clone();
            changed[byte] ^= 1 << bit;
            let got = next(&changed, 0, false, shape, room, &mut decoded);
            assert_eq!(got, Next::Corrupt, "byte {byte} bit {bit}");
            assert!(decoded.iter().all(|&b| b == 0xaa), "byte {byte} bit {bit}");
        }
    }
}

#[test]
fn a_run_stops_trying_lz4_after_a_long_block_stays_raw() {
    let (shape, room) = (shape(Key::Varies { max: MAX_KEY }, 0), 1 << 16);
    let (long, short) = (random_groups(600, 1), random_groups(20, 2));
    let compressible = groups(shape, 600, 3, false);
    assert!(gathered(shape, &long, room, 0).len() >= room / 4);
    assert!(gathered(shape, &short, room, 0).len() < room / 4);
    // Write `blocks` as one run does, trying each as LZ4 while the run still tries: whether
    // each is stored as LZ4.
    let run = |blocks: &[&[Group]]| -> Vec<bool> {
        let (mut zip, mut buf) = (true, vec![0; zip_bytes(room)]);
        let mut out = Vec::new();
        for groups in blocks {
            let block = gathered_through(shape, groups, room, 0, zip.then_some(&mut buf[..]));
            let zipped = block[12] == LZ4;
            zip = still_zips(zip, zipped, block.len(), room);
            out.push(zipped);
        }
        out
    };
    assert_eq!(run(&[&compressible]), [true]);
    assert_eq!(
        run(&[&long, &compressible]),
        [false, false],
        "a long raw block ends it"
    );
    assert_eq!(
        run(&[&short, &compressible]),
        [false, true],
        "a short one does not"
    );
    assert_eq!(
        run(&[&compressible, &short, &long, &compressible]),
        [true, false, false, false]
    );
    // Each run starts trying again, whatever the run before it ended with.
    assert_eq!(run(&[&long]), [false]);
    assert_eq!(run(&[&compressible]), [true], "a new run");
}

#[test]
fn random_or_truncated_lz4_payloads_that_check_are_corrupt() {
    let shape = shape(Key::Varies { max: MAX_KEY }, 2);
    let block = zipped(shape, &groups(shape, 12, 4, false), 0);
    let mut decoded = vec![0; ROOM];
    let got = next(&block, 0, false, shape, ROOM, &mut decoded);
    assert!(
        matches!(got, Next::Block(b) if b.decoded.is_some()),
        "{got:?}"
    );
    // The block with `lz4` for its LZ4 data, after the raw length it states, checked as a
    // writer would: the decoder is given bytes no encoder wrote, and must refuse them.
    let with = |lz4: &[u8]| {
        let mut b = block[..HEAD + 4].to_vec();
        b.extend_from_slice(lz4);
        let len = (b.len() - HEAD) as u32;
        b[8..12].copy_from_slice(&len.to_le_bytes());
        let check = placed(check(&b[4..]), 0);
        b[..4].copy_from_slice(&check.to_le_bytes());
        b
    };
    let stored = &block[HEAD + 4..];
    let truncated = (0..stored.len()).map(|cut| with(&stored[..cut]));
    let mut rng = Rng::new(7);
    let random = (0..300).map(|_| {
        let n = 1 + rng.next() as usize % (2 * stored.len());
        with(&(0..n).map(|_| rng.next() as u8).collect::<Vec<_>>())
    });
    for (i, case) in truncated.chain(random).enumerate() {
        let got = next(&case, 0, false, shape, ROOM, &mut decoded);
        assert_eq!(got, Next::Corrupt, "case {i}");
    }
}

#[test]
fn an_lz4_payload_that_does_not_decode_to_its_length_is_corrupt_though_it_checks() {
    let shape = shape(Key::Varies { max: MAX_KEY }, 2);
    let block = zipped(shape, &groups(shape, 12, 4, false), 0);
    let mut decoded = vec![0; ROOM];
    let laid = match next(&block, 0, false, shape, ROOM, &mut decoded) {
        Next::Block(b) => b.decoded.expect("an LZ4 block"),
        got => panic!("{got:?}"),
    };
    // Change a byte of the stored payload, then check the block again as a writer would: the
    // decoder is given bytes no encoder wrote, and must refuse them or give a block of its
    // length, never panic.
    let sealed = |mut b: Vec<u8>| {
        let check = placed(check(&b[4..]), 0);
        b[..4].copy_from_slice(&check.to_le_bytes());
        b
    };
    let len = |n: usize| (n as u32).to_le_bytes();
    let mut cases: Vec<Vec<u8>> = [len(laid - HEAD - 1), len(laid - HEAD + 1), len(ROOM)]
        .into_iter()
        .map(|said| {
            let mut b = block.clone();
            b[HEAD..HEAD + 4].copy_from_slice(&said);
            b
        })
        .collect();
    let mut short = block[..block.len() - 1].to_vec();
    short[8..12].copy_from_slice(&len(block.len() - 1 - HEAD));
    cases.push(short);
    for case in cases {
        let got = next(&sealed(case), 0, false, shape, ROOM, &mut decoded);
        assert_eq!(got, Next::Corrupt);
    }
    for byte in HEAD + 4..block.len() {
        for value in [0, 1, 0x0f, 0xf0, 0xff, block[byte] ^ 0x80] {
            let mut b = block.clone();
            b[byte] = value;
            match next(&sealed(b), 0, false, shape, ROOM, &mut decoded) {
                Next::Block(b) => assert_eq!(b.decoded, Some(laid), "byte {byte}"),
                got => assert_eq!(got, Next::Corrupt, "byte {byte}"),
            }
        }
    }
}
