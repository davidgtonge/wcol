use super::*;
use crate::agg::Agg;
use crate::pack::CANONICAL;
use crate::schema::{put_key, AggKind, AggSpec, KeyKind, Part, Proofs};
use crate::testutil::{open, upsert, Groups, Rng};
use core::cmp::Reverse;

/// (int, string, float, int) keys, the string a string part: the parts a tie order reads.
fn schema() -> Schema {
    let count = AggSpec {
        kind: AggKind::CountStar,
        column: u32::MAX,
        agg: Agg::Count,
    };
    Schema::new(
        &[KeyKind::Int, KeyKind::String, KeyKind::Float, KeyKind::Int],
        vec![count],
    )
    .unwrap()
}

#[derive(Clone, Debug, PartialEq)]
enum Value {
    Null,
    Int(i64),
    Str(Vec<u8>),
    Float(f64),
}

/// Keys whose canonical bytes and the rule disagree: negative integers, strings of every
/// length sharing prefixes and bytes past ASCII, NULLs in each part, and `-0.0`, NaN and
/// infinities.
fn random_parts(rng: &mut Rng) -> Vec<Value> {
    let null = |rng: &mut Rng| rng.below(6) == 0;
    let int = |rng: &mut Rng| match null(rng) {
        true => Value::Null,
        false => Value::Int(rng.below(9) as i64 - 4),
    };
    let words: [&[u8]; 10] = [
        b"",
        b"a",
        b"ab",
        b"b",
        b"ba",
        b"\xc3\x85l",
        b"zz",
        b"abcdefgh",
        b"abcdefgh\0",
        b"abcdefghij",
    ];
    let string = match null(rng) {
        true => Value::Null,
        false => Value::Str(words[rng.below(10) as usize].to_vec()),
    };
    let floats = [
        -1.5,
        -0.0,
        0.0,
        2.0,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ];
    let float = match null(rng) {
        true => Value::Null,
        false => Value::Float(floats[rng.below(7) as usize]),
    };
    vec![int(rng), string, float, int(rng)]
}

fn key_of(schema: &Schema, parts: &[Value]) -> Vec<u8> {
    let parts: Vec<Part> = parts
        .iter()
        .map(|value| match value {
            Value::Null => Part::Null,
            Value::Int(v) => Part::Int(*v),
            Value::Str(s) => Part::Bytes(s),
            Value::Float(f) => Part::Float(*f),
        })
        .collect();
    let mut key = vec![0; 64];
    let len = put_key(schema, &parts, &mut key).unwrap();
    key.truncate(len);
    key
}

/// The rule, from the values themselves: each part of `order` ascending, NULLs last, then
/// the canonical bytes.
fn rule(order: &[usize], a: (&[Value], &[u8]), b: (&[Value], &[u8])) -> Ordering {
    let value = |v: &Value| match v {
        Value::Null => None,
        Value::Int(i) => Some((Some(*i), None, None)),
        Value::Str(s) => Some((None, Some(s.clone()), None)),
        Value::Float(f) => Some((None, None, Some(float_key(*f)))),
    };
    order
        .iter()
        .map(|&p| match (value(&a.0[p]), value(&b.0[p])) {
            (Some(x), Some(y)) => x.cmp(&y),
            (x, y) => x.is_none().cmp(&y.is_none()),
        })
        .find(|order| order.is_ne())
        .unwrap_or_else(|| a.1.cmp(b.1))
}

const ORDERS: [&[usize]; 4] = [&[], &[0, 1, 2, 3], &[1], &[3, 2, 0]];

#[test]
fn ties_order_each_part_as_the_finalizer_does_then_the_bytes() {
    let schema = schema();
    let mut rng = Rng::new(4);
    let parts: Vec<_> = (0..300).map(|_| random_parts(&mut rng)).collect();
    let keys: Vec<_> = parts.iter().map(|p| key_of(&schema, p)).collect();
    for order in ORDERS {
        let ties = Ties::new(&schema, order, &CANONICAL);
        for (a, b) in (0..parts.len()).zip(parts.len() / 2..) {
            let (a, b) = (a, b % parts.len());
            let expect = rule(order, (&parts[a], &keys[a]), (&parts[b], &keys[b]));
            let got = ties.cmp(&keys[a], &keys[b]);
            assert_eq!(got, expect, "{order:?}: {:?} vs {:?}", parts[a], parts[b]);
            assert_leads(ties, &keys[a], &keys[b], expect);
        }
    }
    // Where the bytes disagree: -1 after 1, "b" before "ab", a NULL first part before a
    // NULL second one.
    let ties = Ties::new(&schema, &[0, 1], &CANONICAL);
    let key = |a, b| key_of(&schema, &[a, b, Value::Null, Value::Null]);
    let (one, minus) = (Value::Int(1), Value::Int(-1));
    let (ab, b) = (Value::Str(b"ab".to_vec()), Value::Str(b"b".to_vec()));
    for (first, second) in [
        (key(minus.clone(), b.clone()), key(one.clone(), b.clone())),
        (key(one.clone(), ab.clone()), key(one.clone(), b.clone())),
        (key(one.clone(), Value::Null), key(Value::Null, b.clone())),
    ] {
        assert!(key::cmp(&first, &second).is_gt(), "the bytes disagree");
        assert!(ties.cmp(&first, &second).is_lt(), "the rule");
    }
}

/// Two keys' leads are equal, or ordered as the keys are.
fn assert_leads(ties: Ties, a: &[u8], b: &[u8], order: Ordering) {
    let leads = ties.lead(a).cmp(&ties.lead(b));
    assert!(
        leads.is_eq() || leads == order,
        "leads {leads:?}, keys {order:?}"
    );
}

/// Packed keys order ties by their parts read where they lie, as the rule orders their
/// values: each part narrower than its canonical bytes, with negative values and NULLs.
#[test]
fn packed_keys_order_ties_as_their_parts_do() {
    let count = AggSpec {
        kind: AggKind::CountStar,
        column: u32::MAX,
        agg: Agg::Count,
    };
    // (int of 1 byte, float, int of 2 bytes), each part nullable.
    let proofs = Proofs {
        key_widths: vec![1, 8, 2],
        nullable_keys: 0b111,
        counts_rows: vec![true],
    };
    let schema = Schema::new(&[KeyKind::Int, KeyKind::Float, KeyKind::Int], vec![count]).unwrap();
    let schema = schema.with_proofs(proofs).unwrap();
    let Packing::Fixed(fixed) = schema.packing() else {
        panic!("a key of numeric parts packs");
    };
    let mut rng = Rng::new(9);
    let floats = [-1.5, -0.0, 0.0, 2.0, f64::NAN, f64::INFINITY];
    let mut value = |part| match (rng.below(6), part) {
        (0, _) => Value::Null,
        (_, 0) => Value::Int(rng.below(256) as i64 - 128),
        (_, 1) => Value::Float(floats[rng.below(6) as usize]),
        _ => Value::Int(rng.below(1 << 16) as i64 - (1 << 15)),
    };
    let groups: Vec<(Vec<Value>, Vec<u8>, Vec<u8>)> = (0..300)
        .map(|_| {
            let parts: Vec<Value> = (0..3).map(&mut value).collect();
            let canonical = key_of(&schema, &parts);
            let mut packed = vec![0; fixed.key_len()];
            fixed.pack(&canonical, &mut packed).expect("each part fits");
            (parts, canonical, packed)
        })
        .collect();
    for order in [&[][..], &[0, 1, 2], &[2], &[1, 0]] {
        let ties = Ties::new(&schema, order, schema.packing());
        for (a, b) in groups.iter().zip(groups.iter().rev()) {
            let expect = rule(order, (&a.0, &a.1), (&b.0, &b.1));
            let (x, y) = (&a.0, &b.0);
            assert_eq!(ties.cmp(&a.2, &b.2), expect, "{order:?}: {x:?} vs {y:?}");
            assert_leads(ties, &a.2, &b.2, expect);
        }
    }
}

/// Random groups: keys, their parts, and counts, of which many tie.
fn groups(rng: &mut Rng, n: usize, range: u64) -> Vec<(u64, Vec<Value>, Vec<u8>)> {
    let schema = schema();
    let mut seen = std::collections::BTreeSet::new();
    let mut groups = Vec::new();
    while groups.len() < n {
        let parts = random_parts(rng);
        let key = key_of(&schema, &parts);
        if seen.insert(key.clone()) {
            groups.push((rng.below(range), parts, key));
        }
    }
    groups
}

/// The keys of the `keep` first groups in rank order, sorted; every group for `keep` 0.
fn sorted(order: &[usize], groups: &[(u64, Vec<Value>, Vec<u8>)], keep: usize) -> Vec<Vec<u8>> {
    let mut by_rank: Vec<_> = groups.iter().collect();
    by_rank.sort_by(|a, b| {
        let ties = || rule(order, (&a.1, &a.2), (&b.1, &b.2));
        Reverse(a.0).cmp(&Reverse(b.0)).then_with(ties)
    });
    if keep > 0 {
        by_rank.truncate(keep);
    }
    let mut keys: Vec<_> = by_rank.into_iter().map(|g| g.2.clone()).collect();
    keys.sort();
    keys
}

/// The groups' table, keyed and counted as given.
fn table(groups: &[(u64, Vec<Value>, Vec<u8>)]) -> GroupTable {
    let mut rows = Groups::new(1);
    for (count, _, key) in groups {
        rows.push(key, &[*count]);
    }
    let n = groups.len();
    let mut t = open(n.max(1), n * 64 + 64, 0, &[Agg::Count], &CANONICAL).unwrap();
    upsert(&mut t, rows.all()).unwrap();
    t
}

#[test]
fn the_table_cut_keeps_what_a_sort_does() {
    let schema = schema();
    let mut rng = Rng::new(9);
    for case in 0..800 {
        let n = rng.below(80) as usize + 1;
        let range = [1, 3, 1 << 40][case % 3];
        let groups = groups(&mut rng, n, range);
        let keep = rng.below(n as u64 + 3) as usize;
        let order = ORDERS[case % ORDERS.len()];
        let expect = sorted(order, &groups, keep);
        let mut t = table(&groups);
        let (mut heap, mut ids, mut last) = (vec![0; keep], vec![0; n], vec![0; 64]);
        let ties = Ties::new(&schema, order, &CANONICAL);
        cut_table(&mut t, Some(0), ties, &mut heap, &mut ids, &mut last);
        let mut got: Vec<_> = (0..t.len()).map(|id| t.key(id).to_vec()).collect();
        got.sort();
        assert_eq!(got, expect, "case {case} keep {keep}");
        // With no count, the cut keeps the least keys, as a sort of equal counts does.
        let tied: Vec<_> = groups
            .iter()
            .map(|(_, v, k)| (0, v.clone(), k.clone()))
            .collect();
        let mut t = table(&groups);
        cut_table(&mut t, None, ties, &mut heap, &mut ids, &mut last);
        let mut got: Vec<_> = (0..t.len()).map(|id| t.key(id).to_vec()).collect();
        got.sort();
        assert_eq!(
            got,
            sorted(order, &tied, keep),
            "case {case} keep {keep}, least"
        );
    }
}
