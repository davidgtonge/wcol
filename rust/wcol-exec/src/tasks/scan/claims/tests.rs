use super::*;

/// A claim of the units 3 and 7, then the answer `id` to it.
fn answered(claims: &mut Claims, id: u32) -> Vec<usize> {
    let Next::Read { ticket, .. } = claims.ask() else {
        panic!("a claim is a read");
    };
    assert_eq!(claims.more, More::Claiming(ticket));
    // Another ticket's answer is refused, and the claim still waits.
    assert!(claims.answer(ticket + 1, &id.to_le_bytes()).is_err());
    assert_eq!(claims.more, More::Claiming(ticket));
    claims.answer(ticket, &id.to_le_bytes()).unwrap();
    claims.ready.drain(..).collect()
}

#[test]
fn a_claim_is_answered_once_and_none_follows_the_last() {
    let unit = |id| ClaimUnit {
        id,
        row_groups: vec![id],
    };
    let mut claims = Claims::open(&[unit(3), unit(7)], [3, 7].into_iter()).unwrap();
    assert_eq!(answered(&mut claims, 7), [1]);
    assert_eq!(claims.more, More::Claimable);
    assert!(claims
        .answer(CLAIM_TICKETS.start, &3u32.to_le_bytes())
        .is_err());
    assert!(answered(&mut claims, NO_UNIT).is_empty());
    assert_eq!(claims.more, More::Nothing);
}

#[test]
fn a_claiming_scan_knows_its_units_by_footer_index() {
    let units = [
        ClaimUnit {
            id: 7,
            row_groups: vec![7, 9],
        },
        ClaimUnit {
            id: 3,
            row_groups: vec![3],
        },
    ];
    let claims = Claims::open(&units, [3, 7, 9].into_iter()).unwrap();
    assert_eq!(claims.units, HashMap::from([(3, vec![0]), (7, vec![1, 2])]));
    assert_eq!((claims.more, claims.ready.len()), (More::Claimable, 0));
    let unplanned = Claims::open(&units, [3, 7].into_iter()).err().unwrap();
    assert!(unplanned.as_str().contains("row group 9"), "{unplanned}");
}

#[test]
fn a_scan_of_no_units_has_every_member_at_hand_and_takes_no_answer() {
    let mut claims = Claims::open(&[], [3, 7].into_iter()).unwrap();
    assert_eq!(
        (claims.more, &claims.ready),
        (More::Nothing, &[0, 1].into())
    );
    assert!(claims
        .answer(CLAIM_TICKETS.start, &3u32.to_le_bytes())
        .is_err());
    assert_eq!(claims.ready, [0, 1]);
}
