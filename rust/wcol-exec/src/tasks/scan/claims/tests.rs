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
        members: vec![id - 3],
    };
    let mut claims = Claims::open(&[unit(3), unit(7)], 5).unwrap();
    assert_eq!(answered(&mut claims, 7), [4]);
    assert_eq!(claims.more, More::Claimable);
    assert!(claims
        .answer(CLAIM_TICKETS.start, &3u32.to_le_bytes())
        .is_err());
    assert!(answered(&mut claims, NO_UNIT).is_empty());
    assert_eq!(claims.more, More::Nothing);
}

#[test]
fn a_claiming_scan_knows_its_units_by_their_places_in_its_list() {
    let units = [
        ClaimUnit {
            id: 1,
            members: vec![1, 2],
        },
        ClaimUnit {
            id: 0,
            members: vec![0],
        },
    ];
    let claims = Claims::open(&units, 3).unwrap();
    assert_eq!(claims.units, HashMap::from([(0, vec![0]), (1, vec![1, 2])]));
    assert_eq!((claims.more, claims.ready.len()), (More::Claimable, 0));
    let unplanned = Claims::open(&units, 2).err().unwrap();
    assert!(
        unplanned.as_str().contains("member 2 of the 2"),
        "{unplanned}"
    );
}

#[test]
fn a_scan_of_no_units_has_every_member_at_hand_and_takes_no_answer() {
    let mut claims = Claims::open(&[], 2).unwrap();
    assert_eq!(
        (claims.more, &claims.ready),
        (More::Nothing, &[0, 1].into())
    );
    assert!(claims
        .answer(CLAIM_TICKETS.start, &3u32.to_le_bytes())
        .is_err());
    assert_eq!(claims.ready, [0, 1]);
}
