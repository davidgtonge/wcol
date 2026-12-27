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
    claims.answer(ticket, &id.to_le_bytes()).unwrap()
}

#[test]
fn a_claim_is_answered_once_and_none_follows_the_last() {
    let unit = |id| ClaimUnit {
        id,
        row_groups: vec![id],
    };
    let mut claims = Claims::new(&[unit(3), unit(7)], &[3, 7]).unwrap();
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
    let claims = Claims::new(&units, &[3, 7, 9]).unwrap();
    assert_eq!(claims.units, HashMap::from([(3, vec![0]), (7, vec![1, 2])]));
    assert_eq!(more(Some(&claims)), More::Claimable);
    assert_eq!(more(None), More::Nothing);
    let unplanned = Claims::new(&units, &[3, 7]).err().unwrap();
    assert!(unplanned.as_str().contains("row group 9"), "{unplanned}");
}
