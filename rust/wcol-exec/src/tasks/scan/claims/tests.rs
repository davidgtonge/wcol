use super::*;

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
    assert_eq!(
        claims.units,
        BTreeMap::from([(3, vec![0]), (7, vec![1, 2])])
    );
    assert_eq!(more(Some(&claims)), More::Claimable);
    assert_eq!(more(None), More::Nothing);
    let unplanned = Claims::new(&units, &[3, 7]).err().unwrap();
    assert!(unplanned.as_str().contains("row group 9"), "{unplanned}");
}
