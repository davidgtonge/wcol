use super::*;
use wcol_data::mask::{count, for_each_set, full_mask, is_zero, retain_row};

#[test]
fn retain_and_iterate_round_trip() {
    let mut mask = full_mask(70);
    retain(&mut mask, |row| row % 3 == 0);
    let mut seen = Vec::new();
    for_each_set(&mask, |row| seen.push(row));
    let expected: Vec<usize> = (0..70).filter(|v| v % 3 == 0).collect();
    assert_eq!(seen, expected);
    assert_eq!(count(&mask), expected.len() as u64);
}

#[test]
fn retain_range_matches_retain_row() {
    for start in 0..40 {
        for n in 0..40 {
            let rows = start + n + 8;
            let mut via_range = full_mask(rows);
            let mut via_rows = full_mask(rows);
            retain_range(&mut via_range, start, start + n, |row| row % 3 != 0);
            for row in start..start + n {
                retain_row(&mut via_rows, row, row % 3 != 0);
            }
            assert_eq!(via_range, via_rows, "start={start} n={n}");
        }
    }
    let mut sparse = full_mask(80);
    retain(&mut sparse, |row| row % 5 == 0);
    let mut expected = sparse.clone();
    retain_range(&mut sparse, 10, 50, |row| row % 2 == 0);
    for row in 10..50 {
        retain_row(&mut expected, row, row % 2 == 0);
    }
    assert_eq!(sparse, expected);
    let mut empty = full_mask(16);
    retain_range(&mut empty, 4, 4, |_| false);
    assert_eq!(count(&empty), 16);
}

#[test]
fn retain_run_clears_word_ranges() {
    let mut mask = full_mask(4096);
    retain_run(&mut mask, 0, 4096, false);
    assert!(is_zero(&mask));

    let mut mask = full_mask(80);
    retain_run(&mut mask, 5, 40, false);
    let mut seen = Vec::new();
    for_each_set(&mask, |row| seen.push(row));
    let expected: Vec<usize> = (0..5).chain(45..80).collect();
    assert_eq!(seen, expected);

    let mut mask = full_mask(32);
    retain_run(&mut mask, 0, 32, false);
    assert_eq!(mask, vec![0]);

    let mut mask = full_mask(16);
    retain_run(&mut mask, 4, 0, false);
    assert_eq!(count(&mask), 16);
    retain_run(&mut mask, 4, 8, true);
    assert_eq!(count(&mask), 16);
}

#[test]
fn an_id_past_the_entries_is_not_accepted() {
    assert_eq!(
        accepted_word(&[1, 0, 2, 3, 1], &[false, true, true]),
        0b10101
    );
    assert_eq!(accepted_word(&[1; 32], &[false, true]), u32::MAX);
    assert_eq!(accepted_word(&[], &[true]), 0);
}

#[test]
fn and_bits_matches_retain_row_at_every_offset() {
    for start in 0..32 {
        for n in 0..=32u32 {
            let rows = start + n as usize + 8;
            let mut via_bits = full_mask(rows);
            let mut via_rows = full_mask(rows);
            let bits = 0xA5A5_A5A5u32;
            and_bits(&mut via_bits, start, bits, n);
            for i in 0..n as usize {
                retain_row(&mut via_rows, start + i, (bits >> i) & 1 == 1);
            }
            assert_eq!(via_bits, via_rows, "start={start} n={n}");
        }
    }
}

/// The block's rows from 60 on: its second word lies past the mask's two.
#[test]
#[should_panic(expected = "index out of bounds")]
fn rows_past_the_mask_panic_rather_than_pass_unfiltered() {
    and_bits(&mut full_mask(64), 60, 0, 8);
}

#[test]
fn clear_range_past_mask_clears_last_word() {
    let mut mask = full_mask(64);
    retain_run(&mut mask, 10, 1000, false);
    let mut seen = Vec::new();
    for_each_set(&mask, |row| seen.push(row));
    assert_eq!(seen, (0..10).collect::<Vec<_>>());
    assert_eq!(mask[1], 0);

    let mut mask = full_mask(40);
    retain_run(&mut mask, 0, 100, false);
    assert!(is_zero(&mask));

    let mut mask = full_mask(40);
    retain_run(&mut mask, 35, 200, false);
    let mut seen = Vec::new();
    for_each_set(&mask, |row| seen.push(row));
    assert_eq!(seen, (0..35).collect::<Vec<_>>());
}

#[test]
fn retain_dense_word_matches_sparse() {
    let mut dense = full_mask(32);
    retain(&mut dense, |row| row % 3 != 0);
    let mut sparse = vec![0xAAAA_AAAAu32];
    retain(&mut sparse, |row| row % 3 != 0);
    let expected: u32 = (0..32)
        .filter(|row| row % 3 != 0)
        .fold(0u32, |bits, row| bits | (1u32 << row));
    assert_eq!(dense[0], expected);
    let sparse_expected: u32 = (0..32)
        .filter(|row| (0xAAAA_AAAAu32 >> row) & 1 == 1 && row % 3 != 0)
        .fold(0u32, |bits, row| bits | (1u32 << row));
    assert_eq!(sparse[0], sparse_expected);
}
