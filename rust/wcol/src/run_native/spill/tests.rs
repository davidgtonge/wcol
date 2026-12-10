use super::*;

/// Runs written one after another read back from their own extents, and a read past a run's
/// end, or of a run never written, fails.
#[test]
fn runs_read_back_from_their_extents() {
    let dir = SpillDir::new();
    let mut spill = dir.spill(7);
    spill.put("a", b"hello ").unwrap();
    spill.put("a", b"world").unwrap();
    spill.put("b", b"second").unwrap();
    assert_eq!(spill.bytes, 17);
    let mut buf = [0u8; 5];
    spill.read("a", 6, &mut buf).unwrap();
    assert_eq!(&buf, b"world");
    spill.read("b", 1, &mut buf).unwrap();
    assert_eq!(&buf, b"econd");
    assert!(spill
        .read("b", 2, &mut buf)
        .unwrap_err()
        .contains("out of range"));
    assert!(spill
        .read("c", 0, &mut buf)
        .unwrap_err()
        .contains("out of range"));
    // A run is one extent, so it cannot grow once another has started.
    assert!(spill.put("a", b"!").is_err());
    dir.remove().unwrap();
}

/// The directory goes when the run ends, and when it fails, dropped without `remove`; a run
/// that never spilled has none to remove.
#[test]
fn the_spill_directory_goes_with_its_run() {
    for failed in [false, true] {
        let dir = SpillDir::new();
        let mut spill = dir.spill(0);
        spill.put("a", &[1; 64]).unwrap();
        let parent = spill.path().parent().unwrap().to_path_buf();
        assert!(parent.is_dir());
        drop(spill);
        if failed {
            drop(dir);
        } else {
            dir.remove().unwrap();
        }
        assert!(!parent.exists(), "failed: {failed}");
    }
    SpillDir::new().remove().unwrap();
}
