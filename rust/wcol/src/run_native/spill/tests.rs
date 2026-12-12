use super::*;

/// `bytes`, lent as a put's or a read's.
fn lent(bytes: &mut [u8]) -> Lent {
    Lent::new(bytes.as_mut_ptr(), bytes.len()).unwrap()
}

fn put(spill: &mut Spill, key: &str, mut bytes: Vec<u8>) -> Result<(), String> {
    spill.put(key, lent(&mut bytes))?.run()
}

fn read(spill: &Spill, key: &str, offset: u64, buf: &mut [u8]) -> Result<(), String> {
    spill.read(key, offset, lent(buf))?.run()
}

/// Runs written one after another read back from their own extents, and a read past a run's
/// end, or of a run never written, fails.
#[test]
fn runs_read_back_from_their_extents() {
    let dir = SpillDir::new();
    let mut spill = dir.spill(7);
    put(&mut spill, "a", b"hello ".to_vec()).unwrap();
    put(&mut spill, "a", b"world".to_vec()).unwrap();
    put(&mut spill, "b", b"second".to_vec()).unwrap();
    assert_eq!(spill.bytes, 17);
    let mut buf = [0u8; 5];
    read(&spill, "a", 6, &mut buf).unwrap();
    assert_eq!(&buf, b"world");
    read(&spill, "b", 1, &mut buf).unwrap();
    assert_eq!(&buf, b"econd");
    let out_of_range = |key, offset| {
        let mut buf = [0u8; 5];
        let err = spill.read(key, offset, lent(&mut buf)).err().unwrap();
        assert!(err.contains("out of range"), "{err}");
    };
    out_of_range("b", 2);
    out_of_range("b", u64::MAX);
    out_of_range("c", 0);
    // A run is one extent, so it cannot grow once another has started.
    assert!(spill.put("a", lent(&mut [1])).is_err());
    dir.remove().unwrap();
}

/// Ops are placed when they are taken and may run later, in any order, on any thread: a put
/// placed after another lands after it, and the file is made by whichever runs first.
#[test]
fn placed_ops_run_in_any_order_on_any_thread() {
    let dir = SpillDir::new();
    let mut spill = dir.spill(1);
    let (mut first, mut second) = (vec![1u8; 4096], vec![2u8; 100]);
    let ops = [
        spill.put("a", lent(&mut first)).unwrap(),
        spill.put("a", lent(&mut second)).unwrap(),
    ];
    std::thread::scope(|scope| {
        for op in ops.into_iter().rev() {
            scope.spawn(move || op.run()).join().unwrap().unwrap();
        }
    });
    let mut back = vec![0u8; 4196];
    read(&spill, "a", 0, &mut back).unwrap();
    assert!(back[..4096].iter().all(|&b| b == 1) && back[4096..].iter().all(|&b| b == 2));
    assert_eq!(spill.end().unwrap(), 4196);
    dir.remove().unwrap();
}

/// The directory goes when the run ends, and when it fails, dropped without `remove`; a run
/// that never spilled has none to remove.
#[test]
fn the_spill_directory_goes_with_its_run() {
    for failed in [false, true] {
        let dir = SpillDir::new();
        let mut spill = dir.spill(0);
        put(&mut spill, "a", vec![1; 64]).unwrap();
        let parent = spill.file.path.parent().unwrap().to_path_buf();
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
