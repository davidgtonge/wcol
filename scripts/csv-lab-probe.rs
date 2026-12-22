
/// Size probe: the CSV planner, its reads from the memory of the host.
#[no_mangle]
pub unsafe extern "C" fn wcol_csv_probe(ptr: *const u8, len: u32, file_bytes: u64) -> u32 {
    let bytes = slice::from_raw_parts(ptr, len as usize);
    let read = |at: u64, n: usize| Ok(bytes[at as usize % bytes.len()..][..n].to_vec());
    match crate::plan::csv::plan_csv(file_bytes, 4 << 20, read) {
        Ok((plan, _)) => plan.rows as u32,
        Err(err) => fail(err),
    }
}
