//! Avro container files, as this crate writes manifests and manifest lists: one block, stored
//! plain. The caller writes each record's fields in its schema's order with [`Record`].

/// The values of records, in the order their schema names them.
#[derive(Default)]
pub(crate) struct Record(Vec<u8>);

impl Record {
    /// An int or a long: a zigzag varint.
    pub(crate) fn long(&mut self, value: i64) {
        let mut zigzag = ((value << 1) ^ (value >> 63)) as u64;
        while zigzag >= 0x80 {
            self.0.push(zigzag as u8 | 0x80);
            zigzag >>= 7;
        }
        self.0.push(zigzag as u8);
    }

    pub(crate) fn boolean(&mut self, value: bool) {
        self.0.push(u8::from(value));
    }

    /// A string or bytes.
    pub(crate) fn bytes(&mut self, value: &[u8]) {
        self.long(value.len() as i64);
        self.0.extend_from_slice(value);
    }

    /// A `["null", T]` union, `T` written by `write`.
    pub(crate) fn optional<T>(&mut self, value: Option<T>, write: impl FnOnce(&mut Self, T)) {
        match value {
            None => self.long(0),
            Some(value) => {
                self.long(1);
                write(self, value);
            }
        }
    }

    /// An array of `items`, each written by `write`.
    pub(crate) fn array<T>(&mut self, items: &[T], mut write: impl FnMut(&mut Self, &T)) {
        if !items.is_empty() {
            self.long(items.len() as i64);
            items.iter().for_each(|item| write(self, item));
        }
        self.long(0);
    }
}

/// The file of `count` records, `records`, of `schema`, with `metadata` beside the schema in
/// its header. `sync` marks the end of its block.
pub(crate) fn container(
    schema: &str,
    metadata: &[(&str, String)],
    sync: [u8; 16],
    count: usize,
    records: Record,
) -> Vec<u8> {
    let mut file = Record(b"Obj\x01".to_vec());
    file.long(metadata.len() as i64 + 2);
    let header = [("avro.schema", schema), ("avro.codec", "null")];
    let more = metadata.iter().map(|(key, value)| (*key, value.as_str()));
    for (key, value) in header.into_iter().chain(more) {
        file.bytes(key.as_bytes());
        file.bytes(value.as_bytes());
    }
    file.long(0);
    file.0.extend_from_slice(&sync);
    if count > 0 {
        file.long(count as i64);
        file.bytes(&records.0);
        file.0.extend_from_slice(&sync);
    }
    file.0
}
