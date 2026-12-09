//! What the unit tests share: a deterministic random source, and the encoders that build their
//! input.

pub struct Rng(pub u64);

impl Rng {
    /// A xorshift draw below `n`.
    pub fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// Append `v` as a ULEB128 varint.
pub fn uleb(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// `values` of `width` bits each, packed least-significant bit first into whole groups of 8,
/// the last padded with zeros: as the hybrid and delta encodings store them.
pub fn pack(values: impl IntoIterator<Item = u64>, width: usize) -> Vec<u8> {
    let mut bits = Vec::new();
    for (k, v) in values.into_iter().enumerate() {
        let groups_end = (k / 8 + 1) * width;
        bits.resize(bits.len().max(groups_end), 0);
        for b in (0..width).filter(|&b| v >> b & 1 == 1) {
            bits[(k * width + b) / 8] |= 1 << ((k * width + b) % 8);
        }
    }
    bits
}

/// `values` as one bit-packed hybrid run of `width`-bit values.
pub fn bit_packed(values: &[u32], width: usize) -> Vec<u8> {
    let mut out = Vec::new();
    uleb((values.len().div_ceil(8) as u64) << 1 | 1, &mut out);
    out.extend(pack(values.iter().map(|&v| u64::from(v)), width));
    out
}
