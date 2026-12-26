use super::{floats, FeatureMoments};
use crate::program::codec::take;
use wcol_data::error::WcolResult;

pub fn decode_kmeans_moments(
    bytes: &[u8],
    dimensions: usize,
) -> WcolResult<(FeatureMoments, Vec<f64>)> {
    let header = 8usize
        .checked_add(dimensions.checked_mul(24).ok_or("moments size overflow")?)
        .and_then(|size| size.checked_add(4))
        .ok_or("moments size overflow")?;
    let invalid = "invalid iterative feature moments";
    let mut body = (bytes.strip_prefix(b"WFM1"))
        .filter(|_| bytes.len() >= header)
        .ok_or(invalid)?;
    if u32::from_le_bytes(take(&mut body).ok_or(invalid)?) as usize != dimensions {
        return Err("iterative feature moment dimensions mismatch".into());
    }
    // A count and two sums a dimension, each of eight bytes.
    let (moments, mut body) = body.split_at_checked(dimensions * 24).ok_or(invalid)?;
    let (moments, _) = moments.as_chunks::<8>().0.as_chunks::<3>();
    let mut counts = Vec::with_capacity(dimensions);
    let mut sums = Vec::with_capacity(dimensions);
    let mut sum_squares = Vec::with_capacity(dimensions);
    for &[count, sum, sum_square] in moments {
        counts.push(u64::from_le_bytes(count));
        sums.push(f64::from_le_bytes(sum));
        sum_squares.push(f64::from_le_bytes(sum_square));
    }
    let rows = u32::from_le_bytes(take(&mut body).ok_or(invalid)?) as usize;
    let values = rows.checked_mul(dimensions).ok_or("sample size overflow")?;
    if body.len() != values * 8 {
        return Err("invalid iterative initialization sample".into());
    }
    let sample = floats(body);
    Ok((
        FeatureMoments {
            counts,
            sums,
            sum_squares,
        },
        sample,
    ))
}

pub fn encode_kmeans_moments(moments: &FeatureMoments, sample: &[f64]) -> Vec<u8> {
    let dimensions = moments.counts.len();
    let mut wire = Vec::with_capacity(12 + dimensions * 24 + sample.len() * 8);
    wire.extend_from_slice(b"WFM1");
    wire.extend_from_slice(&(dimensions as u32).to_le_bytes());
    for column in 0..dimensions {
        wire.extend_from_slice(&moments.counts[column].to_le_bytes());
        wire.extend_from_slice(&moments.sums[column].to_le_bytes());
        wire.extend_from_slice(&moments.sum_squares[column].to_le_bytes());
    }
    wire.extend_from_slice(&((sample.len() / dimensions) as u32).to_le_bytes());
    for value in sample {
        wire.extend_from_slice(&value.to_le_bytes());
    }
    wire
}

pub fn encode_kmeans_normalization(means: &[f64], scales: &[f64]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(8 + means.len() * 16);
    bytes.extend_from_slice(b"WKN1");
    bytes.extend_from_slice(&(means.len() as u32).to_le_bytes());
    for value in means.iter().chain(scales) {
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    bytes
}

pub fn decode_kmeans_normalization(
    bytes: &[u8],
    dimensions: usize,
) -> WcolResult<(Vec<f64>, Vec<f64>)> {
    let sized = bytes.len() == 8 + dimensions * 16;
    let body = bytes.strip_prefix(b"WKN1").and_then(|mut body| {
        let stated = u32::from_le_bytes(take(&mut body)?) as usize;
        (sized && stated == dimensions).then_some(body)
    });
    let Some(body) = body else {
        return Err("invalid iterative normalization wire".into());
    };
    let values = floats(body);
    let (means, scales) = values.split_at(dimensions);
    if values.iter().any(|value| !value.is_finite()) || scales.iter().any(|value| *value < 0.0) {
        return Err("invalid iterative normalization values".into());
    }
    Ok((means.to_vec(), scales.to_vec()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each fault of a wire keeps its own words, in the order a reader meets them.
    #[test]
    fn a_wire_cut_short_or_of_other_dimensions_says_which() {
        let failed = |why: wcol_data::error::WcolError| why.as_str().to_string();
        let moments = FeatureMoments {
            counts: vec![2, 2],
            sums: vec![3.0, 5.0],
            sum_squares: vec![5.0, 13.0],
        };
        let sample = [1.0, 2.0, 2.0, 3.0];
        let wire = encode_kmeans_moments(&moments, &sample);
        let decoded = |wire: &[u8], dimensions| decode_kmeans_moments(wire, dimensions);
        assert_eq!(decoded(&wire, 2).unwrap(), (moments, sample.to_vec()));
        let header = 8 + 2 * 24 + 4;
        for end in 0..wire.len() {
            let why = match end < header {
                true => "invalid iterative feature moments",
                false => "invalid iterative initialization sample",
            };
            assert_eq!(decoded(&wire[..end], 2).map_err(failed), Err(why.into()));
        }
        let mismatch = "iterative feature moment dimensions mismatch";
        assert_eq!(decoded(&wire, 1).map_err(failed), Err(mismatch.into()));
        let overflow = "moments size overflow";
        assert_eq!(
            decoded(&wire, usize::MAX).map_err(failed),
            Err(overflow.into())
        );

        let wire = encode_kmeans_normalization(&[1.0, 2.0], &[1.0, 0.0]);
        let decoded = |wire: &[u8], dimensions| decode_kmeans_normalization(wire, dimensions);
        assert_eq!(decoded(&wire, 2).unwrap(), (vec![1.0, 2.0], vec![1.0, 0.0]));
        let invalid = "invalid iterative normalization wire";
        for end in 0..wire.len() {
            assert_eq!(
                decoded(&wire[..end], 2).map_err(failed),
                Err(invalid.into())
            );
        }
        assert_eq!(decoded(&wire, 1).map_err(failed), Err(invalid.into()));
        let negative = encode_kmeans_normalization(&[1.0], &[-1.0]);
        assert_eq!(
            decoded(&negative, 1).map_err(failed),
            Err("invalid iterative normalization values".into())
        );
    }
}
