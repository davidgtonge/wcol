//! Resident sink of a planned graph. Typed batches stay in the graph's Wasm instance.

use crate::kernels::kmeans::{
    standardize, wire, FeatureMoments, KMeansConfig, KMeansKernel, KMeansResident,
};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{Entry, OwnedWcolBatch, WcolColumn};

enum Data {
    Loading(Vec<f64>),
    Loaded(Vec<f64>),
    Normalized(KMeansResident),
}

enum Command {
    Normalize(Vec<u8>),
    Round(Vec<u8>),
    Memory,
}

/// What a host asks of a resident graph, as it numbers them (`wcs_sp_command`'s `kind`):
/// TypeScript's `RESIDENT_COMMAND`, which `tests/ffi-mirrors.test.ts` holds to these.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Ask {
    /// The most it may hold, set before any row loads.
    MemoryLimit = 0,
    Normalize = 1,
    Round = 2,
    Memory = 3,
}

impl Ask {
    fn of(kind: u32) -> Option<Self> {
        [
            Self::MemoryLimit,
            Self::Normalize,
            Self::Round,
            Self::Memory,
        ]
        .into_iter()
        .find(|ask| *ask as u32 == kind)
    }
}

pub struct ResidentExec {
    kernel: KMeansKernel,
    data: Data,
    pending: Option<Command>,
    response: Vec<u8>,
    memory_limit: usize,
    load_peak: usize,
    normalize_peak: usize,
    round_peak: usize,
}

impl ResidentExec {
    pub fn new(config: KMeansConfig) -> WcolResult<Self> {
        let kernel = KMeansKernel { config };
        kernel
            .validate_config()
            .map_err(|e| format!("resident config: {e:?}"))?;
        Ok(Self {
            kernel,
            data: Data::Loading(Vec::new()),
            pending: None,
            response: Vec::new(),
            memory_limit: 40 * 1024 * 1024,
            load_peak: 0,
            normalize_peak: 0,
            round_peak: 0,
        })
    }

    pub fn loading(&self) -> bool {
        matches!(self.data, Data::Loading(_))
    }
    pub fn ready(&self) -> bool {
        !self.loading() && self.pending.is_none()
    }
    /// A command waits for [`Self::poll_command`].
    pub fn has_command(&self) -> bool {
        self.pending.is_some()
    }
    pub fn response(&self) -> &[u8] {
        &self.response
    }

    pub fn load_batch(&mut self, batch: &OwnedWcolBatch) -> WcolResult<()> {
        let Data::Loading(raw) = &mut self.data else {
            return Err("resident graph already loaded".into());
        };
        let mut columns = Vec::new();
        let view = batch.view_with(&mut columns);
        if view.columns.len() != self.kernel.config.dimensions {
            return Err("resident feature count mismatch".into());
        }
        let rows = (0..view.row_count)
            .filter(|row| {
                batch
                    .selection_mask()
                    .is_none_or(|mask| mask.is_selected(*row))
            })
            .count();
        let values = rows
            .checked_mul(view.columns.len())
            .and_then(|added| raw.len().checked_add(added))
            .ok_or("resident feature size overflow")?;
        // Reserve normalization headroom while loading, before growing the raw matrix.
        let (capacity, load_peak) =
            plan_feature_capacity(raw.capacity(), values, self.memory_limit)?;
        raw.try_reserve_exact(capacity.saturating_sub(raw.len()))
            .map_err(|e| {
                WcolError::new(
                    ErrorClass::Retryable,
                    format!("resident feature allocation: {e}"),
                )
            })?;
        self.load_peak = self.load_peak.max(load_peak);
        for row in 0..view.row_count {
            if batch
                .selection_mask()
                .is_some_and(|mask| !mask.is_selected(row))
            {
                continue;
            }
            for column in view.columns {
                let value = match (column, column.entry(row)?) {
                    // A text column is refused even where its row is NULL: the request names
                    // it as a feature, which is the sender's fault.
                    (WcolColumn::Utf8 { .. }, _) | (_, Some(Entry::Bytes(_))) => {
                        return Err(WcolError::new(
                            ErrorClass::BadInput,
                            "resident features must be numeric",
                        ))
                    }
                    (_, None) => f64::NAN,
                    (_, Some(Entry::Int(value))) => value as f64,
                    (_, Some(Entry::Float(value))) => value,
                };
                // A valid value k-means has no place for: no invariant broke.
                if value.is_infinite() {
                    return Err(WcolError::new(
                        ErrorClass::Refused,
                        "resident feature is infinite",
                    ));
                }
                raw.push(value);
            }
        }
        Ok(())
    }

    pub fn finish_load(&mut self) -> WcolResult<()> {
        let Data::Loading(raw) = &self.data else {
            return Err("resident graph already loaded".into());
        };
        let dims = self.kernel.config.dimensions;
        let moments = if raw.is_empty() {
            FeatureMoments {
                counts: vec![0; dims],
                sums: vec![0.0; dims],
                sum_squares: vec![0.0; dims],
            }
        } else {
            FeatureMoments::from_nullable_rows(raw, dims)
                .map_err(|e| WcolError::from(format!("resident moments: {e:?}")))?
        };
        self.response = wire::encode_kmeans_moments(&moments, &raw[..raw.len().min(dims * 4096)]);
        let Data::Loading(raw) = std::mem::replace(&mut self.data, Data::Loading(Vec::new()))
        else {
            unreachable!()
        };
        self.data = Data::Loaded(raw);
        Ok(())
    }

    /// Commands are queued by RPC; the existing graph pump executes them on its next step.
    pub fn command(&mut self, kind: u32, bytes: &[u8]) -> WcolResult<()> {
        let ask = Ask::of(kind);
        if ask == Some(Ask::MemoryLimit) {
            return self.limit_memory(bytes);
        }
        if !self.ready() {
            return Err("resident graph is not ready for a command".into());
        }
        let command = match (ask, &self.data) {
            (Some(Ask::Normalize), Data::Loaded(_)) => Command::Normalize(bytes.to_vec()),
            (Some(Ask::Round), Data::Normalized(_)) => Command::Round(bytes.to_vec()),
            (Some(Ask::Memory), _) if bytes.is_empty() => Command::Memory,
            _ => return Err("invalid resident command or phase".into()),
        };
        self.response.clear();
        self.pending = Some(command);
        Ok(())
    }

    /// Hold at most the `u64` of `bytes`: asked before any row loads.
    fn limit_memory(&mut self, bytes: &[u8]) -> WcolResult<()> {
        let unloaded = matches!(&self.data, Data::Loading(raw) if raw.capacity() == 0);
        let limit = match bytes.try_into() {
            Ok(limit) if unloaded => u64::from_le_bytes(limit),
            _ => return Err("resident memory limit must be configured before loading".into()),
        };
        let limit = usize::try_from(limit).map_err(|_| "resident memory limit out of range")?;
        if limit == 0 {
            return Err(WcolError::new(
                ErrorClass::BadInput,
                "resident memory limit must be positive",
            ));
        }
        self.memory_limit = limit;
        Ok(())
    }

    pub fn poll_command(&mut self) -> WcolResult<()> {
        let Some(command) = self.pending.take() else {
            return Ok(());
        };
        match command {
            Command::Normalize(bytes) => {
                let dims = self.kernel.config.dimensions;
                let (means, scales) = wire::decode_kmeans_normalization(&bytes, dims)?;
                let Data::Loaded(raw) = &self.data else {
                    return Err("resident data is not loaded".into());
                };
                let peak = raw
                    .capacity()
                    .checked_mul(size_of::<f64>())
                    .and_then(|bytes| bytes.checked_add(raw.len() * size_of::<f32>()))
                    .ok_or("resident feature size overflow")?;
                check_memory_limit(peak, self.memory_limit)?;
                self.normalize_peak = self.normalize_peak.max(peak);
                let resident = self
                    .kernel
                    .load_owned(standardize(raw, &means, &scales), dims)
                    .map_err(|e| format!("resident normalization: {e:?}"))?;
                self.data = Data::Normalized(resident);
            }
            Command::Memory => {
                let live = match &self.data {
                    Data::Loading(raw) | Data::Loaded(raw) => raw.capacity() * size_of::<f64>(),
                    Data::Normalized(resident) => resident.values.capacity() * size_of::<f32>(),
                };
                self.response.extend_from_slice(b"WRM1");
                for value in [
                    self.memory_limit,
                    live,
                    self.load_peak,
                    self.normalize_peak,
                    self.round_peak,
                ] {
                    self.response
                        .extend_from_slice(&(value as u64).to_le_bytes());
                }
            }
            Command::Round(bytes) => {
                let Data::Normalized(resident) = &self.data else {
                    return Err("resident data is not normalized".into());
                };
                self.round_peak = self
                    .round_peak
                    .max(resident.values.capacity() * size_of::<f32>());
                let state = self
                    .kernel
                    .decode_state(&bytes)
                    .map_err(|e| format!("resident state: {e:?}"))?;
                let partial = self
                    .kernel
                    .compute(resident, &state)
                    .map_err(|e| format!("resident round: {e:?}"))?;
                self.response = self
                    .kernel
                    .encode_partial(&partial)
                    .map_err(|e| format!("resident partial: {e:?}"))?;
            }
        }
        Ok(())
    }
}

/// Rows past the job's memory limit fail the same way on every attempt: WCOL refuses them.
fn check_memory_limit(bytes: usize, limit: usize) -> WcolResult<()> {
    if bytes > limit {
        return Err(WcolError::new(
            ErrorClass::Refused,
            format!(
                "resident feature memory limit exceeded: required {bytes} bytes, limit {limit} bytes"
            ),
        ));
    }
    Ok(())
}

/// Account for both reallocating raw storage and the later normalization overlap.
fn plan_feature_capacity(
    current: usize,
    values: usize,
    limit: usize,
) -> WcolResult<(usize, usize)> {
    let peak = |capacity: usize| -> Option<(usize, usize)> {
        let raw = capacity.checked_mul(size_of::<f64>())?;
        let loading = if capacity > current {
            raw.checked_add(current.checked_mul(size_of::<f64>())?)?
        } else {
            raw
        };
        let normalizing = raw.checked_add(values.checked_mul(size_of::<f32>())?)?;
        Some((loading.max(normalizing), loading))
    };
    let minimum = current.max(values);
    let grown = if values > current {
        minimum.max(current.saturating_mul(2))
    } else {
        current
    };
    let capacity = match peak(grown) {
        Some((bytes, _)) if bytes <= limit => grown,
        _ => minimum,
    };
    let (required, loading) = peak(capacity).ok_or("resident feature size overflow")?;
    check_memory_limit(required, limit)?;
    Ok((capacity, loading))
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_data::OwnedColumn;

    #[test]
    fn feature_budget_accounts_for_reallocation_and_normalization() {
        assert_eq!(plan_feature_capacity(0, 100, 1200).unwrap(), (100, 800));
        assert_eq!(
            plan_feature_capacity(0, 100, 1199).map_err(|err| err.class()),
            Err(ErrorClass::Refused)
        );
        // Doubling is affordable, including old and new buffers during realloc.
        assert_eq!(plan_feature_capacity(100, 101, 2400).unwrap(), (200, 2400));
        // Under a tighter cap, reserve exactly the requested space.
        assert_eq!(plan_feature_capacity(100, 101, 1608).unwrap(), (101, 1608));
        assert!(plan_feature_capacity(100, 101, 1607).is_err());
        assert!(plan_feature_capacity(0, usize::MAX, usize::MAX).is_err());
    }

    fn exec(dimensions: usize) -> ResidentExec {
        ResidentExec::new(KMeansConfig {
            clusters: 2,
            dimensions,
            max_iterations: 10,
            tolerance: 1e-4,
        })
        .unwrap()
    }

    /// What a sender got wrong, or valid rows k-means cannot take, is not a bug of WCOL's.
    #[test]
    fn input_faults_keep_their_class() {
        let failed = |why: WcolError| (why.class(), why.as_str().to_string());
        let text = OwnedWcolBatch::of_columns(vec![OwnedColumn::utf8(
            0,
            vec![0, 1],
            b"a".to_vec(),
            vec![1],
        )])
        .unwrap();
        assert_eq!(
            exec(1).load_batch(&text).map_err(failed),
            Err((
                ErrorClass::BadInput,
                "resident features must be numeric".into()
            ))
        );
        let infinite =
            OwnedWcolBatch::of_columns(vec![OwnedColumn::f64(0, vec![f64::INFINITY], vec![1])])
                .unwrap();
        assert_eq!(
            exec(1).load_batch(&infinite).map_err(failed),
            Err((ErrorClass::Refused, "resident feature is infinite".into()))
        );
        assert_eq!(
            exec(1).command(0, &0u64.to_le_bytes()).map_err(failed),
            Err((
                ErrorClass::BadInput,
                "resident memory limit must be positive".into()
            ))
        );
    }

    #[test]
    fn memory_limit_must_precede_load_and_statistics_are_versioned() {
        let mut exec = exec(2);
        assert!(exec.command(0, &0u64.to_le_bytes()).is_err());
        let misplaced = "resident memory limit must be configured before loading";
        let short = exec.command(0, &[0; 7]).unwrap_err();
        assert_eq!(
            (short.class(), short.as_str()),
            (ErrorClass::Bug, misplaced)
        );
        exec.command(0, &1024u64.to_le_bytes()).unwrap();
        exec.finish_load().unwrap();
        let late = exec.command(0, &2048u64.to_le_bytes()).unwrap_err();
        assert_eq!((late.class(), late.as_str()), (ErrorClass::Bug, misplaced));
        let unknown = exec.command(9, &[]).unwrap_err();
        let invalid = "invalid resident command or phase";
        assert_eq!(
            (unknown.class(), unknown.as_str()),
            (ErrorClass::Bug, invalid)
        );
        exec.command(3, &[]).unwrap();
        exec.poll_command().unwrap();
        assert_eq!(&exec.response()[..4], b"WRM1");
        assert_eq!(exec.response().len(), 44);
        assert_eq!(
            u64::from_le_bytes(exec.response()[4..12].try_into().unwrap()),
            1024
        );
    }
}
