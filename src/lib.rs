//! Rust SDK for bounded Orbit stream batches and compatible process hosts.
//!
//! The crate validates the language-neutral `orbit.streams.v1` request and response bounds and
//! can host a synchronous [`BatchProcessor`] behind a compatible local gRPC process host using the
//! Orbit process-plugin protocol. It does not provide broker clients, queue semantics, durable
//! delivery, or retries.
//! Applications own processor policy and choose Python or Rust explicitly. The local process
//! boundary is for trusted same-user code and does not sandbox processor implementations.

pub mod plugin;

/// Generated capability and Orbit process protocol messages.
pub mod proto {
    /// Versioned Orbit process-plugin lifecycle transport.
    pub mod plugin_v1 {
        tonic::include_proto!("orbit.plugin.v1");
    }

    /// Provider-neutral Orbit stream-processing contract, owned by `orbit-streams`.
    pub mod streams_v1 {
        tonic::include_proto!("orbit.streams.v1");
    }
}

pub use proto::streams_v1::{StreamBatch, StreamRecord};

/// Maximum record value size shared with the provider-neutral Python package.
pub const MAX_RECORD_BYTES: usize = 256 * 1024;
/// Maximum aggregate record field bytes allowed in one batch.
pub const MAX_BATCH_BYTES: usize = 1024 * 1024;
/// Maximum number of records in one batch.
pub const MAX_RECORDS_PER_BATCH: usize = 1024;
/// Maximum headers on a record.
pub const MAX_HEADERS: usize = 16;
/// Maximum combined encoded header name and value bytes on one record.
pub const MAX_HEADER_BYTES: usize = 4096;
/// Default maximum number of concurrent Core capability calls handled by the plugin runtime.
pub const DEFAULT_MAX_IN_FLIGHT_CALLS: usize = 16;
/// Hard upper bound for concurrent plugin calls, keeping queued batch memory bounded.
pub const MAX_IN_FLIGHT_CALLS: usize = 16;

/// Resource policy for one supervised stream processor process.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PluginOptions {
    max_in_flight_calls: usize,
}

impl PluginOptions {
    /// Construct a bounded call-concurrency policy.
    pub fn new(max_in_flight_calls: usize) -> Result<Self, StreamError> {
        if !(1..=MAX_IN_FLIGHT_CALLS).contains(&max_in_flight_calls) {
            return Err(StreamError::LimitExceeded);
        }
        Ok(Self {
            max_in_flight_calls,
        })
    }

    /// Return the maximum number of batches this process may execute at once.
    pub fn max_in_flight_calls(self) -> usize {
        self.max_in_flight_calls
    }
}

impl Default for PluginOptions {
    fn default() -> Self {
        Self {
            max_in_flight_calls: DEFAULT_MAX_IN_FLIGHT_CALLS,
        }
    }
}

/// A bounded stream SDK validation error. Error values never include record payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamError {
    InvalidBatch,
    InvalidRecord,
    LimitExceeded,
}

impl std::fmt::Display for StreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidBatch => "invalid stream batch",
            Self::InvalidRecord => "invalid stream record",
            Self::LimitExceeded => "stream processing limit exceeded",
        })
    }
}

impl std::error::Error for StreamError {}

/// Validate a capability request or response using the shared Python/Rust contract bounds.
///
/// The batch's declared limits must themselves be non-zero and no greater than the hard package
/// ceilings. The function checks all record fields, aggregate field bytes, identifiers, header
/// count/size, and timestamps. It does not estimate Protobuf framing bytes or impose broker
/// delivery semantics.
pub fn validate_batch(batch: &StreamBatch) -> Result<(), StreamError> {
    let count = batch.records.len();
    let max_records = batch.max_records as usize;
    let max_bytes = batch.max_bytes as usize;
    if max_records == 0
        || max_records > MAX_RECORDS_PER_BATCH
        || max_bytes == 0
        || max_bytes > MAX_BATCH_BYTES
        || count > max_records
    {
        return Err(StreamError::InvalidBatch);
    }
    let mut total = 0usize;
    for record in &batch.records {
        validate_record(record)?;
        total = total
            .saturating_add(record.record_id.len())
            .saturating_add(record.value.len())
            .saturating_add(record.key.as_ref().map_or(0, Vec::len))
            .saturating_add(record.content_type.len());
        for (name, value) in &record.headers {
            total = total.saturating_add(name.len()).saturating_add(value.len());
        }
        if total > max_bytes {
            return Err(StreamError::LimitExceeded);
        }
    }
    Ok(())
}

fn validate_record(record: &StreamRecord) -> Result<(), StreamError> {
    if record.record_id.is_empty()
        || record.record_id.len() > 128
        || !record
            .record_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        || !record.record_id.as_bytes()[0].is_ascii_alphanumeric()
        || !record.record_id.as_bytes()[record.record_id.len() - 1].is_ascii_alphanumeric()
        || record.value.len() > MAX_RECORD_BYTES
        || record
            .key
            .as_ref()
            .is_some_and(|key| key.len() > MAX_HEADER_BYTES)
        || record.timestamp_ms < 0
        || record.content_type.is_empty()
        || record.content_type.len() > 128
        || !record.content_type.bytes().all(|b| (33..=126).contains(&b))
        || record.headers.len() > MAX_HEADERS
    {
        return Err(StreamError::InvalidRecord);
    }
    let mut header_bytes = 0usize;
    for (name, value) in &record.headers {
        if name.is_empty()
            || name.len() > 64
            || !name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_.-".contains(&b))
            || !name.as_bytes()[0].is_ascii_lowercase() && !name.as_bytes()[0].is_ascii_digit()
            || value.len() > 256
            || value.chars().any(|c| c <= '\u{1f}' || c == '\u{7f}')
        {
            return Err(StreamError::InvalidRecord);
        }
        header_bytes = header_bytes
            .saturating_add(name.len())
            .saturating_add(value.len());
    }
    if header_bytes > MAX_HEADER_BYTES {
        return Err(StreamError::LimitExceeded);
    }
    Ok(())
}

/// User-defined synchronous batch transform implemented with the Rust SDK.
///
/// `process` runs on a blocking worker thread and is called concurrently up to 16 times by the
/// process runtime. Implementations must be thread-safe. Keep state synchronization bounded and
/// do not block indefinitely; the process host owns request deadlines and process shutdown.
/// Returned batches are validated again before the runtime serializes them to the host.
pub trait BatchProcessor: Send + Sync + 'static {
    /// Called once after the process host sends validated JSON configuration.
    fn activate(&self, _configuration_json: &[u8]) -> Result<(), ProcessorFailure> {
        Ok(())
    }

    /// Transform or filter one validated bounded batch. The caller owns delivery semantics.
    ///
    /// Preserve `max_records` and `max_bytes` from the input. Return a batch that passes
    /// [`validate_batch`]; invalid output is reported as a bounded capability error.
    fn process(&self, batch: StreamBatch) -> Result<StreamBatch, ProcessorFailure>;

    /// Called before the process host shuts down.
    fn deactivate(&self) -> Result<(), ProcessorFailure> {
        Ok(())
    }
}

/// Sanitized processor failure; arbitrary provider details are not sent to the host.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessorFailure;

impl std::fmt::Display for ProcessorFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("stream processor failed")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn batch(records: Vec<StreamRecord>) -> StreamBatch {
        StreamBatch {
            records,
            max_records: MAX_RECORDS_PER_BATCH as u32,
            max_bytes: MAX_BATCH_BYTES as u32,
        }
    }

    fn record() -> StreamRecord {
        StreamRecord {
            record_id: "record-1".into(),
            value: vec![1, 2, 3],
            timestamp_ms: 5,
            key: None,
            content_type: "application/octet-stream".into(),
            headers: HashMap::new(),
        }
    }

    #[test]
    fn accepts_a_valid_bounded_batch() {
        assert_eq!(validate_batch(&batch(vec![record()])), Ok(()));
    }

    #[test]
    fn rejects_oversized_values_and_invalid_identifiers() {
        let mut value = record();
        value.value.resize(MAX_RECORD_BYTES + 1, 0);
        assert_eq!(
            validate_batch(&batch(vec![value])),
            Err(StreamError::InvalidRecord)
        );

        let mut id = record();
        id.record_id = "bad/id".into();
        assert_eq!(
            validate_batch(&batch(vec![id])),
            Err(StreamError::InvalidRecord)
        );
    }

    #[test]
    fn enforces_limits_on_outputs_as_well_as_inputs() {
        let mut invalid = batch(vec![record()]);
        invalid.max_bytes = (MAX_BATCH_BYTES + 1) as u32;
        assert_eq!(validate_batch(&invalid), Err(StreamError::InvalidBatch));

        let mut invalid = record();
        invalid
            .headers
            .insert("tenant".into(), "private\nvalue".into());
        assert_eq!(
            validate_batch(&batch(vec![invalid])),
            Err(StreamError::InvalidRecord)
        );
    }

    #[test]
    fn plugin_options_allow_lower_bounded_concurrency() {
        assert_eq!(PluginOptions::default().max_in_flight_calls(), 16);
        assert_eq!(PluginOptions::new(1).unwrap().max_in_flight_calls(), 1);
        assert_eq!(PluginOptions::new(8).unwrap().max_in_flight_calls(), 8);
        assert_eq!(PluginOptions::new(0), Err(StreamError::LimitExceeded));
        assert_eq!(PluginOptions::new(17), Err(StreamError::LimitExceeded));
    }
}
