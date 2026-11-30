//! What can go wrong between asking for a call and getting its outputs.

use crate::call::MAX_REQUEST_BYTES;
use thiserror::Error;

/// Why a call was refused or failed.
#[derive(Debug, Error)]
#[non_exhaustive]
// Each variant's message documents it.
#[allow(missing_docs)]
pub enum Error {
    #[error("a call needs at least one dispatcher")]
    NoDispatchers,

    #[error("concurrency {concurrency} is too small to split {dispatchers} ways")]
    ConcurrencyTooSmall {
        concurrency: usize,
        dispatchers: usize,
    },

    #[error(
        "concurrency {concurrency} over {dispatchers} dispatcher(s) is {widest} in flight \
         each, more than the {carries} {holder} can carry: it would queue the rest and the call \
         would just be slow. Use at least {need} dispatchers, or lower concurrency"
    )]
    TooMuchInFlight {
        concurrency: usize,
        dispatchers: usize,
        widest: usize,
        carries: usize,
        holder: &'static str,
        need: usize,
    },

    #[error(
        "partition {partition} is {:.1} MiB, over Lambda's {} MiB request limit: it would be \
         refused as RequestTooLargeException with nothing run. Use at least {need} dispatchers, \
         or send smaller inputs",
        *bytes as f64 / 1024.0 / 1024.0,
        MAX_REQUEST_BYTES / 1024 / 1024
    )]
    RequestTooLarge {
        partition: usize,
        bytes: usize,
        need: usize,
    },

    #[error("a partition failed, so the call cannot succeed: {0}")]
    PartitionFailed(String),

    #[error(
        "dispatcher {req_id} completed {succeeded} of {expected} invocation(s) in its partition \
         with no error reported"
    )]
    PartitionShort {
        req_id: String,
        succeeded: usize,
        expected: usize,
    },

    #[error("a dispatcher sent index {index} for a partition of {inputs} input(s)")]
    IndexOutOfRange { index: usize, inputs: usize },

    #[error("input {index}'s output was sent twice")]
    DeliveredTwice { index: usize },

    #[error("a dispatcher sent a frame after its summary, which ends its stream")]
    AfterSummary,

    #[error("input {index} was combined into two states, so merging them would count it twice")]
    CoveredTwice { index: usize },

    #[error(
        "{missing} input(s) succeeded but reached no state, so the result would leave them out"
    )]
    Uncovered { missing: usize },

    #[error(
        "dispatcher stream ended with no summary frame - it stopped partway through its \
         partition, so some of its work was never done"
    )]
    NoSummary,

    #[error("the dispatcher {function} failed: {reason}")]
    DispatcherFailed { function: String, reason: String },

    #[error("invoking Lambda failed: {0}")]
    InvokeFailed(String),

    #[error("{context}: {source}")]
    Json {
        context: &'static str,
        #[source]
        source: serde_json::Error,
    },
}

impl Error {
    pub(crate) fn json(context: &'static str) -> impl FnOnce(serde_json::Error) -> Self {
        move |source| Self::Json { context, source }
    }

    /// Whether the call was refused before anything was invoked, because
    /// of what it was asked to do rather than anything that happened.
    pub fn is_refusal(&self) -> bool {
        matches!(
            self,
            Self::NoDispatchers
                | Self::ConcurrencyTooSmall { .. }
                | Self::TooMuchInFlight { .. }
                | Self::RequestTooLarge { .. }
        )
    }
}
