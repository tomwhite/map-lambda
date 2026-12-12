//! One call: its inputs partitioned across dispatchers, their frames
//! merged as they arrive, and every partition checked once all are in.

use crate::frames::Framer;
use crate::invoker::Invoker;
use crate::plan::{dispatchers_for, partitions, shares, Partitioning};
use crate::Error;
use async_stream::try_stream;
use futures::stream::{BoxStream, Stream, StreamExt};
use map_lambda_protocol::{Combine, Completed, Frame, Request};
pub use map_lambda_protocol::{DispatcherStats, InvocationStats};
use serde::Serialize;
use serde_json::value::RawValue;
use serde_json::{Map, Value};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

/// Lambda's hard cap on a synchronous request payload, which the whole
/// `Request` has to fit: inputs, one copy of `constant_args`, and framing.
pub(crate) const MAX_REQUEST_BYTES: usize = 6 * 1024 * 1024;

/// What one `map_unordered`, `for_each` or `map_combine` is asked to do.
#[derive(Debug, Clone)]
pub(crate) struct Call {
    /// The name the dispatcher is deployed under.
    pub(crate) dispatcher_function: String,
    pub(crate) worker_function: String,
    pub(crate) input_key: String,
    /// The worker's payload, less its input.
    pub(crate) constant_args: Map<String, Value>,
    /// `None` for the fewest that can hold `concurrency` and whose requests
    /// fit Lambda's limit.
    pub(crate) dispatchers: Option<usize>,
    pub(crate) partitioning: Partitioning,
    /// Worker invocations in flight across the whole call.
    pub(crate) concurrency: usize,
    pub(crate) retries: usize,
    /// A local `cargo lambda watch` for the dispatchers to invoke workers
    /// on; `None` for real Lambda.
    pub(crate) endpoint_url: Option<String>,
    /// Ignored by a combining call, which always gets its states back.
    pub(crate) return_outputs: bool,
    pub(crate) return_stats: bool,
    /// Which call of its session this is, stamped on every record.
    pub(crate) number: usize,
}

/// A call's batches as they arrive. It ends with an error if the call
/// fails; dropping it closes the dispatchers' streams, as
/// [`Session::map_unordered`](crate::Session::map_unordered) describes.
///
/// Read the batches for progress and stats, or use [`outputs`](Self::outputs)
/// or [`finish`](Self::finish) for just the result.
#[must_use = "a call invokes nothing until its batches are read"]
pub struct Batches(BoxStream<'static, Result<Batch, Error>>);

impl Batches {
    /// Each `(index into inputs, output)` as it arrives, without the batches
    /// around them.
    pub fn outputs(
        mut self,
    ) -> impl Stream<Item = Result<(usize, Box<RawValue>), Error>> + Send + Unpin + 'static {
        Box::pin(try_stream! {
            while let Some(batch) = self.next().await {
                for output in batch?.outputs {
                    yield output;
                }
            }
        })
    }

    /// Run the call to the end, which is what checks it.
    pub async fn finish(mut self) -> Result<(), Error> {
        while let Some(batch) = self.next().await {
            batch?;
        }
        Ok(())
    }
}

impl Stream for Batches {
    type Item = Result<Batch, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_next_unpin(cx)
    }
}

/// What arrived since the last batch, numbered against the caller's
/// inputs.
#[derive(Debug, Default)]
#[non_exhaustive]
pub struct Batch {
    /// Invocations that came back successfully.
    pub succeeded: usize,
    /// `(index into inputs, the worker's output)`. Empty for a
    /// `for_each`, and a worker that returned null has no entry.
    pub outputs: Vec<(usize, Box<RawValue>)>,
    /// One per invocation, if [`Settings::return_stats`](crate::Settings::return_stats).
    pub invocation_stats: Vec<Record<InvocationStats>>,
    /// One per dispatcher invoked, all in the last batch (a partition left
    /// empty by more dispatchers than inputs invokes none): they arrive before any
    /// is checked, so a call that fails a check still says what each
    /// dispatcher did. A failed partition stops the call before they
    /// arrive, so it has none.
    pub dispatcher_stats: Vec<Record<DispatcherStats>>,
}

impl Batch {
    fn is_empty(&self) -> bool {
        self.succeeded == 0
            && self.outputs.is_empty()
            && self.invocation_stats.is_empty()
            && self.dispatcher_stats.is_empty()
    }
}

/// A record, stamped with the call it belongs to.
#[derive(Debug, Clone, Serialize)]
#[non_exhaustive]
pub struct Record<T> {
    /// The record itself.
    #[serde(flatten)]
    pub record: T,
    /// Which call of its session, counting from 0.
    pub call: usize,
    /// When that call began, as epoch seconds.
    pub call_start: f64,
}

/// What a call's dispatchers send, merged as it arrives and numbered against
/// the caller's inputs, for a call's batches to be made from.
pub(crate) enum Event {
    /// A `Completed` frame. One carrying a failure ends the stream instead.
    Completed {
        partition: usize,
        succeeded: usize,
        outputs: Vec<(usize, Box<RawValue>)>,
        /// A combiner's state, and the indexes it covers.
        states: Vec<(Vec<usize>, Option<Box<RawValue>>)>,
        invocation_stats: Vec<Record<InvocationStats>>,
    },
    /// Every dispatcher's summary, once all are in. A partition that falls
    /// short ends the stream after it.
    Summaries(Vec<Record<DispatcherStats>>),
}

/// What a started call reads its frames against.
struct Started {
    /// How many dispatchers.
    count: usize,
    partitioning: Partitioning,
    /// Inputs per partition.
    expected: Vec<usize>,
    number: usize,
    call_start: f64,
}

impl Started {
    /// Where a partition's `index` is in the caller's inputs. Refuses an
    /// index the partition doesn't have.
    fn place(&self, partition: usize, index: usize) -> Result<usize, Error> {
        let inputs = self.expected[partition];
        if index >= inputs {
            return Err(Error::IndexOutOfRange { index, inputs });
        }
        Ok(match self.partitioning {
            Partitioning::Strided => partition + index * self.count,
            Partitioning::Contiguous => self.expected[..partition].iter().sum::<usize>() + index,
        })
    }

    fn record<T>(&self, record: T) -> Record<T> {
        Record {
            record,
            call: self.number,
            call_start: self.call_start,
        }
    }

    /// A `Completed` frame's records, numbered against the caller's inputs.
    /// Its failure, if it carries one, ends the call: retries are already
    /// spent, or a combiner failed, so the call cannot succeed and the
    /// frame's outputs are moot.
    fn progress(
        &self,
        partition: usize,
        first_error: Option<String>,
        invocation_stats: Vec<InvocationStats>,
    ) -> Result<Vec<Record<InvocationStats>>, Error> {
        if let Some(error) = first_error {
            return Err(Error::PartitionFailed(error));
        }
        invocation_stats
            .into_iter()
            .map(|stats| {
                Ok(self.record(InvocationStats {
                    index: self.place(partition, stats.index)?,
                    ..stats
                }))
            })
            .collect()
    }

    /// Every dispatcher's summary, stamped, and whether each did all of
    /// its partition.
    fn settle(
        &self,
        summaries: Vec<Option<DispatcherStats>>,
        succeeded: &[usize],
    ) -> (Vec<Record<DispatcherStats>>, Result<(), Error>) {
        let mut records = Vec::new();
        let mut checked = Ok(());
        for ((summary, &succeeded), &expected) in
            summaries.into_iter().zip(succeeded).zip(&self.expected)
        {
            // An empty partition was never invoked.
            let Some(stats) = summary else {
                assert_eq!(
                    expected, 0,
                    "a partition's stream ends with its summary or an error"
                );
                continue;
            };
            if checked.is_ok() {
                checked = check(&stats, succeeded, expected);
            }
            records.push(self.record(stats));
        }
        (records, checked)
    }
}

/// Start `inputs` through `call.dispatchers` dispatchers, for their
/// outputs.
///
/// Refuses, with nothing invoked, a call that could not have worked, as
/// [`events`] says.
pub(crate) fn start(
    invoker: Arc<dyn Invoker>,
    call: Call,
    inputs: Vec<Value>,
) -> Result<Batches, Error> {
    let mut events = events(invoker, call, None, inputs)?;

    Ok(Batches(Box::pin(try_stream! {
        while let Some(event) = events.next().await {
            match event? {
                Event::Completed { succeeded, outputs, invocation_stats, .. } => {
                    let batch = Batch {
                        succeeded,
                        outputs,
                        invocation_stats,
                        dispatcher_stats: Vec::new(),
                    };
                    if !batch.is_empty() {
                        yield batch;
                    }
                }
                Event::Summaries(dispatcher_stats) => {
                    yield Batch { dispatcher_stats, ..Batch::default() };
                }
            }
        }
    })))
}

/// Start `inputs` through `call.dispatchers` dispatchers, combining with
/// `combine` if given, and merge what they send as it arrives.
///
/// Refuses, with nothing invoked, a call that could not have worked: a
/// split no dispatcher could carry, or a partition over Lambda's
/// request limit.
pub(crate) fn events(
    invoker: Arc<dyn Invoker>,
    call: Call,
    combine: Option<Combine>,
    inputs: Vec<Value>,
) -> Result<BoxStream<'static, Result<Event, Error>>, Error> {
    let (started, mut arriving) = launch(invoker, call, combine, inputs)?;

    Ok(Box::pin(try_stream! {
        let mut summaries: Vec<Option<DispatcherStats>> = vec![None; started.count];
        let mut succeeded = vec![0; started.count];
        let mut delivered = vec![false; started.expected.iter().sum()];
        while let Some((partition, frame)) = arriving.next().await {
            match frame? {
                Frame::Completed(Completed {
                    succeeded: n,
                    outputs,
                    states,
                    invocation_stats,
                    first_error,
                }) => {
                    let invocation_stats = started.progress(partition, first_error, invocation_stats)?;
                    succeeded[partition] += n;
                    let place = |index: usize| started.place(partition, index);
                    // Checked whole before any of the frame is yielded.
                    let outputs = outputs
                        .into_iter()
                        .map(|output| {
                            let index = place(output.index)?;
                            if std::mem::replace(&mut delivered[index], true) {
                                return Err(Error::DeliveredTwice { index });
                            }
                            Ok((index, output.value))
                        })
                        .collect::<Result<Vec<_>, Error>>()?;
                    let states = states
                        .into_iter()
                        .map(|combined| {
                            let indexes = combined
                                .indexes
                                .into_iter()
                                .map(place)
                                .collect::<Result<Vec<_>, Error>>()?;
                            Ok((indexes, combined.state))
                        })
                        .collect::<Result<Vec<_>, Error>>()?;
                    yield Event::Completed {
                        partition,
                        succeeded: n,
                        outputs,
                        states,
                        invocation_stats,
                    };
                }
                Frame::Summary(stats) => summaries[partition] = Some(*stats),
            }
        }

        let (dispatcher_stats, checked) = started.settle(summaries, &succeeded);
        yield Event::Summaries(dispatcher_stats);
        checked?;
    }))
}

/// Plan the call, build one request per partition, and start their
/// streams, merged as their frames arrive.
#[allow(clippy::type_complexity)]
fn launch(
    invoker: Arc<dyn Invoker>,
    call: Call,
    combine: Option<Combine>,
    inputs: Vec<Value>,
) -> Result<(Started, BoxStream<'static, (usize, Result<Frame, Error>)>), Error> {
    let local = call.endpoint_url.is_some();
    let mut count = call
        .dispatchers
        .unwrap_or_else(|| dispatchers_for(call.concurrency, local));
    let (expected, payloads) = loop {
        let shares = shares(call.concurrency, count, local)?;
        let partitions = partitions(inputs.iter().collect(), count, call.partitioning);
        let expected: Vec<usize> = partitions.iter().map(Vec::len).collect();
        let payloads = partitions
            .into_iter()
            .zip(&shares)
            .map(|(inputs, &max_in_flight)| {
                serde_json::to_vec(&Request {
                    worker_function: call.worker_function.clone(),
                    constant_args: call.constant_args.clone(),
                    inputs: inputs.into_iter().cloned().collect(),
                    input_key: call.input_key.clone(),
                    max_in_flight,
                    endpoint_url: call.endpoint_url.clone(),
                    retries: call.retries,
                    return_stats: call.return_stats,
                    return_outputs: call.return_outputs,
                    combine: combine.clone(),
                })
                .map_err(Error::json("building a dispatcher request"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let Some((partition, bytes)) = payloads
            .iter()
            .map(Vec::len)
            .enumerate()
            .max_by_key(|&(_, bytes)| bytes)
            .filter(|&(_, bytes)| bytes > MAX_REQUEST_BYTES)
        else {
            break (expected, payloads);
        };
        let need = (bytes * count).div_ceil(MAX_REQUEST_BYTES);
        // a partition of one input can't be split further
        if call.dispatchers.is_some() || count >= inputs.len() {
            return Err(Error::RequestTooLarge {
                partition,
                bytes,
                need,
            });
        }
        count = need.min(inputs.len());
    };

    let started = Started {
        count,
        partitioning: call.partitioning,
        expected,
        number: call.number,
        call_start: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("the clock is after 1970")
            .as_secs_f64(),
    };
    // An empty partition, from more dispatchers than inputs, would only
    // pay for a dispatcher to say it did nothing.
    let arriving = futures::stream::select_all(
        payloads
            .into_iter()
            .enumerate()
            .filter(|&(partition, _)| started.expected[partition] > 0)
            .map(|(partition, payload)| {
                frames(invoker.clone(), call.dispatcher_function.clone(), payload)
                    .map(move |frame| (partition, frame))
            }),
    );
    Ok((started, Box::pin(arriving)))
}

/// One dispatcher's frames as they arrive, ending in its summary.
fn frames(
    invoker: Arc<dyn Invoker>,
    function_name: String,
    payload: Vec<u8>,
) -> BoxStream<'static, Result<Frame, Error>> {
    Box::pin(try_stream! {
        let mut chunks = invoker.invoke_streaming(&function_name, payload).await?;
        let mut framer = Framer::default();
        let mut finished = false;
        while let Some(chunk) = chunks.next().await {
            for frame in framer.push(&chunk?)? {
                if finished {
                    Err(Error::AfterSummary)?;
                }
                finished |= matches!(frame, Frame::Summary(_));
                yield frame;
            }
        }
        if !finished {
            Err(Error::NoSummary)?;
        }
    })
}

/// Fail unless a dispatcher did all of its partition.
///
/// A short partition is silent - skipped work just never happens - so
/// `succeeded`, the total across its frames, is checked against `expected`,
/// the number of inputs this side sent.
fn check(stats: &DispatcherStats, succeeded: usize, expected: usize) -> Result<(), Error> {
    if succeeded != expected {
        return Err(Error::PartitionShort {
            req_id: stats.req_id.clone(),
            succeeded,
            expected,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{check, launch, start, Call, Partitioning, MAX_REQUEST_BYTES};
    use crate::invoker::{Chunks, Invoker};
    use crate::Error;
    use futures::executor::block_on;
    use futures::future::BoxFuture;
    use futures::stream::StreamExt;
    use map_lambda_protocol::DispatcherStats;
    use serde_json::{json, Map};
    use std::sync::Arc;

    fn stats(dispatched: usize) -> DispatcherStats {
        DispatcherStats {
            req_id: "dispatcher-0".to_string(),
            dispatched,
            retried: 0,
            retry_wait_ms: 0.0,
            cold: Some(false),
            connections: 1,
            elapsed_ms: 1.0,
        }
    }

    /// Answers with a whole partition's frames, then a stream error.
    struct FailsAfterItsResult;

    impl Invoker for FailsAfterItsResult {
        fn invoke_streaming<'a>(
            &'a self,
            _function: &'a str,
            _payload: Vec<u8>,
        ) -> BoxFuture<'a, Result<Chunks, Error>> {
            let completed = json!({"Completed": {
                "succeeded": 1, "outputs": [], "invocation_stats": [], "first_error": null,
            }});
            let summary = json!({"Summary": stats(1)});
            let chunks: Vec<Result<Vec<u8>, Error>> = vec![
                Ok(format!("{completed}\n{summary}\n").into_bytes()),
                Err(Error::DispatcherFailed {
                    function: "dispatcher".to_string(),
                    reason: "the stream failed".to_string(),
                }),
            ];
            Box::pin(async move { Ok(Box::pin(futures::stream::iter(chunks)) as Chunks) })
        }

        fn invoke_detached<'a>(
            &'a self,
            _function: &'a str,
            _payload: Vec<u8>,
        ) -> BoxFuture<'a, Result<(), Error>> {
            unreachable!("a call never invokes detached")
        }
    }

    #[test]
    fn a_stream_failing_after_its_result_fails_the_call() {
        let call = Call {
            dispatcher_function: "dispatcher".to_string(),
            worker_function: "worker".to_string(),
            input_key: "i".to_string(),
            constant_args: Map::new(),
            dispatchers: Some(1),
            partitioning: Partitioning::Strided,
            concurrency: 1,
            retries: 0,
            endpoint_url: None,
            return_outputs: false,
            return_stats: false,
            number: 0,
        };
        let batches = start(Arc::new(FailsAfterItsResult), call, vec![json!(0)]).expect("starts");

        let mut batches: Vec<_> = block_on(batches.collect());

        assert!(matches!(
            batches.pop(),
            Some(Err(Error::DispatcherFailed { .. }))
        ));
        assert!(batches.iter().all(Result::is_ok));
    }

    fn call(dispatchers: Option<usize>) -> Call {
        Call {
            dispatcher_function: "dispatcher".to_string(),
            worker_function: "worker".to_string(),
            input_key: "i".to_string(),
            constant_args: Map::new(),
            dispatchers,
            partitioning: Partitioning::Strided,
            concurrency: 10,
            retries: 0,
            endpoint_url: None,
            return_outputs: false,
            return_stats: false,
            number: 0,
        }
    }

    /// `n` inputs of about a MiB each.
    fn mebibytes(n: usize) -> Vec<serde_json::Value> {
        (0..n).map(|_| json!("x".repeat(1024 * 1024))).collect()
    }

    #[test]
    fn auto_adds_dispatchers_until_each_request_fits() {
        let (started, _) = launch(
            Arc::new(FailsAfterItsResult),
            call(None),
            None,
            mebibytes(7),
        )
        .expect("fits");

        assert_eq!(started.count, 2);
        assert_eq!(started.expected, [4, 3]);
    }

    #[test]
    fn a_request_too_large_for_the_dispatchers_given_is_refused() {
        let refused = launch(
            Arc::new(FailsAfterItsResult),
            call(Some(1)),
            None,
            mebibytes(7),
        );

        assert!(matches!(
            refused,
            Err(Error::RequestTooLarge { need: 2, .. })
        ));
    }

    #[test]
    fn an_input_too_large_for_any_request_is_refused() {
        let input = vec![json!("x".repeat(MAX_REQUEST_BYTES))];

        let refused = launch(Arc::new(FailsAfterItsResult), call(None), None, input);

        assert!(matches!(refused, Err(Error::RequestTooLarge { .. })));
    }

    #[test]
    fn a_clean_full_partition_passes() {
        check(&stats(42), 42, 42).expect("clean");
    }

    /// The dangerous case: work silently skipped.
    #[test]
    fn a_short_partition_with_no_error_is_refused() {
        let refused = check(&stats(42), 41, 42).expect_err("refused");
        assert!(refused.to_string().contains("completed 41 of 42"));
    }
}
