// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The reader owns the stream, never the statement or its protocol terminal.

use super::*;
use crate::entry::StreamProgress;
use novarocks_coordination::delivery::QueryResultStream;
use novarocks_query::{api::QueryExecutionError, session_outcome::governed_query_execution_error};

/// The delivery object must still be alive here. The original cancellation
/// cell and the wire projection are observed together under the pipeline lock.
pub(super) fn report(entry: &QueryEntry, cause: QueryServiceError) {
    let wire = delivery_error(entry, &cause);
    let mut production = entry.production.lock().expect("query pipeline");
    if production.closed {
        return;
    }
    let decision = production
        .stream
        .as_ref()
        .expect("installed stream")
        .decision
        .clone();
    decision.protocol_fail_with(cause, |won| {
        if won {
            let outcome = production.outcome.as_mut().expect("original settlement");
            outcome.error = Some(wire);
            outcome.disposition = Disposition::Fail;
        }
        drop(production);
    });
    entry.requests.notify_one();
    entry.progress.notify_waiters();
}

// A stream notification is an interruption only. Loss of a channel before
// End, without an original failure or stop, is itself a delivery failure.
fn interrupted(entry: &QueryEntry, error: QueryExecutionError) {
    {
        let production = entry.production.lock().expect("query pipeline");
        if production.closed
            || production.stream_failed()
            || production
                .stream
                .as_ref()
                .is_some_and(|stream| stream.seen_end)
        {
            return;
        }
    }
    report(entry, governed_query_execution_error(error));
}

pub(super) async fn deliver(
    entry: &QueryEntry,
    mut reader: QueryResultStream,
    settlement: Settlement,
    effects: SessionEffects,
    commands: &mut watch::Receiver<Option<Disposition>>,
) {
    let SettlementOwner::Streaming(owner) = &settlement.owner else {
        unreachable!("only a stream can start a reader");
    };
    let decision = owner.decision().clone();
    let original_stop = owner.cancellation();
    let window = owner.result_window_alias();
    let replay_usage = window.as_ref().ok().map(|window| window.replay_usage());
    {
        let mut production = entry.production.lock().expect("query pipeline");
        if production.closed {
            drop(production);
            settlement.finish(Disposition::Fail);
            return;
        }
        production.outcome = Some(Outcome {
            replay_usage,
            settlement: Some(settlement),
            error: None,
            disposition: Disposition::Complete,
            effects,
        });
        production.stream = Some(StreamProgress {
            decision: decision.clone(),
            seen_end: false,
            finished: false,
        });
        production.delivering = true;
    }
    entry.requests.notify_one();
    if decision.first().is_some() || commands.borrow().is_some() {
        return;
    }

    #[cfg(test)]
    super::delivery_gate(entry).await;
    let Some(schema) = reader.begin_schema() else {
        report(entry, internal_delivery("stream has no original schema"));
        return;
    };
    tracing::info!(
        client_query_id = %entry.id,
        query_id = %schema.query_id(),
        "Trino statement logical query identity"
    );
    #[cfg(test)]
    entry.reader_test.before_schema.wait().await;
    let initialized = (|| {
        let render = schema
            .schema()
            .client_render()
            .ok_or_else(|| internal_delivery("stream has no frozen client presentation"))?;
        let window = window.map_err(|_| internal_delivery("statement result window is absent"))?;
        initialize(entry, render, window, None)
    })();
    if let Err(error) = initialized {
        report(entry, error);
        return;
    }
    schema.complete();

    let mut failure = reader.failure_view().expect("original stream observation");
    loop {
        let delivery = tokio::select! {
            delivery = reader.next() => delivery,
            _ = commands.changed() => return,
            _ = original_stop.cancelled() => return,
        };
        match delivery {
            Ok(Some(ResultDelivery::Segment(segment))) => {
                #[cfg(test)]
                entry.reader_test.with_segment.wait().await;
                let Some(rows) = segment.client_rows() else {
                    report(
                        entry,
                        internal_delivery("stream is not a client-row carrier"),
                    );
                    return;
                };
                let write = async {
                    for span in rows.payload_spans() {
                        append(entry, span, commands, &original_stop).await?;
                    }
                    Ok::<_, DriverFailure>(())
                };
                let written = tokio::select! {
                    biased;
                    error = failure.wait() => {
                        interrupted(entry, error);
                        return;
                    },
                    result = write => result,
                };
                match written {
                    Ok(()) => segment.complete(),
                    Err(DriverFailure::Delivery(error)) => {
                        report(entry, error);
                        return;
                    }
                    Err(
                        DriverFailure::OriginalCancellation(_) | DriverFailure::ProtocolCommand(_),
                    ) => return,
                    Err(DriverFailure::Originating(_)) => {
                        unreachable!("append returns only delivery errors or stops")
                    }
                }
            }
            Ok(Some(ResultDelivery::End(end))) => {
                let execution = end.execution_id();
                tracing::info!(
                    client_query_id = %entry.id,
                    query_id = %execution.query_id(),
                    attempt_id = execution.attempt_id().get(),
                    query_execution_id = ?execution,
                    "Trino statement execution identity"
                );
                #[cfg(test)]
                entry.reader_test.before_end.wait().await;
                let incomplete = {
                    let mut production = entry.production.lock().expect("query pipeline");
                    if production.closed {
                        return;
                    }
                    production
                        .stream
                        .as_mut()
                        .expect("installed stream")
                        .seen_end = true;
                    production
                        .pipeline
                        .as_ref()
                        .is_some_and(|pipe| !pipe.at_row_boundary())
                };
                if incomplete {
                    report(
                        entry,
                        internal_delivery("client row stream ended inside a row"),
                    );
                    return;
                }
                end.complete();
                {
                    let mut production = entry.production.lock().expect("query pipeline");
                    if !production.closed {
                        production
                            .stream
                            .as_mut()
                            .expect("installed stream")
                            .finished = true;
                    }
                }
                entry.requests.notify_one();
                entry.progress.notify_waiters();
                #[cfg(test)]
                entry.reader_test.after_end.wait().await;
                return;
            }
            Ok(None) => {
                report(
                    entry,
                    internal_delivery("stream closed before its original End"),
                );
                return;
            }
            Err(error) => {
                interrupted(entry, error);
                return;
            }
        }
    }
}
