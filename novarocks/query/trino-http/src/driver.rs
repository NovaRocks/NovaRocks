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

use crate::{
    columns::{columns_construction_backing_bound, columns_with_backing_limit},
    entry::{Outcome, QueryEntry},
    error_mapping::{
        TrinoErrorSource, TrinoQueryError, query_error_for_entry, query_error_for_query,
        query_error_for_query_with_effect,
    },
    paging::{AppendOutcome, PageAppendError, PagePipeline},
    request::RequestSessionError,
    settlement::{Disposition, Settlement, SettlementOwner},
};
use bytes::Bytes;
use novarocks_query::{
    api::{ResultDelivery, StatementExternalEffectDisposition},
    cancellation::{QueryCancellationReason, QueryCancellationView},
    protocol_delivery::QuerySessionOutput,
    query_control::ClientQueryClaim,
    session::{
        QuerySession, QuerySessionFactory, StatementAdmission, StatementOutputShape,
        StatementSessionRequest,
    },
    session_control::GovernedStatementVisibilitySealOutcome,
    session_effects::SessionEffects,
    session_error::{QueryServiceError, QueryServiceErrorKind},
};
use novarocks_result_render::RenderTurnStatus;
use novarocks_result_types::{
    BorrowedPayloadSpan, ClientRowProfile, ClientRowStreamCursor, RootProfileV1,
};
use std::sync::Arc;
use tokio::sync::watch;

enum DriverFailure {
    OriginalCancellation(QueryCancellationReason),
    Originating(TrinoQueryError),
    ProtocolCommand(Disposition),
}
impl From<TrinoQueryError> for DriverFailure {
    fn from(error: TrinoQueryError) -> Self {
        Self::Originating(error)
    }
}

fn internal_with_effect(
    query_id: &str,
    message: &str,
    effect: Option<StatementExternalEffectDisposition>,
) -> TrinoQueryError {
    query_error_for_query_with_effect(
        query_id,
        TrinoErrorSource::Service {
            error: &QueryServiceError::new(QueryServiceErrorKind::Internal, message),
            sql: "",
        },
        effect,
    )
}
fn cancellation(disposition: Disposition) -> QueryCancellationReason {
    match disposition {
        Disposition::ClientCancel => QueryCancellationReason::ClientCancelRequested,
        _ => QueryCancellationReason::ClientDisconnected,
    }
}
fn cancel_error(query_id: &str, disposition: Disposition) -> TrinoQueryError {
    cancel_error_with_effect(query_id, disposition, None)
}
fn cancel_error_with_effect(
    query_id: &str,
    disposition: Disposition,
    effect: Option<StatementExternalEffectDisposition>,
) -> TrinoQueryError {
    let query_error_for_query = |id: &str, source: TrinoErrorSource<'_>| {
        query_error_for_query_with_effect(id, source, effect)
    };
    query_error_for_query(
        query_id,
        TrinoErrorSource::Cancellation {
            reason: &cancellation(disposition),
            message: if disposition == Disposition::ClientCancel {
                "Query canceled by client"
            } else {
                "Query abandoned by client"
            },
        },
    )
}
fn publish(entry: &QueryEntry, outcome: Outcome) {
    commit_outcome(entry, outcome, false);
}

fn commit_outcome(entry: &QueryEntry, outcome: Outcome, delivery_failed: bool) {
    let mut production = entry.production.lock().expect("query pipeline");
    if production.closed || production.outcome.is_some() {
        return;
    }
    let failure = outcome
        .error
        .as_ref()
        .filter(|_| delivery_failed)
        .map(|error| error.message.clone());
    production.outcome = Some(outcome);
    drop(production);
    if let Some(message) = failure
        && let Some(decision) = entry.registration.as_ref().and_then(|r| r.decision())
    {
        // Retain the exact wire error in the original outcome. The application
        // needs the time of failure even if it already sealed session effects.
        decision.protocol_fail(novarocks_query::session_error::QueryServiceError::new(
            novarocks_query::session_error::QueryServiceErrorKind::Internal,
            message,
        ));
    }
    entry.progress.notify_waiters();
}
pub(crate) fn publish_panic(entry: &QueryEntry) {
    commit_outcome(
        entry,
        failed(internal_with_effect(
            entry.id.as_str(),
            "Trino query driver panicked",
            entry.external_effect_disposition(),
        )),
        true,
    );
}
fn command_outcome(query_id: &str, disposition: Disposition) -> Outcome {
    let mut outcome = failed(cancel_error(query_id, disposition));
    outcome.disposition = disposition;
    outcome
}
fn failed(error: TrinoQueryError) -> Outcome {
    Outcome {
        settlement: None,
        replay_usage: None,
        error: Some(error),
        disposition: Disposition::Fail,
        effects: SessionEffects::default(),
    }
}
struct SessionClose(Option<Arc<dyn QuerySession>>);
impl Drop for SessionClose {
    fn drop(&mut self) {
        if let Some(session) = self.0.as_ref() {
            session.close();
        }
    }
}

/// The stable entry owns this task; request cancellation never drops its future.
pub(crate) async fn run(
    entry: Arc<QueryEntry>,
    sessions: Arc<dyn QuerySessionFactory>,
    mut request: crate::request::ParsedStatementRequest,
    claim: ClientQueryClaim,
) {
    let mut commands = entry.command.subscribe();
    let initial_command = *commands.borrow();
    if let Some(disposition) = initial_command {
        publish(&entry, command_outcome(entry.id.as_str(), disposition));
        return;
    }
    let value = match request.session_value() {
        Ok(value) => value,
        Err(error) => {
            let error = match error {
                RequestSessionError::Unsupported(message) => query_error_for_query(
                    entry.id.as_str(),
                    TrinoErrorSource::Unsupported { message: &message },
                ),
                RequestSessionError::QueryTextTooLarge(message) => query_error_for_query(
                    entry.id.as_str(),
                    TrinoErrorSource::QueryTextTooLarge { message: &message },
                ),
                RequestSessionError::Session(error) => query_error_for_query(
                    entry.id.as_str(),
                    TrinoErrorSource::Session {
                        error: &error,
                        sql: request.sql(),
                    },
                ),
            };
            publish(&entry, failed(error));
            return;
        }
    };
    let session_request = StatementSessionRequest::new(
        entry.id.clone(),
        request.identity(),
        value,
        Arc::clone(&request.access.policy),
    )
    .with_selection_inputs(request.take_selection_inputs())
    .with_client_query_claim(claim);
    let mut admission = session_request.admission().subscribe();
    let mut session = match sessions.open_statement_session(session_request) {
        Ok(session) => SessionClose(Some(session)),
        Err(error) => {
            publish(
                &entry,
                failed(query_error_for_query(
                    entry.id.as_str(),
                    TrinoErrorSource::Session {
                        error: &error,
                        sql: request.sql(),
                    },
                )),
            );
            return;
        }
    };
    let before_execute = *commands.borrow();
    if let Some(disposition) = before_execute {
        publish(&entry, command_outcome(entry.id.as_str(), disposition));
        return;
    }
    let executing_session = Arc::clone(session.0.as_ref().expect("original session"));
    // Session construction has consumed its use of the original headers and
    // properties. Keep the same text backing only for execution diagnostics.
    let text = request.into_original_text();
    let sql = text.as_ref().map_or("", |text| text.as_str());
    let execute = executing_session.execute_statement(sql);
    tokio::pin!(execute);
    let mut observing_admission = true;
    let statement = loop {
        tokio::select! {
            output = &mut execute => break output,
            changed = admission.changed(), if observing_admission => {
                if changed.is_err() { observing_admission = false; }
                let fact = *admission.borrow_and_update();
                if let Some(fact) = fact { admit(&entry, fact); }
            }
            _ = commands.changed() => {
                let disposition = (*commands.borrow()).unwrap_or(Disposition::Abandon);
                executing_session.cancel_current(cancellation(disposition));
                break execute.await;
            }
        }
    };
    let statement = match statement {
        Ok(statement) => statement,
        Err(error) => {
            entry.retain_external_effect(error.external_effect_disposition());
            publish(
                &entry,
                failed(query_error_for_entry(
                    &entry,
                    TrinoErrorSource::Service { error: &error, sql },
                    None,
                )),
            );
            return;
        }
    };
    {
        let mut production = entry.production.lock().expect("query pipeline");
        if production.closed {
            return;
        }
        production.delivering = true;
    }
    entry.requests.notify_one();
    let (output, terminal, effects, kind) = statement.into_parts_with_session();
    // Application failures already carry their original first cause.
    // Publishing such an outcome must not synthesize a scope cancellation.
    let application_failure = matches!(&output, QuerySessionOutput::GovernedError(_));
    let external_effect = output.external_effect_disposition();
    // Preserve this already received fact in the original entry before any
    // delivery metadata, renderer, framing or page operation can unwind.
    entry.retain_external_effect(external_effect);
    if let Some(fact) = *admission.borrow() {
        admit(&entry, fact);
    }
    #[cfg(test)]
    let delivery_panic = entry.delivery_panic.lock().unwrap().take();
    #[cfg(test)]
    if let Some((entered, release)) = delivery_panic {
        entered.wait().await;
        release.wait().await;
        panic!("controlled post-transfer delivery panic");
    }

    {
        let shape = match &output {
            QuerySessionOutput::GovernedCompletion(result) => Some(match result.completion() {
                novarocks_query::session_control::StatementCommandCompletion::Empty => {
                    StatementOutputShape::Empty
                }
                novarocks_query::session_control::StatementCommandCompletion::Rows(_) => {
                    StatementOutputShape::Rows
                }
            }),
            QuerySessionOutput::Ok => None,
            QuerySessionOutput::GovernedQuery(_) | QuerySessionOutput::StreamingQuery(_) => {
                Some(StatementOutputShape::ResultSet)
            }
            _ => None,
        };
        if let Some(shape) = shape {
            let mut production = entry.production.lock().expect("query pipeline");
            if production
                .admission
                .is_some_and(|fact| fact.shape == StatementOutputShape::UndeterminedCall)
            {
                production.admission = Some(StatementAdmission { kind, shape });
            }
        }
    }
    let internal = |id: &str, message: &str| internal_with_effect(id, message, external_effect);
    let error_for_entry =
        |source: TrinoErrorSource<'_>| query_error_for_entry(&entry, source, external_effect);
    let (owner, produced) = match output {
        QuerySessionOutput::StreamingQuery(mut result) => {
            let original_stop = result.cancellation();
            let mut failure = result.failure_view();
            let produced = async {
                let schema = result.begin_schema().ok_or_else(|| internal(entry.id.as_str(), "stream has no original schema"))?;
                tracing::info!(
                    client_query_id = %entry.id,
                    query_id = %schema.query_id(),
                    "Trino statement logical query identity"
                );
                let render = schema.schema().client_render().ok_or_else(|| internal(entry.id.as_str(), "stream has no frozen client presentation"))?;
                initialize(&entry, render, result.result_window_alias().map_err(|_| internal(entry.id.as_str(), "statement result window is absent"))?, external_effect)?;
                schema.complete();
                loop {
                    if let Some(disposition) = *commands.borrow() { return Err(DriverFailure::ProtocolCommand(disposition)); }
                    let delivery = tokio::select! {
                        delivery = result.next_delivery() => delivery.map_err(|error| error_for_entry(TrinoErrorSource::Execution { error: &error, sql }))?,
                        _ = commands.changed() => return Err(DriverFailure::ProtocolCommand((*commands.borrow()).unwrap_or(Disposition::Abandon))),
                        reason = original_stop.cancelled() => return Err(DriverFailure::OriginalCancellation(reason)),
                    };
                    match delivery {
                        Some(ResultDelivery::Segment(segment)) => {
                            let rows = segment.client_rows().ok_or_else(|| internal(entry.id.as_str(), "stream is not a client-row carrier"))?;
                            // Backpressure can suspend this delivery indefinitely. Keep
                            // observing its original failure channel while it owns the segment.
                            let write = async {
                                for span in rows.payload_spans() {
                                    append(&entry, span, &mut commands, &original_stop, external_effect).await?;
                                }
                                Ok::<(), DriverFailure>(())
                            };
                            if let Some(failure) = &mut failure {
                                tokio::select! {
                                    biased;
                                    error = failure.wait() => return Err(error_for_entry(TrinoErrorSource::Execution { error: &error, sql }).into()),
                                    result = write => result?,
                                }
                            } else {
                                write.await?;
                            }
                            segment.complete();
                        }
                        Some(ResultDelivery::End(end)) => {
                            let execution = end.execution_id();
                            tracing::info!(
                                client_query_id = %entry.id,
                                query_id = %execution.query_id(),
                                attempt_id = execution.attempt_id().get(),
                                query_execution_id = ?execution,
                                "Trino statement execution identity"
                            );
                            end.complete();
                            break;
                        }
                        None => return Err(internal(entry.id.as_str(), "stream closed before its original End").into()),
                    }
                }
                Ok(())
            }.await;
            (SettlementOwner::Streaming(result), produced)
        }
        QuerySessionOutput::GovernedQuery(result) => {
            let (local, owner) = result.into_parts();
            let produced = produce_local(&entry, local, &owner, sql, &mut commands).await;
            (SettlementOwner::Governed(Box::new(owner)), produced)
        }
        QuerySessionOutput::GovernedCompletion(result) => {
            let (completion, local, protocol) = result.into_parts_with_rows();
            let produced = match (completion, local) {
                (novarocks_query::session_control::StatementCommandCompletion::Empty, None) => {
                    Ok(())
                }
                (
                    novarocks_query::session_control::StatementCommandCompletion::Rows(_),
                    Some(local),
                ) => {
                    entry
                        .production
                        .lock()
                        .expect("query pipeline")
                        .selected_count = completion.count();
                    produce_local(&entry, local, &protocol, sql, &mut commands).await
                }
                _ => Err(internal(
                    entry.id.as_str(),
                    "completion has no original prepared count row",
                )
                .into()),
            };
            (SettlementOwner::Governed(Box::new(protocol)), produced)
        }
        QuerySessionOutput::GovernedError(result) => {
            let (error, owner) = result.into_parts();
            (
                SettlementOwner::Governed(Box::new(owner)),
                Err(DriverFailure::Originating(error_for_entry(
                    TrinoErrorSource::Service { error: &error, sql },
                ))),
            )
        }
        QuerySessionOutput::Ok => (SettlementOwner::Ungoverned, Ok(())),
        QuerySessionOutput::Local(..) | QuerySessionOutput::Query(_) => (
            SettlementOwner::Ungoverned,
            Err(DriverFailure::Originating(internal(
                entry.id.as_str(),
                "application-local result lacks its governed owner",
            ))),
        ),
    };
    let pending = *commands.borrow();
    let (error, disposition) = match produced {
        Err(DriverFailure::ProtocolCommand(disposition)) => {
            finish_command(
                &entry,
                Settlement {
                    owner,
                    terminal,
                    session: session.0.take(),
                },
                disposition,
            );
            return;
        }
        Ok(()) if pending.is_some() => {
            finish_command(
                &entry,
                Settlement {
                    owner,
                    terminal,
                    session: session.0.take(),
                },
                pending.expect("observed command"),
            );
            return;
        }
        Err(DriverFailure::Originating(error)) => (Some(error), Disposition::Fail),
        Err(DriverFailure::OriginalCancellation(reason)) => {
            let (error, disposition) = original_stop(&entry, reason, sql, external_effect);
            (Some(error), disposition)
        }
        Ok(()) => {
            let production = entry.production.lock().expect("query pipeline");
            if production
                .pipeline
                .as_ref()
                .is_some_and(|pipe| !pipe.at_row_boundary())
            {
                (
                    Some(internal(
                        entry.id.as_str(),
                        "client row stream ended inside a row",
                    )),
                    Disposition::Fail,
                )
            } else {
                (None, Disposition::Complete)
            }
        }
    };
    let delivery_failed =
        !application_failure && error.is_some() && matches!(disposition, Disposition::Fail);
    commit_outcome(
        &entry,
        Outcome {
            replay_usage: owner.replay_usage(),
            settlement: Some(Settlement {
                owner,
                terminal,
                session: session.0.take(),
            }),
            error,
            disposition,
            effects,
        },
        delivery_failed,
    );
}
// A statement failure records its cause before waking cancellation
// observers. That wake can beat delivery of the same error on the stream.
fn original_stop(
    entry: &QueryEntry,
    reason: QueryCancellationReason,
    sql: &str,
    effect: Option<StatementExternalEffectDisposition>,
) -> (TrinoQueryError, Disposition) {
    if reason == QueryCancellationReason::ExecutionCancellationRequested
        && let Some(decision) = entry.registration.as_ref().and_then(|r| r.decision())
        && let Some(novarocks_query::cancellation::StatementFailure::Error(_)) =
            decision.first().map(|first| first.cause)
    {
        let error = decision.terminal_error();
        return (
            query_error_for_entry(
                entry,
                TrinoErrorSource::Service { error: &error, sql },
                effect,
            ),
            Disposition::Fail,
        );
    }
    (
        query_error_for_entry(
            entry,
            TrinoErrorSource::OriginalCancellation(reason),
            effect,
        ),
        Disposition::Cancelled,
    )
}

/// Until the last data page is published a completed producer can still
/// be cancelled. Preserve an earlier business visibility seal on the owner.
pub(crate) fn seal_outcome(entry: &QueryEntry, outcome: &mut Outcome) {
    if outcome.error.is_some() {
        return;
    }
    let Some(settlement) = outcome.settlement.as_mut() else {
        return;
    };
    let owner = &mut settlement.owner;
    let effect = owner.external_effect_disposition();
    let internal = |message| internal_with_effect(entry.id.as_str(), message, effect);
    let (error, disposition) = match owner.seal() {
        GovernedStatementVisibilitySealOutcome::Sealed => return,
        GovernedStatementVisibilitySealOutcome::Cancelled(_) => match owner.cancellation_reason() {
            Some(reason) => original_stop(entry, reason, "", effect),
            None => (
                internal("sealed cancellation has no original cause"),
                Disposition::Cancelled,
            ),
        },
        GovernedStatementVisibilitySealOutcome::Failed
        | GovernedStatementVisibilitySealOutcome::Stale => (
            internal("statement could not seal success visibility"),
            Disposition::Fail,
        ),
    };
    outcome.error = Some(error);
    outcome.disposition = disposition;
}

fn initialize(
    entry: &QueryEntry,
    schema: &novarocks_result_types::ClientRenderSchema,
    window: novarocks_workload_control::ResultWindowAlias,
    effect: Option<StatementExternalEffectDisposition>,
) -> Result<(), TrinoQueryError> {
    let internal = |id: &str, message: &str| internal_with_effect(id, message, effect);
    let query_error_for_query = |id: &str, source: TrinoErrorSource<'_>| {
        query_error_for_query_with_effect(id, source, effect)
    };
    let resource_error = |message: &str| {
        query_error_for_query(entry.id.as_str(), TrinoErrorSource::RowTooLarge { message })
    };
    // These are immutable protocol metadata. The frozen presentation bounds
    // the column graph and its encoded shape independently of the result window.
    let bound = columns_construction_backing_bound(schema).map_err(|error| {
        if error.is_backing_failure() {
            resource_error("Column metadata backing overflows")
        } else {
            internal(
                entry.id.as_str(),
                "result presentation is not a frozen Trino schema",
            )
        }
    })?;
    let projected = columns_with_backing_limit(schema, bound)
        .map_err(|_| resource_error("Column metadata allocation failed"))?;
    let columns = Bytes::from(
        crate::json_bytes::exact_json_bytes(&projected, usize::MAX)
            .map_err(|_| resource_error("Column metadata serialization failed"))?,
    );
    drop(projected);
    let pipeline = PagePipeline::new(window, Arc::clone(&entry.progress));
    let mut production = entry.production.lock().expect("query pipeline");
    if production
        .columns
        .as_ref()
        .is_some_and(|admitted| admitted != &columns)
    {
        return Err(internal(
            entry.id.as_str(),
            "prepared columns differ from their admitted static shape",
        ));
    }
    if production.closed {
        return Ok(());
    }
    if production.columns.is_none() {
        production.columns = Some(columns);
    }
    production.pipeline = Some(pipeline);
    Ok(())
}
async fn append(
    entry: &QueryEntry,
    span: BorrowedPayloadSpan<'_>,
    commands: &mut watch::Receiver<Option<Disposition>>,
    original_stop: &QueryCancellationView,
    effect: Option<StatementExternalEffectDisposition>,
) -> Result<(), DriverFailure> {
    let internal = |id: &str, message: &str| internal_with_effect(id, message, effect);
    let query_error_for_query = |id: &str, source: TrinoErrorSource<'_>| {
        query_error_for_query_with_effect(id, source, effect)
    };
    loop {
        if let Some(disposition) = *commands.borrow() {
            return Err(DriverFailure::ProtocolCommand(disposition));
        }
        if let Some(reason) = original_stop.reason() {
            return Err(DriverFailure::OriginalCancellation(reason));
        }
        let notified = entry.progress.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        {
            let mut production = entry.production.lock().expect("query pipeline");
            if production.closed {
                return Err(DriverFailure::ProtocolCommand(Disposition::Abandon));
            }
            let retained = production.retained;
            let pipe = production.pipeline.as_mut().expect("initialized pipeline");
            // Once a row starts, its complete storage is already admitted. A
            // running page containing only status cannot park its remaining spans.
            if pipe.can_append(retained) {
                match pipe.append(span) {
                    Ok(AppendOutcome::Appended) => {
                        entry.progress.notify_waiters();
                        return Ok(());
                    }
                    Ok(AppendOutcome::PublishPrefix) => entry.progress.notify_waiters(),
                    Ok(AppendOutcome::WaitForPublished) => {}
                    Err(error @ (PageAppendError::Capacity | PageAppendError::Allocation)) => {
                        return Err(query_error_for_query(
                            entry.id.as_str(),
                            TrinoErrorSource::RowTooLarge {
                                message: if matches!(error, PageAppendError::Allocation) {
                                    "Trino page allocation failed"
                                } else {
                                    "Trino row exceeds the encoded row limit"
                                },
                            },
                        )
                        .into());
                    }
                    Err(PageAppendError::Invalid(message)) => {
                        return Err(internal(entry.id.as_str(), &message).into());
                    }
                }
            }
        }
        tokio::select! {
            _ = &mut notified => {},
            _ = commands.changed() => {},
            reason = original_stop.cancelled() => return Err(DriverFailure::OriginalCancellation(reason)),
        }
    }
}

fn finish_command(entry: &QueryEntry, settlement: Settlement, requested: Disposition) {
    entry.prepare_terminal_envelope();
    let replay_usage = settlement.owner.replay_usage();
    entry
        .production
        .lock()
        .expect("query pipeline")
        .pipeline
        .take();
    entry
        .production
        .lock()
        .expect("query pipeline")
        .columns
        .take();
    if entry.production.lock().expect("query pipeline").closed {
        return;
    }
    let effect = settlement.owner.external_effect_disposition();
    let (outcome, actual_reason) = settlement.finish(requested);
    let (disposition, error) =
        command_receipt(entry.id.as_str(), requested, outcome, actual_reason, effect);
    let mut result = failed(error);
    result.replay_usage = replay_usage;
    result.disposition = disposition;
    publish(entry, result);
}
pub(crate) fn command_receipt(
    query_id: &str,
    requested: Disposition,
    outcome: novarocks_query::session_control::GovernedStatementFinishOutcome,
    actual_reason: Option<QueryCancellationReason>,
    effect: Option<StatementExternalEffectDisposition>,
) -> (Disposition, TrinoQueryError) {
    let internal = |id: &str, message: &str| internal_with_effect(id, message, effect);
    let query_error_for_query = |id: &str, source: TrinoErrorSource<'_>| {
        query_error_for_query_with_effect(id, source, effect)
    };
    use novarocks_query::session_control::GovernedStatementFinishOutcome as Finish;
    match outcome {
        Finish::Cancelled(_) => match actual_reason {
            Some(reason) => {
                let disposition = match reason {
                    QueryCancellationReason::ClientCancelRequested => Disposition::ClientCancel,
                    QueryCancellationReason::ClientDisconnected => Disposition::Abandon,
                    _ => Disposition::Cancelled,
                };
                (
                    disposition,
                    query_error_for_query(query_id, TrinoErrorSource::OriginalCancellation(reason)),
                )
            }
            None => (
                Disposition::Fail,
                internal(query_id, "canceled settlement has no original cause"),
            ),
        },
        Finish::ProtocolFailed => (
            requested,
            cancel_error_with_effect(query_id, requested, effect),
        ),
        Finish::Completed | Finish::Stale => (
            Disposition::Fail,
            internal(
                query_id,
                "cancel command did not settle its original protocol owner",
            ),
        ),
    }
}

fn local_render_error(
    entry: &QueryEntry,
    sql: &str,
    error: &novarocks_result_render::RenderError,
    effect: Option<StatementExternalEffectDisposition>,
) -> DriverFailure {
    let query_error_for_query = |id: &str, source: TrinoErrorSource<'_>| {
        query_error_for_query_with_effect(id, source, effect)
    };
    if error.kind == novarocks_result_render::RenderErrorKind::RowTooLarge {
        return query_error_for_query(
            entry.id.as_str(),
            TrinoErrorSource::RowTooLarge {
                message: "Local client row exceeds its frozen payload bound",
            },
        )
        .into();
    }
    use novarocks_execution_types::failure::FailureProjection;
    let execution = novarocks_query::api::QueryExecutionError::from_execution(
        novarocks_query::execution_error::ExecutionFailureInput::new(
            error.failure_fact(),
            novarocks_execution_types::SafeDetail::truncating(&error.to_string()),
            novarocks_query::execution_error::ExecutionFailureSite::Coordinator,
        ),
    );
    query_error_for_query(
        entry.id.as_str(),
        TrinoErrorSource::Execution {
            error: &execution,
            sql,
        },
    )
    .into()
}

// These immutable metadata bytes are the projection of the admitted static
// shape, not a second row encoder. The actual data always uses the Local graph.
fn admit(entry: &QueryEntry, fact: StatementAdmission) {
    let mut production = entry.production.lock().expect("query pipeline");
    if let Some(original) = production.admission {
        assert_eq!(original, fact);
        return;
    }
    if production.closed {
        return;
    }
    production.columns = match fact.shape {
        StatementOutputShape::Empty => Some(Bytes::from_static(b"[]")),
        StatementOutputShape::Rows => Some(Bytes::from_static(br#"[{"name":"rows","type":"bigint","typeSignature":{"rawType":"bigint","arguments":[]}}]"#)),
        StatementOutputShape::ResultSet | StatementOutputShape::UndeterminedCall => None,
    };
    production.admission = Some(fact);
    drop(production);
    entry.progress.notify_waiters();
}

async fn produce_local(
    entry: &QueryEntry,
    local: novarocks_query::api::OwnedLocalResult,
    owner: &novarocks_query::protocol_delivery::GovernedProtocolOwner,
    sql: &str,
    commands: &mut watch::Receiver<Option<Disposition>>,
) -> Result<(), DriverFailure> {
    let original_stop = owner.cancellation();
    if let Some(reason) = original_stop.reason() {
        return Err(DriverFailure::OriginalCancellation(reason));
    }
    let effect = owner.external_effect_disposition();
    let internal = |id: &str, message: &str| internal_with_effect(id, message, effect);
    let resource_error = |message| {
        query_error_for_query_with_effect(
            entry.id.as_str(),
            TrinoErrorSource::RowTooLarge { message },
            effect,
        )
    };
    let empty = local.row_count() == 0;
    let mut cursor = local.into_cursor();
    let window = cursor.retain_physical_guard();
    if empty {
        return initialize(entry, cursor.client_render(), window, effect).map_err(Into::into);
    }
    let scratch = RootProfileV1::EMIT_BYTES_PER_TURN;
    let _scratch_receipt = window.track_payload_bytes(scratch as u64).map_err(|_| {
        resource_error("Local result window cannot hold the original rendering scratch")
    })?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(scratch)
        .map_err(|_| resource_error("Local rendering scratch allocation failed"))?;
    if bytes.capacity() != scratch {
        return Err(internal(
            entry.id.as_str(),
            "Local rendering allocation changed its funded extent",
        )
        .into());
    }
    bytes.resize(scratch, 0);
    initialize(entry, cursor.client_render(), window, effect)?;
    let mut frontier = ClientRowStreamCursor::new();
    let profile = ClientRowProfile::try_new(
        RootProfileV1::SEGMENT_BYTES,
        RootProfileV1::ROW_PAYLOAD_BYTES,
    )
    .expect("frozen profile");
    loop {
        if let Some(disposition) = *commands.borrow() {
            return Err(DriverFailure::ProtocolCommand(disposition));
        }
        if let Some(reason) = original_stop.reason() {
            return Err(DriverFailure::OriginalCancellation(reason));
        }
        let turn = cursor
            .step(&mut bytes)
            .map_err(|error| local_render_error(entry, sql, &error, effect))?;
        if turn.emitted_bytes != 0 {
            let body = frontier
                .validate_body(profile, &bytes[..turn.emitted_bytes])
                .map_err(|_| internal(entry.id.as_str(), "local row framing is invalid"))?;
            for span in body.payload_spans() {
                append(entry, span, commands, &original_stop, effect).await?;
            }
            frontier = body.after();
        }
        if turn.status == RenderTurnStatus::InputComplete {
            break;
        }
        tokio::task::yield_now().await;
    }
    frontier
        .validate_end()
        .map_err(|_| internal(entry.id.as_str(), "local row stream ends inside a row"))?;
    Ok(())
}
