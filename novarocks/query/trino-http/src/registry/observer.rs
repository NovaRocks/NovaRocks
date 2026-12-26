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

//! Page access and the reader's actual exit have independent lifetimes.

use super::*;
use novarocks_query::cancellation::StatementDecision;
use tokio::{task::JoinHandle, time::Instant as Deadline};

pub(super) fn shorten(entry: &QueryEntry, cut: Deadline, stopping: bool) {
    let mut stop = entry.reader_stop.lock().expect("reader stop");
    stop.deadline = Some(stop.deadline.map_or(cut, |old| old.min(cut)));
    stop.stopping |= stopping;
    drop(stop);
    if let Some(decision) = entry.registration().decision() {
        decision.shorten_cleanup(cut);
    }
    entry.requests.notify_one();
}

pub(super) async fn observe(registry: std::sync::Weak<TrinoQueryRegistry>, entry: Arc<QueryEntry>) {
    let mut reader: Option<JoinHandle<()>> = None;
    let mut reader_decision = None;
    loop {
        let Some(registry) = registry.upgrade() else {
            return;
        };
        let changed = entry.requests.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let mut state = entry.state.lock().await;
        if let Some(join) = entry.driver.lock().expect("query driver").take() {
            reader = Some(join);
        }
        let stop = *entry.reader_stop.lock().expect("reader stop");
        if matches!(state.phase, Phase::Registered)
            && let Some(error) = original_cancellation_error(&registry.control, &entry)
        {
            registered_terminal(&registry.control, &entry, &mut state, error);
        }
        let (stream, active) = {
            let production = entry.production.lock().expect("query pipeline");
            (
                production
                    .stream
                    .as_ref()
                    .map(|stream| stream.decision.clone()),
                production.delivering && !production.closed,
            )
        };
        if (active || stream.is_some()) && reader.is_some() && reader_decision.is_none() {
            reader_decision = stream.clone().or_else(|| entry.registration().decision());
        }
        let decision = stream.clone().or_else(|| reader_decision.clone());
        if let (Some(cut), Some(decision)) = (stop.deadline, &decision) {
            decision.shorten_cleanup(cut);
        }
        if stream.is_some() {
            reconcile(&registry.control, &entry, &mut state);
        } else if active
            && let Some(decision) = &decision
            && decision
                .cleanup_deadline()
                .is_some_and(|at| at <= Deadline::now())
        {
            reconcile(&registry.control, &entry, &mut state);
            if matches!(state.phase, Phase::Executing) {
                end_delivery(&registry.control, &entry, &mut state, decision);
            }
        }

        // Check activity under the same request lock that accepts GET and HEAD.
        // A valid parked GET disarms the timer until the last reader leaves.
        let mut expiry = None;
        if !stop.stopping && !matches!(state.phase, Phase::Expired) {
            expiry = entry
                .delivery
                .lock()
                .expect("result delivery")
                .deadline(registry.timeout);
            if expiry.is_some_and(|at| at <= Deadline::now()) {
                expire(&registry, &entry, &mut state);
                expiry = None;
            }
        }
        let registered = matches!(state.phase, Phase::Registered);
        let executing = matches!(state.phase, Phase::Executing);
        let expired = matches!(state.phase, Phase::Expired);
        drop(state);

        if reader.is_none() {
            reader_decision.take();
            if !executing {
                entry
                    .production
                    .lock()
                    .expect("query pipeline")
                    .stream
                    .take();
            }
        }
        if reader.is_none() && (stop.stopping || expired) {
            if expired {
                registry
                    .entries
                    .lock()
                    .expect("query registry")
                    .remove(entry.id.as_str());
            }
            return;
        }
        // A successful statement has no failure deadline. Role shutdown
        // still limits the wait for its reader without manufacturing a cause.
        let scheduled = reader.is_some()
            && decision.is_some()
            && (executing || registry.control.reclaimer().is_some());
        let shutdown = stop.deadline.filter(|_| scheduled && !executing);
        tokio::select! {
            biased;
            result = async {reader.as_mut().unwrap().await}, if reader.is_some() => {
                reader.take();
                if let Err(error) = result {
                    tracing::error!(%error, "Trino query driver failed");
                    crate::driver::publish_panic(&entry);
                }
            }
            _ = &mut changed => (),
            _ = entry.registration().cancellation_requested(), if registered => (),
            _ = async {decision.as_ref().unwrap().cancellation().cancelled().await}, if stream.is_some() && executing => (),
            _ = async {tokio::time::sleep_until(expiry.unwrap()).await}, if expiry.is_some() => (),
            _ = async {decision.as_ref().unwrap().due().await}, if scheduled => {
                if !executing {
                    transfer(&registry.control, &mut reader, decision.as_ref().unwrap());
                }
            }
            _ = async {tokio::time::sleep_until(shutdown.unwrap()).await}, if shutdown.is_some() => {
                transfer(&registry.control, &mut reader, decision.as_ref().unwrap());
            }
        }
    }
}

fn transfer(
    control: &QueryControlService,
    reader: &mut Option<JoinHandle<()>>,
    decision: &StatementDecision,
) {
    use novarocks_query::reclaim::{DetachedQuery, QueryWorkKind};

    let Some(reclaimer) = control.reclaimer() else {
        return;
    };
    if reader.as_ref().is_none_or(JoinHandle::is_finished) {
        return;
    }
    let join = reader.take().expect("outstanding reader");
    reclaimer.continue_cleanup(
        DetachedQuery {
            query_id: decision.query_id().clone(),
            waited: decision
                .first()
                .map_or_else(|| Duration::ZERO, |first| first.at.elapsed()),
            kind: QueryWorkKind::Statement,
            effects: decision.facts(),
        },
        Box::pin(async move {
            let result = join.await;
            Ok(if result.is_ok() { "returned" } else { "failed" })
        }),
    );
}

fn expire(registry: &TrinoQueryRegistry, entry: &Arc<QueryEntry>, state: &mut EntryState) {
    let control = &registry.control;
    entry.finish_terminal_delivery(FirstDelivery::Abandoned);
    reconcile(control, entry, state);
    match state.phase {
        Phase::Registered => {
            control.request_unstarted_client_cancel(
                entry.registration(),
                QueryCancellationReason::ClientDisconnected,
            );
            let error =
                protocol_cancellation_error(entry, QueryCancellationReason::ClientDisconnected);
            registered_terminal(control, entry, state, error);
            state.phase = Phase::Expired;
        }
        Phase::Settled { .. } => {
            // A late immutable page has its own replay lifetime. It cannot
            // renew the original client's demand for first delivery.
            if entry
                .delivery
                .lock()
                .expect("result delivery")
                .deadline(registry.timeout)
                .is_some_and(|at| at > Deadline::now())
            {
                return;
            }
            state.retained.take();
            state.phase = Phase::Expired;
        }
        Phase::Executing => {
            cancel_locked(control, entry, state, Disposition::Abandon);
            tracing::debug!(query_id = %entry.id, "Trino query abandoned");
        }
        Phase::Expired | Phase::Finishing { .. } => {}
    }
}
