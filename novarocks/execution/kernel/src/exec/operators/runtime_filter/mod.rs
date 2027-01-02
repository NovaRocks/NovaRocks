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

use crate::runtime::task::{ExecutionFailure, ExecutionResult};

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use crate::runtime_filter as execution;

use crate::exec::chunk::Chunk;
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::task::io::{TaskEvent, TaskEventSink};
use crate::runtime_filter::RuntimeFilterExecutionContract;
use arrow::array::ArrayRef;

mod compiled;
pub use compiled::ScanRuntimeFilters;
mod compiled_ordered;
pub(crate) use compiled_ordered::{CompiledOrderedScanEvaluator, CompiledOrderedScanFactory};
mod live_cursor;
#[cfg(test)]
mod live_cursor_tests;
pub(crate) use compiled::{CompiledRuntimeFilterConsumers, CompiledRuntimeFilterKeys};

fn contract_failure(detail: impl Into<Arc<str>>) -> ExecutionFailure {
    execution::RuntimeFilterContractViolation::new(
        execution::RuntimeFilterContractViolationKind::ContractMismatch,
        detail,
    )
    .into()
}
#[derive(Debug)]
struct FilterArrowFailure(arrow::error::ArrowError);
impl std::fmt::Display for FilterArrowFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for FilterArrowFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}
impl novarocks_failure_types::FailureProjection for FilterArrowFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Invariant,
            crate::runtime::task::ExecutionReason::FilterArrowApplication.reason(),
        )
    }
}
fn arrow_failure(source: arrow::error::ArrowError) -> ExecutionFailure {
    ExecutionFailure::from_domain(FilterArrowFailure(source))
}

/// Evaluates the key of each binding of one consumer set over the chunk the
/// set filters. The consumer state decides which bindings apply, in which
/// order and over which rows; a connector only supplies what a binding's key
/// is, independently of compiled key evaluation.
pub(crate) trait RuntimeFilterKeyProvider {
    /// The chunk every key is evaluated over and every mask selects from,
    /// prepared once for each chunk at least one binding applies to.
    fn prepare_input(&mut self, chunk: Chunk) -> ExecutionResult<Chunk>;

    /// The key of the binding at position `binding` of the set over `input`.
    fn evaluate_key(&mut self, binding: usize, input: &Chunk) -> ExecutionResult<ArrayRef>;

    /// The original decoder and mask application policy. A direct ordered
    /// Scan overrides only this policy to retain its controlled output stock.
    fn apply_snapshot(
        &mut self,
        input: Chunk,
        array: &ArrayRef,
        snapshot: &execution::RuntimeFilterSnapshot,
    ) -> ExecutionResult<RuntimeFilterApplication> {
        apply_membership_snapshot(input, array, snapshot)
    }
}

fn apply_membership_snapshot(
    input: Chunk,
    array: &ArrayRef,
    snapshot: &execution::RuntimeFilterSnapshot,
) -> ExecutionResult<RuntimeFilterApplication> {
    let outcome = execution::evaluator::membership::evaluate_membership_rows(
        snapshot.binding_id(),
        snapshot.logical_version(),
        snapshot.membership()?,
        array,
    )
    .map_err(ExecutionFailure::from)?;
    let execution::RuntimeFilterRowEvaluation::Evaluated { mask, selected, .. } =
        outcome.evaluation()
    else {
        return Ok(RuntimeFilterApplication::NotEvaluated(input));
    };
    let effect = outcome
        .effect()
        .expect("evaluated runtime-filter row outcome has an effect");
    // Ordinary consumers retain the original chunk even for an empty batch.
    let output = if *selected == mask.len() {
        Some(input)
    } else if *selected == 0 {
        None
    } else {
        Some(input.filter_rows(mask).map_err(arrow_failure)?)
    };
    Ok(RuntimeFilterApplication::Evaluated { output, effect })
}

pub(crate) enum RuntimeFilterApplication {
    NotEvaluated(Chunk),
    Evaluated {
        output: Option<Chunk>,
        effect: execution::RuntimeFilterRowEffect,
    },
}

/// Runtime filters one consumer applies to its input, shared by every driver
/// of that consumer: the bindings and their subscriptions and snapshots. It
/// owns no expression; the keys a chunk is filtered by come from a
/// [`RuntimeFilterKeyProvider`].
///
/// Input never waits. A binding filters nothing until its complete set is
/// published, and every chunk from then on passes through it.
#[derive(Clone)]
pub(crate) struct RuntimeFilterConsumerState {
    bindings: Arc<Mutex<Vec<ConsumerBinding>>>,
}

struct PublishedSets {
    active: Vec<(usize, Arc<execution::RuntimeFilterSnapshot>)>,
    complete: bool,
}

struct ConsumerBinding {
    contract: execution::RuntimeFilterConsumerContract,
    state: ConsumerBindingState,
}

enum ConsumerBindingState {
    Unbound,
    /// The complete set is not published yet.
    Pending(execution::SharedRuntimeFilterSubscription),
    Active(Arc<execution::RuntimeFilterSnapshot>),
    /// The channel ended without a set this consumer can use.
    PassThrough,
}

impl RuntimeFilterConsumerState {
    /// Validates every binding in order: its membership contract, then
    /// `validate_key`, which checks the key coordinate the caller's connector
    /// evaluates for the binding at that position.
    pub(crate) fn from_contracts(
        owner: &'static str,
        contracts: Vec<execution::RuntimeFilterConsumerContract>,
        validate_key: impl FnMut(
            usize,
            &execution::RuntimeFilterConsumerContract,
        ) -> ExecutionResult<()>,
    ) -> ExecutionResult<Self> {
        validate_membership_consumer_contracts(owner, &contracts, validate_key)?;
        Ok(Self {
            bindings: Arc::new(Mutex::new(
                contracts
                    .into_iter()
                    .map(|contract| ConsumerBinding {
                        contract,
                        state: ConsumerBindingState::Unbound,
                    })
                    .collect(),
            )),
        })
    }

    fn bindings(&self) -> std::sync::MutexGuard<'_, Vec<ConsumerBinding>> {
        self.bindings.lock().expect("runtime filter consumer lock")
    }

    pub(crate) fn bind(&self, state: &RuntimeState) -> ExecutionResult<()> {
        let mut bindings = self.bindings();
        if bindings
            .iter()
            .all(|binding| !matches!(binding.state, ConsumerBindingState::Unbound))
        {
            return Ok(());
        }
        let Some(session) = state.runtime_filter_session() else {
            return Err(execution::RuntimeFilterContractViolation::new(
                execution::RuntimeFilterContractViolationKind::MissingSession,
                "runtime filter consumers require an installed execution context",
            )
            .into());
        };
        for binding in bindings.iter_mut() {
            if !matches!(binding.state, ConsumerBindingState::Unbound) {
                continue;
            }
            let request =
                execution::RuntimeFilterSubscriptionRequest::new(binding.contract.clone());
            binding.state =
                match execution::RuntimeFilterSession::subscribe(session.as_ref(), request) {
                    Ok(execution::RuntimeFilterBindOutcome::Bound(subscription)) => {
                        ConsumerBindingState::Pending(subscription)
                    }
                    Ok(execution::RuntimeFilterBindOutcome::Unavailable(_)) => {
                        ConsumerBindingState::PassThrough
                    }
                    Err(error)
                        if error.kind()
                            == execution::RuntimeFilterContractViolationKind::SessionClosed =>
                    {
                        ConsumerBindingState::PassThrough
                    }
                    Err(error) => return Err(error.into()),
                };
        }
        Ok(())
    }

    /// Applies every active binding to `chunk` in binding order, with keys
    /// from `keys`, and records each evaluated row effect into `event_sink`.
    /// `None` when no row is left.
    pub(crate) fn apply_chunk_observed<K: RuntimeFilterKeyProvider + ?Sized>(
        &self,
        chunk: Chunk,
        keys: &mut K,
        event_sink: Option<&Arc<dyn TaskEventSink>>,
    ) -> ExecutionResult<Option<Chunk>> {
        let (output, effects) = self.apply_chunk_inner(chunk, keys)?;
        if let Some(event_sink) = event_sink {
            for effect in effects {
                event_sink.record(TaskEvent::RuntimeFilterRowEffect(effect));
            }
        }
        Ok(output)
    }

    fn apply_chunk_inner<K: RuntimeFilterKeyProvider + ?Sized>(
        &self,
        chunk: Chunk,
        keys: &mut K,
    ) -> ExecutionResult<(Option<Chunk>, Vec<execution::RuntimeFilterRowEffect>)> {
        let active = self.active_snapshots()?.active;
        if active.is_empty() {
            return Ok((Some(chunk), Vec::new()));
        }
        let chunk = keys.prepare_input(chunk)?;
        let mut current = Some(chunk);
        let mut effects = Vec::new();
        for (index, snapshot) in active {
            let Some(input) = current else {
                return Ok((None, effects));
            };
            let array = keys.evaluate_key(index, &input)?;
            match keys.apply_snapshot(input, &array, &snapshot)? {
                RuntimeFilterApplication::NotEvaluated(input) => {
                    self.bindings()[index].state = ConsumerBindingState::PassThrough;
                    current = Some(input);
                }
                RuntimeFilterApplication::Evaluated { output, effect } => {
                    effects.push(effect);
                    current = output;
                }
            }
        }
        Ok((current, effects))
    }

    /// Takes what was published since the last chunk and returns the sets this
    /// chunk passes through, in binding order. Drivers share the bindings, so
    /// one that is no longer pending is never polled again.
    fn active_snapshots(&self) -> ExecutionResult<PublishedSets> {
        let mut active = Vec::new();
        let mut complete = true;
        for (index, binding) in self.bindings().iter_mut().enumerate() {
            if let ConsumerBindingState::Pending(subscription) = &binding.state
                && let Some(settled) = settle_complete_set(
                    binding.contract.binding_id().get(),
                    subscription.poll_after(None),
                )?
            {
                binding.state = settled;
            }
            match &binding.state {
                ConsumerBindingState::Unbound => {
                    return Err(contract_failure(
                        "runtime filter consumers must bind before they apply",
                    ));
                }
                ConsumerBindingState::Active(snapshot) => {
                    active.push((index, Arc::clone(snapshot)));
                }
                ConsumerBindingState::Pending(_) => complete = false,
                ConsumerBindingState::PassThrough => {}
            }
        }
        Ok(PublishedSets { active, complete })
    }
}

/// How a pending membership binding continues after one poll, or `None` while
/// its channel is still open. The channel publishes one version, and only
/// together with its completion.
fn settle_complete_set(
    binding_id: u32,
    outcome: execution::LivePollOutcome,
) -> ExecutionResult<Option<ConsumerBindingState>> {
    use execution::LiveTerminal;
    match outcome {
        execution::LivePollOutcome::Updated { snapshot, terminal } => {
            if snapshot.logical_version() != execution::LogicalVersion::FIRST {
                return Err(contract_failure(format!(
                    "runtime-filter binding_id={binding_id} published version {:?} of a complete set",
                    snapshot.logical_version()
                )));
            }
            match terminal {
                Some(LiveTerminal::Completed) => Ok(Some(ConsumerBindingState::Active(snapshot))),
                // The subscription keeps its last snapshot when a later
                // terminal withdraws it. The scan reads on without the set.
                Some(LiveTerminal::Unavailable(_) | LiveTerminal::Cancelled) => {
                    Ok(Some(ConsumerBindingState::PassThrough))
                }
                None | Some(LiveTerminal::CompletedWithoutArtifact) => {
                    Err(contract_failure(format!(
                        "runtime-filter binding_id={binding_id} published a set with terminal {terminal:?}"
                    )))
                }
            }
        }
        execution::LivePollOutcome::Idle {
            latest_version: Some(version),
            ..
        } => Err(contract_failure(format!(
            "runtime-filter binding_id={binding_id} reported version {version:?} without its set"
        ))),
        execution::LivePollOutcome::Idle {
            latest_version: None,
            terminal,
        } => match terminal {
            None => Ok(None),
            Some(
                LiveTerminal::CompletedWithoutArtifact
                | LiveTerminal::Unavailable(_)
                | LiveTerminal::Cancelled,
            ) => Ok(Some(ConsumerBindingState::PassThrough)),
            Some(LiveTerminal::Completed) => Err(contract_failure(format!(
                "runtime-filter binding_id={binding_id} completed without its set"
            ))),
        },
    }
}

fn validate_unique_consumer_bindings(
    binding_ids: impl IntoIterator<Item = u32>,
) -> ExecutionResult<()> {
    let mut bindings = BTreeSet::new();
    for binding_id in binding_ids {
        if !bindings.insert(binding_id) {
            return Err(contract_failure(format!(
                "duplicate runtime filter consumer binding_id={binding_id}"
            )));
        }
    }
    Ok(())
}

/// The contract a membership filter requires, named by the owner that is
/// about to apply it.
/// `validate_key` checks each binding's key coordinate after its contract.
fn validate_membership_consumer_contracts(
    owner: &'static str,
    contracts: &[execution::RuntimeFilterConsumerContract],
    mut validate_key: impl FnMut(
        usize,
        &execution::RuntimeFilterConsumerContract,
    ) -> ExecutionResult<()>,
) -> ExecutionResult<()> {
    validate_unique_consumer_bindings(
        contracts.iter().map(|contract| contract.binding_id().get()),
    )?;
    for (index, contract) in contracts.iter().enumerate() {
        if !matches!(
            contract.contract(),
            RuntimeFilterExecutionContract::Membership(_)
        ) {
            return Err(contract_failure(format!(
                "{owner} runtime-filter binding_id={} requires a membership contract",
                contract.binding_id().get()
            )));
        }
        validate_key(index, contract)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
