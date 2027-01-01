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

//! Runtime-filter consumers of a compiled LocalProgram node.
//!
//! The shared consumer state owns bindings, subscriptions and row masks
//! independently of compiled key evaluation.
//! Each binding's key is the node's `RuntimeFilter { binding }` root, and every
//! driver evaluates it through its own `CompiledExpressionInstance`. The root
//! reads exactly its frozen input port, so a chunk is filtered as it arrives:
//! nothing is hydrated or retyped before a key is evaluated.

use std::sync::Arc;

use arrow::array::ArrayRef;
use novarocks_local_program::{LocalProgram, ProgramNodeId, ProgramRootRef};

use super::{RuntimeFilterApplication, RuntimeFilterConsumerState, RuntimeFilterKeyProvider};
use crate::exec::chunk::Chunk;
use crate::exec::operators::compiled_expression::{
    RuntimeKernelControl, chunk_evaluation_batch, evaluate_rows, instances,
    record_evaluation_batch, root_value_type,
};
use crate::runtime::runtime_state::RuntimeErrorState;
use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use crate::runtime_filter as execution;
use crate::runtime_filter::RuntimeFilterExecutionContract;
use novarocks_expression::CompiledExpressionInstance;

/// The exact membership consumers of one scan, without access to bind,
/// publish, wait or evaluate expressions. A connector sees direct inputs only.
/// Design: ADR-0503 (docs/adr/ADR-0503-reuse-scan-membership-at-file-open.md)
pub struct ScanRuntimeFilters {
    state: RuntimeFilterConsumerState,
    inputs: Vec<Option<usize>>,
    error: Arc<RuntimeErrorState>,
}

impl ScanRuntimeFilters {
    /// Visit each completed set, including multiple channels on the same
    /// input. The scan lock is released before any artifact is queried.
    /// Return whether all bindings have settled, even those without a set.
    pub fn visit(
        &self,
        mut read: impl FnMut(
            usize,
            &dyn execution::MembershipBatchQuery,
        ) -> Result<(), execution::RuntimeFilterArtifactQueryError>,
    ) -> bool {
        use execution::RuntimeFilterArtifactQueryError as Failure;
        let sets = match self.state.active_snapshots() {
            Ok(sets) => sets,
            Err(error) => {
                self.error.set_error(error);
                return false;
            }
        };
        for (index, snapshot) in sets.active {
            let Some(ordinal) = self.inputs[index] else {
                continue;
            };
            let query = match snapshot.membership() {
                Ok(query) => query,
                Err(error) => {
                    self.error.set_error(error);
                    return false;
                }
            };
            match read(ordinal, query) {
                Ok(()) | Err(Failure::Unsupported | Failure::ResourceUnavailable) => {}
                Err(Failure::ContractViolation) => {
                    self.error.set_error(super::contract_failure(format!(
                        "invalid scan membership for runtime filter binding {}",
                        snapshot.binding_id().get()
                    )));
                    return false;
                }
            }
        }
        sets.complete
    }
}

/// The runtime-filter consumers of one compiled node, shared by its drivers:
/// the consumer state and the key root of every binding, in binding order.
pub(crate) struct CompiledRuntimeFilterConsumers {
    node: ProgramNodeId,
    state: RuntimeFilterConsumerState,
    program: Arc<LocalProgram>,
    sites: Arc<[ProgramRootRef]>,
    error: Arc<RuntimeErrorState>,
}

impl CompiledRuntimeFilterConsumers {
    /// Each consumer keeps its actual frozen unit/root reference.
    pub(crate) fn try_new(
        owner: &'static str,
        program: Arc<LocalProgram>,
        node: ProgramNodeId,
        contracts: Vec<(ProgramRootRef, execution::RuntimeFilterConsumerContract)>,
        error: Arc<RuntimeErrorState>,
    ) -> ExecutionResult<Self> {
        let sites = contracts
            .iter()
            .map(|(reference, _)| *reference)
            .collect::<Arc<[_]>>();
        let contracts = contracts
            .into_iter()
            .map(|(_, contract)| contract)
            .collect();
        let state = RuntimeFilterConsumerState::from_contracts(
            owner,
            contracts,
            |index, contract| {
                let site = sites[index];
                let key = root_value_type(&program, site)?;
                let RuntimeFilterExecutionContract::Membership(schema) = contract.contract() else {
                    return Err(super::contract_failure(format!(
                        "{owner} runtime-filter binding_id={} requires a membership SetUnion contract",
                        contract.binding_id().get()
                    )));
                };
                if key.data_type() != schema.key_data_type() {
                    return Err(super::contract_failure(format!(
                        "compiled {owner} runtime-filter binding_id={} key root at local node {} has type {:?}, not its membership type {:?}",
                        contract.binding_id().get(),
                        node.index(),
                        key.data_type(),
                        schema.key_data_type()
                    )));
                }
                Ok(())
            },
        )?;
        Ok(Self {
            node,
            state,
            program,
            sites,
            error,
        })
    }

    /// The shared membership state is retained; only this direct
    /// ordered-scan route uses controlled row matching and source custody.
    pub(crate) fn driver_keys_controlled(
        &self,
        host: Arc<dyn novarocks_functions::AggregateStateAllocator>,
    ) -> CompiledRuntimeFilterKeys {
        let mut keys = self.driver_keys();
        keys.controlled_host = Some(host);
        keys
    }

    pub(crate) fn scan_filters(&self) -> ScanRuntimeFilters {
        use crate::exec::operators::compiled_expression::direct_input_ordinal;
        ScanRuntimeFilters {
            state: self.state.clone(),
            inputs: self
                .sites
                .iter()
                .map(|site| direct_input_ordinal(&self.program, *site))
                .collect(),
            error: self.error.clone(),
        }
    }

    /// The consumer state every driver of the node shares.
    pub(crate) fn state(&self) -> &RuntimeFilterConsumerState {
        &self.state
    }

    /// The key roots one driver evaluates: its own instances, created on its
    /// first filtered chunk.
    pub(crate) fn driver_keys(&self) -> CompiledRuntimeFilterKeys {
        CompiledRuntimeFilterKeys {
            program: Arc::clone(&self.program),
            sites: Arc::clone(&self.sites),
            control: RuntimeKernelControl::new(Arc::clone(&self.error))
                .at_expression_node(self.node),
            instances: None,
            controlled_host: None,
        }
    }
}

/// One driver's instances of a compiled consumer's key roots.
pub(crate) struct CompiledRuntimeFilterKeys {
    program: Arc<LocalProgram>,
    sites: Arc<[ProgramRootRef]>,
    control: RuntimeKernelControl,
    instances: Option<Vec<CompiledExpressionInstance>>,
    controlled_host: Option<Arc<dyn novarocks_functions::AggregateStateAllocator>>,
}

impl CompiledRuntimeFilterKeys {
    pub(crate) fn bind_construction_factory(
        &mut self,
        factory: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
    ) {
        self.control.bind_construction_factory(factory);
    }

    pub(crate) fn bind_runtime_state(
        &mut self,
        state: &crate::runtime::runtime_state::RuntimeState,
    ) {
        self.control.bind_runtime_memory(state);
    }
}
impl RuntimeFilterKeyProvider for CompiledRuntimeFilterKeys {
    fn apply_snapshot(
        &mut self,
        input: Chunk,
        array: &ArrayRef,
        snapshot: &execution::RuntimeFilterSnapshot,
    ) -> ExecutionResult<RuntimeFilterApplication> {
        let Some(host) = &self.controlled_host else {
            return super::apply_membership_snapshot(input, array, snapshot);
        };
        let outcome = execution::evaluator::membership::evaluate_membership_rows_controlled(
            snapshot.binding_id(),
            snapshot.logical_version(),
            snapshot.membership()?,
            array,
            Arc::clone(host),
            &self.control,
        )?;
        let execution::RuntimeFilterRowEvaluation::Evaluated { mask, selected, .. } =
            outcome.outcome().evaluation()
        else {
            return Ok(RuntimeFilterApplication::NotEvaluated(input));
        };
        let effect = outcome.effect_controlled(&self.control)?.ok_or_else(|| {
            ExecutionFailure::from(novarocks_functions::KernelFailure::InvalidProgram(
                novarocks_functions::KernelDiagnostic::new(
                    "evaluated runtime-filter row outcome has no effect",
                ),
            ))
        })?;
        let owner = self.control.construction_owner(input.chunk_schema())?;
        let output = input.filter_counted_scan_controlled(
            mask,
            *selected,
            Arc::clone(host),
            &self.control,
            owner.as_ref(),
        )?;
        // The borrowed mask and its original controlled stock stay together
        // through the synchronous creator; only the complete output escapes.
        Ok(RuntimeFilterApplication::Evaluated { output, effect })
    }

    /// The frozen root port is exact: the chunk is evaluated as delivered.
    fn prepare_input(&mut self, chunk: Chunk) -> ExecutionResult<Chunk> {
        Ok(chunk)
    }

    fn evaluate_key(&mut self, binding: usize, input: &Chunk) -> ExecutionResult<ArrayRef> {
        instances(
            &mut self.instances,
            &self.program,
            &self.sites,
            &self.control,
        )?;
        let site = *self.sites.get(binding).ok_or_else(|| {
            super::contract_failure("compiled runtime-filter binding index drifted")
        })?;
        let instance = self
            .instances
            .as_mut()
            .and_then(|instances| instances.get_mut(binding))
            .ok_or_else(|| {
                super::contract_failure("compiled runtime-filter key instance is missing")
            })?;
        let batch = if self.controlled_host.is_some() {
            chunk_evaluation_batch(input, &self.control)
        } else {
            record_evaluation_batch(input.record_batch())
        };
        evaluate_rows(
            instance,
            site,
            &batch,
            novarocks_functions::Selection::all(input.len()),
            &self.control,
        )
    }
}

#[cfg(test)]
mod tests;
