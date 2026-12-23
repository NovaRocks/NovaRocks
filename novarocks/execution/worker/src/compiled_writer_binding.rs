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

//! Task binding of a compiled program's connector writers and finishes.
//!
//! A compiled TableWriter carries its writer as one connector-validated
//! recipe: the exact write binding, the connector's handle payload and the
//! input shape the connector signed. This binder turns each recipe into the
//! Task's write capability. It reads no generated DTO: the handle is decoded
//! from the recipe's own payload by the installed write execution of exactly
//! the recipe's binding, and the decoded handle must name that same binding.
//! Each finish gets the Task's canonical carrier validator. Commit authority
//! never reaches a backend: it stays with the coordinator's write session.
//!
//! The writer ordinal is pinned to 0: the compiler admits exactly one writer
//! per fragment, so no consumer can distinguish another ordinal. Operator
//! diagnostics and failpoints are keyed by the compiled display identity, the
//! writer's local node index.

use novarocks_execution::runtime::task::ExecutionFailure;

use std::fmt;
use std::sync::Arc;

use novarocks_cluster_types::UniqueId;
use novarocks_connector_api::ConnectorWriteRecipe;
use novarocks_connector_api::connector::write_stack::ConnectorPreparedWriter;
use novarocks_connector_types::WriteTargetOrdinal;
use novarocks_execution::exec::node::table_finish::TableFinishRuntimeBinding;
use novarocks_execution::exec::node::table_writer::{
    TableWriterPhysicalContextTemplate, TableWriterRuntimeBinding,
};
use novarocks_execution::runtime::query_options::QueryOptions;
use novarocks_execution::runtime::task::CompiledWriterBindings;
use novarocks_local_program::{LocalProgram, ProgramNodeId, ProgramNodeKind};
use novarocks_resource_api::stop::StopToken;
use novarocks_worker::ConnectorScanRuntime;
use novarocks_worker::connector_write_runtime::ObservedConnectorWriteExecution;

#[cfg(novarocks_dev_controls)]
use crate::connector_write_data_plane::QueryScopedTableWriteAggregateFaultHook;
use crate::connector_write_data_plane::{
    BackendConnectorWriteObservationPort, RoleBoundCommitFragmentEncoder,
    RootCommitFragmentCarrierValidator,
};

/// The Task facts every compiled writer and finish of one task binds with.
pub(crate) struct CompiledWriteTaskFacts<'a> {
    #[cfg(novarocks_dev_controls)]
    pub(crate) test_controls: Option<Arc<crate::test_controls::RpcTestControls>>,
    #[cfg(novarocks_dev_controls)]
    pub(crate) observation_controls:
        Option<Arc<crate::test_observation_controls::WorkerObservationControls>>,
    pub(crate) worker_process_id: novarocks_cluster_types::WorkerProcessId,
    pub(crate) runtime: &'a ConnectorScanRuntime,
    pub(crate) task_key: UniqueId,
    pub(crate) query_options: &'a QueryOptions,
    pub(crate) identity: &'a novarocks_connector_types::OperationIdentity,
    pub(crate) stop: StopToken,
    pub(crate) physical_written_bytes: novarocks_connector_api::connector::ConnectorIoBytes,
}

/// Why a compiled writer or finish could not be bound to its Task.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompiledWriterBindingError {
    node: Option<usize>,
    source: ExecutionFailure,
}
impl CompiledWriterBindingError {
    fn at_failure(node: ProgramNodeId, source: ExecutionFailure) -> Self {
        Self {
            node: Some(node.index()),
            source,
        }
    }
    fn at_domain<E>(node: ProgramNodeId, source: E) -> Self
    where
        E: std::error::Error
            + novarocks_execution_types::failure::FailureProjection
            + Send
            + Sync
            + 'static,
    {
        Self::at_failure(node, ExecutionFailure::from_domain(source))
    }
    fn program_failure(source: ExecutionFailure) -> Self {
        Self { node: None, source }
    }
    pub const fn node(&self) -> Option<usize> {
        self.node
    }
    pub fn detail(&self) -> &str {
        self.source.detail()
    }
}
impl fmt::Display for CompiledWriterBindingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.node {
            Some(node) => write!(f, "compiled writer at local node {node}: {}", self.source),
            None => self.source.fmt(f),
        }
    }
}
impl std::error::Error for CompiledWriterBindingError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}
impl novarocks_execution_types::failure::FailureProjection for CompiledWriterBindingError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        self.source.failure_fact()
    }
}

#[derive(Debug)]
enum WriterBindingContractFailure {
    MissingRecipe,
    SummaryBinding(&'static str),
    PositionShardBinding(&'static str),
    LayoutBinding(&'static str),
    DisplayRange {
        index: usize,
        source: std::num::TryFromIntError,
    },
    WrongBinding,
    Observation(novarocks_execution_types::failure::BoundedDetail),
}
impl fmt::Display for WriterBindingContractFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingRecipe => f.write_str("the writer carries no connector write recipe"),
            Self::SummaryBinding(detail) => write!(f, "compiled summary binding refused: {detail}"),
            Self::PositionShardBinding(detail) => {
                write!(f, "compiled position shard binding refused: {detail}")
            }
            Self::LayoutBinding(detail) => {
                write!(f, "compiled write layout binding refused: {detail}")
            }
            Self::DisplayRange { index, .. } => {
                write!(f, "local node index {index} exceeds the display identity")
            }
            Self::WrongBinding => {
                f.write_str("the decoded writer handle does not name the recipe's write binding")
            }
            Self::Observation(detail) => write!(f, "compiled writer observation refused: {detail}"),
        }
    }
}
impl std::error::Error for WriterBindingContractFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::DisplayRange { source, .. } => Some(source),
            _ => None,
        }
    }
}
impl novarocks_execution_types::failure::FailureProjection for WriterBindingContractFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        let (class, code) = match self {
            Self::MissingRecipe => (FailureClass::Invariant, 9720),
            Self::SummaryBinding(_) | Self::PositionShardBinding(_) => {
                (FailureClass::Invariant, 9724)
            }
            Self::LayoutBinding(_) => (FailureClass::Invariant, 9725),
            Self::DisplayRange { .. } => (FailureClass::Invariant, 9721),
            Self::WrongBinding => (FailureClass::Invariant, 9722),
            Self::Observation(_) => (FailureClass::Unexpected, 9723),
        };
        FailureFact::new(
            class,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}

/// Bind every compiled TableWriter and TableFinish of `program` to the Task.
/// Every refusal precedes registration; nothing is opened here.
pub(crate) fn bind_compiled_writers(
    program: &LocalProgram,
    task: &CompiledWriteTaskFacts<'_>,
    topology: &novarocks_execution_types::descriptor::ExchangeTopology,
) -> Result<CompiledWriterBindings, CompiledWriterBindingError> {
    use novarocks_local_program::ProgramOutputRole;
    for inbound in topology.inbound() {
        if inbound.position_shard_source_dops().is_some()
            && !program.exchange_inputs().values().any(|input| {
                i32::try_from(input.receiver_node).ok() == Some(inbound.node_id().get())
                    && matches!(input.role, ProgramOutputRole::PositionShards { .. })
            })
        {
            return Err(CompiledWriterBindingError::at_domain(
                program.graph().root(),
                WriterBindingContractFailure::PositionShardBinding(
                    "frozen driver widths were attached to another exchange role",
                ),
            ));
        }
    }
    let mut bindings = CompiledWriterBindings::default();
    let mut cache = TaskWriterPreparations::default();
    for (index, node) in program.graph().nodes().iter().enumerate() {
        let id = ProgramNodeId::new(index);
        match node.kind() {
            ProgramNodeKind::WriteLayoutKey {
                input,
                key_inputs,
                recipe,
                ..
            } => {
                let input = program.graph().nodes()[input.index()].output_layout();
                let invalid = |detail| {
                    CompiledWriterBindingError::at_domain(
                        id,
                        WriterBindingContractFailure::LayoutBinding(detail),
                    )
                };
                let ordinals = key_inputs
                    .iter()
                    .map(|slot| {
                        input
                            .slots()
                            .iter()
                            .position(|candidate| candidate == slot)
                            .ok_or_else(|| invalid("partition input slot is absent"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let schema = input
                    .schema()
                    .project(&ordinals)
                    .map_err(|_| invalid("partition input schema cannot be projected"))?;
                let binding = task
                    .runtime
                    .catalog_write_execution(recipe.draft().binding().catalog_handle())
                    .map_err(|source| CompiledWriterBindingError::at_domain(id, source))?;
                let execution = binding
                    .write_layout()
                    .ok_or_else(|| invalid("catalog has no write layout capability"))?;
                let evaluator = execution
                    .open(recipe, &schema)
                    .map_err(|source| CompiledWriterBindingError::at_domain(id, source))?;
                bindings
                    .bind_write_layout(id, evaluator)
                    .map_err(|source| CompiledWriterBindingError::at_failure(id, source))?;
            }
            ProgramNodeKind::TableWriter { input, target, .. } => {
                let recipe = program.write_recipes().get(&id).ok_or_else(|| {
                    CompiledWriterBindingError::at_domain(
                        id,
                        WriterBindingContractFailure::MissingRecipe,
                    )
                })?;
                let mut writer = bind_compiled_writer(id, *target, recipe, task, &mut cache)?;
                if let Some(receiver) = program.exchange_inputs().get(input)
                    && let novarocks_local_program::ProgramOutputRole::PositionShards {
                        group, ..
                    } = receiver.role
                {
                    let invalid = |detail| {
                        CompiledWriterBindingError::at_domain(
                            id,
                            WriterBindingContractFailure::PositionShardBinding(detail),
                        )
                    };
                    let node = i32::try_from(receiver.receiver_node).map_err(|_| {
                        invalid("position shard receiver exceeds the identity range")
                    })?;
                    let inbound = topology
                        .inbound_node(novarocks_execution_types::descriptor::FragmentNodeId::new(
                            node,
                        ))
                        .ok_or_else(|| {
                            invalid("position shard receiver has no admitted inbound capability")
                        })?;
                    if inbound.delivery()
                        != novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain
                        || inbound.sources().iter().any(|source| {
                            source.task().query_execution_id() != task.runtime.execution_id()
                        })
                    {
                        return Err(invalid(
                            "position shard source set has another attempt or delivery law",
                        ));
                    }
                    let dops = inbound.position_shard_source_dops().ok_or_else(|| {
                        invalid("position shard sources have no frozen driver widths")
                    })?;
                    let sources = inbound
                        .sources()
                        .iter()
                        .copied()
                        .map(|source| (source, dops[source.sender_ordinal() as usize]))
                        .collect();
                    writer = writer.with_position_shard_sources(group, node, sources);
                }
                bindings
                    .bind_writer(id, writer)
                    .map_err(|source| CompiledWriterBindingError::at_failure(id, source))?;
            }
            ProgramNodeKind::TableFinish {
                inputs,
                input_roles,
                ..
            } => {
                let mut finish = bind_compiled_finish(id, task)?;
                for (kind, ordinal) in input_roles.summaries.iter() {
                    let invalid = |detail| {
                        CompiledWriterBindingError::at_domain(
                            id,
                            WriterBindingContractFailure::SummaryBinding(detail),
                        )
                    };
                    let receiver = inputs
                        .get(*ordinal as usize)
                        .and_then(|input| program.exchange_inputs().get(input))
                        .ok_or_else(|| invalid("the logical role has no compiled receiver"))?;
                    if receiver.role != novarocks_local_program::ProgramOutputRole::Summary(kind)
                        || receiver.delivery
                            != novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain
                    {
                        return Err(invalid(
                            "the compiled input is not a strict logical summary",
                        ));
                    }
                    let receiver_node = i32::try_from(receiver.receiver_node)
                        .map_err(|_| invalid("summary receiver node exceeds the identity range"))?;
                    let inbound = topology
                        .inbound_node(novarocks_execution_types::descriptor::FragmentNodeId::new(
                            receiver_node,
                        ))
                        .ok_or_else(|| {
                            invalid("the summary receiver has no frozen inbound capability")
                        })?;
                    if inbound.delivery() != receiver.delivery
                        || inbound.sources().iter().any(|source| {
                            source.task().query_execution_id() != task.runtime.execution_id()
                        })
                    {
                        return Err(invalid(
                            "the summary source set has another attempt or delivery law",
                        ));
                    }
                    finish = finish
                        .with_summary(kind, receiver_node, Arc::from(inbound.sources()))
                        .map_err(|source| CompiledWriterBindingError::at_failure(id, source))?;
                }
                bindings
                    .bind_finish(id, finish)
                    .map_err(|source| CompiledWriterBindingError::at_failure(id, source))?;
            }
            _ => {}
        }
    }
    // The program's own law, checked again before the Task registers
    // anything: exactly one capability per writer-family node.
    bindings
        .validate(program)
        .map_err(CompiledWriterBindingError::program_failure)?;
    Ok(bindings)
}

fn display_id(id: ProgramNodeId) -> Result<i32, CompiledWriterBindingError> {
    i32::try_from(id.index()).map_err(|source| {
        CompiledWriterBindingError::at_domain(
            id,
            WriterBindingContractFailure::DisplayRange {
                index: id.index(),
                source,
            },
        )
    })
}

/// Only borrowed during binding. The program keeps every payload definition
/// alive, so equal bytes from independent definitions never alias. Input
/// equality includes branch, ordered tokens, exact Fields and both type views.
#[derive(Default)]
struct TaskWriterPreparations<'a> {
    by_target: std::collections::HashMap<
        WriteTargetOrdinal,
        Vec<(&'a ConnectorWriteRecipe, ConnectorPreparedWriter)>,
    >,
}
impl<'a> TaskWriterPreparations<'a> {
    fn prepare(
        &mut self,
        target: WriteTargetOrdinal,
        recipe: &'a ConnectorWriteRecipe,
        build: impl FnOnce() -> Result<ConnectorPreparedWriter, CompiledWriterBindingError>,
    ) -> Result<ConnectorPreparedWriter, CompiledWriterBindingError> {
        let entries = self.by_target.entry(target).or_default();
        let draft = recipe.draft();
        for (source, prepared) in entries.iter() {
            let other = source.draft();
            if Arc::ptr_eq(other.payload(), draft.payload())
                && other.binding() == draft.binding()
                && other.input() == draft.input()
            {
                return Ok(prepared.clone());
            }
        }
        let prepared = build()?;
        entries.push((recipe, prepared.clone()));
        Ok(prepared)
    }
}

/// Bind one compiled writer's recipe as the Task's write capability.
fn bind_compiled_writer<'a>(
    id: ProgramNodeId,
    target: WriteTargetOrdinal,
    recipe: &'a ConnectorWriteRecipe,
    task: &CompiledWriteTaskFacts<'_>,
    cache: &mut TaskWriterPreparations<'a>,
) -> Result<TableWriterRuntimeBinding, CompiledWriterBindingError> {
    let draft = recipe.draft();
    let node_id = display_id(id)?;

    let binding = task
        .runtime
        .catalog_write_execution(draft.binding().catalog_handle())
        .map_err(|source| CompiledWriterBindingError::at_domain(id, source))?;
    let prepared = cache.prepare(target, recipe, || {
        let handle = binding
            .handle_decoder()
            .decode_writer_handle_payload(draft.payload())
            .map_err(|source| CompiledWriterBindingError::at_domain(id, source))?;
        if handle.binding() != draft.binding() {
            return Err(CompiledWriterBindingError::at_domain(
                id,
                WriterBindingContractFailure::WrongBinding,
            ));
        }

        let fields = draft
            .input()
            .fields_iter()
            .map(|field| field.field().clone())
            .collect::<Vec<_>>();
        let schema = Arc::new(arrow::datatypes::Schema::new(fields));
        binding
            .execution()
            .prepare_writer(handle, target, &schema)
            .map_err(|source| CompiledWriterBindingError::at_domain(id, source))
    })?;

    // The query and attempt are the identity this Task was admitted under,
    // never a plan fact: a replacement attempt never inherits a predecessor's
    // writer context.
    let execution_id = task.runtime.execution_id();
    let physical_template = TableWriterPhysicalContextTemplate::new(
        uuid_bytes(
            execution_id.query_id().high(),
            execution_id.query_id().low(),
        ),
        execution_id.attempt_id().get(),
        uuid_bytes(task.task_key.high(), task.task_key.low()),
        0,
    );
    let request_context = task
        .query_options
        .connector_request_context(task.stop.clone(), task.identity.clone())
        .map(|context| context.with_storage_resolver(task.runtime.storage_resolver()))
        .map_err(|source| CompiledWriterBindingError::at_domain(id, source))?;
    let execution = ObservedConnectorWriteExecution::new(
        binding.execution(),
        execution_id,
        node_id,
        Arc::new({
            let observer = BackendConnectorWriteObservationPort::new(task.worker_process_id);
            #[cfg(novarocks_dev_controls)]
            let observer = if let Some(controls) = task.test_controls.as_ref() {
                observer.with_test_controls(Arc::clone(controls))
            } else {
                observer
            };
            observer
        }),
        #[cfg(novarocks_dev_controls)]
        task.observation_controls
            .as_ref()
            .map(|controls| {
                controls.observation_for(
                    novarocks_observation_markers::ObservationAction::WriterMarker.as_str(),
                    execution_id,
                )
            })
            .transpose()
            .map_err(|detail| {
                CompiledWriterBindingError::at_domain(
                    id,
                    WriterBindingContractFailure::Observation(
                        novarocks_execution_types::failure::BoundedDetail::truncating(&detail),
                    ),
                )
            })?
            .flatten(),
    );
    #[cfg(novarocks_dev_controls)]
    let execution = {
        use novarocks_connector_types::ConnectorWriteInputShape;
        let role = match draft.input() {
            ConnectorWriteInputShape::PositionDelete { .. } => "v2_position_delete",
            ConnectorWriteInputShape::DeletionVector { .. } if draft.input().field_count() == 9 => {
                "v3_materialize"
            }
            ConnectorWriteInputShape::DeletionVector { .. } => "rewrite_position_deletes",
            ConnectorWriteInputShape::EqualityDelete { .. } => "equality_delete",
            _ => "data",
        };
        execution.with_writer_role(role)
    };
    let fragment_encoder =
        RoleBoundCommitFragmentEncoder::new(binding.fragment_encoder(), execution_id, node_id);
    #[cfg(novarocks_dev_controls)]
    let fragment_encoder = if let Some(controls) = task.test_controls.as_ref() {
        fragment_encoder.with_test_controls(Arc::clone(controls))
    } else {
        fragment_encoder
    };
    let fragment_encoder = Arc::new(fragment_encoder);
    let writer = TableWriterRuntimeBinding::try_new(
        prepared,
        Arc::new(execution),
        physical_template,
        request_context,
        fragment_encoder,
    )
    .map_err(|source| CompiledWriterBindingError::at_domain(id, source))?
    .with_physical_written_bytes(task.physical_written_bytes.clone());
    #[cfg(novarocks_dev_controls)]
    let writer = if let Some(controls) = task.test_controls.as_ref() {
        writer.with_aggregate_guard(Arc::new(QueryScopedTableWriteAggregateFaultHook::new(
            execution_id,
            node_id,
            Arc::clone(controls),
        )))
    } else {
        writer
    };
    Ok(writer)
}

/// Bind one compiled finish to the Task's canonical carrier validator.
pub(crate) fn bind_compiled_finish(
    id: ProgramNodeId,
    task: &CompiledWriteTaskFacts<'_>,
) -> Result<TableFinishRuntimeBinding, CompiledWriterBindingError> {
    let execution_id = task.runtime.execution_id();
    let node_id = display_id(id)?;
    let validator = RootCommitFragmentCarrierValidator::new(execution_id, node_id);
    #[cfg(novarocks_dev_controls)]
    let validator = if let Some(controls) = task.test_controls.as_ref() {
        validator.with_test_controls(Arc::clone(controls))
    } else {
        validator
    };
    let finish = TableFinishRuntimeBinding::new(Arc::new(validator));
    #[cfg(novarocks_dev_controls)]
    let finish = if let Some(controls) = task.test_controls.as_ref() {
        finish.with_aggregate_guard(Arc::new(QueryScopedTableWriteAggregateFaultHook::new(
            execution_id,
            node_id,
            Arc::clone(controls),
        )))
    } else {
        finish
    };
    Ok(finish)
}

/// The 16-byte form of an RPC `(high, low)` identity, in the same big-endian
/// halves its UUID rendering uses.
const fn uuid_bytes(high: i64, low: i64) -> [u8; 16] {
    let high = high.to_be_bytes();
    let low = low.to_be_bytes();
    [
        high[0], high[1], high[2], high[3], high[4], high[5], high[6], high[7], low[0], low[1],
        low[2], low[3], low[4], low[5], low[6], low[7],
    ]
}

#[cfg(test)]
pub(crate) mod tests;
