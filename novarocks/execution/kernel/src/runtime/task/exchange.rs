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

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::exec::fragment::error::{
    FragmentBindingError, FragmentBindingErrorKind, FragmentBindingTarget,
};
use crate::exec::fragment::program::FragmentNodeId;
use crate::exec::pipeline::operator::{ConstructionFailure, InputConstructionFactory};
use crate::runtime::exchange::{ExchangeEndpointInput, ExchangeKey, ExchangeReceiveEndpoint};
use crate::runtime::execution_runtime::ExecutionRuntime;
use crate::runtime::query_memory::QueryMemoryBinding;
use crate::runtime::runtime_state::RuntimeErrorState;
use crate::runtime::task::instance::ExchangeInputAssignments;

#[cfg(test)]
pub(crate) fn test_receiver_creation_factory() -> Arc<dyn InputConstructionFactory> {
    let tracker =
        crate::runtime::layout_probe::LayoutProbe::new("compiled receiver schema fixture");
    tracker.reject_above(64 * 1024 * 1024);
    crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        tracker,
        Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
    )
    .unwrap()
}

fn refusal(
    target: FragmentBindingTarget,
    kind: FragmentBindingErrorKind,
    detail: impl Into<String>,
) -> ConstructionFailure {
    crate::runtime::task::ExecutionFailure::from(FragmentBindingError::new(target, kind, detail))
        .into()
}

/// Build the complete receive endpoint of every exchange input one compiled
/// Task has. A failure drops the endpoints built before it.
///
/// A compiled receiver is addressed by its edge's physical destination node,
/// the same id the sender routes to, so the frozen inbound roster must cover
/// exactly the program's receivers. Decoded wire columns bind to local columns
/// by position: compiled sender and receiver slot ids are allocated per
/// fragment and are never comparable.
pub(crate) fn build_compiled_exchange_endpoints(
    program: &novarocks_local_program::LocalProgram,
    task: Option<novarocks_execution_types::TaskIdentity>,
    assignments: &ExchangeInputAssignments,
    runtime: Option<&ExecutionRuntime>,
    creation: &Arc<dyn InputConstructionFactory>,
    control: Arc<RuntimeErrorState>,
    memory: Option<&QueryMemoryBinding>,
    #[cfg(novarocks_dev_controls)] observer: Option<
        &Arc<dyn crate::runtime::exchange::TestEventObserver>,
    >,
) -> Result<Vec<Arc<ExchangeReceiveEndpoint>>, ConstructionFailure> {
    let nodes = program.graph().nodes();
    let inbound = assignments.inbound();
    let mut receivers = BTreeSet::new();
    let mut endpoints = Vec::with_capacity(program.exchange_inputs().len());
    for (id, input) in program.exchange_inputs() {
        let node = nodes.get(id.index()).ok_or_else(|| {
            refusal(
                FragmentBindingTarget::Program,
                FragmentBindingErrorKind::MissingAssignment,
                format!(
                    "compiled exchange input names missing local node {}",
                    id.index()
                ),
            )
        })?;
        if !matches!(
            node.kind(),
            novarocks_local_program::ProgramNodeKind::ExchangeSource { .. }
        ) {
            return Err(refusal(
                FragmentBindingTarget::Program,
                FragmentBindingErrorKind::WrongAssignmentKind,
                format!(
                    "compiled exchange input at local node {} is not an exchange source",
                    id.index()
                ),
            ));
        }
        let receiver = i32::try_from(input.receiver_node).map_err(|_| {
            refusal(
                FragmentBindingTarget::Program,
                FragmentBindingErrorKind::InvalidAssignment,
                format!(
                    "compiled exchange receiver node {} exceeds i32",
                    input.receiver_node
                ),
            )
        })?;
        let target = FragmentBindingTarget::ExchangeNode(receiver);
        if !receivers.insert(receiver) {
            return Err(refusal(
                target,
                FragmentBindingErrorKind::InvalidAssignment,
                format!(
                    "compiled exchange receiver node {receiver} is addressed by more than one source"
                ),
            ));
        }
        if inbound.find(FragmentNodeId::new(receiver)).is_none() {
            return Err(refusal(
                target,
                FragmentBindingErrorKind::MissingAssignment,
                format!("missing exchange assignment for compiled receiver node {receiver}"),
            ));
        }
        let task = task.ok_or_else(|| {
            refusal(
                target,
                FragmentBindingErrorKind::MissingAssignment,
                "compiled exchange receiver requires a destination Task",
            )
        })?;
        let runtime = runtime.ok_or(ConstructionFailure::MissingOwner)?;
        let endpoint = runtime
            .exchange_registry()
            .factory()
            .create(ExchangeEndpointInput {
                key: ExchangeKey {
                    task,
                    node_id: receiver,
                },
                inbound: Arc::clone(inbound),
                order: input.order,
                wire_schema: creation.create_compiled_chunk_schema(&input.wire_layout)?,
                local_schema: creation.create_compiled_chunk_schema(
                    input
                        .routing_layout
                        .as_ref()
                        .unwrap_or(node.output_layout()),
                )?,
                creation_factory: Arc::clone(creation),
                control: Arc::clone(&control),
                memory: memory.cloned(),
                #[cfg(novarocks_dev_controls)]
                observer: observer.map(|observer| {
                    crate::runtime::exchange::ExchangeEndpointObserver {
                        observer: Arc::clone(observer),
                        origin: runtime.node_memory().observation_origin(),
                    }
                }),
            })
            .map_err(|failure| failure.into_execution())?;
        endpoints.push(endpoint);
    }
    if let Some(extra) = inbound
        .nodes()
        .iter()
        .map(|node| node.node_id().get())
        .find(|node| !receivers.contains(node))
    {
        return Err(refusal(
            FragmentBindingTarget::ExchangeNode(extra),
            FragmentBindingErrorKind::ExtraAssignment,
            format!("exchange assignment for node {extra} has no compiled exchange source"),
        ));
    }
    Ok(endpoints)
}
