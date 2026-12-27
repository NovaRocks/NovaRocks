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

//! Instance-local scan materialization.
//!
//! A compiled program addresses each Scan by its physical scan node instead:
//! the same node keys the Task's split queue, its range assignment and the
//! bound operation the compiled pipeline polls.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::exec::fragment::error::{
    FragmentBindingError, FragmentBindingErrorKind, FragmentBindingTarget,
};
use crate::exec::fragment::program::FragmentNodeId;
use crate::exec::node::scan::ScanSource;
use crate::exec::pipeline::binding::ScanBindings;
use crate::runtime::task::error::{
    LocalTaskLaunchError, LocalTaskLaunchErrorKind, LocalTaskLaunchStage,
};
use novarocks_local_program::{LocalProgram, ProgramNodeId, ProgramNodeKind};

/// The Task-owned scan sources of one compiled program: exactly one per
/// compiled Scan node. Each creates an independent operation at launch.
pub type CompiledScanSources = BTreeMap<ProgramNodeId, Arc<dyn ScanSource>>;

/// Every compiled Scan's physical scan node, keyed by its local node. The
/// program's scan addresses must name exactly its Scan nodes, once each.
pub fn compiled_scan_nodes(
    program: &LocalProgram,
) -> Result<BTreeMap<ProgramNodeId, FragmentNodeId>, FragmentBindingError> {
    let scans = program
        .graph()
        .nodes()
        .iter()
        .enumerate()
        .filter(|(_, node)| matches!(node.kind(), ProgramNodeKind::Scan { .. }))
        .map(|(index, _)| ProgramNodeId::new(index))
        .collect::<BTreeSet<_>>();
    if scans != program.scan_inputs().keys().copied().collect() {
        return Err(FragmentBindingError::new(
            FragmentBindingTarget::Program,
            FragmentBindingErrorKind::InvalidAssignment,
            "compiled scan addresses do not match the program's scans",
        ));
    }
    let mut nodes = BTreeMap::new();
    let mut seen = BTreeSet::new();
    for (id, input) in program.scan_inputs() {
        let scan_node = i32::try_from(input.scan_node).map_err(|_| {
            FragmentBindingError::new(
                FragmentBindingTarget::Program,
                FragmentBindingErrorKind::InvalidAssignment,
                format!("compiled scan node {} exceeds i32", input.scan_node),
            )
        })?;
        if !seen.insert(scan_node) {
            return Err(FragmentBindingError::new(
                FragmentBindingTarget::ScanNode(scan_node),
                FragmentBindingErrorKind::InvalidAssignment,
                "compiled scan node is addressed by more than one scan",
            ));
        }
        nodes.insert(*id, FragmentNodeId::new(scan_node));
    }
    Ok(nodes)
}

/// Match every Task-owned source with its compiled Scan.
pub(crate) fn validate_compiled_scan_sources(
    program: &LocalProgram,
    sources: &CompiledScanSources,
) -> Result<(), FragmentBindingError> {
    let nodes = compiled_scan_nodes(program)?;
    if let Some(id) = nodes.keys().find(|id| !sources.contains_key(id)) {
        return Err(FragmentBindingError::new(
            FragmentBindingTarget::ScanNode(nodes[id].get()),
            FragmentBindingErrorKind::MissingAssignment,
            "compiled scan has no Task scan source",
        ));
    }
    if let Some(id) = sources.keys().find(|id| !nodes.contains_key(id)) {
        return Err(FragmentBindingError::new(
            FragmentBindingTarget::Program,
            FragmentBindingErrorKind::ExtraAssignment,
            format!(
                "Task scan source targets local node {}, which is not a compiled scan",
                id.index()
            ),
        ));
    }
    Ok(())
}

pub(crate) fn materialize_compiled_scan_bindings(
    program: &LocalProgram,
    sources: &CompiledScanSources,
) -> Result<ScanBindings, LocalTaskLaunchError> {
    validate_compiled_scan_sources(program, sources).map_err(|error| {
        LocalTaskLaunchError::from_failure(
            LocalTaskLaunchStage::Materialize,
            LocalTaskLaunchErrorKind::Materialization,
            error.into(),
        )
    })?;
    let nodes = compiled_scan_nodes(program).map_err(|error| {
        LocalTaskLaunchError::from_failure(
            LocalTaskLaunchStage::Materialize,
            LocalTaskLaunchErrorKind::Materialization,
            error.into(),
        )
    })?;
    let mut bindings = ScanBindings::default();
    for (id, source) in sources {
        bind_scan(source, nodes[id].get(), &mut bindings)?;
    }
    Ok(bindings)
}

fn bind_scan(
    source: &std::sync::Arc<dyn crate::exec::node::scan::ScanSource>,
    node_id: i32,
    bindings: &mut ScanBindings,
) -> Result<(), LocalTaskLaunchError> {
    let op = source.bind().map_err(|error| {
        LocalTaskLaunchError::from_failure(
            LocalTaskLaunchStage::Materialize,
            LocalTaskLaunchErrorKind::Materialization,
            error,
        )
    })?;
    bindings.insert(node_id, op);
    Ok(())
}

#[cfg(any(test, novarocks_dev_controls))]
pub(crate) mod scripted;

#[cfg(test)]
#[path = "compiled_scan_fixture.rs"]
pub(crate) mod compiled_fixture;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::node::scan::{ScanOp, ScanStreamSource, UnusedScanStream};
    // Each bind creates an independent operation, while the pure compiled
    // program and the task-owned source can safely be shared by instances.
    struct CountingSource;
    struct CountingOp;
    impl ScanSource for CountingSource {
        fn bind(&self) -> crate::runtime::task::ExecutionResult<Arc<dyn ScanOp>> {
            Ok(Arc::new(CountingOp))
        }
    }
    impl ScanOp for CountingOp {
        fn stream_source(&self) -> Arc<dyn ScanStreamSource> {
            Arc::new(UnusedScanStream)
        }
        fn profile_name(&self) -> Option<String> {
            Some("CountingCompiledScan".into())
        }
    }

    #[test]
    fn shared_compiled_program_materializes_independent_ops_for_each_instance() {
        let program = compiled_fixture::scan_program(1, false);
        let scan = *program.scan_inputs().keys().next().unwrap();
        assert_eq!(program.scan_inputs().len(), 1);
        let nodes_before = program.graph().nodes().len();
        let sources = BTreeMap::from([(scan, Arc::new(CountingSource) as Arc<dyn ScanSource>)]);
        let bind = || {
            materialize_compiled_scan_bindings(&program, &sources)
                .unwrap()
                .get(compiled_fixture::SCAN_NODE)
                .unwrap()
        };
        let a = bind();
        let b = bind();
        let c = bind();
        for op in [&a, &b, &c] {
            assert_eq!(op.profile_name().as_deref(), Some("CountingCompiledScan"));
        }
        assert!(!Arc::ptr_eq(&a, &b));
        assert!(!Arc::ptr_eq(&a, &c));
        assert!(!Arc::ptr_eq(&b, &c));
        assert_eq!(program.graph().nodes().len(), nodes_before);
        assert_eq!(program.scan_inputs().len(), 1);
        assert_eq!(
            compiled_scan_nodes(&program).unwrap()[&scan].get(),
            compiled_fixture::SCAN_NODE
        );
    }
}
