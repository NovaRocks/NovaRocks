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

use std::collections::BTreeMap;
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
use novarocks_local_program::{LocalProgram, ProgramNodeId};

/// The Task-owned scan sources of one compiled program: exactly one per
/// compiled Scan node. Each creates an independent operation at launch.
pub type CompiledScanSources = BTreeMap<ProgramNodeId, Arc<dyn ScanSource>>;

/// Every compiled Scan's physical scan node, keyed by its local node. The
/// immutable program already addresses exactly its Scan nodes, once each; only
/// the runtime representation of each address is decided here.
pub fn compiled_scan_nodes(
    program: &LocalProgram,
) -> Result<BTreeMap<ProgramNodeId, FragmentNodeId>, FragmentBindingError> {
    program
        .scan_inputs()
        .iter()
        .map(|(id, input)| {
            let scan_node = i32::try_from(input.scan_node).map_err(|_| {
                FragmentBindingError::new(
                    FragmentBindingTarget::Program,
                    FragmentBindingErrorKind::InvalidAssignment,
                    format!("compiled scan node {} exceeds i32", input.scan_node),
                )
            })?;
            Ok((*id, FragmentNodeId::new(scan_node)))
        })
        .collect()
}

/// One Task's sources matched with exactly its program's compiled Scans, each
/// kept with the physical scan node its bound operation is keyed by.
pub(crate) struct MatchedScanSources(Vec<(FragmentNodeId, Arc<dyn ScanSource>)>);

impl MatchedScanSources {
    /// Match every Task-owned source with its compiled Scan.
    pub(crate) fn try_new(
        program: &LocalProgram,
        mut sources: CompiledScanSources,
    ) -> Result<Self, FragmentBindingError> {
        let nodes = compiled_scan_nodes(program)?;
        let mut matched = Vec::with_capacity(nodes.len());
        for (id, node) in nodes {
            let source = sources.remove(&id).ok_or_else(|| {
                FragmentBindingError::new(
                    FragmentBindingTarget::ScanNode(node.get()),
                    FragmentBindingErrorKind::MissingAssignment,
                    "compiled scan has no Task scan source",
                )
            })?;
            matched.push((node, source));
        }
        if let Some(id) = sources.keys().next() {
            return Err(FragmentBindingError::new(
                FragmentBindingTarget::Program,
                FragmentBindingErrorKind::ExtraAssignment,
                format!(
                    "Task scan source targets local node {}, which is not a compiled scan",
                    id.index()
                ),
            ));
        }
        Ok(Self(matched))
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    /// Create this instance's independent operation for every matched scan.
    pub(crate) fn materialize(&self) -> Result<ScanBindings, LocalTaskLaunchError> {
        let mut bindings = ScanBindings::default();
        for (node, source) in &self.0 {
            bind_scan(source, node.get(), &mut bindings)?;
        }
        Ok(bindings)
    }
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
        let matched = MatchedScanSources::try_new(&program, sources).unwrap();
        let bind = || {
            matched
                .materialize()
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
