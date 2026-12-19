// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

#![cfg_attr(
    test,
    expect(
        clippy::disallowed_methods,
        reason = "Unit tests exercise thread/task mechanics under their original test owners; the production library is linted separately; see ADR-0218."
    )
)]

//! Pure fragment preparation. Connector validation is a distinct intermediate
//! phase; its result is not a complete semantic validation or a LocalProgram.

mod aggregate;
mod array_projection;
mod assert_rows;
mod change_events;
mod typed_layout;

#[cfg(test)]
mod change_events_lowering_tests;
mod channels;
mod creation;
mod failure_projection;
pub use creation::FragmentCreationError;
mod exchange;
mod expressions;
mod generate_series;
mod join;
#[cfg(test)]
mod join_lowering_tests;
mod lowering;
mod original_requests;
mod project_metadata;
mod repeat;
mod runtime_filter;
mod scan;
mod table_function;
mod union;
mod union_flow;
mod unpivot;
mod window;
mod writer;
mod writer_statistics;

#[cfg(test)]
mod window_lowering_tests;

#[cfg(test)]
mod repeat_lowering_tests;

#[cfg(test)]
mod writer_lowering_tests;

#[cfg(test)]
mod unpivot_lowering_tests;

#[cfg(test)]
mod assert_rows_lowering_tests;

pub use lowering::{
    FragmentCompileError, LocalCompileOptions, compile_fragment, compile_fragment_with_creation,
    compile_fragment_with_creation_and_project_metadata_host,
    compile_fragment_with_project_metadata_host,
};
pub use project_metadata::{
    ProjectMetadataFailure, ProjectMetadataOutput, ProjectMetadataScope, ProjectOutputRequestFacts,
};

use std::{collections::BTreeMap, error::Error, fmt, sync::Arc};

use novarocks_connector_api::{
    ConnectorReadProgramRecipe, ConnectorWriteRecipe, PureConnectorProgramCatalog,
    PureConnectorProgramError,
};
use novarocks_physical_plan::{FragmentPackage, NodeId};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};

/// Exactly one structural package and its validated connector recipes. There is
/// no task, split inventory, driver, runtime binding or retained caller control.
/// Function/effect validation and lowering must still consume this same package.
pub struct ConnectorValidatedFragment {
    package: Arc<FragmentPackage>,
    reads: BTreeMap<NodeId, ConnectorReadProgramRecipe>,
    writes: BTreeMap<NodeId, ConnectorWriteRecipe>,
    layouts: BTreeMap<NodeId, novarocks_connector_api::ConnectorWriteLayoutRecipe>,
}
impl ConnectorValidatedFragment {
    pub fn package(&self) -> &Arc<FragmentPackage> {
        &self.package
    }
    pub fn reads(&self) -> &BTreeMap<NodeId, ConnectorReadProgramRecipe> {
        &self.reads
    }
    pub fn writes(&self) -> &BTreeMap<NodeId, ConnectorWriteRecipe> {
        &self.writes
    }
    /// Lowering moves each validated recipe into its one scan or writer owner
    /// instead of copying it beside the retained package.
    #[allow(clippy::type_complexity)]
    pub(crate) fn into_parts(
        self,
    ) -> (
        Arc<FragmentPackage>,
        BTreeMap<NodeId, ConnectorReadProgramRecipe>,
        BTreeMap<NodeId, ConnectorWriteRecipe>,
        BTreeMap<NodeId, novarocks_connector_api::ConnectorWriteLayoutRecipe>,
    ) {
        (self.package, self.reads, self.writes, self.layouts)
    }
}

/// Keeps the exact sparse physical node and the original error owner. A control
/// refusal is lifted without adding a second callback or replacing its cause.
#[derive(Debug)]
pub enum ConnectorPreparationError<E: Error + 'static> {
    Read {
        node: NodeId,
        error: PureConnectorProgramError<E>,
    },
    Write {
        node: NodeId,
        error: PureConnectorProgramError<E>,
    },
    Control(CompileControlError),
}
impl<E: Error + 'static> fmt::Display for ConnectorPreparationError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read { node, error } => {
                write!(f, "connector read at physical node {}: {error}", node.get())
            }
            Self::Write { node, error } => {
                write!(
                    f,
                    "connector write at physical node {}: {error}",
                    node.get()
                )
            }
            Self::Control(error) => fmt::Display::fmt(error, f),
        }
    }
}
impl<E: Error + 'static> Error for ConnectorPreparationError<E> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Read { error, .. } | Self::Write { error, .. } => Some(error),
            Self::Control(error) => Some(error),
        }
    }
}
impl<E: Error + 'static> From<CompileControlError> for ConnectorPreparationError<E> {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}

/// Compiles each exact scan/writer occurrence once through an installed pure
/// port. The structurally checked package establishes exact node coverage;
/// connector seals establish full public/private input consistency. Neither
/// proof authorizes function semantics or obtains execution capabilities.
pub fn validate_fragment_connectors<E: Error + 'static>(
    package: Arc<FragmentPackage>,
    catalog: &PureConnectorProgramCatalog<E>,
    control: &dyn PureCompileControl,
) -> Result<ConnectorValidatedFragment, ConnectorPreparationError<E>> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::ConnectorValidation)?;
    let result =
        (|| {
            let mut reads = BTreeMap::new();
            let mut writes = BTreeMap::new();
            let mut layouts = BTreeMap::new();
            for (&node, frozen) in package.scans() {
                work.flush()?;
                let recipe = catalog
                    .compile_read(frozen, work.control())
                    .map_err(|error| match error {
                        PureConnectorProgramError::Control(error) => {
                            ConnectorPreparationError::Control(error)
                        }
                        error => ConnectorPreparationError::Read { node, error },
                    })?;
                reads.insert(node, recipe);
                work.step()?;
            }
            for (&node, draft) in package.writes() {
                work.flush()?;
                let recipe = catalog
                    .compile_write(draft, work.control())
                    .map_err(|error| match error {
                        PureConnectorProgramError::Control(error) => {
                            ConnectorPreparationError::Control(error)
                        }
                        error => ConnectorPreparationError::Write { node, error },
                    })?;
                writes.insert(node, recipe);
                work.step()?;
            }
            for (&node, draft) in package.layouts() {
                work.flush()?;
                let recipe = catalog
                    .compile_write_layout(draft, work.control())
                    .map_err(|error| match error {
                        PureConnectorProgramError::Control(error) => {
                            ConnectorPreparationError::Control(error)
                        }
                        error => ConnectorPreparationError::Write { node, error },
                    })?;
                layouts.insert(node, recipe);
                work.step()?;
            }
            Ok(ConnectorValidatedFragment {
                package,
                reads,
                writes,
                layouts,
            })
        })();
    work.finish_result(result, ConnectorPreparationError::Control)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod lowering_tests;

#[cfg(test)]
mod channel_tests;

#[cfg(test)]
mod control_call_tests;

#[cfg(test)]
mod nary_lowering_tests;

#[cfg(test)]
mod unary_lowering_tests;

#[cfg(test)]
mod case_lowering_tests;

mod sort;
mod stream_sink;
mod system_relation;
mod topn;
mod values;

#[cfg(test)]
mod exchange_lowering_tests;

#[cfg(test)]
mod scan_lowering_tests;

#[cfg(test)]
mod runtime_filter_lowering_tests;

#[cfg(test)]
mod union_flow_tests;

#[cfg(test)]
mod union_lowering_tests;

#[cfg(test)]
mod table_function_lowering_tests;

#[cfg(test)]
mod test_constants;

#[cfg(test)]
mod test_units;

#[cfg(test)]
mod test_catalogue;
