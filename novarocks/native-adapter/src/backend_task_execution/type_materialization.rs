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

//! Decode the original BE type namespaces under the preparation Work.

use super::preparation_memory_control::WorkerPreparationMemoryControl;
use novarocks_execution::runtime::preparation_memory::{
    PreparationMemoryRefusal, SynchronousPreparationFailure, materialize_preparation,
};
use novarocks_plan_codec::{
    host_projection_v2::ProjectionFailure,
    physical_type_v2::{
        DecodedTypeTable, PackageTypeMaterializationScope, PackageTypeProjectionFacts,
        TypeCodecError,
    },
};
use novarocks_worker::PreparationControlLoan;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TypeMaterializationRefusal {
    Interrupted(novarocks_execution::runtime::task::ExecutionFailure),
}
impl std::fmt::Display for TypeMaterializationRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Interrupted(stop) => write!(f, "type materialization interrupted: {stop}"),
        }
    }
}
impl std::error::Error for TypeMaterializationRefusal {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Interrupted(cause) => Some(cause),
        }
    }
}
impl novarocks_execution_contract::failure::FailureProjection for TypeMaterializationRefusal {
    fn failure_fact(&self) -> novarocks_execution_contract::failure::FailureFact {
        match self {
            Self::Interrupted(source) => source.failure_fact(),
        }
    }
}

/// Fixed receipt of one completed namespace; moved, never cloned after failure.
#[derive(Debug, Default)]
pub struct TypeMaterializationNamespaceReceipt {
    pub facts: Option<PackageTypeProjectionFacts>,
}

/// Fixed local facts from the original package type projection.
#[derive(Debug, Default)]
pub struct TypeMaterializationJournal {
    pub current_namespace:
        Option<novarocks_plan_codec::physical_type_v2::TypeMaterializationNamespace>,
    pub completed_execution: Option<TypeMaterializationNamespaceReceipt>,
    pub facts: Option<PackageTypeProjectionFacts>,
}

impl TypeMaterializationJournal {
    fn begin_namespace(
        &mut self,
        namespace: novarocks_plan_codec::physical_type_v2::TypeMaterializationNamespace,
    ) {
        use novarocks_plan_codec::physical_type_v2::TypeMaterializationNamespace;
        if self.current_namespace == Some(TypeMaterializationNamespace::ExecutionPhysical)
            && namespace == TypeMaterializationNamespace::Source
        {
            self.completed_execution = Some(TypeMaterializationNamespaceReceipt {
                facts: self.facts.take(),
            });
        }
        self.current_namespace = Some(namespace);
    }
}

/// A synchronous borrowed capability, never retained in a package or wire DTO.
pub struct TypeMaterializationHost<'a> {
    preparation: &'a PreparationControlLoan<'a>,
    journal: &'a mut TypeMaterializationJournal,
}
impl<'a> TypeMaterializationHost<'a> {
    pub fn new(
        preparation: &'a PreparationControlLoan<'a>,
        journal: &'a mut TypeMaterializationJournal,
    ) -> Self {
        Self {
            preparation,
            journal,
        }
    }
}
impl PackageTypeMaterializationScope for TypeMaterializationHost<'_> {
    type HostError = TypeMaterializationRefusal;
    fn materialize<C, B>(
        &mut self,
        facts: &PackageTypeProjectionFacts,
        body: B,
    ) -> Result<DecodedTypeTable, ProjectionFailure<C, Self::HostError>>
    where
        C: From<TypeCodecError>,
        B: FnOnce() -> Result<DecodedTypeTable, C>,
    {
        self.journal.facts = Some(*facts);
        let control = WorkerPreparationMemoryControl {
            preparation: self.preparation,
        };
        materialize_preparation(&control, body).map_err(original_failure)
    }
    fn materialize_namespace<C, B>(
        &mut self,
        namespace: novarocks_plan_codec::physical_type_v2::TypeMaterializationNamespace,
        facts: &PackageTypeProjectionFacts,
        body: B,
    ) -> Result<DecodedTypeTable, ProjectionFailure<C, Self::HostError>>
    where
        C: From<TypeCodecError>,
        B: FnOnce() -> Result<DecodedTypeTable, C>,
    {
        self.journal.begin_namespace(namespace);
        PackageTypeMaterializationScope::materialize(self, facts, body)
    }
}

fn original_failure<C>(
    failure: SynchronousPreparationFailure<C>,
) -> ProjectionFailure<C, TypeMaterializationRefusal> {
    match failure {
        SynchronousPreparationFailure::Body(error) => ProjectionFailure::Codec(error),
        SynchronousPreparationFailure::Host(error) => ProjectionFailure::Host(match error {
            PreparationMemoryRefusal::Interrupted(stop) => {
                TypeMaterializationRefusal::Interrupted(stop)
            }
        }),
    }
}

/// Thin test entry through the SAME production type host and original decoder.
/// The caller supplies explicit source/limits/control and owns ordinary footer.
#[cfg(any(test, novarocks_dev_controls))]
pub fn materialize_package_types_for_test(
    package: &novarocks_proto::physical_package_v2::FragmentPackage,
    source_retained_bytes: usize,
    limits: novarocks_plan_codec::physical_type_v2::PackageTypeProjectionLimits,
    control: &dyn novarocks_type_contract::PureCompileControl,
    preparation: &PreparationControlLoan<'_>,
    journal: &mut TypeMaterializationJournal,
) -> Result<DecodedTypeTable, ProjectionFailure<TypeCodecError, TypeMaterializationRefusal>> {
    let mut work = novarocks_type_contract::CompileCheckpoints::try_new(
        control,
        novarocks_type_contract::CompilePhase::Decode,
    )?;
    let mut host = TypeMaterializationHost::new(preparation, journal);
    let result =
        novarocks_plan_codec::physical_type_v2::decode_package_type_table_with_host_observed(
            package,
            source_retained_bytes,
            limits,
            &mut |_| Ok(()),
            &mut work,
            &mut host,
        );
    if matches!(
        &result,
        Err(ProjectionFailure::Host(_) | ProjectionFailure::Codec(TypeCodecError::Control(_)))
    ) {
        return result;
    }
    work.finish()?;
    result
}
