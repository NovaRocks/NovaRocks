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
//! Connector reads and fragment inputs for plans authored by the SQL fixtures.
//! The caller owns catalogue installation, compilation and execution.

use arrow::datatypes::{DataType, Field, Schema};
use novarocks_connector_api::{
    ConnectorReadProgramCompiler, PureConnectorManifestEntry, PureConnectorProgramCatalog,
    PureConnectorProgramDefinition,
};
use novarocks_connector_types::*;
use novarocks_functions::*;
use novarocks_physical_plan::*;
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use novarocks_sql::compiler::SqlAuthoredPhysicalPlan;
use std::{collections::BTreeMap, sync::Arc, time::Duration};

/// Check the same cooperative work budget throughout extraction and compilation.
pub struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, n: u32) -> Result<(), CompileControlError> {
        assert!(n <= 256);
        Ok(())
    }
}

impl KernelEvaluationControl for Control {
    fn checkpoint(&self, n: u32) -> Result<(), KernelFailure> {
        assert!(n <= 256);
        Ok(())
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("numeric transaction never waits")
    }
}

struct Port;
impl ConnectorReadProgramCompiler for Port {
    type Error = ConnectorError;
    fn compile_private(
        &self,
        input: &FrozenConnectorRead,
        control: &dyn PureCompileControl,
    ) -> Result<ConnectorReadRelationRecipeDraft, PureConnectorCompileError<ConnectorError>> {
        control.checkpoint(CompilePhase::ConnectorValidation, 0)?;
        let recipe = input.scan().recipe();
        let result = ConnectorReadRelationRecipeDraft::try_new(
            recipe.binding().clone(),
            recipe.relation().clone(),
            recipe.columns().to_vec(),
        )
        .map_err(|error| {
            PureConnectorCompileError::Connector(ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                error.to_string(),
            ))
        });
        control.checkpoint(CompilePhase::ConnectorValidation, 0)?;
        result
    }
}

/// Reconstruct the private recipe for the fixture's Iceberg relation.
pub fn connectors() -> PureConnectorProgramCatalog<ConnectorError> {
    let id = ConnectorName::parse("iceberg").unwrap();
    PureConnectorProgramCatalog::try_new(
        &[PureConnectorManifestEntry::new(id.clone(), true, false)],
        vec![PureConnectorProgramDefinition::new(
            id,
            Some(Arc::new(Port)
                as Arc<
                    dyn ConnectorReadProgramCompiler<Error = ConnectorError>,
                >),
            None,
        )],
        &Control,
    )
    .unwrap()
}

pub fn fixture_package_admission() -> FragmentPackageAdmission {
    FragmentPackageAdmission {
        plan_limits: PlanLimits::FROZEN,
        source_retained_bytes: 64 << 20,
        property_projection_limits: PropertyProofProjectionLimits {
            max_request_bytes: 16 << 20,
            max_coexisting_bytes: 256 << 20,
            max_projection_work: 16 << 20,
        },
    }
}

fn extract(
    source: &SqlAuthoredPhysicalPlan,
    reads: BTreeMap<ConnectorReadOccurrenceId, FrozenConnectorRead>,
) -> BTreeMap<FragmentId, FragmentPackage> {
    let pruning = source
        .plan()
        .fragments()
        .keys()
        .map(|&id| {
            (
                id,
                FrozenFragmentPruning::try_new(id, Vec::new(), &Control).unwrap(),
            )
        })
        .collect();
    let admissions = source
        .plan()
        .fragments()
        .keys()
        .map(|&id| (id, fixture_package_admission()))
        .collect();
    extract_fragment_packages(
        source.plan(),
        &reads,
        &BTreeMap::new(),
        &pruning,
        &admissions,
        &Control,
    )
    .unwrap()
}

/// Preserve the original k column, its carrier and the explicit residual contract.
pub fn single_column_packages(
    source: &SqlAuthoredPhysicalPlan,
    admit_original_scan_residuals: bool,
    admit_extended_source_shape: bool,
) -> BTreeMap<FragmentId, FragmentPackage> {
    let reads = frozen_reads_with_explicit_source_shape(
        source,
        admit_original_scan_residuals,
        admit_extended_source_shape,
    );
    extract(source, reads)
}

pub fn frozen_reads_with_explicit_source_shape(
    source: &SqlAuthoredPhysicalPlan,
    admit_original_scan_residuals: bool,
    admit_extended_source_shape: bool,
) -> BTreeMap<ConnectorReadOccurrenceId, FrozenConnectorRead> {
    let mut reads = BTreeMap::new();
    for fragment in source.plan().fragments().values() {
        for node in fragment.nodes().values() {
            if let NodeKind::Scan {
                occurrence,
                relation,
                connector_outputs,
                residuals,
            } = &node.kind
            {
                if !admit_original_scan_residuals {
                    assert!(residuals.is_empty());
                }
                // Residual definitions remain in the original physical Scan.
                // This fixture supplies no connector predicate guarantees.
                assert!(relation.predicate_guarantees().is_empty());
                assert_eq!(
                    relation.provided_properties().distribution,
                    Distribution::Unconstrained
                );
                assert!(relation.provided_properties().ordering.is_empty());
                assert_eq!(relation.schema().len(), 1);
                assert_eq!(connector_outputs.len(), 1);
                assert_eq!(connector_outputs[0].0, relation.schema()[0].column);
                let field = &relation.schema()[0];
                if !admit_extended_source_shape {
                    assert!(!field.ty.nullable());
                }
                let carrier = match field.ty.data_type() {
                    DataType::Int8 => ConnectorValueType::TinyInt,
                    DataType::Int16 => ConnectorValueType::SmallInt,
                    DataType::Int32 => ConnectorValueType::Integer,
                    DataType::Int64 => ConnectorValueType::BigInt,
                    DataType::Float32 => ConnectorValueType::Real,
                    DataType::Float64 => ConnectorValueType::Double,
                    DataType::Utf8 if admit_extended_source_shape => connector_type_for_value_type(
                        &field.ty,
                    )
                    .expect("actual required Utf8 source has its exact connector projection"),
                    // Keep full precision/signed scale and logical class from
                    // the sole connector assignment projection author.
                    DataType::Decimal128(..) => connector_type_for_value_type(&field.ty).expect(
                        "actual Decimal128 source must have its exact connector projection",
                    ),
                    _ => panic!("closed nonnull test source has an unexpected carrier"),
                };
                let assignments = vec![StaticScanAssignment::new(Arc::from("k"), carrier)];
                let frozen = freeze_read(relation, assignments, Vec::new());
                assert!(reads.insert(*occurrence, frozen).is_none());
            }
        }
    }
    reads
}

fn frozen_reads_with_declared_fields(
    source: &SqlAuthoredPhysicalPlan,
    declared_fields: Option<&[Field]>,
) -> BTreeMap<ConnectorReadOccurrenceId, FrozenConnectorRead> {
    let mut reads = BTreeMap::new();
    for fragment in source.plan().fragments().values() {
        for node in fragment.nodes().values() {
            if let NodeKind::Scan {
                occurrence,
                relation,
                connector_outputs,
                residuals,
            } = &node.kind
            {
                // Local residuals stay in the original Scan, outside the
                // connector recipe used by this fixture.
                for residual in residuals {
                    let unit = fragment.unit(node.id).expect("original Scan unit exists");
                    let root = unit
                        .root(*residual)
                        .expect("original scan residual root exists");
                    let expression = unit
                        .definition(root.definition)
                        .expect("original scan residual definition exists");
                    assert_eq!(expression.ty.data_type().clone(), DataType::Boolean);
                }
                eprintln!(
                    "actual frozen read source fragment={:?} scan={:?} residuals={:?}",
                    fragment.id(),
                    node.id,
                    residuals
                );
                // The fixture offers exact coverage. Composite roots can only
                // prune, so the same occurrence must survive in the Scan.
                for guarantee in relation.predicate_guarantees() {
                    assert_eq!(
                        residuals.contains(&guarantee.predicate),
                        guarantee.kind == PredicateGuaranteeKind::PruningOnly,
                        "the engine rechecks exactly the pruning-only guarantees"
                    );
                }
                assert_eq!(relation.schema().len(), connector_outputs.len());
                if let Some(declared) = declared_fields {
                    assert_eq!(relation.schema().len(), declared.len());
                }
                let mut assignments = Vec::new();
                for (ordinal, field) in relation.schema().iter().enumerate() {
                    assert_eq!(connector_outputs[ordinal].0, field.column);
                    if let Some(declared) = declared_fields {
                        assert_eq!(
                            field.ty,
                            FunctionValueType::new(
                                declared[ordinal].data_type().clone(),
                                declared[ordinal].is_nullable(),
                            ),
                            "the frozen read preserves each independently declared source type"
                        );
                    } else {
                        assert!(field.ty.nullable(), "original k/v/s all nullable");
                    }
                    let carrier = connector_type_for_value_type(&field.ty)
                        .expect("sole original connector projection");
                    let name = format!("fixture_column_{ordinal}");
                    assignments.push(StaticScanAssignment::new(Arc::from(name.as_str()), carrier));
                }
                // Preserve the exact same-source ScanSource endpoint, rather than
                // inventing consumers from query text or Join probe endpoints.
                let mut dynamic_filters_by_id: BTreeMap<u32, Arc<str>> = BTreeMap::new();
                for filter in source.plan().runtime_filters().values() {
                    for consumer in &filter.consumers {
                        if consumer.endpoint.fragment != fragment.id()
                            || consumer.endpoint.node != node.id
                            || consumer.apply_point != RuntimeFilterApplyPoint::ScanSource
                        {
                            continue;
                        }
                        let [value] = consumer.endpoint.values.as_ref() else {
                            panic!("original ScanSource endpoint must name exactly one value");
                        };
                        let ordinal = connector_outputs
                            .iter()
                            .position(|(_, output)| output == value)
                            .expect("original ScanSource endpoint belongs to connector output");
                        let variable: Arc<str> = Arc::from(assignments[ordinal].variable());
                        if let Some(previous) =
                            dynamic_filters_by_id.insert(filter.id.get(), Arc::clone(&variable))
                        {
                            assert_eq!(previous, variable, "one filter has one scan variable");
                        }
                    }
                }
                let dynamic_filters = dynamic_filters_by_id
                    .into_iter()
                    .map(|(filter_id, variable)| StaticScanDynamicFilter::new(filter_id, variable))
                    .collect();
                let frozen = freeze_read(relation, assignments, dynamic_filters);
                assert!(reads.insert(*occurrence, frozen).is_none());
            }
        }
    }
    reads
}

fn freeze_read(
    relation: &Relation,
    assignments: Vec<StaticScanAssignment>,
    dynamic_filters: Vec<StaticScanDynamicFilter>,
) -> FrozenConnectorRead {
    let read = relation.read();
    let recipe = ConnectorReadRelationRecipeDraft::try_new(
        read.binding.clone(),
        read.relation.clone(),
        relation
            .schema()
            .iter()
            .map(|field| field.column.column_payload.clone())
            .collect(),
    )
    .unwrap();
    let scan = FrozenConnectorScan::try_new(
        recipe,
        assignments,
        TupleDomain::all(),
        TupleDomain::all(),
        None,
        dynamic_filters,
    )
    .unwrap();
    let facts = ConnectorReadStaticFacts::try_new(
        read.input_version.clone(),
        relation.selection_digest(),
        ConnectorReadProperties::try_new(ConnectorReadDistribution::Unconstrained, Vec::new())
            .unwrap(),
        ConnectorReadArtifactCoverage::NoArtifactInputs,
        Vec::new(),
    )
    .unwrap();
    // The original relation fields already own complete execution
    // declarations. Names remain fixture/connector source facts.
    let storage = novarocks_scalar_types::ValueTypeStorageLifetime::pure();
    let fields = relation
        .schema()
        .iter()
        .zip(scan.assignments())
        .map(|(field, assignment)| {
            Field::new(
                assignment.variable(),
                field.ty.data_type().clone(),
                field.ty.nullable(),
            )
        })
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(fields));
    let execution = ConnectorReadExecutionSchema::try_new(
        schema.clone(),
        relation
            .schema()
            .iter()
            .map(|field| field.ty.clone())
            .collect::<Vec<_>>()
            .into_boxed_slice(),
        storage.clone(),
    )
    .unwrap();
    let source_shape = ConnectorSourceSchemaShape::try_new(schema, storage.clone()).unwrap();
    let source_schema = ConnectorSourceSchemaFacts::try_new(
        source_shape,
        std::collections::HashMap::new(),
        Box::new([]),
        storage,
    )
    .unwrap();
    let public = ConnectorReadPublicFacts::try_new_typed_with_control(
        facts,
        None,
        &execution,
        &source_schema,
        &Control,
    )
    .unwrap();
    FrozenConnectorRead::try_new(scan, public).unwrap()
}

pub fn source_packages(
    source: &SqlAuthoredPhysicalPlan,
) -> BTreeMap<FragmentId, Arc<FragmentPackage>> {
    source_packages_with_reads(source, frozen_reads_with_declared_fields(source, None))
}

pub fn source_packages_with_declared_read_fields(
    source: &SqlAuthoredPhysicalPlan,
    declared_fields: &[Field],
) -> BTreeMap<FragmentId, Arc<FragmentPackage>> {
    let reads = frozen_reads_with_declared_fields(source, Some(declared_fields));
    source_packages_with_reads(source, reads)
}

fn source_packages_with_reads(
    source: &SqlAuthoredPhysicalPlan,
    reads: BTreeMap<ConnectorReadOccurrenceId, FrozenConnectorRead>,
) -> BTreeMap<FragmentId, Arc<FragmentPackage>> {
    extract(source, reads)
        .into_iter()
        .map(|(id, package)| (id, Arc::new(package)))
        .collect()
}
