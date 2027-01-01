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

//! Supply frozen inputs and compare package facts and exact constant backing identities.

use crate::testkit::plan::{dop, singleton, ty, version};
use crate::*;
use arrow_schema::DataType;
use novarocks_connector_types::{
    ConnectorReadRelationRecipeDraft, ConnectorValueType, FrozenConnectorRead, FrozenConnectorScan,
    StaticScanAssignment, StaticScanDynamicFilter, TupleDomain,
};
use novarocks_expression_types::{BoundFunction, ExprKind};
use novarocks_scalar_types::{
    ArgumentControl, CallEffects, CallProofScope, CompileControlError, CompilePhase, ControlShape,
    EvaluationDemand, FunctionInstanceState, FunctionNullBehavior, ObservableEffects,
    PureCompileControl, SemanticParameterKey, SemanticParameterRef, SemanticParameters,
};
use std::collections::BTreeMap;
use std::sync::Arc;

pub struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

// The selected test.parameter.zero fixture reads its exact frozen timezone
// reference and returns its bounded byte length as a non-NULL Int64. These
// are explicit fixture-owner
// facts, not effects inferred from a general function's legacy four fields.
fn parameter_fixture_effects(reference: SemanticParameterRef) -> CallEffects {
    assert_eq!(reference.expected_key, SemanticParameterKey::TimeZone);
    CallEffects {
        value_stability: FunctionVolatility::Stable,
        own_row_error: FunctionIntrinsicRowError::NoRowError,
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: FunctionNullBehavior::CalledOnNull,
        argument_control: ArgumentControl::Eager,
        instance_state: FunctionInstanceState::None,
        observable_effects: ObservableEffects::NONE,
        environment: Box::from([reference]),
        proof_scope: CallProofScope::Unconditional,
    }
}

// Each test fragment explicitly declares no derived-domain witnesses.
// This fixture table does not classify or authorize its connector predicates.

pub fn package_input(
    fragment: Fragment,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> FragmentPackageInput {
    let parameters = SemanticParameters::default();
    FragmentPackageInput {
        constants: fixture_constants.for_fragment(&fragment),

        version: version(),
        fragment,
        cuts: FragmentCuts::default(),
        result: None,
        parameters,
        scans: BTreeMap::new(),
        writes: BTreeMap::new(),
        layouts: Default::default(),
    }
}

pub fn frozen_scan(fragment: &Fragment) -> FrozenConnectorRead {
    frozen_key_scan(fragment, fragment.root(), &[])
}

/// The read of one scan whose columns are all 64-bit integers. Every filter
/// constrains the column at its ordinal.
pub fn frozen_key_scan(
    fragment: &Fragment,
    scan: NodeId,
    filters: &[(RuntimeFilterId, usize)],
) -> FrozenConnectorRead {
    let NodeKind::Scan { relation, .. } = &fragment.nodes()[&scan].kind else {
        unreachable!()
    };
    let read = relation.read();
    let draft = ConnectorReadRelationRecipeDraft::try_new(
        read.binding.clone(),
        read.relation.clone(),
        relation
            .schema()
            .iter()
            .map(|field| field.column.column_payload.clone())
            .collect(),
    )
    .unwrap();
    let variable = |ordinal: usize| Arc::<str>::from(format!("v{ordinal}"));
    let frozen = FrozenConnectorScan::try_new(
        draft,
        (0..relation.schema().len())
            .map(|ordinal| StaticScanAssignment::new(variable(ordinal), ConnectorValueType::BigInt))
            .collect(),
        TupleDomain::all(),
        TupleDomain::all(),
        None,
        filters
            .iter()
            .map(|(filter, ordinal)| StaticScanDynamicFilter::new(filter.get(), variable(*ordinal)))
            .collect(),
    )
    .unwrap();
    public_read(fragment, scan, frozen).unwrap()
}

pub fn public_read(
    fragment: &Fragment,
    scan_id: NodeId,
    scan: FrozenConnectorScan,
) -> Result<FrozenConnectorRead, novarocks_connector_types::ConnectorError> {
    use novarocks_connector_types::*;
    let NodeKind::Scan {
        relation,
        connector_outputs,
        ..
    } = &fragment.nodes()[&scan_id].kind
    else {
        unreachable!()
    };
    let properties = relation.provided_properties();
    let distribution = match properties.distribution {
        Distribution::Unconstrained => ConnectorReadDistribution::Unconstrained,
        Distribution::Singleton => ConnectorReadDistribution::Singleton,
        Distribution::RoundRobin => ConnectorReadDistribution::RoundRobin,
        _ => unreachable!("fixture uses no connector partitioned guarantee"),
    };
    let ordering = properties
        .ordering
        .iter()
        .map(|key| {
            ConnectorReadOrderingKey::new(
                ScanColumnId::new(
                    connector_outputs
                        .iter()
                        .position(|(_, value)| *value == key.value)
                        .unwrap(),
                ),
                match key.direction {
                    SortDirection::Ascending => ConnectorReadSortDirection::Ascending,
                    SortDirection::Descending => ConnectorReadSortDirection::Descending,
                },
                match key.null_ordering {
                    NullOrdering::First => ConnectorReadNullOrdering::First,
                    NullOrdering::Last => ConnectorReadNullOrdering::Last,
                },
            )
        })
        .collect::<Vec<_>>();
    let (kind, coverage) = match relation.as_ref() {
        Relation::Data(_) => (None, vec![]),
        Relation::Metadata(metadata) => (
            Some(ConnectorReadMetadataKind::try_new(metadata.kind.as_str())?),
            metadata.coverage_evidence.to_vec(),
        ),
    };
    let facts = ConnectorReadStaticFacts::try_new(
        relation.read().input_version.clone(),
        relation.selection_digest(),
        ConnectorReadProperties::try_new(distribution, ordering)?,
        ConnectorReadArtifactCoverage::NoArtifactInputs,
        coverage,
    )?;
    let schema = arrow_schema::Schema::new(
        relation
            .schema()
            .iter()
            .enumerate()
            .map(|(ordinal, field)| {
                arrow_schema::Field::new(
                    format!("v{ordinal}"),
                    field.ty.data_type().clone(),
                    field.ty.nullable(),
                )
            })
            .collect::<Vec<_>>(),
    );
    let schema = std::sync::Arc::new(schema);
    let storage = novarocks_scalar_types::ValueTypeStorageLifetime::pure();
    let execution = ConnectorReadExecutionSchema::try_new(
        schema.clone(),
        relation
            .schema()
            .iter()
            .map(|field| field.ty.clone())
            .collect(),
        storage.clone(),
    )?;
    let source = ConnectorSourceSchemaFacts::try_new(
        ConnectorSourceSchemaShape::try_new(schema, storage.clone())?,
        Default::default(),
        Box::default(),
        storage.clone(),
    )?;
    let public = ConnectorReadPublicFacts::try_new_typed(facts, kind, execution, source, storage)?;
    FrozenConnectorRead::try_new(scan, public)
}

// Compare every owned fact and each original checked backing identity.
// Equal addresses alone do not establish equality across different pools.
pub fn assert_no_constant_package_equal(left: &FragmentPackage, right: &FragmentPackage) {
    assert_eq!(
        left.constants().entries().keys().collect::<Vec<_>>(),
        right.constants().entries().keys().collect::<Vec<_>>()
    );
    for (id, pool) in left.constants().entries() {
        let other = &right.constants().entries()[id];
        assert_eq!(pool.backing_identity(), other.backing_identity());
        assert_eq!(pool.value_type(), other.value_type());
    }
    assert_eq!(left.version(), right.version());
    assert_eq!(left.fragment(), right.fragment());
    assert_eq!(left.calls(), right.calls());
    assert_eq!(left.cuts(), right.cuts());
    assert_eq!(left.result(), right.result());
    assert_eq!(left.parameters(), right.parameters());
    assert_eq!(left.scans(), right.scans());
    assert_eq!(left.writes(), right.writes());
}

pub fn parameter_fragment(reference: novarocks_scalar_types::SemanticParameterRef) -> Fragment {
    parameter_occurrences_fragment(reference, 1)
}

// This fixed fixture owns exactly test.parameter.zero. It is not a function dispatcher.
#[derive(Clone, Copy)]
pub struct ParameterClaimSpec {
    pub reference: SemanticParameterRef,
    pub decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy,
}

pub fn parameter_occurrences_fragment(
    reference: SemanticParameterRef,
    occurrences: u32,
) -> Fragment {
    let claims = vec![
        ParameterClaimSpec {
            reference,
            decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        };
        occurrences as usize
    ];
    parameter_fragment_with_claims(reference, &claims, true)
}

pub fn parameter_fragment_with_claims(
    definition_reference: SemanticParameterRef,
    claims: &[ParameterClaimSpec],
    keep_legacy_metadata: bool,
) -> Fragment {
    use novarocks_expression_types::{DefinitionControl, ExpressionCallClaim, RootScope};
    use novarocks_scalar_types::CompileCheckpoints;
    assert!(!claims.is_empty());
    let mut builder = FragmentBuilder::new(FragmentId::new(81));
    let node = builder.reserve_node_id().unwrap();
    let value_type = ty(DataType::Int64, false);
    let legacy_metadata =
        keep_legacy_metadata.then(|| novarocks_expression_types::LegacyBindingMetadata {
            volatility: FunctionVolatility::Stable,
            argument_evaluation: FunctionArgumentEvaluation::Eager,
            failure_behavior: FunctionFailureBehavior::Propagate,
            intrinsic_row_error: FunctionIntrinsicRowError::NoRowError,
            semantic_parameters: Box::from([definition_reference]),
        });
    let definition = builder
        .unit(node)
        .unwrap()
        .add(
            None,
            value_type.clone(),
            ExprKind::FunctionCall {
                function: BoundFunction {
                    function_id: FunctionId::try_new("test.parameter").unwrap(),
                    overload: FunctionOverloadId::try_new("test.parameter.zero").unwrap(),
                    kind: FunctionKind::Scalar,
                    argument_types: novarocks_scalar_types::FunctionArgumentTypes::from_pure_boxed(
                        Box::default(),
                    ),
                    result_type: value_type.clone(),
                    legacy_metadata,
                },
                args: Box::default(),
            },
        )
        .unwrap();
    builder
        .unit(node)
        .unwrap()
        .definition_control(
            definition,
            DefinitionControl {
                shape: ControlShape::Eager,
            },
        )
        .unwrap();
    // The original zero-argument request remains authored before sealing.
    // Keep its original source policy independently of the statement policy.
    builder
        .unit(node)
        .unwrap()
        .request(
            definition,
            novarocks_expression_types::PhysicalCallRequest {
                json_path: None,
                arguments: Box::default(),
                logical_argument_count: 0,
                expected_result_type: None,
            },
        )
        .unwrap();
    let mut roots = Vec::new();
    let mut outputs = Vec::new();
    for (ordinal, _) in claims.iter().enumerate() {
        roots.push(
            builder
                .unit(node)
                .unwrap()
                .root(definition, EvaluationDemand::Value, RootScope::AllPorts)
                .unwrap(),
        );
        outputs.push(
            builder
                .add_value(
                    value_type.clone(),
                    ValueOrigin::NodeOutput {
                        node,
                        output_ordinal: u32::try_from(ordinal).unwrap(),
                    },
                )
                .unwrap(),
        );
    }
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: singleton(),
            output: OutputPort {
                node,
                columns: outputs.into_boxed_slice(),
            },
            kind: NodeKind::Values {
                rows: Box::from([roots.into_boxed_slice()]),
            },
        })
        .unwrap();
    let ports = builder.node_ports(node).unwrap();
    let draft = builder.take_unit_builder(node).unwrap();
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
    let sealed = draft.seal(ports, &mut work).unwrap();
    assert_eq!(sealed.root_use_ids().len(), claims.len());
    let authored = sealed
        .root_use_ids()
        .iter()
        .zip(claims)
        .map(|(&id, spec)| {
            let invocation = &sealed.uses()[&id];
            assert_eq!(invocation.definition, definition);
            assert!(invocation.arguments.is_empty());
            (
                id,
                ExpressionCallClaim {
                    context: invocation.context,
                    effects: parameter_fixture_effects(spec.reference),
                    decimal_overflow_policy: spec.decimal_overflow_policy,
                },
            )
        })
        .collect();
    let unit = sealed.finish(authored, &mut work).unwrap();
    work.finish().unwrap();
    builder.install_unit(node, Arc::new(unit)).unwrap();
    builder
        .finish_definition(
            node,
            FragmentSink::Noop,
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap()
}

pub fn parameter_unit(fragment: &Fragment) -> &novarocks_expression_types::BoundExprSet {
    fragment.nodes()[&fragment.root()]
        .expressions
        .as_deref()
        .unwrap()
}

// For valid claim/type changes, retain the actual previous unit as source custody.
// UnitParts revalidation remains mandatory; this helper cannot publish a malformed unit.
struct FixtureUnitSource {
    _source: Arc<novarocks_expression_types::BoundExprSet>,
}
impl novarocks_scalar_types::ValueTypeStorageHold for FixtureUnitSource {}

pub fn candidate_fixture_unit(
    fragment: &Fragment,
    node: NodeId,
    change: impl FnOnce(&mut novarocks_expression_types::UnitParts),
) -> Result<novarocks_expression_types::BoundExprSet, novarocks_expression_types::UnitError> {
    use novarocks_expression_types::{BoundExprSet, UnitParts};
    use novarocks_scalar_types::{CompileCheckpoints, ValueTypeStorageLifetime};
    let source = fragment.nodes()[&node]
        .expressions
        .as_ref()
        .unwrap()
        .clone();
    let mut parts = UnitParts::new(
        source.ports().to_vec().into_boxed_slice(),
        source.definitions().to_vec().into_boxed_slice(),
        source.roots().to_vec().into_boxed_slice(),
        source.root_use_ids().to_vec().into_boxed_slice(),
        source.control_flow().clone(),
        source.claims().clone(),
        source.requests().clone(),
    )
    .with_storage_lifetime(ValueTypeStorageLifetime::held(Arc::new(
        FixtureUnitSource { _source: source },
    )))?;
    change(&mut parts);
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate)?;
    let unit = BoundExprSet::try_from_parts_in(parts, &mut work)?;
    work.finish()?;
    Ok(unit)
}

/// Explicit source size and projection limits for small package test inputs.
pub fn package_admission() -> crate::FragmentPackageAdmission {
    crate::FragmentPackageAdmission {
        source_retained_bytes: 64 * 1024 * 1024,
        property_projection_limits: crate::PropertyProofProjectionLimits {
            max_request_bytes: 16 * 1024 * 1024,
            max_coexisting_bytes: 256 * 1024 * 1024,
            max_projection_work: 16 * 1024 * 1024,
        },
    }
}

pub fn package_admissions(
    plan: &crate::PhysicalPlan,
) -> std::collections::BTreeMap<crate::FragmentId, crate::FragmentPackageAdmission> {
    plan.fragments()
        .keys()
        .map(|id| (*id, package_admission()))
        .collect()
}

/// Extract the plan's own parameter bindings.
pub fn extract(
    plan: &PhysicalPlan,
    scans: &BTreeMap<ConnectorReadOccurrenceId, FrozenConnectorRead>,
) -> Result<BTreeMap<FragmentId, FragmentPackage>, FragmentPackageExtractionError> {
    validate_plan(plan).unwrap();
    extract_fragment_packages(
        plan,
        scans,
        &BTreeMap::new(),
        &package_admissions(plan),
        &Control,
    )
}
