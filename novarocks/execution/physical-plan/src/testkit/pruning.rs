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

//! Build the same scan witness and package for checked and internal pruning paths.

use crate::testkit::unit_fixture::DefinitionFixture;
use crate::*;
use arrow_schema::DataType;
use novarocks_connector_types::{
    CatalogHandle, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorInstanceDescriptor, ConnectorInstanceId, ConnectorProviderId,
    ConnectorReadBinding, ConnectorReadRelationKind, ConnectorReadRelationPayload,
    ConnectorReadRelationRecipeDraft, ConnectorValue, ConnectorValueType, Domain,
    FrozenConnectorRead, FrozenConnectorScan, ScanColumnId, StaticScanAssignment, TupleDomain,
};
use novarocks_expression_types::{ExprKind, RootOrdinal, RootScope};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, EvaluationDemand, ExpressionEffectContext,
    PureCompileControl, SemanticParameters,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

#[derive(Default)]
pub struct Control {
    pub failure: Option<CompileControlError>,
    pub positive_only: bool,
    pub work: Mutex<Vec<u32>>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Validate);
        assert!(units <= novarocks_scalar_types::MAX_UNOBSERVED_COMPILE_WORK);
        self.work.lock().unwrap().push(units);
        if (!self.positive_only || units > 0)
            && let Some(failure) = self.failure.clone()
        {
            Err(failure)
        } else {
            Ok(())
        }
    }
}
pub fn properties() -> PhysicalProperties {
    PhysicalProperties {
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}
pub fn ty(data_type: DataType) -> ValueType {
    ValueType::new(data_type, false)
}
pub fn encoded(
    binding: &ConnectorReadBinding,
    category: ConnectorCodecCategory,
    byte: u8,
) -> ConnectorEncodedPayload {
    ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            binding.descriptor().provider_id.clone(),
            binding.catalog_handle().clone(),
            category,
        ),
        vec![byte].into(),
    )
}
pub fn append_scan(
    builder: &mut FragmentBuilder,
    residual: bool,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> (NodeId, ValueId) {
    let instance = ConnectorInstanceId::parse("pruning-fixture").unwrap();
    let binding = ConnectorReadBinding::new(
        ConnectorInstanceDescriptor {
            provider_id: ConnectorProviderId::parse("iceberg").unwrap(),
            instance_id: instance.clone(),
        },
        CatalogHandle::new(instance, CatalogVersion::from_bytes([3; 32])),
    );
    let node = builder.reserve_node_id().unwrap();
    let column = ProviderColumnReference {
        column_payload: encoded(&binding, ConnectorCodecCategory::ReadColumn, 3),
    };
    let value = builder
        .add_value(
            ty(DataType::Int64),
            ValueOrigin::ProviderField {
                scan_node: node,
                field: column.clone(),
            },
        )
        .unwrap();
    let predicate = residual.then(|| {
        let definition = predicate(builder, node, value, fixture_constants);
        builder.root_definition(
            node,
            definition,
            EvaluationDemand::TruthOnly,
            RootScope::Port(0),
        )
    });
    let relation = Relation::Data(DataRelation {
        read: ProviderReadReference {
            binding: binding.clone(),
            input_version: ExactInputVersion::try_new(vec![9]).unwrap(),
            relation: ConnectorReadRelationPayload::new(
                ConnectorReadRelationKind::Table,
                encoded(&binding, ConnectorCodecCategory::ReadTable, 1),
                encoded(&binding, ConnectorCodecCategory::ReadView, 2),
            ),
        },

        selection_digest: [8; 32],
        schema: Box::from([RelationField {
            column: column.clone(),
            ty: ty(DataType::Int64),
        }]),
        predicate_guarantees: predicate
            .into_iter()
            .map(|predicate| PredicateGuarantee {
                predicate,
                kind: PredicateGuaranteeKind::PruningOnly,
            })
            .collect(),
        provided_properties: properties(),
    });
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: properties(),
            output: OutputPort {
                node,
                columns: Box::from([value]),
            },
            kind: NodeKind::Scan {
                occurrence: ProviderReadOccurrenceId::new(17),
                relation: Box::new(relation),
                provider_outputs: Box::from([(column, value)]),
                residuals: predicate.into_iter().collect(),
            },
        })
        .unwrap();
    (node, value)
}
pub fn predicate(
    builder: &mut FragmentBuilder,
    node: NodeId,
    value: ValueId,
    _fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> ExprId {
    let left = builder
        .define(node, ty(DataType::Int64), ExprKind::input(value))
        .unwrap();
    builder
        .define(
            node,
            ty(DataType::Boolean),
            ExprKind::IsNull {
                expr: left,
                negated: true,
            },
        )
        .unwrap()
}
pub fn append_filter(
    builder: &mut FragmentBuilder,
    child: NodeId,
    value: ValueId,
    count: usize,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> NodeId {
    let node = builder.reserve_node_id().unwrap();
    let predicates = (0..count)
        .map(|_| {
            let definition = predicate(builder, node, value, fixture_constants);
            builder.root_definition(
                node,
                definition,
                EvaluationDemand::TruthOnly,
                RootScope::Port(0),
            )
        })
        .collect();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([child]),
            required_inputs: Box::from([properties()]),
            output_properties: properties(),
            output: OutputPort {
                node,
                columns: Box::from([value]),
            },
            kind: NodeKind::Filter { predicates },
        })
        .unwrap();
    node
}
pub fn public_read(
    fragment: &Fragment,
    scan_id: NodeId,
    scan: FrozenConnectorScan,
) -> Result<FrozenConnectorRead, novarocks_connector_types::ConnectorError> {
    use novarocks_connector_types::*;
    let NodeKind::Scan {
        relation,
        provider_outputs,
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
        _ => unreachable!("fixture uses no provider partitioned guarantee"),
    };
    let ordering = properties
        .ordering
        .iter()
        .map(|key| {
            ConnectorReadOrderingKey::new(
                ScanColumnId::new(
                    provider_outputs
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
    let public = ConnectorReadPublicFacts::try_new(
        facts,
        kind,
        schema,
        relation
            .schema()
            .iter()
            .map(|field| field.ty.logical_type())
            .collect(),
    )?;
    FrozenConnectorRead::try_new(scan, public)
}

pub fn package(
    builder: FragmentBuilder,
    root: NodeId,
    scan: NodeId,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> FragmentPackage {
    let fragment = builder
        .finish_fixture_definition(
            root,
            FragmentSink::Noop,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    // There are no relational calls in these fixtures. Publish the real
    // fragment table; scalar/intrinsic occurrences live in each sealed unit.
    let fragment = fragment
        .with_calls_observed(Vec::new(), &Control::default())
        .unwrap();
    let NodeKind::Scan { relation, .. } = &fragment.nodes()[&scan].kind else {
        unreachable!()
    };
    let recipe = ConnectorReadRelationRecipeDraft::try_new(
        relation.read().binding.clone(),
        relation.read().relation.clone(),
        relation
            .schema()
            .iter()
            .map(|field| field.column.column_payload.clone())
            .collect(),
    )
    .unwrap();
    let domain = TupleDomain::with_column_domains(BTreeMap::from([(
        ScanColumnId::new(0),
        Domain::single_value(ConnectorValue::BigInt(1)).unwrap(),
    )]))
    .unwrap();
    let frozen = FrozenConnectorScan::try_new(
        recipe,
        vec![StaticScanAssignment::new(
            Arc::from("v0"),
            ConnectorValueType::BigInt,
        )],
        domain.clone(),
        domain,
        None,
        vec![],
    )
    .unwrap();
    let read = public_read(&fragment, scan, frozen).unwrap();
    let version = PlanVersionId::try_new([7; 16]).unwrap();
    // Derive cuts from a fully checked real plan, never bypass package checks.
    let mut plan = PlanBuilder::new(version);
    plan.add_fragment(fragment.clone()).unwrap();
    let plan = crate::testkit::constant_fixture::publish_plan(plan, fixture_constants).unwrap();
    let mut cuts = derive_fragment_cuts(&plan).unwrap();
    let pruning =
        FrozenFragmentPruning::try_new(fragment.id(), Vec::new(), &Control::default()).unwrap();
    FragmentPackage::try_new(
        FragmentPackageInput {
            constants: fixture_constants.for_fragment(&fragment),

            version,
            cuts: cuts.remove(&fragment.id()).unwrap(),
            fragment,
            pruning,
            result: None,
            parameters: SemanticParameters::default(),
            scans: BTreeMap::from([(scan, read)]),
            writes: BTreeMap::new(),
            annotations: Box::default(),
            layouts: Default::default(),
        },
        package_admission(),
        &Control::default(),
    )
    .unwrap()
}
pub fn source_claim(
    package: &FragmentPackage,
    site: PredicateSourceSite,
    path: &[u32],
) -> (PredicateResponsibilityRef, ExpressionEffectContext) {
    let source = PredicateConjunctSource::try_new(
        package.fragment(),
        site,
        path.to_vec(),
        &Control::default(),
    )
    .unwrap();
    (source.responsibility().anchor(), source.context())
}
pub fn fixture(
    residual: bool,
    count: usize,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> (FragmentPackage, PruningDomainWitness) {
    let mut builder = FragmentBuilder::new(FragmentId::new(930));
    let (scan, value) = append_scan(&mut builder, residual, fixture_constants);
    let node = if residual {
        scan
    } else {
        append_filter(&mut builder, scan, value, count, fixture_constants)
    };
    let package = package(builder, node, scan, fixture_constants);
    let witness = PruningDomainWitness {
        target: PruningDomainSite {
            fragment: package.fragment().id(),
            scan,
            occurrence: ProviderReadOccurrenceId::new(17),
            field: PruningDomainField::Enforced,
        },
        sources: (0..if residual { 1 } else { count })
            .map(|ordinal| {
                let site = PredicateSourceSite {
                    node,
                    root: RootOrdinal::new(ordinal as u32),
                };
                let (responsibility, context) = source_claim(&package, site, &[]);
                PruningSourceWitness {
                    responsibility,
                    context,
                    conjunct_path: Box::default(),
                    input_path: if residual {
                        Box::default()
                    } else {
                        Box::from([PruningInputEdge {
                            consumer: node,
                            input_ordinal: 0,
                            producer: scan,
                        }])
                    },
                    columns: Box::from([PruningColumnTrace {
                        column: ScanColumnId::new(0),
                        values: vec![value; if residual { 1 } else { 2 }].into_boxed_slice(),
                    }]),
                }
            })
            .collect(),
    };
    (package, witness)
}

pub fn pruning_table(
    package: &FragmentPackage,
    witnesses: Vec<PruningDomainWitness>,
) -> FrozenFragmentPruning {
    FrozenFragmentPruning::try_new(package.fragment().id(), witnesses, &Control::default()).unwrap()
}

// Explicit small-fixture source invoice and independent property projection
// ceilings. These are test inputs, not a production default or MEM grant.
pub fn package_admission() -> crate::FragmentPackageAdmission {
    crate::FragmentPackageAdmission {
        plan_limits: crate::PlanLimits::FROZEN,
        source_retained_bytes: 64 * 1024 * 1024,
        property_projection_limits: crate::PropertyProofProjectionLimits {
            max_request_bytes: 16 * 1024 * 1024,
            max_coexisting_bytes: 256 * 1024 * 1024,
            max_projection_work: 16 * 1024 * 1024,
        },
    }
}
