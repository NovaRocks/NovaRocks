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

//! Connector-neutral contract tests for the join between physical scans and
//! their frozen encodings. The fixture authors a complete read through existing
//! public constructors; each refusal changes only the fact under examination.

use novarocks_query::preparation::physical_encoding::completed_plan_scan_facts;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use novarocks_connector_api::connector::read_stack::adapter::{
    ReadRuntimeAdapter, TypedConnectorReadRuntime,
};
use novarocks_connector_api::connector::read_stack::{
    Assignment, ColumnHandle, ConnectorReadConstraint, ConnectorReadPublicSchema, ConnectorSplit,
};
use novarocks_connector_types::ConnectorValueType;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorName, ConnectorReadArtifactCoverage, ConnectorReadBinding,
    ConnectorReadDistribution, ConnectorReadExecutionSchema, ConnectorReadInputVersion,
    ConnectorReadProperties, ConnectorReadRelationKind, ConnectorReadRelationPayload,
    ConnectorReadStaticFacts, ConnectorSourceSchemaFacts, ConnectorSourceSchemaShape, TupleDomain,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_coordination::RuntimeSplitPlacement;
use novarocks_physical_plan::{
    ConnectorColumnReference, ConnectorReadOccurrenceId, ConnectorReadReference, DataRelation,
    Distribution, FragmentBuilder, FragmentId, FragmentSink, NodeKind, PhysicalPlan,
    PhysicalProperties, PipelineDopDomain, PlanBuilder, PlanVersionId, Relation, RelationField,
    RowMultiplicity, StagePlacementPolicy, ValueOrigin, ValueType,
};
use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
use novarocks_sql::compiler::SqlCompileControl;

use novarocks_plan_codec::physical_package_v2::PackageFreezeError;
use novarocks_query::preparation::package_reads::FrozenReadEncoding;
use novarocks_query::preparation::package_reads::author_frozen_reads;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct FixtureColumn(u8);
impl ColumnHandle for FixtureColumn {}

#[derive(Debug)]
struct FixtureSplit;
impl ConnectorSplit for FixtureSplit {
    fn retained_size_in_bytes(&self) -> u64 {
        0
    }
}

struct FixtureRuntime {
    binding: novarocks_connector_types::ConnectorReadBinding,
}

impl TypedConnectorReadRuntime for FixtureRuntime {
    type Table = ();
    type Execution = ();
    type Column = FixtureColumn;
    type Transaction = ();
    type Split = FixtureSplit;

    fn binding(&self) -> &novarocks_connector_types::ConnectorReadBinding {
        &self.binding
    }

    fn transaction(&self) -> Self::Transaction {}
}

fn encoded(
    binding: &ConnectorReadBinding,
    category: ConnectorCodecCategory,
    byte: u8,
) -> ConnectorEncodedPayload {
    ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            binding.connector_name().clone(),
            binding.catalog_handle().clone(),
            category,
        ),
        vec![byte].into(),
    )
}

pub(crate) fn runtime_filter_test_column()
-> novarocks_connector_api::connector::read_stack::ConnectorReadColumnHandle {
    fixture().1.values().next().unwrap().assignments[0]
        .column()
        .clone()
}

fn fixture() -> (
    PhysicalPlan,
    BTreeMap<ConnectorReadOccurrenceId, FrozenReadEncoding>,
) {
    fixture_columns(&[("c", 3)])
}

fn fixture_columns(
    projected: &[(&str, u8)],
) -> (
    PhysicalPlan,
    BTreeMap<ConnectorReadOccurrenceId, FrozenReadEncoding>,
) {
    let selected_catalog_name = CatalogName::parse("fixture_catalog").unwrap();
    let adapter = ReadRuntimeAdapter::new(Arc::new(FixtureRuntime {
        binding: novarocks_connector_types::ConnectorReadBinding::new(
            CatalogHandle::new(selected_catalog_name, CatalogVersion::from_bytes([5; 32])),
            ConnectorName::parse("fixture_connector").unwrap(),
        ),
    }));
    let binding = adapter.binding();
    let columns: Vec<_> = projected
        .iter()
        .map(|&(_, id)| ConnectorColumnReference {
            column_payload: encoded(binding, ConnectorCodecCategory::ReadColumn, id),
        })
        .collect();
    let input_version = ConnectorReadInputVersion::try_new(vec![9]).unwrap();
    let relation = Relation::Data(DataRelation {
        read: ConnectorReadReference {
            binding: binding.clone(),
            input_version: input_version.clone(),
            relation: ConnectorReadRelationPayload::new(
                ConnectorReadRelationKind::Table,
                encoded(binding, ConnectorCodecCategory::ReadTable, 1),
                encoded(binding, ConnectorCodecCategory::ReadView, 2),
            ),
        },
        selection_digest: [8; 32],
        schema: columns
            .iter()
            .map(|column| RelationField {
                column: column.clone(),
                ty: ValueType::new(DataType::Int32, true),
            })
            .collect(),
        provided_properties: PhysicalProperties {
            local: novarocks_physical_plan::LocalLayout::Unknown,
            distribution: Distribution::Unconstrained,
            row_multiplicity: RowMultiplicity::SingleCopy,
            ordering: Box::default(),
        },
    });
    let occurrence = ConnectorReadOccurrenceId::new(1);
    let mut fragment = FragmentBuilder::new(FragmentId::new(1));
    let scan = fragment.reserve_node_id().unwrap();
    let values: Vec<_> = columns
        .iter()
        .map(|column| {
            fragment
                .add_value(
                    ValueType::new(DataType::Int32, true),
                    ValueOrigin::ConnectorField {
                        scan_node: scan,
                        field: column.clone(),
                    },
                )
                .unwrap()
        })
        .collect();
    fragment
        .add_scan(
            scan,
            NodeKind::Scan {
                occurrence,
                relation: Box::new(relation),
                connector_outputs: columns
                    .iter()
                    .cloned()
                    .zip(values.iter().copied())
                    .collect(),
                residuals: Box::default(),
            },
            values.into_boxed_slice(),
        )
        .unwrap();
    let fragment = fragment
        .finish_definition(
            scan,
            FragmentSink::Noop,
            PipelineDopDomain {
                min: 1,
                max: 8,
                requires_power_of_two: true,
            },
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let mut plan = PlanBuilder::new(PlanVersionId::try_new([9; 16]).unwrap());
    plan.add_fragment(fragment).unwrap();
    let plan = plan.finish().unwrap();

    // These declarations come from the fixture connector, independently of the
    // plan's relation fields. No SDK or production I/O is needed for this join.
    let schema = Arc::new(Schema::new(
        projected
            .iter()
            .map(|&(name, _)| Field::new(name, DataType::Int32, true))
            .collect::<Vec<_>>(),
    ));
    let storage = ValueTypeStorageLifetime::pure();
    let execution = ConnectorReadExecutionSchema::try_new(
        schema.clone(),
        projected
            .iter()
            .map(|_| FunctionValueType::new(DataType::Int32, true))
            .collect(),
        storage.clone(),
    )
    .unwrap();
    let shape = ConnectorSourceSchemaShape::try_new(schema, storage.clone()).unwrap();
    let source =
        ConnectorSourceSchemaFacts::try_new(shape, HashMap::new(), Box::default(), storage.clone())
            .unwrap();
    let encoding = FrozenReadEncoding {
        allow_dynamic_filters: true,
        detail_relation: None,
        columns: columns
            .into_iter()
            .zip(projected)
            .enumerate()
            .map(|(ordinal, (column, &(name, _)))| {
                (
                    column,
                    novarocks_sql::compiler::fixtures::connector_read_column_need(
                        ordinal as u32,
                        name,
                        ValueType::new(DataType::Int32, true),
                        ConnectorValueType::Integer,
                    )
                    .unwrap(),
                )
            })
            .collect(),
        assignments: projected
            .iter()
            .map(|&(name, id)| {
                Assignment::try_new(
                    name,
                    adapter.wrap_column(FixtureColumn(id)),
                    ConnectorValueType::Integer,
                )
                .unwrap()
            })
            .collect(),
        offered_constraint: ConnectorReadConstraint::of_summary(TupleDomain::all()),
        split_samples: Box::default(),
        session: novarocks_connector_api::connector::read_stack::ConnectorSession::try_new(
            "query",
            "user",
            "UTC",
            "en_US",
            std::time::SystemTime::UNIX_EPOCH,
        )
        .unwrap(),
        enforced_predicate: TupleDomain::all(),
        unenforced_predicate: TupleDomain::all(),
        remaining_expression: None,
        placement: RuntimeSplitPlacement::SingleUnit,
        static_facts: ConnectorReadStaticFacts::try_new(
            input_version,
            [8; 32],
            ConnectorReadProperties::try_new(ConnectorReadDistribution::Unconstrained, Vec::new())
                .unwrap(),
            ConnectorReadArtifactCoverage::NoArtifactInputs,
            Arc::<[u8]>::from(&b"fixture coverage"[..]),
        )
        .unwrap(),
        public_schema: Ok(
            ConnectorReadPublicSchema::try_new_typed(execution, source, storage).unwrap(),
        ),
    };
    (plan, BTreeMap::from([(occurrence, encoding)]))
}

#[test]
fn a_complete_frozen_read_is_authored() {
    let (plan, encodings) = fixture();
    let authored = author_frozen_reads(&plan, &encodings, &SqlCompileControl::unbounded())
        .expect("the complete fixture authors");
    assert_eq!(
        authored.keys().collect::<Vec<_>>(),
        encodings.keys().collect::<Vec<_>>()
    );
}

#[test]
fn frozen_exact_filter_restores_only_representable_temporal_bounds() {
    use novarocks_connector_types::{Bound, ConnectorValue, Domain, FrozenConnectorScan, Range};
    use novarocks_connector_types::{
        ScanColumnId, StaticConnectorScanError, StaticScanAssignment, ValueSet,
    };
    use novarocks_query::preparation::package_reads::scan_domain;
    use novarocks_scalar_types::{TemporalMicros, TemporalPrecision, TemporalType, TemporalValue};

    let (plan, encodings) = fixture();
    let authored = author_frozen_reads(&plan, &encodings, &SqlCompileControl::unbounded()).unwrap();
    let recipe = authored.values().next().unwrap().scan().recipe().clone();
    let column = encodings.values().next().unwrap().assignments[0].column();
    let ordinal = ScanColumnId::new(0);
    let ordinals = BTreeMap::from([(column, ordinal)]);
    let original = TemporalType::Timestamp(TemporalPrecision::MICROSECONDS);
    let picos = TemporalType::Timestamp(TemporalPrecision::PICOSECONDS);
    let declared = ConnectorValueType::Temporal(original);
    let widened = ConnectorValueType::Temporal(picos);
    let assignments = [StaticScanAssignment::new(Arc::from("c"), declared)];
    let value = |kind, instant| ConnectorValue::Temporal {
        data_type: kind,
        value: TemporalValue::Timestamp(instant),
    };
    let low = TemporalMicros::whole_micros(-86_400_000_000);
    let high = TemporalMicros::whole_micros(0);
    let offered_domain = |low| {
        let range = Range::try_new(
            widened,
            Bound::Inclusive(value(picos, low)),
            Bound::Exclusive(value(picos, high)),
        )
        .unwrap();
        let domain = Domain::new(ValueSet::of_ranges(widened, vec![range]).unwrap(), true);
        TupleDomain::with_column_domains(BTreeMap::from([(column.clone(), domain)])).unwrap()
    };
    let offered = offered_domain(low);
    let enforced = scan_domain(&offered, &ordinals, Some(&assignments)).unwrap();
    let stored = enforced.domain_for(&ordinal).unwrap();
    assert_eq!(stored.value_type(), declared);
    assert!(stored.null_allowed());
    let [range] = stored.values().ranges() else {
        panic!("the exact interval remains one range");
    };
    assert_eq!(range.low(), &Bound::Inclusive(value(original, low)));
    assert_eq!(range.high(), &Bound::Exclusive(value(original, high)));

    let freeze = |enforced, unenforced| {
        FrozenConnectorScan::try_new(
            recipe.clone(),
            assignments.to_vec(),
            enforced,
            unenforced,
            None,
            Vec::new(),
        )
    };
    freeze(enforced, TupleDomain::all()).unwrap();

    let pruning = scan_domain(&offered, &ordinals, None).unwrap();
    assert_eq!(pruning.domain_for(&ordinal).unwrap().value_type(), widened);
    freeze(TupleDomain::all(), pruning).unwrap();

    let unaligned = offered_domain(TemporalMicros::new(-1, 999_999).unwrap());
    let unproven = scan_domain(&unaligned, &ordinals, Some(&assignments)).unwrap();
    assert_eq!(
        freeze(unproven, TupleDomain::all()).unwrap_err(),
        StaticConnectorScanError::PredicateTypeMismatch,
    );

    let non_temporal = Domain::single_value(ConnectorValue::Integer(20)).unwrap();
    let assignment = [StaticScanAssignment::new(
        Arc::from("c"),
        ConnectorValueType::Integer,
    )];
    let offered =
        TupleDomain::with_column_domains(BTreeMap::from([(column.clone(), non_temporal.clone())]))
            .unwrap();
    let exact = scan_domain(&offered, &ordinals, Some(&assignment)).unwrap();
    assert_eq!(exact.domain_for(&ordinal), Some(&non_temporal));
}

#[test]
fn a_frozen_read_without_public_schema_is_refused() {
    let (plan, mut encodings) = fixture();
    let encoding = encodings.values_mut().next().unwrap();
    encoding.public_schema = Err(ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "fixture connector publishes no schema",
    ));
    assert!(matches!(
        author_frozen_reads(&plan, &encodings, &SqlCompileControl::unbounded()),
        Err(PackageFreezeError::Read(reason))
            if reason.contains("published no public read schema")
                && reason.contains("fixture connector publishes no schema")
    ));
}

#[test]
fn a_frozen_assignment_without_a_relation_column_is_refused() {
    let (plan, mut encodings) = fixture();
    let encoding = encodings.values_mut().next().unwrap();
    encoding.assignments.push(encoding.assignments[0].clone());
    assert!(matches!(
        author_frozen_reads(&plan, &encodings, &SqlCompileControl::unbounded()),
        Err(PackageFreezeError::Read(reason)) if reason.contains("relation has 1 columns")
    ));
}

#[test]
fn a_frozen_read_without_a_scan_is_refused() {
    let (plan, mut encodings) = fixture();
    let spare = encodings.values().next().unwrap().clone();
    encodings.insert(ConnectorReadOccurrenceId::new(u32::MAX), spare);
    assert!(matches!(
        author_frozen_reads(&plan, &encodings, &SqlCompileControl::unbounded()),
        Err(PackageFreezeError::Facts(reason)) if reason.contains("scanned by no node")
    ));
}

#[test]
fn ordinary_read_freezes_only_column_bindings_and_keeps_the_planning_values() {
    use novarocks_connector_types::{ConnectorValue, Domain, ScanColumnId, ScanPredicate};
    let (plan, mut encodings) = fixture();
    let encoding = encodings.values_mut().next().unwrap();
    let column = encoding.assignments[0].column().clone();
    let domain = Domain::single_value(ConnectorValue::Integer(17)).unwrap();
    encoding.unenforced_predicate =
        TupleDomain::with_column_domains(BTreeMap::from([(column.clone(), domain.clone())]))
            .unwrap();
    let authored = author_frozen_reads(&plan, &encodings, &SqlCompileControl::unbounded()).unwrap();
    let scan = authored.values().next().unwrap().scan();
    assert_eq!(scan.enforced_predicate(), &ScanPredicate::All);
    assert_eq!(
        scan.unenforced_predicate(),
        &ScanPredicate::Columns(vec![(ScanColumnId::new(0), ConnectorValueType::Integer)])
    );
    assert_eq!(
        encodings
            .values()
            .next()
            .unwrap()
            .unenforced_predicate
            .domain_for(&column),
        Some(&domain)
    );
}

#[test]
fn predicates_keep_the_first_assignment_of_each_scan_column() {
    use novarocks_connector_types::{ConnectorValue, Domain, ScanColumnId, ScanPredicate};

    let (plan, mut encodings) =
        fixture_columns(&[("amount", 3), ("amount_copy", 3), ("region", 4)]);
    let expected = |ordinal| {
        ScanPredicate::Columns(vec![(
            ScanColumnId::new(ordinal),
            ConnectorValueType::Integer,
        )])
    };
    let domain = Domain::single_value(ConnectorValue::Integer(17)).unwrap();
    for (enforced, unenforced) in [(2, 1), (1, 2)] {
        let encoding = encodings.values_mut().next().unwrap();
        let condition = |assignment: usize| {
            let column = encoding.assignments[assignment].column().clone();
            TupleDomain::with_column_domains([(column, domain.clone())].into()).unwrap()
        };
        encoding.enforced_predicate = condition(enforced);
        encoding.unenforced_predicate = condition(unenforced);
        let authored =
            author_frozen_reads(&plan, &encodings, &SqlCompileControl::unbounded()).unwrap();
        let scan = authored.values().next().unwrap().scan();
        assert_eq!(
            scan.enforced_predicate(),
            &expected(if enforced == 2 { 2 } else { 0 })
        );
        assert_eq!(
            scan.unenforced_predicate(),
            &expected(if unenforced == 2 { 2 } else { 0 })
        );
    }

    let (_, other) = fixture_columns(&[("customer_id", 5)]);
    let missing = other.values().next().unwrap().assignments[0]
        .column()
        .clone();
    encodings.values_mut().next().unwrap().enforced_predicate =
        TupleDomain::with_column_domains([(missing, domain)].into()).unwrap();
    assert!(matches!(
        author_frozen_reads(&plan, &encodings, &SqlCompileControl::unbounded()),
        Err(PackageFreezeError::Read(reason)) if reason.contains("the read does not assign")
    ));
}

#[test]
fn runtime_filter_binding_ids_agree_in_scan_deployment_and_each_fragment() {
    use novarocks_query::preparation::attempt_runtime_filter_facts::AttemptRuntimeFilterFacts;

    use novarocks_physical_plan::{
        FragmentCutDerivation, testkit::runtime_filter_binding::numbered_plan,
    };
    use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
    let plan = numbered_plan();
    let control = SqlCompileControl::unbounded();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let index = FragmentCutDerivation::try_new_observed(&plan, &mut work).unwrap();
    let deployment = AttemptRuntimeFilterFacts::from_completed(
        &plan,
        index.bindings(),
        novarocks_query::sql::session::ExecutionPolicy::AllAtOnce,
        &control,
    )
    .unwrap();
    let expected = [(101, 101, 1), (412, 410, 2), (412, 410, 3), (900, 101, 4)];
    assert_eq!(
        deployment
            .deployment_bindings()
            .iter()
            .map(|b| (b.fragment_id, b.channel_id, b.binding_id))
            .collect::<Vec<_>>(),
        expected
    );
    let (_, encoded) = fixture();
    let read = encoded.values().next().unwrap();
    let mut inputs = BTreeMap::new();
    let mut exported = Vec::new();
    for (&id, fragment) in plan.fragments() {
        for node in fragment.nodes().values() {
            if let NodeKind::Scan { occurrence, .. } = node.kind {
                inputs.insert(occurrence, read.clone());
            }
        }
        for filter in &index
            .export(id, &mut work)
            .unwrap()
            .unwrap()
            .runtime_filters
        {
            let ids = filter
                .producer
                .iter()
                .map(|p| p.binding_id)
                .chain(filter.consumers.iter().map(|c| c.binding_id));
            exported.extend(ids.map(|binding| (id.get(), filter.id.get(), binding.get())));
        }
    }
    assert_eq!(exported, expected);
    work.finish().unwrap();
    let scans = completed_plan_scan_facts(&plan, index.bindings(), &inputs).unwrap();
    let active = scans
        .iter()
        .filter(|s| !s.dynamic_filters.is_empty())
        .collect::<Vec<_>>();
    let column = read.assignments[0].column();
    assert_eq!(
        active
            .iter()
            .map(|scan| (scan.fragment_id, scan.dynamic_filters.clone()))
            .collect::<Vec<_>>(),
        [
            (412, vec![(3, column.clone())]),
            (900, vec![(4, column.clone())])
        ]
    );
    for input in inputs.values_mut() {
        input.allow_dynamic_filters = false;
    }
    let disabled = completed_plan_scan_facts(&plan, index.bindings(), &inputs).unwrap();
    assert!(disabled.iter().all(|scan| scan.dynamic_filters.is_empty()));
    assert_eq!(deployment.deployment_bindings().len(), expected.len());
}

#[test]
fn runtime_filter_scan_conflict_preserves_width_then_filter_order() {
    use novarocks_physical_plan::{RuntimeFilterId, ValueId};
    let (_, encodings) = fixture();
    let encoding = encodings.values().next().unwrap();
    let first = RuntimeFilterId::new(7);
    let later = RuntimeFilterId::new(9);
    let x = &[ValueId::new(1)][..];
    let y = &[ValueId::new(2)][..];
    let mut filters = vec![(later, x), (later, y), (first, y), (first, x)];
    assert_eq!(
        novarocks_query::preparation::package_reads::scan_dynamic_filters(&filters, &[], encoding)
            .unwrap_err(),
        "runtime filter 7 constrains more than one scan value"
    );
    filters.push((later, &[]));
    assert_eq!(
        novarocks_query::preparation::package_reads::scan_dynamic_filters(&filters, &[], encoding)
            .unwrap_err(),
        "runtime filter 9 constrains 0 values at the scan source"
    );
}
