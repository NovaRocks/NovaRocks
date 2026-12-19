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

use super::super::super::fixtures::{column, dop, stats, version};
use super::super::*;
use crate::compiler::{
    ConnectorReadColumnFact, ConnectorReadColumnNeed, ConnectorReadLimitFact, ConnectorReadNeed,
    ConnectorReadRequestBinding, ConnectorReadStaticContract, ConnectorReadVersionNeed,
    ProjectedReadDistribution, ProjectedReadOrderingKey, ProjectedReadProperties,
};
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_types::ConnectorValueType;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorName, ConnectorReadRelationPayload,
};
use novarocks_connector_types::{ConnectorReadBinding, ConnectorReadRelationKind};
use novarocks_physical_plan::{
    ConnectorColumnReference, ConnectorReadReference, ExactInputVersion, NodeKind, ValueOrigin,
};
use novarocks_scalar_types::{BucketLayoutAlgorithm, PartitionHashAlgorithm};

fn connector_hash_scheme(seed: u8) -> ConnectorHashPartitionScheme {
    ConnectorHashPartitionScheme {
        space: crate::compiler::ConnectorPartitionSpaceToken::from_bytes([seed; 32]),
        count: crate::compiler::ConnectorPartitionCountToken::from_bytes(
            [seed.wrapping_add(1); 32],
        ),
        admissible: crate::compiler::ConnectorPartitionCountDomain {
            min: 1,
            max: 8,
            requires_power_of_two: true,
        },
        algorithm: PartitionHashAlgorithm::ExchangeV1,
    }
}

fn connector_bucket_scheme(seed: u8) -> ConnectorBucketPartitionScheme {
    ConnectorBucketPartitionScheme {
        space: crate::compiler::ConnectorPartitionSpaceToken::from_bytes([seed; 32]),
        bucket_count: 16,
        hash: PartitionHashAlgorithm::BucketCrc32V1,
        layout: BucketLayoutAlgorithm::DenseZeroBasedV1,
        ordinal_domain: crate::compiler::ConnectorBucketOrdinalDomainProof {
            first_ordinal: 0,
            ordinal_count: 16,
            evidence_digest: [seed.wrapping_add(1); 32],
        },
    }
}

fn encoded_connector_payload(
    binding: &ConnectorReadBinding,
    category: ConnectorCodecCategory,
) -> ConnectorEncodedPayload {
    ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            binding.connector_name().clone(),
            binding.catalog_handle().clone(),
            category,
        ),
        vec![category as u8 + 1].into(),
    )
}

#[test]
fn scan_finish_preserves_connector_output_order_and_property_ordinals() {
    let binding = crate::binding::SqlTableBindingId::new_for_test(71);
    let mut payload = column(1, "payload", DataType::LargeBinary, false);
    payload.value_type = ValueType::try_with_logical_type(
        DataType::LargeBinary,
        false,
        novarocks_scalar_types::ValueLogicalType::Variant,
    )
    .unwrap();
    let mut row_id = column(3, "_row_id", DataType::Int64, false);
    row_id.is_internal = true;
    let identity = crate::planner::table::SqlTableIdentity::try_new(
        "iceberg".to_string(),
        "db".to_string(),
        "events".to_string(),
    )
    .unwrap();
    let table = crate::planner::table::TableDef {
        name: "events".to_string(),
        columns: vec![novarocks_catalog_types::schema::ColumnDef {
            name: payload.name.clone(),
            data_type: payload.value_type.data_type().clone(),
            nullable: payload.value_type.nullable(),
            write_default: None,
            logical_type: Some(novarocks_catalog_types::schema::SqlType::Variant),
        }],
        iceberg_row_lineage_metadata_columns: vec![novarocks_catalog_types::schema::ColumnDef {
            name: row_id.name.clone(),
            data_type: row_id.value_type.data_type().clone(),
            nullable: row_id.value_type.nullable(),
            write_default: None,
            logical_type: None,
        }],
        source: crate::planner::table::ScanSource::Sql(crate::planner::table::SqlScanSource::new(
            binding,
            identity,
            crate::planner::table::SqlScanKind::Data {
                version: crate::planner::table::SqlTableVersionSelector::Current,
            },
        )),
    };
    let plan = PhysicalPlanNode {
        kind: PhysicalPlanKind::Scan(
            crate::planner::physical::PhysicalScanNode::from(
                crate::planner::payload::PlanScanNode {
                    database: "db".to_string(),
                    table,
                    alias: None,
                    columns: vec![payload.clone(), row_id.clone()],
                    predicates: Vec::new(),
                    required_columns: Some(vec![payload.column_id, row_id.column_id]),
                    mv_rewritten_from: None,
                },
            )
            .finalize_connector_read_occurrence(ConnectorReadOccurrenceId::new(0))
            .expect("test scan occurrence"),
        ),
        children: Vec::new(),
        output_columns: vec![payload.clone(), row_id.clone()],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let relation = TableIdentity::new("iceberg", "db", "events");
    let needs = vec![
        ConnectorReadColumnNeed::for_test(
            0,
            payload.name.clone(),
            value_type(&payload),
            ConnectorValueType::NonComparable,
        ),
        ConnectorReadColumnNeed::for_test(
            1,
            row_id.name.clone(),
            value_type(&row_id),
            ConnectorValueType::BigInt,
        ),
    ];
    let need = ConnectorReadNeed::exact_projection_for_test(
        binding,
        ConnectorReadRelationNeed::Data {
            relation,
            version: ConnectorReadVersionNeed::Current,
        },
        needs,
    );
    let connector_name = ConnectorName::parse("iceberg").unwrap();
    let catalog_name = CatalogName::parse("lakehouse").unwrap();
    let connector_binding = ConnectorReadBinding::new(
        CatalogHandle::new(catalog_name, CatalogVersion::from_bytes([3; 32])),
        connector_name,
    );
    let connector_column = |category| ConnectorColumnReference {
        column_payload: encoded_connector_payload(&connector_binding, category),
    };
    let read = ConnectorReadReference {
        binding: connector_binding.clone(),
        input_version: ExactInputVersion::try_new([9]).unwrap(),
        relation: ConnectorReadRelationPayload::new(
            ConnectorReadRelationKind::Table,
            encoded_connector_payload(&connector_binding, ConnectorCodecCategory::ReadTable),
            encoded_connector_payload(&connector_binding, ConnectorCodecCategory::ReadView),
        ),
    };
    let contract = ConnectorReadStaticContract {
        sql_binding: binding,
        request: ConnectorReadRequestBinding::from_need(&need),
        read,
        metadata_kind: None,
        selection_digest: [8; 32],
        schema: vec![
            ConnectorReadColumnFact::new(
                0,
                connector_column(ConnectorCodecCategory::ReadColumn),
                value_type(&payload),
            ),
            ConnectorReadColumnFact::new(
                1,
                connector_column(ConnectorCodecCategory::ReadColumn),
                value_type(&row_id),
            ),
        ]
        .into_boxed_slice(),
        predicates: Box::default(),
        limit: ConnectorReadLimitFact::NotRequested,
        provided_properties: ProjectedReadProperties {
            distribution: ProjectedReadDistribution::Hash {
                keys: Box::from([1]),
                scheme: connector_hash_scheme(51),
            },
            ordering: Box::from([ProjectedReadOrderingKey {
                request_ordinal: 1,
                direction: SortDirection::Descending,
                null_ordering: NullOrdering::Last,
            }]),
        },
        coverage_evidence: Box::default(),
    };
    let mut bucket_contract = contract.clone();
    bucket_contract.provided_properties.distribution = ProjectedReadDistribution::BucketShuffle {
        keys: Box::from([1]),
        scheme: connector_bucket_scheme(52),
    };
    #[derive(Default)]
    struct PrefixControl {
        trace: std::sync::Mutex<Vec<(CompilePhase, u32)>>,
        refusal: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for PrefixControl {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert!(units <= 256);
            let mut trace = self.trace.lock().unwrap();
            let at = trace.len();
            if let Some((stop, _)) = self.refusal {
                assert!(at <= stop, "callback after original Scan refusal");
            }
            trace.push((phase, units));
            match self.refusal.clone() {
                Some((stop, cause)) if stop == at => Err(cause),
                _ => Ok(()),
            }
        }
    }
    use super::super::original_emission_test_observer::{
        OriginalEmissionObserver, OriginalEmissionView, lower_read_with_original_emission_observer,
    };
    struct ScanEmission {
        calls: usize,
        bucket: bool,
    }
    impl OriginalEmissionObserver for ScanEmission {
        fn observe(
            &mut self,
            view: OriginalEmissionView<'_>,
            _: &mut CompileCheckpoints<'_>,
        ) -> Result<(), ContractLoweringError> {
            self.calls += 1;
            let builder = view.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
            let root = builder
                .construction_nodes()
                .find(|(_, node)| matches!(node.kind, NodeKind::Scan { .. }))
                .map(|(_, node)| node)
                .unwrap();
            let values = builder
                .construction_values()
                .map(|(&id, value)| (id, value))
                .collect::<BTreeMap<_, _>>();
            assert_eq!(root.output.columns.len(), 2);
            let NodeKind::Scan {
                connector_outputs,
                relation,
                ..
            } = &root.kind
            else {
                unreachable!()
            };
            assert_eq!(connector_outputs.len(), root.output.columns.len());
            assert_eq!(relation.schema().len(), root.output.columns.len());
            assert_eq!(
                values[&root.output.columns[0]].ty.logical_type(),
                novarocks_scalar_types::ValueLogicalType::Variant
            );
            assert_eq!(
                values[&root.output.columns[1]].ty.data_type(),
                &DataType::Int64
            );
            for (ordinal, ((column, value), field)) in
                connector_outputs.iter().zip(relation.schema()).enumerate()
            {
                assert_eq!(*value, root.output.columns[ordinal]);
                assert_eq!(column, &field.column);
                assert!(matches!(
                    &values[value].origin,
                    ValueOrigin::ConnectorField { scan_node, field }
                        if *scan_node == root.id && field == column
                ));
            }
            match (&root.output_properties.distribution, self.bucket) {
                (Distribution::Hash { keys, .. }, false)
                | (Distribution::BucketShuffle { keys, .. }, true) => {
                    assert_eq!(keys.as_ref(), &[root.output.columns[1]])
                }
                _ => panic!("expected the connector's actual hash/bucket-shuffle distribution"),
            }
            assert_eq!(
                root.output_properties
                    .ordering
                    .iter()
                    .map(|key| key.value)
                    .collect::<Vec<_>>(),
                vec![root.output.columns[1]]
            );
            Ok(())
        }
    }
    let functions = sql_catalog![Identity].snapshot();
    let capture = |control: &dyn PureCompileControl, bucket: bool| {
        let mut observer = ScanEmission { calls: 0, bucket };
        let reads = FinalizedConnectorReadSet::single_for_test(
            binding,
            ConnectorReadOccurrenceId::new(0),
            if bucket {
                bucket_contract.clone()
            } else {
                contract.clone()
            },
        );
        let result = lower_read_with_original_emission_observer(
            &plan,
            version(),
            dop(),
            Some(reads),
            Arc::clone(&functions),
            crate::constant::test_constant_policy(),
            control,
            &mut observer,
        );
        (result, observer.calls)
    };
    for bucket in [false, true] {
        let baseline = PrefixControl::default();
        let (result, calls) = capture(&baseline, bucket);
        assert_eq!(calls, 1);
        assert!(
            result.is_ok(),
            "ordinary Scan must finish: {:?}",
            result.err()
        );
        let trace = baseline.trace.lock().unwrap().clone();
        for stop in 0..trace.len() {
            for cause in [
                CompileControlError::Cancelled,
                CompileControlError::DeadlineExceeded,
                CompileControlError::ResourceExhausted,
            ] {
                let control = PrefixControl {
                    refusal: Some((stop, cause.clone())),
                    ..PrefixControl::default()
                };
                let (result, calls) = capture(&control, bucket);
                assert!(calls <= 1);
                assert!(
                    matches!(result, Err(ContractLoweringError::Control(actual)) if actual == cause)
                );
                assert_eq!(*control.trace.lock().unwrap(), trace[..=stop]);
            }
        }
    }
}

#[test]
fn connector_partition_tokens_are_isolated_from_sql_exchange_and_definition_drift() {
    let installation = installation![Identity];

    let connector_name = ConnectorName::parse("iceberg").unwrap();
    let catalog_name = CatalogName::parse("lakehouse").unwrap();
    let binding = ConnectorReadBinding::new(
        CatalogHandle::new(catalog_name, CatalogVersion::from_bytes([3; 32])),
        connector_name,
    );
    let read = ConnectorReadReference {
        binding: binding.clone(),
        input_version: ExactInputVersion::try_new([9]).unwrap(),
        relation: ConnectorReadRelationPayload::new(
            ConnectorReadRelationKind::Table,
            encoded_connector_payload(&binding, ConnectorCodecCategory::ReadTable),
            encoded_connector_payload(&binding, ConnectorCodecCategory::ReadView),
        ),
    };
    let mut old_low_space = [0; 32];
    old_low_space[28..].copy_from_slice(&1_u32.to_be_bytes());
    let mut old_low_count = [0; 32];
    old_low_count[0] = 1;
    old_low_count[28..].copy_from_slice(&1_u32.to_be_bytes());
    let scheme = ConnectorHashPartitionScheme {
        space: crate::compiler::ConnectorPartitionSpaceToken::from_bytes(old_low_space),
        count: crate::compiler::ConnectorPartitionCountToken::from_bytes(old_low_count),
        admissible: crate::compiler::ConnectorPartitionCountDomain {
            min: 1,
            max: 8,
            requires_power_of_two: true,
        },
        algorithm: PartitionHashAlgorithm::ExchangeV1,
    };

    let control = crate::compiler::SqlCompileControl::unbounded();

    let mut visitor = ContractLoweringVisitor::new(
        version(),
        dop(),
        None,
        crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
        installation.clone(),
        crate::constant::test_constant_policy(),
        &control,
    )
    .unwrap();
    let sql_exchange = visitor.allocate_hash_scheme().unwrap();
    let connector = visitor.lower_connector_hash_scheme(&read, &scheme).unwrap();
    assert_ne!(connector.space, sql_exchange.space);
    assert_ne!(connector.count.id, sql_exchange.count.id);

    // Independent SHA-256 vectors over u64 big-endian length-prefixed components:
    // label, plan [41; 16], "connector", "iceberg", "lakehouse", [3; 32],
    // "table", space token, and (only for the count) count token.
    assert_eq!(
        connector.space,
        PartitionSpaceId::try_new([
            0xb5, 0x3c, 0xf1, 0x0c, 0xc3, 0xf1, 0xc8, 0x36, 0xba, 0x73, 0x7c, 0x47, 0xb2, 0x71,
            0xd6, 0x98, 0x37, 0x7c, 0xc4, 0xb8, 0x47, 0x38, 0xe4, 0xd9, 0x85, 0x97, 0xe0, 0x4a,
            0x72, 0x83, 0x83, 0x06
        ])
        .unwrap()
    );
    assert_eq!(
        connector.count.id,
        PartitionCountParameterId::try_new([
            0x0a, 0xbd, 0x56, 0xc9, 0x9b, 0x15, 0x58, 0x45, 0x22, 0xe6, 0xb3, 0x7b, 0xcb, 0xb5,
            0x1b, 0xfc, 0xc8, 0xfc, 0x23, 0x69, 0x7a, 0x47, 0x18, 0x6c, 0x63, 0x8a, 0xbf, 0x58,
            0x9d, 0xad, 0xd3, 0xf7
        ])
        .unwrap()
    );
    let bucket = visitor
        .lower_connector_bucket_scheme(&read, &connector_bucket_scheme(29))
        .unwrap();
    assert_eq!(
        bucket.space,
        PartitionSpaceId::try_new([
            0xb1, 0x22, 0x1e, 0x82, 0x0a, 0x2d, 0xbe, 0xa0, 0xea, 0x6b, 0xfd, 0x17, 0x18, 0x10,
            0x40, 0x3c, 0x1c, 0x21, 0xdd, 0x7c, 0x1c, 0x8a, 0xa6, 0xae, 0x0e, 0xa4, 0x04, 0x64,
            0xc1, 0xfc, 0xe6, 0xe8
        ])
        .unwrap()
    );
    assert!(
        visitor
            .connector_partition_definitions
            .contains_key(&bucket.space)
    );
    assert!(
        visitor
            .connector_partition_definitions
            .contains_key(&connector.space)
    );

    let mut drifted = scheme;
    drifted.algorithm = PartitionHashAlgorithm::BucketCrc32V1;
    assert!(matches!(
        visitor.lower_connector_hash_scheme(&read, &drifted),
        Err(ContractLoweringError::ConnectorRead { detail })
            if detail.contains("changes definition")
    ));
}
