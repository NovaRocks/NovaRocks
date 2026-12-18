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

use super::fixtures::{PRODUCER, RECEIVER, gather, int64, value_root};
use novarocks_connector_types::*;
use novarocks_expression_types::{ExprKind, RootOrdinal};
use novarocks_physical_plan::*;

const SCAN: NodeId = NodeId::new(10);
const PARTIAL: NodeId = NodeId::new(11);
const FINAL: NodeId = NodeId::new(21);
const SEQUENCE: TopNSequenceId = TopNSequenceId::new(4);
fn binding() -> ConnectorReadBinding {
    let selected_catalog_name = CatalogName::parse("lake").unwrap();
    ConnectorReadBinding::new(
        CatalogConnectorBinding {
            connector_name: ConnectorName::parse("alpha").unwrap(),
            catalog_name: selected_catalog_name.clone(),
        },
        CatalogHandle::new(selected_catalog_name, CatalogVersion::from_bytes([3; 32])),
    )
}
fn payload(
    binding: &ConnectorReadBinding,
    category: ConnectorCodecCategory,
    value: &'static [u8],
) -> ConnectorEncodedPayload {
    ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            binding.descriptor().connector_name.clone(),
            binding.catalog_handle().clone(),
            category,
        ),
        value.into(),
    )
}
fn descending(expr: RootOrdinal) -> Box<[SortExpr]> {
    Box::from([SortExpr {
        expr,
        direction: SortDirection::Descending,
        null_ordering: NullOrdering::First,
    }])
}

#[test]
fn a_partial_budget_short_of_the_final_window_never_reaches_the_compiler() {
    let binding = binding();
    let relation = ConnectorReadRelationPayload::new(
        ConnectorReadRelationKind::Table,
        payload(&binding, ConnectorCodecCategory::ReadTable, b"table"),
        payload(&binding, ConnectorCodecCategory::ReadView, b"view"),
    );
    let columns = [b"c0" as &'static [u8], b"c1"].map(|bytes| ConnectorColumnReference {
        column_payload: payload(&binding, ConnectorCodecCategory::ReadColumn, bytes),
    });
    let mut producer = FragmentBuilder::new(PRODUCER);
    let connector = columns.each_ref().map(|column| {
        producer
            .add_value(
                int64(),
                ValueOrigin::ConnectorField {
                    scan_node: SCAN,
                    field: column.clone(),
                },
            )
            .unwrap()
    });
    let schema = columns
        .iter()
        .map(|column| RelationField {
            column: column.clone(),
            ty: int64(),
        })
        .collect::<Box<[_]>>();
    producer
        .add_scan(
            SCAN,
            NodeKind::Scan {
                occurrence: ConnectorReadOccurrenceId::new(0),
                relation: Box::new(Relation::Data(DataRelation {
                    read: ConnectorReadReference {
                        binding,
                        input_version: ExactInputVersion::try_new([9]).unwrap(),
                        relation,
                    },

                    selection_digest: [7; 32],
                    schema,
                    predicate_guarantees: Box::default(),
                    // Runtime splits land on any instance and driver.
                    provided_properties: PhysicalProperties {
                        distribution: Distribution::Unconstrained,
                        row_multiplicity: RowMultiplicity::SingleCopy,
                        ordering: Box::default(),
                    },
                })),
                connector_outputs: columns
                    .iter()
                    .cloned()
                    .zip(connector.iter().copied())
                    .collect(),
                residuals: Box::default(),
            },
            Box::from(connector),
        )
        .unwrap();

    let key = value_root(
        &mut producer,
        PARTIAL,
        int64(),
        ExprKind::input(connector[0]),
    );
    producer
        .add_top_n(
            PARTIAL,
            SCAN,
            descending(key),
            2,
            0,
            TopNPhase::Partial { sequence: SEQUENCE },
        )
        .unwrap();

    let plan = gather(
        producer,
        PARTIAL,
        connector,
        ConstantPools::empty(),
        [("v0", None), ("v1", None)],
        |consumer, received| {
            let key = value_root(consumer, FINAL, int64(), ExprKind::input(received[0]));
            consumer
                .add_top_n(
                    FINAL,
                    RECEIVER,
                    descending(key),
                    2,
                    1,
                    TopNPhase::Final { sequence: SEQUENCE },
                )
                .unwrap();

            FINAL
        },
    );
    let error = plan
        .finish()
        .expect_err("partial limit must equal limit + offset");
    assert!(
        error.errors().iter().any(|error| error
            .message()
            .contains("TopN partial paths do not reduce exactly into their matching final")),
        "{error}"
    );
}
