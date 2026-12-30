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

//! Build exact input properties used by sort, assertion, window and table-function fragments.

use crate::testkit::plan::{hash_scheme, ty};
use crate::*;
use arrow_schema::DataType;

#[derive(Clone, Copy)]
pub enum SourceDistribution {
    Singleton,
    Hash(u8),
    Broadcast,
}

pub fn ordering(value: ValueId, null_ordering: NullOrdering) -> OrderingKey {
    OrderingKey {
        value,
        direction: SortDirection::Ascending,
        null_ordering,
    }
}

pub fn sort_expr(
    expression: novarocks_expression_types::RootOrdinal,
    null_ordering: NullOrdering,
) -> SortExpr {
    SortExpr {
        expr: expression,
        direction: SortDirection::Ascending,
        null_ordering,
    }
}

pub fn distribution(kind: SourceDistribution, key: ValueId) -> Distribution {
    match kind {
        SourceDistribution::Singleton => Distribution::Singleton,
        SourceDistribution::Hash(seed) => Distribution::Hash {
            keys: Box::from([key]),
            scheme: hash_scheme(seed),
        },
        SourceDistribution::Broadcast => Distribution::Broadcast,
    }
}

pub fn append_exchange_source(
    builder: &mut FragmentBuilder,
    fragment_seed: u32,
    distribution_kind: SourceDistribution,
    ordered: bool,
) -> (NodeId, ValueId, ValueId, PhysicalProperties) {
    append_exchange_source_with_layout(builder, fragment_seed, distribution_kind, ordered, |_| {
        crate::LocalLayout::Unknown
    })
}

pub fn append_exchange_source_with_layout(
    builder: &mut FragmentBuilder,
    fragment_seed: u32,
    distribution_kind: SourceDistribution,
    ordered: bool,
    local: impl FnOnce(ValueId) -> crate::LocalLayout,
) -> (NodeId, ValueId, ValueId, PhysicalProperties) {
    let node = builder.reserve_node_id().unwrap();
    let edge = EdgeId::new(fragment_seed);
    let source_key = ValueId::new(fragment_seed + 10_000);
    let source_order = ValueId::new(fragment_seed + 20_000);
    let key = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::ExchangeImport {
                edge,
                source_value: source_key,
            },
        )
        .unwrap();
    let order = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::ExchangeImport {
                edge,
                source_value: source_order,
            },
        )
        .unwrap();
    let distribution = distribution(distribution_kind, key);
    let properties = PhysicalProperties {
        local: local(key),
        row_multiplicity: if distribution == Distribution::Broadcast {
            RowMultiplicity::Replicated
        } else {
            RowMultiplicity::SingleCopy
        },
        distribution,
        ordering: if ordered {
            Box::from([
                ordering(key, NullOrdering::First),
                ordering(order, NullOrdering::Last),
            ])
        } else {
            Box::default()
        },
    };
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: properties.clone(),
            output: OutputPort {
                node,
                columns: Box::from([key, order]),
            },
            kind: NodeKind::ExchangeSource {
                edge,
                imports: Box::from([(source_key, key), (source_order, order)]),
            },
        })
        .unwrap();
    (node, key, order, properties)
}

pub fn contains_error<T: std::fmt::Debug>(
    result: Result<T, ValidationErrors>,
    expected: &str,
) -> bool {
    result
        .expect_err("fixture must be rejected")
        .to_string()
        .contains(expected)
}

/// A two-column gather with ties, a reordered projection and distinct key
/// ordinals on the two sides. Exercise the same plan through all consumers.
pub fn merging_plan(
    partial_offset: Option<u64>,
    final_counts: Option<(u64, u64)>,
    change: impl FnOnce(&mut Edge),
) -> Result<PhysicalPlan, ValidationErrors> {
    use crate::testkit::{
        constant_fixture::{ConstantFixture, publish_plan},
        plan::{dop, version},
        unit_fixture::DefinitionFixture,
    };
    use novarocks_expression_types::{ExprKind, RootScope};
    use novarocks_scalar_types::EvaluationDemand;

    let mut constants = ConstantFixture::new();
    let ty = ty(DataType::Int64, false);
    let mut sender = FragmentBuilder::new(FragmentId::new(1));
    let edge = EdgeId::new(1);
    let values = sender.reserve_node_id().unwrap();
    let [a, b] = [0, 1].map(|output_ordinal| {
        sender
            .add_value(
                ty.clone(),
                ValueOrigin::NodeOutput {
                    node: values,
                    output_ordinal,
                },
            )
            .unwrap()
    });
    let rows = [[1, 2], [1, 3], [1, 3]].map(|row| -> Box<[_]> {
        Box::new(row.map(|v| {
            let literal = sender
                .define(values, ty.clone(), constants.i64(v, &ty))
                .unwrap();
            sender.root_definition(
                values,
                literal,
                EvaluationDemand::Value,
                RootScope::AllPorts,
            )
        }))
    });
    sender
        .add_values(values, Box::new(rows), Box::new([a, b]))
        .unwrap();
    let sort = sender.reserve_node_id().unwrap();
    let read = |builder: &mut FragmentBuilder, node, value| {
        let expr = builder
            .define(node, ty.clone(), ExprKind::input(value))
            .unwrap();
        builder.root_definition(node, expr, EvaluationDemand::Value, RootScope::Port(0))
    };
    let order = Box::new([
        sort_expr(read(&mut sender, sort, a), NullOrdering::Last),
        SortExpr {
            direction: SortDirection::Descending,
            ..sort_expr(read(&mut sender, sort, b), NullOrdering::First)
        },
    ]);
    if let Some(offset) = partial_offset {
        let n = final_counts.map_or(2, |(k, m)| k.checked_add(m).unwrap());
        sender
            .add_top_n(sort, values, order, n, offset, TopNPhase::Partial)
            .unwrap();
    } else {
        sender
            .add_sort(sort, values, order, SortMode::Global)
            .unwrap();
    }
    let project = sender.reserve_node_id().unwrap();
    let [pb, pa] = [b, a].map(|value| {
        sender
            .define(project, ty.clone(), ExprKind::input(value))
            .unwrap()
    });
    let expressions = [(pb, b), (pa, a), (pb, b)].map(|(definition, value)| {
        (
            sender.root_definition(
                project,
                definition,
                EvaluationDemand::Value,
                RootScope::Port(0),
            ),
            value,
        )
    });
    sender
        .add_project(project, sort, Box::new(expressions), Box::new([b, a, b]))
        .unwrap();
    let sender = sender.finish_fixture_definition(
        project,
        FragmentSink::Stream { edge },
        dop(),
        StagePlacementPolicy::Singleton,
    )?;

    let mut receiver = FragmentBuilder::new(FragmentId::new(2));
    let exchange = receiver.reserve_node_id().unwrap();
    let [ib, ia] = [b, a].map(|source_value| {
        receiver
            .add_value(
                ty.clone(),
                ValueOrigin::ExchangeImport { edge, source_value },
            )
            .unwrap()
    });
    let keys = |x, y| -> Box<[OrderingKey]> {
        Box::new([
            ordering(x, NullOrdering::Last),
            OrderingKey {
                direction: SortDirection::Descending,
                ..ordering(y, NullOrdering::First)
            },
        ])
    };
    let mapping = [(b, ib), (a, ia), (b, ib)];
    receiver
        .add_exchange_source_with_ordering(
            exchange,
            edge,
            Box::new(mapping),
            Box::new([ib, ia, ib]),
            Distribution::Singleton,
            RowMultiplicity::SingleCopy,
            keys(ia, ib),
        )
        .unwrap();
    let root = if let Some((k, m)) = final_counts {
        let limit = receiver.reserve_node_id().unwrap();
        receiver
            .add_limit(limit, exchange, Some(k), m, LimitPhase::OrderedFinal)
            .unwrap();
        limit
    } else {
        exchange
    };
    let receiver = receiver.finish_fixture_definition(
        root,
        FragmentSink::Result,
        dop(),
        StagePlacementPolicy::Singleton,
    )?;
    let mut gather = Edge {
        id: edge,
        role: OutputRole::Relational,
        kind: EdgeKind::Stream,
        delivery: DeliveryRequirement::DemandDriven,
        merge_keys: Some(MergeKeys {
            source: keys(a, b),
            destination: keys(ia, ib),
        }),
        source: EdgeSource {
            fragment: sender.id(),
            port: FragmentOutputPort::Root,
            projection: Box::new([b, a, b]),
        },
        destination: EdgeDestination {
            fragment: receiver.id(),
            node: exchange,
            receive_mapping: Box::new(mapping),
        },
        partitioning: EdgePartitioning {
            source: Distribution::Singleton,
            destination: Distribution::Singleton,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    };
    change(&mut gather);
    let mut plan = PlanBuilder::new(version());
    let result = ResultPort {
        fragment: receiver.id(),
        output: OutputPort {
            node: root,
            columns: Box::new([ib, ia, ib]),
        },
        fields: Box::new(
            [("b", ib), ("a", ia), ("b_again", ib)].map(|(name, value)| ResultField {
                value,
                name: name.into(),
                alias: Some(format!("alias_{name}").into()),
                ty: ty.clone(),
                domain: ResultValueDomain::Plain,
            }),
        ),
    };
    plan.add_fragment(sender).unwrap();
    plan.add_fragment(receiver).unwrap();
    plan.add_edge(gather).unwrap();
    plan.set_result_port(result).unwrap();
    publish_plan(plan, &constants)
}
