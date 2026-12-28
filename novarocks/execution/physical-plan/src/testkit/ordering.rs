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
