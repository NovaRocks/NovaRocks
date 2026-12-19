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

use novarocks_expression::CompiledExprSet;
use novarocks_local_program::*;
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use novarocks_connector_types::{ConnectorRowMutationEffect, WriteTargetOrdinal};
use novarocks_result_types::SummaryKind;
struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}
fn summary_layout(kind: SummaryKind) -> StaticLayout {
    let fields = kind
        .fields()
        .iter()
        .map(|field| {
            let ty = match field.wire_type() {
                novarocks_result_types::SummaryWireType::Int64 => DataType::Int64,
                novarocks_result_types::SummaryWireType::FixedSizeBinary(width) => {
                    DataType::FixedSizeBinary(i32::from(width))
                }
            };
            Field::new(field.name(), ty, false)
        })
        .collect::<Vec<_>>();
    let bindings = fields
        .iter()
        .map(|field| {
            (
                novarocks_scalar_types::FunctionValueType::new(field.data_type().clone(), false)
                    .typed_binding()
                    .clone(),
                None,
            )
        })
        .collect();
    StaticLayout::try_new_typed_for_compile(
        Arc::new(Schema::new(fields)),
        (0..kind.fields().len())
            .map(|i| SlotId::new(10 + i as u32))
            .collect(),
        bindings,
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        |_| Ok(()),
        &Control,
    )
    .unwrap()
}
fn branch(node: i32, columns: Vec<SlotId>, role: ProgramOutputRole) -> StaticStreamBranch {
    StaticStreamBranch::try_new(
        node,
        DataStreamPartitionType::Unpartitioned,
        vec![],
        columns,
        StaticStreamContract {
            order: novarocks_local_program::ExchangeInputOrder::Unordered,
            role,
            delivery: novarocks_execution_types::ExchangeDeliveryRequirement::MustDrain,
            routing: StaticStreamRouting::Ordinary,
        },
    )
    .unwrap()
}
fn fixture() -> (
    Vec<StaticStreamBranch>,
    Vec<Arc<CompiledExprSet>>,
    Vec<StaticRouterRoute>,
) {
    let branches = vec![branch(
        1,
        vec![SlotId::new(2)],
        ProgramOutputRole::ConnectorRoute {
            target: WriteTargetOrdinal::try_new(0).unwrap(),
        },
    )];
    let units: Vec<Arc<CompiledExprSet>> = Vec::new();
    let routes = vec![StaticRouterRoute {
        layout: novarocks_local_program::ProgramWriteLayoutPreference::None,
        branch: 0,
        accepted_effects: Arc::from([ConnectorRowMutationEffect::Insert]),
    }];
    (branches, units, routes)
}
#[test]
fn router_owns_only_connector_branches_and_does_not_imply_a_summary() {
    let (branches, units, routes) = fixture();
    let sink = StaticSinkProgram::try_change_stream_router(
        branches.clone(),
        &units,
        SlotId::new(1),
        routes.clone(),
    )
    .unwrap();
    assert_eq!(sink.branches().len(), 1);
    let mut duplicate = routes;
    duplicate.push(duplicate[0].clone());
    assert!(
        StaticSinkProgram::try_change_stream_router(branches, &units, SlotId::new(1), duplicate)
            .is_err()
    );
}
#[test]
fn repeated_router_target_requires_the_same_position_contribution_group() {
    use novarocks_connector_types::ConnectorMutationContributionGroupId;

    let (_, units, mut routes) = fixture();
    routes.push(StaticRouterRoute {
        layout: novarocks_local_program::ProgramWriteLayoutPreference::None,
        branch: 1,
        accepted_effects: Arc::from([ConnectorRowMutationEffect::Delete]),
    });
    let target = WriteTargetOrdinal::try_new(0).unwrap();
    let contribution = |id| ProgramOutputRole::PositionContribution {
        group: ConnectorMutationContributionGroupId::from_bytes([id; 32]),
        target,
    };
    let direct = ProgramOutputRole::ConnectorRoute { target };
    for (roles, valid) in [
        ([contribution(1), contribution(1)], true),
        ([contribution(1), contribution(2)], false),
        ([contribution(0), contribution(0)], false),
        ([contribution(1), direct], false),
        ([direct, direct], false),
    ] {
        let branches = roles
            .into_iter()
            .zip([1, 2])
            .map(|(role, node)| branch(node, vec![SlotId::new(2)], role))
            .collect();
        assert_eq!(
            StaticSinkProgram::try_change_stream_router(
                branches,
                &units,
                SlotId::new(1),
                routes.clone(),
            )
            .is_ok(),
            valid,
            "{roles:?}",
        );
    }
}
#[test]
fn route_layout_hints_only_name_unique_projected_connector_occurrences() {
    for keys in [
        vec![SlotId::new(2)],
        vec![],
        vec![SlotId::new(1)],
        vec![SlotId::new(2); 2],
        vec![SlotId::new(10)],
    ] {
        let valid = keys == vec![SlotId::new(2)];
        let (branches, units, mut routes) = fixture();
        routes[0].layout = ProgramWriteLayoutPreference::ClusterBy(Arc::from(keys));
        assert_eq!(
            StaticSinkProgram::try_change_stream_router(branches, &units, SlotId::new(1), routes)
                .is_ok(),
            valid
        );
    }
}
#[test]
fn each_summary_has_its_exact_non_null_typed_layout_and_role() {
    for kind in SummaryKind::ALL {
        let layout = summary_layout(kind);
        let output = branch(2, layout.slots().to_vec(), ProgramOutputRole::Summary(kind));
        StaticSummaryBranch::try_new(
            kind,
            StaticSummaryAuthor::RouterSink,
            output.clone(),
            layout.clone(),
        )
        .unwrap();
        let wrong_role = branch(2, layout.slots().to_vec(), ProgramOutputRole::Relational);
        assert!(
            StaticSummaryBranch::try_new(
                kind,
                StaticSummaryAuthor::RouterSink,
                wrong_role,
                layout.clone()
            )
            .is_err()
        );
        let mut fields = layout
            .schema()
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
            .collect::<Vec<_>>();
        fields[0] = fields[0].clone().with_nullable(true);
        let nullable =
            StaticLayout::try_new(Arc::new(Schema::new(fields)), Arc::from(layout.slots()))
                .unwrap();
        assert!(
            StaticSummaryBranch::try_new(kind, StaticSummaryAuthor::RouterSink, output, nullable)
                .is_err()
        );
        let other = if kind == SummaryKind::WriteCounts {
            SummaryKind::DeleteVerification
        } else {
            SummaryKind::WriteCounts
        };
        assert!(validate_summary_layout(other, &layout).is_err());
    }
}
