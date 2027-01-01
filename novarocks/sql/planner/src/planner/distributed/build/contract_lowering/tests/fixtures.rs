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

use super::super::super::fixtures::{dop, stats, version};
use super::super::*;
use crate::analysis::SortItem;
use crate::compiler::{
    ConnectorReadColumnFact, ConnectorReadColumnNeed, ConnectorReadLimitFact, ConnectorReadNeed,
    ConnectorReadRequestBinding, ConnectorReadStaticContract, ConnectorReadVersionNeed,
};
use novarocks_catalog_types::naming::TableIdentity;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorName, ConnectorReadBinding, ConnectorReadRelationPayload,
};
use novarocks_physical_plan::{ConnectorColumnReference, ExactInputVersion, PhysicalPlan};

pub(super) fn literal_int32(value: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(value)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    }
}

pub(super) fn literal_float(value: f64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Float(value)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, false),
    }
}

pub(super) fn literal_bool(value: bool) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Bool(value)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    }
}

pub(super) fn column_ref(column: &OutputColumn) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: column.column_id,
            qualifier: None,
            column: column.name.clone(),
        },
        value_type: column.value_type.clone(),
    }
}

pub(super) fn redistribute(child: PhysicalPlanNode, mode: RedistributeMode) -> PhysicalPlanNode {
    let output_columns = child.output_columns.clone();
    let partition_exprs = match &mode {
        RedistributeMode::Hash { cols, .. } => cols
            .iter()
            .map(|column_id| {
                let column = output_columns
                    .iter()
                    .find(|column| column.column_id == *column_id)
                    .expect("redistribution key belongs to its child");
                column_ref(column)
            })
            .collect(),
        RedistributeMode::Gather | RedistributeMode::Broadcast => Vec::new(),
    };
    PhysicalPlanNode {
        kind: PhysicalPlanKind::Redistribute(crate::planner::physical::RedistributeNode {
            mode,
            partition_exprs,
            output_columns: output_columns.clone(),
        }),
        children: vec![child],
        output_columns,
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    }
}

pub(super) fn scalar_call(name: &str, args: Vec<TypedExpr>) -> TypedExpr {
    let control = crate::compiler::SqlCompileControl::unbounded();
    let arguments = args
        .iter()
        .map(|argument| {
            crate::analysis::function_argument(
                argument,
                crate::constant::test_constant_policy(),
                &control,
            )
        })
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let resolved = sql_catalog![Numeric, Collection]
        .resolve_scalar_binding(name, &arguments, &control)
        .unwrap();
    let novarocks_functions::FunctionResultType::Scalar(result) = &resolved.selected.result_type
    else {
        panic!("actual scalar selected result");
    };
    let value_type = result.clone();
    let volatility = resolved.semantics.volatility;
    let binding = SqlFunctionBinding::from_plan(
        crate::planner::BINDING_AUTHORITY,
        resolved,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    TypedExpr {
        kind: ExprKind::FunctionCall {
            name: name.to_string(),
            args: (args).into(),
            distinct: false,
            binding,
            volatility,
        },
        value_type,
    }
}

pub(super) fn hash_join(
    join_type: crate::common::JoinKind,
    build_side: PhysicalHashJoinBuildSide,
    distribution: SqlJoinDistribution,
    execution_mode: Option<JoinExecutionMode>,
    left: PhysicalPlanNode,
    right: PhysicalPlanNode,
    output_columns: Vec<OutputColumn>,
) -> PhysicalPlanNode {
    let left_key = left.output_columns[0].clone();
    let right_key = right.output_columns[0].clone();
    PhysicalPlanNode {
        kind: PhysicalPlanKind::HashJoin(Box::new(
            crate::planner::physical::PhysicalHashJoinNode {
                output_hash_keys: None,
                join_type,
                build_side,
                distribution,
                execution_mode,
                build_runtime_filters: Vec::new(),
                output_columns: output_columns.clone(),
                condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                    keys: vec![crate::planner::physical::PhysicalHashJoinEqCondition {
                        facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
                        left: column_ref(&left_key),
                        right: column_ref(&right_key),
                        null_safe: false,
                        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                    }],
                    residual: None,
                },
            },
        )),
        children: vec![left, right],
        output_columns,
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    }
}

pub(super) fn attach_singleton_join_runtime_filter(
    plan: &mut PhysicalPlanNode,
    filter_id: i32,
    null_safe: bool,
    include_probe: bool,
) {
    let left_key = plan.children[0].output_columns[0].clone();
    let right_key = plan.children[1].output_columns[0].clone();
    if include_probe {
        plan.children[0].probe_runtime_filters.push(
            crate::planner::physical::runtime_filter::RuntimeFilterProbeIntent {
                filter_id,
                probe_expr: column_ref(&left_key),
            },
        );
    }
    let PhysicalPlanKind::HashJoin(join) = &mut plan.kind else {
        unreachable!("hash_join fixture always constructs HashJoin")
    };
    join.condition.keys_mut()[0].null_safe = null_safe;
    join.build_runtime_filters.push(
        crate::planner::physical::runtime_filter::RuntimeFilterBuildIntent {
            filter_id,
            build_expr: column_ref(&right_key),
            probe_expr: column_ref(&left_key),
            expr_order: 0,
            null_semantics: if null_safe {
                crate::planner::runtime_filter::contract::NullSemantics::NullSafeEqual
            } else {
                crate::planner::runtime_filter::contract::NullSemantics::NeverMatches
            },
        },
    );
}

pub(super) fn checked_constant_for_test(
    plan: &PhysicalPlan,
    expression: &novarocks_expression_types::ExprNode,
) -> novarocks_constant_types::ConstantValue {
    let ContractExprKind::Constant(reference) = expression.kind else {
        panic!("expected checked constant reference");
    };
    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let value = plan
        .constants()
        .resolve_observed(reference, &expression.ty, &mut work)
        .unwrap();
    work.finish().unwrap();
    value
}

pub(super) fn finish_for_test(
    plan: &PhysicalPlanNode,
) -> Result<PhysicalPlan, ContractLoweringError> {
    let installation = installation![Numeric, Value, Collection, Window, Aggregate];

    Ok(lower_final_physical_plan(
        plan,
        version(),
        dop(),
        crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
        installation.clone(),
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )?
    .finish_observed(&crate::compiler::SqlCompileControl::unbounded())?
    .plan()
    .clone())
}

/// The one connector scan of a plan, read as a single instance.
pub(super) fn singleton_scan(columns: Vec<OutputColumn>) -> PhysicalPlanNode {
    let table = crate::planner::table::TableDef {
        name: "events".to_string(),
        columns: columns
            .iter()
            .map(|column| novarocks_catalog_types::schema::ColumnDef {
                name: column.name.clone(),
                data_type: column.value_type.data_type().clone(),
                nullable: column.value_type.nullable(),
                write_default: None,
                logical_type: None,
            })
            .collect(),
        iceberg_row_lineage_metadata_columns: Vec::new(),
        source: crate::planner::table::ScanSource::Sql(crate::planner::table::SqlScanSource::new(
            crate::binding::SqlTableBindingId::new_for_test(71),
            crate::planner::table::SqlTableIdentity::try_new(
                "iceberg".to_string(),
                "db".to_string(),
                "events".to_string(),
            )
            .unwrap(),
            crate::planner::table::SqlScanKind::Data {
                version: crate::planner::table::SqlTableVersionSelector::Current,
            },
        )),
    };
    PhysicalPlanNode {
        kind: PhysicalPlanKind::Scan(
            crate::planner::physical::PhysicalScanNode::from(
                crate::planner::payload::PlanScanNode {
                    database: "db".to_string(),
                    table,
                    alias: None,
                    columns: columns.clone(),
                    predicates: Vec::new(),
                    required_columns: None,
                    mv_rewritten_from: None,
                },
            )
            .finalize_connector_read_occurrence(ConnectorReadOccurrenceId::new(0))
            .unwrap(),
        ),
        children: Vec::new(),
        output_columns: columns,
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    }
}

fn singleton_scan_reads(columns: &[OutputColumn]) -> FinalizedConnectorReadSet {
    let binding = crate::binding::SqlTableBindingId::new_for_test(71);
    let needs = columns
        .iter()
        .enumerate()
        .map(|(ordinal, column)| {
            let ty = value_type(column);
            let connector_type =
                novarocks_connector_types::connector_type_for_value_type(&ty).unwrap();
            ConnectorReadColumnNeed::for_test(
                u32::try_from(ordinal).unwrap(),
                column.name.clone(),
                ty,
                connector_type,
            )
        })
        .collect::<Vec<_>>();
    let need = ConnectorReadNeed::exact_projection_for_test(
        binding,
        ConnectorReadRelationNeed::Data {
            relation: TableIdentity::new("iceberg", "db", "events"),
            version: ConnectorReadVersionNeed::Current,
        },
        needs,
    );
    let connector = ConnectorReadBinding::new(
        CatalogHandle::new(
            CatalogName::parse("lakehouse").unwrap(),
            CatalogVersion::from_bytes([3; 32]),
        ),
        ConnectorName::parse("iceberg").unwrap(),
    );
    let payload = |category, bytes: Vec<u8>| {
        ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(
                connector.connector_name().clone(),
                connector.catalog_handle().clone(),
                category,
            ),
            bytes.into(),
        )
    };
    let contract = ConnectorReadStaticContract {
        sql_binding: binding,
        request: ConnectorReadRequestBinding::from_need(&need),
        read: ConnectorReadReference {
            binding: connector.clone(),
            input_version: ExactInputVersion::try_new([9]).unwrap(),
            relation: ConnectorReadRelationPayload::new(
                ConnectorReadRelationKind::Table,
                payload(ConnectorCodecCategory::ReadTable, vec![1]),
                payload(ConnectorCodecCategory::ReadView, vec![2]),
            ),
        },
        metadata_kind: None,
        selection_digest: [8; 32],
        schema: columns
            .iter()
            .enumerate()
            .map(|(ordinal, column)| {
                let ordinal = u32::try_from(ordinal).unwrap();
                ConnectorReadColumnFact::new(
                    ordinal,
                    ConnectorColumnReference {
                        column_payload: payload(
                            ConnectorCodecCategory::ReadColumn,
                            ordinal.to_be_bytes().to_vec(),
                        ),
                    },
                    value_type(column),
                )
            })
            .collect(),
        predicates: Box::default(),
        limit: ConnectorReadLimitFact::NotRequested,
        provided_properties: ProjectedReadProperties {
            distribution: ProjectedReadDistribution::Singleton,
            ordering: Box::default(),
        },
        coverage_evidence: Box::default(),
    };
    FinalizedConnectorReadSet::single_for_test(binding, ConnectorReadOccurrenceId::new(0), contract)
}

/// Finish a plan that reads its one [`singleton_scan`].
pub(super) fn finish_with_scan_for_test(
    plan: &PhysicalPlanNode,
) -> Result<PhysicalPlan, ContractLoweringError> {
    let mut pending = vec![plan];
    let scan = loop {
        let node = pending.pop().expect("the plan reads one scan");
        if matches!(node.kind, PhysicalPlanKind::Scan(_)) {
            break node;
        }
        pending.extend(&node.children);
    };
    let installation = installation![Numeric, Value, Collection, Window, Aggregate];
    Ok(lower_final_physical_plan_with_connector_reads(
        plan,
        version(),
        dop(),
        singleton_scan_reads(&scan.output_columns),
        crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
        installation.clone(),
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )?
    .finish_observed(&crate::compiler::SqlCompileControl::unbounded())?
    .plan()
    .clone())
}

pub(super) fn partition_affinity() -> ConnectorWriteLayoutPreference {
    use novarocks_connector_types::{ConnectorWriteBinding, ConnectorWriteFieldToken};
    let connector = ConnectorName::parse("iceberg").unwrap();
    let selected_catalog_name = CatalogName::parse("warehouse").unwrap();
    let catalog = CatalogHandle::new(
        selected_catalog_name.clone(),
        CatalogVersion::from_bytes([9; 32]),
    );
    let binding = ConnectorWriteBinding::new(catalog.clone(), connector.clone());
    let recipe = ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(connector, catalog, ConnectorCodecCategory::WriteLayout),
        vec![7].into(),
    );
    let token = ConnectorWriteFieldToken::from_bytes([1; 32]);
    ConnectorWriteLayoutPreference::PartitionAffinity {
        inputs: vec![token],
        recipe: ConnectorWriteLayoutRecipeDraft::try_new(binding, recipe, vec![token]).unwrap(),
    }
}

pub(super) fn sorted_input(
    child: PhysicalPlanNode,
    analytic_partition_by: Vec<TypedExpr>,
    items: Vec<SortItem>,
) -> PhysicalPlanNode {
    PhysicalPlanNode {
        kind: PhysicalPlanKind::Sort(crate::planner::payload::PlanSortNode {
            for_window: false,
            items,
            analytic_partition_by,
            output_columns: child.output_columns.clone(),
            offset: None,
            partition_limit: None,
            topn_type: None,
            distributed: false,
        }),
        output_columns: child.output_columns.clone(),
        children: vec![child],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    }
}

pub(super) fn sort_item(column: &OutputColumn, asc: bool, nulls_first: bool) -> SortItem {
    SortItem {
        expr: column_ref(column),
        asc,
        nulls_first,
    }
}

pub(super) fn assert_runtime_filter_attachments_match_endpoints(plan: &PhysicalPlan) {
    let actual = plan
        .fragments()
        .values()
        .flat_map(|fragment| {
            fragment
                .runtime_filters()
                .iter()
                .map(move |filter| (fragment.id(), *filter))
        })
        .collect::<BTreeSet<_>>();
    let expected = plan
        .runtime_filters()
        .values()
        .flat_map(|filter| {
            std::iter::once(filter.producer.endpoint.fragment)
                .chain(
                    filter
                        .consumers
                        .iter()
                        .map(|consumer| consumer.endpoint.fragment),
                )
                .map(move |fragment| (fragment, filter.id))
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(actual, expected);
}

pub(super) fn with_cost(
    mut plan: PhysicalPlanNode,
    [cpu_cost, memory_cost, network_cost]: [f64; 3],
) -> PhysicalPlanNode {
    plan.stats.cost_estimate = Some(crate::planner::physical::PlannerCostEstimate {
        cpu_cost,
        memory_cost,
        network_cost,
        known: Default::default(),
    });
    plan
}

/// The estimates recorded on the node that receives each edge.
pub(super) fn receiver_estimates(plan: &PhysicalPlan) -> BTreeMap<EdgeId, Option<String>> {
    plan.edges()
        .values()
        .map(|edge| {
            let subject = novarocks_physical_plan::AnnotationSubject::Node(
                edge.destination.fragment,
                edge.destination.node,
            );
            let mut texts = plan.annotations().iter().filter(|annotation| {
                annotation.subject == subject
                    && annotation.key.as_ref() == crate::explain::estimates::ESTIMATES_KEY
            });
            let text = texts.next().map(|annotation| annotation.value.to_string());
            assert!(texts.next().is_none(), "one estimate per node");
            (edge.id, text)
        })
        .collect()
}

/// These binding fixtures already supply the complete sort as a physical child.
pub(super) fn direct_window() -> Option<Box<crate::planner::physical::LocalWindowPlan>> {
    Some(Box::new(crate::planner::physical::LocalWindowPlan {
        width: novarocks_physical_plan::PipelineWidth::One,
        effective_keys: vec![],
        hash_keys: vec![],
        exchange: None,
        exchange_cost: None,
        sort: None,
        row_number: None,
        ordering: Vec::new(),
        known_prefix: 0,
    }))
}
