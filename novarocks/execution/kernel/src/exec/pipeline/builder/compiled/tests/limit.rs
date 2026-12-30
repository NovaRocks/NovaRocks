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

//! Exercise withdrawal between aggregate result pages through compiled Drivers.
use super::super::{
    aggregate_fixture::{CallSpec, add_aggregate, bind, compile, finish, packages, values},
    family_fixture::{
        FixtureControl,
        constant_sources::{FragmentBuilder, PlanBuilder, Sources, decimal128},
    },
};
use super::{
    aggregate::{result_port, sum_catalog},
    time_slice::collect_profiled_batches,
};
use crate::exec::pipeline::binding::ScanBindings;
use arrow::array::Decimal128Array;
use arrow::datatypes::DataType;
use novarocks_connector_api::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_local_program::LocalProgram;
use novarocks_physical_plan::{
    AggregateCallId, AggregateGrouping, AggregatePhase, FragmentId, FragmentSink, LimitPhase,
    PlanVersionId, ValueOrigin,
};
use novarocks_scalar_types::{EvaluationDemand, FunctionValueType, SemanticParameters};
use std::{num::NonZeroU32, sync::Arc, time::Duration};

fn grouped_sum_limit(project: bool, limit: u64) -> Arc<LocalProgram> {
    let sources = Sources::new();
    let parameters = SemanticParameters::try_new([]).unwrap();
    let catalog = sum_catalog();
    let fragment = FragmentId::new(1);
    let mut builder = FragmentBuilder::new(fragment, &sources);
    let source = builder.reserve_node_id().unwrap();
    // A delayed overflow must originate in finalization, after input is consumed.
    let max = 10_i128.pow(38) - 1;
    let rows = [1, 2, 3, max, max].map(|v| vec![decimal128(v)]);
    let ty = FunctionValueType::new(DataType::Decimal128(38, 0), false);
    let columns = values(&mut builder, source, std::slice::from_ref(&ty), &rows);
    let sum = bind(&catalog, "sum", std::slice::from_ref(&ty));
    let (mut input, fields) = add_aggregate(
        &mut builder,
        source,
        &columns,
        &[CallSpec {
            bound: &sum,
            phase: AggregatePhase::Single,
            id: AggregateCallId::new(1),
            arguments: columns.to_vec(),
            distinct: false,
        }],
        AggregateGrouping::Complete,
    );
    let types = [ty, sum.result_type()];
    if project {
        let node = builder.reserve_node_id().unwrap();
        let mut expressions = Vec::new();
        let mut outputs = Vec::new();
        for (field, ty) in fields.into_iter().zip(&types) {
            let unit = builder.unit(node).unwrap();
            let definition = unit.add(None, ty.clone(), ExprKind::input(field)).unwrap();
            let root = unit
                .root(definition, EvaluationDemand::Value, RootScope::Port(0))
                .unwrap();
            let value = builder
                .add_value(ty.clone(), ValueOrigin::Expr { node, root })
                .unwrap();
            expressions.push((root, value));
            outputs.push(value);
        }
        builder
            .add_project(node, input, expressions.into(), outputs.into())
            .unwrap();
        input = node;
    }
    let root = builder.reserve_node_id().unwrap();
    builder
        .add_limit(root, input, Some(limit), 0, LimitPhase::Single)
        .unwrap();
    let only = finish(
        builder,
        root,
        FragmentSink::Result,
        1,
        &catalog,
        &parameters,
    );
    let port = result_port(fragment, only.nodes()[&root].output.clone(), &types);
    let mut plan = PlanBuilder::new(PlanVersionId::try_new([97; 16]).unwrap(), &sources)
        .with_semantic_parameters(parameters);
    plan.add_fragment(only).unwrap();
    plan.set_result_port(port).unwrap();
    let plan = plan.finish_observed(&FixtureControl).unwrap();
    compile(
        packages(&plan).remove(&fragment).unwrap(),
        &catalog,
        1,
        true,
    )
}

#[test]
fn limit_withdrawal_can_skip_only_unrequested_sum_pages() {
    for (project, limit, rows) in [
        (false, 1, 3),
        (true, 1, 3),
        (false, 4, 3),
        (true, 4, 3),
        (false, 1, 4),
        (true, 1, 4),
    ] {
        let program = grouped_sum_limit(project, limit);
        for slice in [Duration::ZERO, Duration::from_secs(30)] {
            let policy = ScanOutputPolicy {
                max_rows: NonZeroU32::new(rows).unwrap(),
                ..ENGINE_OUTPUT_POLICY
            };
            let profile = crate::runtime::profile::Profiler::new("SUM withdrawal");
            let result = collect_profiled_batches(
                &program,
                policy,
                ScanBindings::default(),
                slice,
                Some(profile.clone()),
            );
            let emitted = profile
                .children()
                .into_iter()
                .flat_map(|pipeline| pipeline.children())
                .flat_map(|driver| driver.children())
                .find(|operator| operator.name().starts_with("LIMIT"))
                .expect("single LIMIT operator")
                .get_child("CommonMetrics")
                .unwrap()
                .counter_value("PullRowNum")
                .unwrap();
            // Admission only queues input. On this single driver LIMIT debits
            // its budget and emits rows in the same step, with no OFFSET.
            assert_eq!(
                result.is_ok(),
                emitted == limit as i64,
                "project={project} limit={limit} rows={rows} slice={slice:?} emitted={emitted}"
            );
            match result {
                Ok(delivery) => {
                    assert_eq!((limit, rows), (1, 3));
                    assert_eq!(delivery.eof, 1);
                    assert_eq!(delivery.chunks.len(), 1);
                    let columns = delivery.chunks[0].columns();
                    assert_eq!(columns.len(), 2);
                    for column in columns {
                        let values = column.as_any().downcast_ref::<Decimal128Array>().unwrap();
                        assert!(values.iter().eq([Some(1)]));
                    }
                }
                Err(error) => {
                    assert!(
                        project || limit > 3 || rows > 3,
                        "direct Limit must retire its input: {error}"
                    );
                    assert!(
                        error
                            .to_string()
                            .contains("sum result overflows DECIMAL(38)"),
                        "{error}"
                    );
                }
            }
        }
    }
}

#[test]
fn partial_limit_after_filter_and_project_sends_its_own_window_to_final_gather() {
    let (inputs, outputs, result) = super::super::topn_split_tests::filtered_limit_stages();
    for (input, output) in inputs.iter().zip(&outputs) {
        assert!(input.len() > 3);
        assert_eq!(output.len(), 3);
        assert!(output.iter().all(|row| input.contains(row)));
    }
    let sent = outputs.concat();
    assert_eq!(result.len(), 2);
    assert_ne!(result[0], result[1]);
    assert!(result.iter().all(|row| sent.contains(row)));
}
