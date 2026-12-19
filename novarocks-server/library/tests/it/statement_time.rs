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

#[path = "../support/pooled_runtime.rs"]
mod pooled_runtime;
#[path = "../support/worker_preparation.rs"]
mod worker_preparation;

use arrow::{
    array::{Array, FixedSizeBinaryArray, Float64Array},
    datatypes::DataType,
    record_batch::RecordBatch,
};
use novarocks_execution::runtime::{
    query_memory::QueryMemoryBinding, scalar_memory::test_support::RuntimeScalarFrameForTest,
};
use novarocks_expression_types::ExprKind;
use novarocks_functions::{
    FunctionResultType,
    authoring::{ExactPattern, TEMPORAL_SYNTAX_NAME, TemporalSyntax},
};
use novarocks_memory::ExternalRef;
use novarocks_scalar_types::{
    SemanticParameterRef as Ref, SemanticParameterValue as Param, StatementStartUtc,
    StatementTimeEnvironment, TemporalPrecision as Precision, TemporalType, TemporalValue,
    TimeZoneKey,
};
use novarocks_test_compile_to_execute::{
    compiler_results::source_packages, programs::compiled_roots,
};
use std::sync::Arc;

const NOW: &str = "builtin.scalar/now/v1";
const CLOCK: &str = "builtin.scalar/__temporal_statement_syntax/v1";
const EPOCH: &str = "builtin.scalar/from_unixtime/v1";

#[test]
fn frozen_statement_time_survives_independent_worker_preparations() {
    let _allocator = novarocks_server_application::memory_observation::snapshot();
    let start = StatementStartUtc::try_new(1_704_067_200, 123_456_789).unwrap();
    let zone = TimeZoneKey::parse("America/New_York").unwrap();
    let semantics = novarocks_sql::sql_mode::SqlSemanticSettings::default().with_statement_time(
        StatementTimeEnvironment {
            start,
            zone,
            locale: novarocks_scalar_types::TemporalLocale::English,
        },
    );
    let source = novarocks_sql_testkit::sql_source_with_semantics_in(
        novarocks_builtin_functions::testkit::shared_installed_builtin_owner_catalogue(),
        "SELECT now(), CURRENT_TIMESTAMP(12), from_unixtime(k)
         FROM (VALUES (DOUBLE '0.0'), (DOUBLE '1.0')) AS t(k)",
        DataType::Float64,
        semantics,
    );
    let clock = ExactPattern::Syntax(TemporalSyntax::CurrentTimestamp)
        .identity()
        .unwrap();
    let packages = source_packages(&source);
    let candidate = packages
        .values()
        .find(|package| {
            package.fragment().nodes().values().any(|node| {
                let Some(unit) = node.expressions.as_ref() else {
                    return false;
                };
                let mut found = [false; 3];
                for (root, id) in unit.roots().iter().zip(unit.root_use_ids()) {
                    let definition = unit.definition(root.definition).unwrap();
                    let ExprKind::FunctionCall { function, args } = &definition.kind else {
                        continue;
                    };
                    let index = match function.function_id.as_str() {
                        NOW => 0,
                        CLOCK if function.overload == clock => 1,
                        EPOCH => {
                            let [arg] = args.as_ref() else { continue };
                            if !matches!(unit.definition(*arg).unwrap().kind, ExprKind::Value(_)) {
                                continue;
                            }
                            2
                        }
                        _ => continue,
                    };
                    let expected: &[Ref] = if index == 2 {
                        &[Ref::STATEMENT_TIME_ZONE]
                    } else {
                        &[Ref::STATEMENT_START, Ref::STATEMENT_TIME_ZONE]
                    };
                    assert_eq!(&*unit.claims()[id].effects.environment, expected);
                    found[index] = true;
                }
                found == [true; 3]
            })
        })
        .expect("unfolded clock and epoch projection over the original column");
    let execution = novarocks_execution_types::QueryExecutionId::new(
        novarocks_execution_types::QueryId::new(414, 415),
        novarocks_execution_types::AttemptId::new(1).unwrap(),
    )
    .unwrap();
    let (bytes, topology) = worker_preparation::encode_singleton_stream(candidate, execution);
    for _ in 0..2 {
        use novarocks_memory::{AttemptMemoryLimit, LocalMemoryManager, MemoryConsumer};
        let manager = Arc::new(LocalMemoryManager::for_worker(64 << 20, 0, 12 << 20).unwrap());
        let query = manager
            .open_query(ExternalRef::new(414, 415), None)
            .unwrap();
        let owner = query
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Named("RuntimeFilter"),
            )
            .unwrap();
        let binding = QueryMemoryBinding::for_worker_context(execution, &manager, owner).unwrap();

        let (runtime, _pump) = pooled_runtime::pooled_runtime_for_names(
            manager.clone(),
            &["now", TEMPORAL_SYNTAX_NAME, "from_unixtime"],
        );
        let result = worker_preparation::observe_preparation(
            &binding,
            manager.clone(),
            bytes.clone(),
            topology.clone(),
            runtime.clone(),
        );
        assert!(result.installed && result.refusal.is_none());
        let program = result.program.unwrap();
        let binding = binding.for_task(1).unwrap();
        let mut checked = [false; 3];
        for (site, unit, root) in compiled_roots(&program) {
            let Some(call) = unit.calls().get(&root.use_id) else {
                continue;
            };
            let contract = call.call_contract();
            let (index, precision, picos) = match contract.function_id().as_str() {
                NOW => (
                    0,
                    Precision::DEFAULT,
                    [1_704_067_200_123_000_000_000i128; 2],
                ),
                CLOCK if contract.selected().overload == clock => (
                    1,
                    Precision::PICOSECONDS,
                    [1_704_067_200_123_456_789_000; 2],
                ),
                EPOCH => (2, Precision::DEFAULT, [0, 1_000_000_000_000]),
                _ => continue,
            };
            let params = contract.parameters().entries().values().collect::<Vec<_>>();
            if index == 2 {
                assert_eq!(&*contract.effects().environment, [Ref::STATEMENT_TIME_ZONE]);
                assert_eq!(params, [&Param::TimeZone(zone)]);
            } else {
                assert_eq!(
                    &*contract.effects().environment,
                    [Ref::STATEMENT_START, Ref::STATEMENT_TIME_ZONE]
                );
                assert_eq!(
                    params,
                    [&Param::StatementStartUtc(start), &Param::TimeZone(zone)]
                );
            }
            let FunctionResultType::Scalar(result) = &contract.selected().result_type else {
                panic!("expected scalar result")
            };
            let ty = result.value_type().temporal().unwrap();
            assert_eq!(ty, TemporalType::TimestampWithTimeZone(precision));
            let input = RecordBatch::try_new(
                unit.scopes()[0].schema().clone(),
                vec![Arc::new(Float64Array::from(vec![0., 1.]))],
            )
            .unwrap();
            let mut frame = RuntimeScalarFrameForTest::try_new_with_allocation_host(
                program.clone(),
                site,
                runtime.clone(),
                pooled_runtime::task(&binding),
                Some(binding.clone()),
            )
            .unwrap();
            let output = binding
                .run_attributed(|| frame.evaluate(&input).unwrap())
                .unwrap();
            binding.check_publication().unwrap();
            let values = output
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap();
            assert_eq!(values.len(), 2);
            for (i, expected) in picos.into_iter().enumerate() {
                assert!(!values.is_null(i));
                let TemporalValue::TimestampWithTimeZone {
                    instant,
                    zone: actual_zone,
                } = TemporalValue::from_fixed_carrier(ty, values.value(i)).unwrap()
                else {
                    panic!("expected a zoned timestamp")
                };
                assert_eq!(actual_zone, zone);
                assert_eq!(instant.as_picos(), expected);
            }
            checked[index] = true;
        }
        assert_eq!(checked, [true; 3]);
        runtime.shutdown_driver_execution().unwrap();
        drop(program);
        drop(binding);
        drop(runtime);
        assert_eq!(query.accounted_bytes(), 0);
        assert_eq!(manager.pool().unwrap().residual_bytes(), 0);
    }
}
