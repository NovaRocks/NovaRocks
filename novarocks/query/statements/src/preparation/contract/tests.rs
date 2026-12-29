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

use super::{ResolvedQueryOptions, completed_plan_dop_domain};

use novarocks_execution_types::query_options::QueryOptions;

#[test]
fn typed_task_and_root_fetch_failures_preserve_engine_identity_without_text_inference() {
    use novarocks_failure_types::FailureProjection;
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let query = novarocks_execution_types::QueryExecutionId::new(
        novarocks_execution_types::QueryId::new(31, 32),
        novarocks_execution_types::AttemptId::new(1).unwrap(),
    )
    .unwrap();
    let identity = novarocks_execution_types::TaskIdentity::new(
        query,
        novarocks_execution_types::StageId::new(1).unwrap(),
        novarocks_execution_types::TaskId::new(1).unwrap(),
        backend,
    );
    for original in [
        novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(
            "FULL OUTER hash join".into(),
        ),
        novarocks_plan_codec::PhysicalEncodeError::Invalid("FULL OUTER hash join".into()),
    ] {
        let fact = original.failure_fact();
        let selected = novarocks_coordination_types::SelectedTaskTermination::new(
            identity,
            novarocks_execution_types::TerminationDetail::Failed(
                novarocks_execution_types::TaskFailure::new_in_phase(
                    fact,
                    novarocks_execution_types::SafeDetail::truncating("FULL OUTER hash join"),
                    novarocks_execution_types::TaskFailurePhase::Preparation,
                ),
            ),
        );
        let input =
            crate::execution_error::ExecutionFailureInput::from_selected_task(&selected).unwrap();
        let error = super::DistributedQueryError::from_execution(input.clone());
        assert_eq!(error.clone().into_execution_failure_input(), input);
        let observed =
            novarocks_coordination::delivery::RootResultFetchFailure::fatal(input.clone());
        let error = super::DistributedQueryError::from_execution(observed.input().clone());
        assert_eq!(error.into_execution_failure_input(), input);
    }
}

#[test]
fn completion_missing_pure_implementation_preserves_only_its_sql_descriptor() {
    use novarocks_functions::{FunctionBindingError, FunctionOverloadId};
    use novarocks_scalar_types::CompileControlError;
    use novarocks_sql::{analyze_error::AnalyzeError, compiler::SqlCompileError};

    let compile = SqlCompileError::from(FunctionBindingError::UnavailableImplementation(
        FunctionOverloadId::try_new("fixture/completion/missing-pure").unwrap(),
    ));
    let SqlCompileError::Analyze(ref analyze) = compile else {
        panic!("missing pure implementation must retain SQL analysis identity");
    };
    let expected = analyze.to_user_error(None).to_string();
    let failure = super::DistributedQueryError::from_compile(compile);
    assert_eq!(failure.to_string(), expected);
    assert!(
        failure
            .to_string()
            .starts_with("[sql.analyze.unavailable_implementation] ")
    );
    assert_eq!(failure.compile_control_error(), None);

    let ordinary = super::DistributedQueryError::from_compile(SqlCompileError::Analyze(
        AnalyzeError::internal("unsupported diagnostic"),
    ));
    assert_eq!(ordinary.to_string(), "unsupported diagnostic");
    assert_eq!(ordinary.compile_control_error(), None);
    for control in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let failure = super::DistributedQueryError::from_compile(SqlCompileError::Analyze(
            AnalyzeError::control(control.clone()),
        ));
        assert_eq!(failure.compile_control_error(), Some(control));
    }
}

#[test]
fn encode_capability_refusal_is_not_a_contract_violation() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    for original in [
        novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability("CTE multicast".into()),
        novarocks_plan_codec::PhysicalEncodeError::Invalid("unsupported diagnostic".into()),
    ] {
        let expected = original.failure_fact();
        let error = super::DistributedQueryError::from_encode(original);
        assert_eq!(error.execution_failure().unwrap().fact(), expected);
        assert_eq!(
            error.clone().into_execution_failure_input().fact(),
            expected
        );
        assert!(
            error
                .domain_source
                .as_ref()
                .unwrap()
                .downcast_ref::<novarocks_plan_codec::PhysicalEncodeError>()
                .is_some()
        );
        assert_eq!(
            expected.class(),
            match error
                .domain_source
                .as_ref()
                .unwrap()
                .downcast_ref::<novarocks_plan_codec::PhysicalEncodeError>()
                .unwrap()
            {
                novarocks_plan_codec::PhysicalEncodeError::UnsupportedCapability(_) =>
                    FailureClass::Unsupported,
                novarocks_plan_codec::PhysicalEncodeError::Invalid(_) => FailureClass::Invariant,
                other => panic!("unexpected author: {other}"),
            }
        );
    }
}

#[test]
fn only_explicit_requests_cap_worker_parallelism() {
    let mut options = QueryOptions {
        coordinator_task_concurrency: Some(4),
        ..Default::default()
    };
    let local = completed_plan_dop_domain(Some(&options)).unwrap();
    assert_eq!(local.requested, 4);
    assert_eq!(local.domain.select(10).unwrap(), 10);
    options.task_concurrency = Some(4);
    let explicit = completed_plan_dop_domain(Some(&options)).unwrap();
    assert_eq!(explicit.domain.select(10).unwrap(), 4);
    options.task_concurrency = Some(1);
    assert_eq!(
        completed_plan_dop_domain(Some(&options))
            .unwrap()
            .domain
            .max,
        1
    );
    let auto = completed_plan_dop_domain(None).unwrap();
    assert!(auto.requested >= 2);
    assert_eq!(auto.domain.max, novarocks_physical_plan::MAX_PIPELINE_DOP);
}

#[test]
fn resolution_preserves_explicit_execution_settings() {
    let options = QueryOptions {
        query_max_run_time_ms: Some(60_000),
        enable_profile: true,
        runtime_profile_report_interval: Some(7),
        task_concurrency: Some(8),
        max_drivers_per_task: Some(3),
        coordinator_task_concurrency: None,
        query_memory_limit_per_node_bytes: Some(1 << 20),
        runtime_filter_scan_wait_time_ms: Some(250),
        runtime_filter_wait_timeout_ms: Some(5000),

        enable_join_runtime_bitset_filter: Some(false),
        global_runtime_filter_build_max_size: Some(1 << 19),
        orc_use_column_names: true,
        enable_file_metacache: true,
        enable_file_pagecache: true,
        cache: novarocks_execution_types::query_options::QueryCacheOptions {
            enable_scan_datacache: true,
            enable_populate_datacache: true,
            enable_datacache_async_populate_mode: true,
            enable_datacache_io_adaptor: true,
            enable_cache_select: true,
            datacache_evict_probability: Some(75),
            datacache_priority: Some(2),
            datacache_ttl_seconds: Some(3600),
            datacache_sharing_work_period: Some(10),
        },
    };
    let resolved = ResolvedQueryOptions::from_upstream(Some(options));
    let runtime = resolved.runtime_options();

    assert_eq!(runtime.query_max_run_time_ms, Some(60_000));
    assert!(runtime.enable_profile);
    assert_eq!(runtime.runtime_profile_report_interval, Some(7));
    assert_eq!(runtime.task_concurrency, Some(8));
    assert_eq!(runtime.query_memory_limit_per_node_bytes, Some(1 << 20));
    assert_eq!(runtime.runtime_filter_scan_wait_time_ms, Some(250));
    assert_eq!(runtime.runtime_filter_wait_timeout_ms, Some(5000));

    assert_eq!(runtime.enable_join_runtime_bitset_filter, Some(false));
    assert_eq!(runtime.global_runtime_filter_build_max_size, Some(1 << 19));
    assert!(runtime.orc_use_column_names);
    assert!(runtime.enable_file_metacache);
    assert!(runtime.enable_file_pagecache);
    assert_eq!(runtime.cache.datacache_evict_probability, Some(75));
    assert_eq!(runtime.cache.datacache_priority, Some(2));
    assert_eq!(runtime.cache.datacache_ttl_seconds, Some(3600));
    assert_eq!(runtime.cache.datacache_sharing_work_period, Some(10));
}
#[test]
fn fragment_pipeline_dop_obeys_the_frozen_domain_without_changing_query_options() {
    use novarocks_physical_plan::PipelineDopDomain;

    let single_reader = PipelineDopDomain {
        min: 1,
        max: 1,
        requires_power_of_two: false,
    };
    assert_eq!(
        super::select_fragment_pipeline_dop(single_reader, 8).expect("single reader"),
        1
    );
    let wider_fragment = PipelineDopDomain {
        min: 1,
        max: 6,
        requires_power_of_two: false,
    };
    assert_eq!(
        super::select_fragment_pipeline_dop(wider_fragment, 8).expect("bounded width"),
        6
    );
    let power_of_two = PipelineDopDomain {
        requires_power_of_two: true,
        ..wider_fragment
    };
    assert_eq!(
        super::select_fragment_pipeline_dop(power_of_two, 8).expect("power-of-two width"),
        4
    );
    assert!(super::select_fragment_pipeline_dop(single_reader, 0).is_err());
}

#[test]
fn fragment_submission_stays_in_the_planned_width_class() {
    use novarocks_physical_plan::{PipelineDopDomain, PipelineWidth};

    let allowed = PipelineDopDomain {
        min: 1,
        max: 4,
        requires_power_of_two: true,
    };
    let (one, serial) = allowed.freeze_width(1).unwrap();
    let (many, parallel) = allowed.freeze_width(4).unwrap();
    assert_eq!(one, PipelineWidth::One);
    assert_eq!(many, PipelineWidth::Many);
    assert_eq!(super::select_fragment_pipeline_dop(serial, 4).unwrap(), 1);
    assert_eq!(super::select_fragment_pipeline_dop(parallel, 4).unwrap(), 4);
    assert_eq!(super::select_fragment_pipeline_dop(parallel, 3).unwrap(), 2);
    assert!(super::select_fragment_pipeline_dop(parallel, 1).is_err());
}
