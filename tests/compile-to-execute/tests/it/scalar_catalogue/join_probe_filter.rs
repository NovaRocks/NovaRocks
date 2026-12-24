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
//! Permanent original SQL dependency witness for probe-key runtime filters.
use crate::compiler_results::compiler_results;
use arrow::datatypes::DataType;
use novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue;
use novarocks_physical_plan::RuntimeFilterConsumerTarget;
use novarocks_sql_testkit::packages::source_packages;
use novarocks_sql_testkit::{fixture_optimizer_settings, sql_source_with_optimizer_settings_in};

fn sources(require_probe: bool) -> Vec<novarocks_sql::compiler::SqlAuthoredPhysicalPlan> {
    let original = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../sql/correctness/filter/sql/filter_multiple_subqueries.sql"
    ));
    let selects = &original[original.find("-- query 2\n").unwrap()..];
    let queries = selects
        .split(';')
        .map(|statement| {
            statement
                .lines()
                .filter(|line| !line.trim_start().starts_with("--"))
                .collect::<Vec<_>>()
                .join("\n")
                .trim()
                .to_owned()
        })
        .filter(|statement| !statement.is_empty())
        .collect::<Vec<_>>();
    assert_eq!(queries.len(), 5);
    queries
        .into_iter()
        .map(|statement| {
            assert!(statement.starts_with("SELECT"));
            let mut settings = fixture_optimizer_settings();
            if require_probe {
                // Keep the original SQL and let the compiler exercise the consumer
                // even when the estimated reduction falls below the normal RF gate.
                settings.rf_probe_min_selectivity = Some(0.0);
            }
            sql_source_with_optimizer_settings_in(
                crate::fixtures::product_functions(),
                &statement.replace("${case_db}", "fixture"),
                &[("id", DataType::Int64), ("v", DataType::Int64)],
                settings,
            )
        })
        .collect()
}

#[test]
fn join_probe_filter_actual_original_sql_full_target_contract() {
    let mut probes = 0;
    for (query, source) in sources(true).into_iter().enumerate() {
        for (id, filter) in source.plan().runtime_filters() {
            for consumer in &filter.consumers {
                eprintln!(
                    "original subquery query={} filter={id:?} consumer={consumer:?} contract={filter:?}",
                    query + 2
                );
                if matches!(
                    consumer.target,
                    RuntimeFilterConsumerTarget::JoinProbeKey { .. }
                ) {
                    probes += 1;
                }
            }
        }
    }
    assert!(
        probes > 0,
        "original required SQL must exercise the missing probe-key consumer"
    );
}

#[test]
fn join_probe_filter_actual_original_sql_complete_compilation() {
    let functions = installed_builtin_owner_catalogue();
    for source in sources(false).into_iter().chain(sources(true)) {
        for (fragment, result) in compiler_results(&source, &functions) {
            result
                .unwrap_or_else(|error| panic!("original subquery fragment {fragment:?}: {error}"));
        }
    }
}

#[test]
fn join_probe_owned_actual_sql_compiler_every_callback_preserves_three_causes() {
    use crate::compiler_results::{compile_options, validate_package};
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
    use std::sync::Mutex;
    struct Trace {
        events: Mutex<Vec<(CompilePhase, u32)>>,
        refusal: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Trace {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            let mut events = self.events.lock().unwrap();
            let at = events.len();
            events.push((phase, units));
            if let Some((stop, cause)) = self.refusal.clone()
                && at == stop
            {
                return Err(cause);
            }
            Ok(())
        }
    }
    let functions = installed_builtin_owner_catalogue();
    let source = sources(true).remove(0);
    let package = source_packages(&source)
        .into_iter()
        .find(|(_, package)| {
            package.cuts().runtime_filters.iter().any(|filter| {
                filter.consumers.iter().any(|c| {
                    matches!(
                        c.consumer.target,
                        RuntimeFilterConsumerTarget::JoinProbeKey { .. }
                    )
                })
            })
        })
        .expect("the original SQL authors a local join probe consumer")
        .1;
    let run = |control: &Trace| {
        novarocks_local_compiler::compile_fragment(
            validate_package(package.clone()),
            &functions,
            compile_options(),
            control,
        )
    };
    let baseline = Trace {
        events: Mutex::new(vec![]),
        refusal: None,
    };
    run(&baseline).unwrap();
    let events = baseline.events.lock().unwrap().clone();
    assert!(!events.is_empty());
    for at in 0..events.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Trace {
                events: Mutex::new(vec![]),
                refusal: Some((at, cause.clone())),
            };
            assert!(
                matches!(run(&control),Err(novarocks_local_compiler::FragmentCompileError::Control(actual)) if actual == cause)
            );
            assert_eq!(*control.events.lock().unwrap(), events[..=at]);
        }
    }
}
