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

use super::*;
use novarocks_functions::{FunctionArgument, FunctionValueType};
#[test]
fn approx_distinct_kernel_freezes_only_valid_exact_accuracy() {
    assert_eq!(fixed_distinct_precision(1, None).unwrap(), Some(11));
    assert_eq!(fixed_distinct_precision(2, None).unwrap(), None);
    struct Compile;
    impl PureCompileControl for Compile {
        fn checkpoint(
            &self,
            _: CompilePhase,
            _: u32,
        ) -> Result<(), novarocks_scalar_types::CompileControlError> {
            Ok(())
        }
    }

    let accuracy_type = FunctionValueType::new(DataType::Float64, true);
    let values = Float64Array::from(vec![
        Some(f64::NAN),
        Some(DEFAULT_ACCURACY),
        None,
        Some(MAX_ACCURACY.next_up()),
    ]);
    let pool = novarocks_functions::ConstantPool::try_new(
        Arc::new(arrow_schema::Field::new("e", DataType::Float64, true)),
        accuracy_type.clone(),
        values.to_data(),
        novarocks_functions::ConstantPolicy {
            max_rows: 4,
            max_array_nodes: 1,
            max_logical_elements: 4,
            max_retained_buffer_bytes: 1024,
            max_type_depth: 1,
            max_type_nodes: 1,
            max_dictionary_depth: 0,
            max_metadata_bytes: 1024,
            max_library_validation_work: 4 * 1024 * 1024,
            max_library_validation_bytes: 4 * 1024 * 1024,
        },
        CompilePhase::FunctionSpecialization,
        &Compile,
    )
    .unwrap();
    let input = FunctionArgument::Value {
        value_type: FunctionValueType::new(DataType::Int64, true),
        constant: None,
    };
    for (ordinal, expected) in [None, Some(11), None, None].into_iter().enumerate() {
        let argument = FunctionArgument::Value {
            value_type: accuracy_type.clone(),
            constant: Some(pool.value(ordinal as u32).unwrap()),
        };
        assert_eq!(
            fixed_distinct_precision(2, Some(&argument)).unwrap(),
            expected
        );
        let arguments = [input.clone(), argument];
        let bound = crate::catalogue::builtin_engine_function_catalog()
            .resolve_bound_user(
                "approx_distinct",
                novarocks_functions::FunctionKind::Aggregate,
                novarocks_functions::FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: 2,
                    expected_result_type: None,
                },
                &Compile,
            )
            .unwrap();
        let maintenance = novarocks_functions::AggregateMaintenanceContract::for_binding(
            &bound,
            false,
            novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
            Some(&arguments[1]),
        );
        match expected {
            Some(precision) => {
                assert_eq!(
                    maintenance.unwrap().components()[0].encoding,
                    novarocks_functions::AggregateMaintenanceEncoding::Sketch {
                        precision,
                        hash_identity: "trino-xxhash64-type-recipe-v2",
                    },
                );
            }
            None => assert_eq!(
                maintenance,
                Err(novarocks_functions::AggregateMaintenanceUnsupported::ApproximateDistinctAccuracy),
            ),
        }
    }
    for (accuracy, precision) in [(0.26, 4), (0.023, 11), (0.004_062_5, 16)] {
        assert_eq!(precision_for_accuracy(accuracy), Some(precision));
        assert_eq!(
            first_precision(2, Some(precision), accuracy).unwrap(),
            precision
        );
    }
    assert_eq!(first_precision(1, Some(11), f64::NAN).unwrap(), 11);
    for invalid in [
        MIN_ACCURACY.next_down(),
        MAX_ACCURACY.next_up(),
        f64::NAN,
        f64::NEG_INFINITY,
    ] {
        assert_eq!(precision_for_accuracy(invalid), None);
        assert!(first_precision(2, None, invalid).is_err());
    }
    assert!(first_precision(2, Some(16), 0.023).is_err());
}
