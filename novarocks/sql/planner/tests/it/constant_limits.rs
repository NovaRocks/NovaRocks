// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use arrow::datatypes::DataType;
use novarocks_constant_types::{ConstantError, ConstantPolicy};
use novarocks_expression::testkit::syntax_constants::{
    AdmissionControl as Control, assert_admission_trace, policy,
};
use novarocks_expression::typing::{LiteralValue, admit_syntax_constant};
use novarocks_scalar_types::{CompileControlError, FunctionValueType};
use novarocks_sql::compiler::SqlCompileError;

#[test]
fn syntax_constructor_policy_limits_are_exact_at_boundary_and_refuse_one_below() {
    let spelling = LiteralValue::String("retained payload".into());
    let declared = FunctionValueType::new(DataType::Utf8, false);
    for field in 0..10 {
        let set = |caps: &mut ConstantPolicy, n: u64| match field {
            0 => caps.max_rows = n,
            1 => caps.max_array_nodes = n,
            2 => caps.max_logical_elements = n,
            3 => caps.max_retained_buffer_bytes = n,
            4 => caps.max_type_depth = u32::try_from(n).unwrap(),
            5 => caps.max_type_nodes = n,
            6 => caps.max_metadata_bytes = n,
            7 => caps.max_library_validation_work = n,
            8 => caps.max_library_validation_bytes = n,
            _ => caps.max_dictionary_depth = u32::try_from(n).unwrap(),
        };
        let upper = match field {
            0 => 4,
            1 => 16,
            2 => 64,
            4 | 9 => 64,
            5 => 64,
            6 => 65536,
            7 | 8 => 64 << 20,
            _ => 8 << 20,
        };
        let mut lo = 0;
        let mut hi = upper;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let mut caps = policy();
            set(&mut caps, mid);
            if admit_syntax_constant(&spelling, &declared, caps, &Control::new(None)).is_ok() {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        let mut exact = policy();
        set(&mut exact, lo);
        assert_admission_trace(&spelling, &declared, exact, true, false);
        // A non-dictionary has a genuine zero dictionary-depth boundary.
        if lo != 0 {
            let mut below = policy();
            set(&mut below, lo - 1);
            assert!(matches!(
                admit_syntax_constant(&spelling, &declared, below, &Control::new(None)),
                Err(ConstantError::Limit(_))
            ));
            assert_admission_trace(&spelling, &declared, below, false, false);
        }
    }
    // Preserve the original scalar one-row factory boundary and originating
    // source fact at the current syntax owner, before any outer footer.
    use novarocks_failure_types::{FailureClass, FailureProjection, domain};
    let declared = FunctionValueType::new(DataType::Int64, false);
    let syntax = LiteralValue::Int(7);
    let exact = novarocks_constant_types::ConstantValidation::bounded(
        novarocks_constant_types::ConstantPolicy {
            max_rows: 1,
            ..policy()
        },
    );
    assert_eq!(
        admit_syntax_constant(&syntax, &declared, exact, &Control::new(None))
            .unwrap()
            .try_i64()
            .unwrap(),
        Some(7)
    );
    let low = novarocks_constant_types::ConstantValidation::bounded(
        novarocks_constant_types::ConstantPolicy {
            max_rows: 0,
            ..policy()
        },
    );
    let baseline = Control::new(None);
    let source = admit_syntax_constant(&syntax, &declared, low, &baseline).unwrap_err();
    assert!(matches!(source, ConstantError::Limit(_)));
    let expected = source.failure_fact();
    assert_eq!(expected.class(), FailureClass::Resource);
    assert_eq!(expected.reason().domain(), domain::CONSTANT.get());
    assert_eq!(expected.reason().code(), 2);
    let trace = baseline.into_trace();
    assert!(!trace.is_empty());
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let late = Control::new(Some((trace.len() + 1, cause.clone())));
        let actual = admit_syntax_constant(&syntax, &declared, low, &late).unwrap_err();
        assert_eq!(actual, source);
        let compiled = SqlCompileError::from(actual);
        assert_eq!(compiled.source_failure().unwrap().failure_fact(), expected);
        assert_eq!(late.into_trace(), trace);
        for at in 1..=trace.len() {
            let earlier = Control::new(Some((at, cause.clone())));
            assert!(
                matches!(admit_syntax_constant(&syntax, &declared, low, &earlier), Err(ConstantError::Control(actual)) if actual == cause)
            );
            assert_eq!(earlier.into_trace(), trace[..at]);
        }
    }
}
