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

use std::sync::Arc;

use arrow::array::{Float64Array, Int32Array, StringArray};

use arrow::{array::ArrayRef, datatypes::DataType};
use novarocks_connector_types::ConnectorScalarValue;
use novarocks_execution::runtime_filter::evaluator::membership::evaluate_membership_rows;
use novarocks_execution::runtime_filter::*;

struct Query {
    data_type: DataType,
    null_matches: Result<bool, RuntimeFilterArtifactQueryError>,
    value_matches: Result<(), RuntimeFilterArtifactQueryError>,
}

impl RuntimeFilterArtifactQuery for Query {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn matches_null(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
        self.null_matches
    }

    fn has_non_null_matches(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
        Ok(true)
    }

    fn non_null_range_may_match(
        &self,
        _: &ConnectorScalarValue,
        _: &ConnectorScalarValue,
    ) -> Result<bool, RuntimeFilterArtifactQueryError> {
        Ok(true)
    }
}
impl MembershipBatchQuery for Query {
    fn probe(
        &self,
        values: MembershipValuesRef<'_>,
        hits: &mut [u64],
        _control: Option<&dyn KernelEvaluationControl>,
    ) -> Result<(), RuntimeFilterControlledQueryError> {
        let MembershipValuesRef::Int32(keys) = values else {
            panic!("expected integers")
        };
        self.value_matches?;
        for (word, chunk) in hits.iter_mut().zip(keys.chunks(64)) {
            *word = chunk.iter().enumerate().fold(0, |bits, (i, key)| {
                bits | (u64::from(matches!(*key, 4 | 199994)) << i)
            });
        }
        Ok(())
    }
}

fn query(data_type: DataType) -> Query {
    Query {
        data_type,
        null_matches: Ok(true),
        value_matches: Ok(()),
    }
}

#[test]
fn evaluates_nulls_and_derives_effect_only_from_evaluated_mask() {
    let input: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(2)]));
    let outcome = evaluate_membership_rows(
        RuntimeFilterBindingId::new(7),
        LogicalVersion::new(3),
        &query(DataType::Int32),
        &input,
    )
    .unwrap();

    let RuntimeFilterRowEvaluation::Evaluated {
        mask,
        logical_version,
        ..
    } = outcome.evaluation()
    else {
        panic!("expected evaluated outcome");
    };
    assert_eq!(
        mask.values().iter().collect::<Vec<_>>(),
        vec![false, true, false]
    );
    assert_eq!(*logical_version, LogicalVersion::new(3));
    let effect = outcome.effect().unwrap();
    assert_eq!(effect.binding_id(), RuntimeFilterBindingId::new(7));
    assert_eq!(effect.logical_version(), LogicalVersion::new(3));
    assert_eq!((effect.input_rows(), effect.output_rows()), (3, 1));
}

#[test]
fn unsupported_or_resource_query_is_fail_open_without_an_effect() {
    let input: ArrayRef = Arc::new(Int32Array::from(vec![1]));
    for (error, reason) in [
        (
            RuntimeFilterArtifactQueryError::Unsupported,
            RuntimeFilterRowNotEvaluatedReason::ArtifactQueryUnsupported,
        ),
        (
            RuntimeFilterArtifactQueryError::ResourceUnavailable,
            RuntimeFilterRowNotEvaluatedReason::ResourceUnavailable,
        ),
    ] {
        let mut artifact = query(DataType::Int32);
        artifact.value_matches = Err(error);
        let outcome = evaluate_membership_rows(
            RuntimeFilterBindingId::new(1),
            LogicalVersion::new(9),
            &artifact,
            &input,
        )
        .unwrap();
        assert_eq!(
            outcome.evaluation(),
            &RuntimeFilterRowEvaluation::NotEvaluated {
                reason,
                observed_version: LogicalVersion::new(9),
            }
        );
        assert_eq!(outcome.effect(), None);
    }
}

#[test]
fn frozen_type_mismatch_and_contract_query_failure_are_fail_fast() {
    let input: ArrayRef = Arc::new(Int32Array::from(vec![1]));
    let mismatch = evaluate_membership_rows(
        RuntimeFilterBindingId::new(1),
        LogicalVersion::FIRST,
        &query(DataType::Int64),
        &input,
    )
    .unwrap_err();
    assert_eq!(
        mismatch.kind(),
        RuntimeFilterContractViolationKind::ContractMismatch
    );

    let mut artifact = query(DataType::Int32);
    artifact.value_matches = Err(RuntimeFilterArtifactQueryError::ContractViolation);
    let failure = evaluate_membership_rows(
        RuntimeFilterBindingId::new(1),
        LogicalVersion::FIRST,
        &artifact,
        &input,
    )
    .unwrap_err();
    assert_eq!(
        failure.kind(),
        RuntimeFilterContractViolationKind::ContractMismatch
    );
}

#[test]
fn unsupported_arrow_type_is_typed_not_evaluated() {
    let input: ArrayRef = Arc::new(arrow::array::BinaryArray::from(vec![b"one".as_slice()]));
    let outcome = evaluate_membership_rows(
        RuntimeFilterBindingId::new(1),
        LogicalVersion::new(4),
        &query(DataType::Binary),
        &input,
    )
    .unwrap();
    assert_eq!(
        outcome.evaluation(),
        &RuntimeFilterRowEvaluation::NotEvaluated {
            reason: RuntimeFilterRowNotEvaluatedReason::DataTypeUnsupported,
            observed_version: LogicalVersion::new(4),
        }
    );
}

#[test]
fn floating_values_are_forwarded_without_lossy_conversion() {
    struct FloatQuery(Query);
    impl RuntimeFilterArtifactQuery for FloatQuery {
        fn data_type(&self) -> &DataType {
            self.0.data_type()
        }
        fn matches_null(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
            self.0.matches_null()
        }
        fn has_non_null_matches(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
            self.0.has_non_null_matches()
        }

        fn non_null_range_may_match(
            &self,
            min: &ConnectorScalarValue,
            max: &ConnectorScalarValue,
        ) -> Result<bool, RuntimeFilterArtifactQueryError> {
            self.0.non_null_range_may_match(min, max)
        }
    }
    impl MembershipBatchQuery for FloatQuery {
        fn probe(
            &self,
            values: MembershipValuesRef<'_>,
            hits: &mut [u64],
            _control: Option<&dyn KernelEvaluationControl>,
        ) -> Result<(), RuntimeFilterControlledQueryError> {
            assert!(matches!(values,MembershipValuesRef::Float64([x]) if x.is_nan()));
            hits[0] = 1;
            Ok(())
        }
    }

    let input: ArrayRef = Arc::new(Float64Array::from(vec![f64::NAN]));
    let outcome = evaluate_membership_rows(
        RuntimeFilterBindingId::new(1),
        LogicalVersion::FIRST,
        &FloatQuery(query(DataType::Float64)),
        &input,
    )
    .unwrap();
    assert_eq!(outcome.effect().unwrap().output_rows(), 1);
}

#[test]
fn utf8_slice_uses_validated_offsets_from_array_data() {
    struct Utf8Query(Query);
    impl RuntimeFilterArtifactQuery for Utf8Query {
        fn data_type(&self) -> &DataType {
            self.0.data_type()
        }
        fn matches_null(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
            self.0.matches_null()
        }
        fn has_non_null_matches(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
            self.0.has_non_null_matches()
        }

        fn non_null_range_may_match(
            &self,
            min: &ConnectorScalarValue,
            max: &ConnectorScalarValue,
        ) -> Result<bool, RuntimeFilterArtifactQueryError> {
            self.0.non_null_range_may_match(min, max)
        }
    }
    impl MembershipBatchQuery for Utf8Query {
        fn probe(
            &self,
            values: MembershipValuesRef<'_>,
            hits: &mut [u64],
            _control: Option<&dyn KernelEvaluationControl>,
        ) -> Result<(), RuntimeFilterControlledQueryError> {
            assert!(matches!(
                values,
                MembershipValuesRef::Utf8([Some("second"), Some("third")])
            ));
            hits[0] = 1;
            Ok(())
        }
    }

    let array: ArrayRef = Arc::new(StringArray::from(vec!["first", "second", "third"]));
    let input = array.slice(1, 2);
    let outcome = evaluate_membership_rows(
        RuntimeFilterBindingId::new(5),
        LogicalVersion::new(2),
        &Utf8Query(query(DataType::Utf8)),
        &input,
    )
    .unwrap();

    let RuntimeFilterRowEvaluation::Evaluated { mask, .. } = outcome.evaluation() else {
        panic!("expected evaluated outcome");
    };
    assert_eq!(mask.values().iter().collect::<Vec<_>>(), vec![true, false]);
}

#[test]
fn membership_preserves_position_multiplicity_and_null_policy() {
    let input: ArrayRef = Arc::new(Int32Array::from(vec![
        Some(4),
        Some(1),
        None,
        Some(199994),
        Some(4),
    ]));
    for (null_matches, positions) in [(false, vec![0, 3, 4]), (true, vec![0, 2, 3, 4])] {
        let mut q = query(DataType::Int32);
        q.null_matches = Ok(null_matches);
        let binding = RuntimeFilterBindingId::new(7);
        let version = LogicalVersion::new(3);
        let result = evaluate_membership_rows(binding, version, &q, &input).unwrap();
        let RuntimeFilterRowEvaluation::Evaluated { mask, .. } = result.evaluation() else {
            panic!("missing effect")
        };
        assert_eq!(mask.values().set_indices().collect::<Vec<_>>(), positions);
        let effect = result.effect().unwrap();
        assert_eq!(effect.binding_id(), binding);
        assert_eq!(effect.logical_version(), version);
        assert_eq!(
            (effect.input_rows(), effect.output_rows()),
            (5, positions.len() as u64)
        );
    }
}
