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

//! Local declared-artifact tests for the controlled evaluator policy. The
//! literal mask/effect oracle is independent of the row decoder; this is not
//! a Worker ordering oracle, a RPC lane or GLOBAL/physical-peak evidence.

use super::*;
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use crate::runtime::task::ExecutionFailureCause;
use crate::runtime::tracked_state_allocator::expression_allocation_host;
use crate::runtime_filter::{MembershipBatchQuery, MembershipValuesRef, RuntimeFilterFailure};
use arrow::array::{Int32Array, StringArray};
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

struct Control {
    calls: AtomicUsize,
    refuse_at: Option<usize>,
    work: AtomicUsize,
    refuse_after: Option<usize>,
    cause: KernelFailure,
}
impl Control {
    fn running() -> Self {
        Self {
            calls: AtomicUsize::new(0),
            refuse_at: None,
            work: AtomicUsize::new(0),
            refuse_after: None,
            cause: KernelFailure::Cancelled,
        }
    }
}
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        let ordinal = self.calls.fetch_add(1, Ordering::SeqCst);
        let done = self.work.fetch_add(units as usize, Ordering::SeqCst) + units as usize;
        if self.refuse_at == Some(ordinal) || self.refuse_after.is_some_and(|limit| done > limit) {
            Err(self.cause.clone())
        } else {
            Ok(())
        }
    }
    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("row evaluation never waits");
    }
}

#[derive(Clone)]
enum Verdict {
    Literals,
    Artifact(RuntimeFilterArtifactQueryError),
    Kernel(KernelFailure),
}
struct Query {
    data_type: DataType,
    installed: bool,
    verdict: Verdict,
    calls: AtomicUsize,
}
impl Query {
    fn literals() -> Self {
        Self {
            data_type: DataType::Utf8,
            installed: true,
            verdict: Verdict::Literals,
            calls: AtomicUsize::new(0),
        }
    }
    fn verdict(&self) -> Result<(), RuntimeFilterControlledQueryError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match &self.verdict {
            Verdict::Literals => Ok(()),
            Verdict::Artifact(cause) => Err((*cause).into()),
            Verdict::Kernel(cause) => Err(cause.clone().into()),
        }
    }
}
impl RuntimeFilterArtifactQuery for Query {
    fn data_type(&self) -> &DataType {
        &self.data_type
    }

    fn matches_null(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
        panic!("the controlled evaluator must not fall back to the old null port");
    }
    fn has_non_null_matches(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
        panic!("the controlled row policy needs no uncontrolled existence query");
    }

    fn non_null_range_may_match(
        &self,
        _: &ConnectorScalarValue,
        _: &ConnectorScalarValue,
    ) -> Result<bool, RuntimeFilterArtifactQueryError> {
        panic!("row evaluation must not query a connector range");
    }
}
impl crate::runtime_filter::RuntimeFilterOrderedQuery for Query {
    fn controlled_scalar_query(&self) -> Option<&dyn RuntimeFilterControlledScalarQuery> {
        self.installed.then_some(self)
    }
    fn non_null_value_may_match(
        &self,
        _: RuntimeFilterScalarRef<'_>,
    ) -> Result<bool, RuntimeFilterArtifactQueryError> {
        panic!("the controlled evaluator must not fall back to the old scalar port");
    }
}

impl RuntimeFilterControlledScalarQuery for Query {
    fn matches_null_controlled(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<bool, RuntimeFilterControlledQueryError> {
        control.checkpoint(1)?;
        self.verdict()?;
        Ok(true)
    }
    fn non_null_value_may_match_controlled(
        &self,
        value: RuntimeFilterScalarRef<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<bool, RuntimeFilterControlledQueryError> {
        control.checkpoint(1)?;
        self.verdict()?;
        let RuntimeFilterScalarRef::Utf8(value) = value else {
            panic!("the original decoder must preserve the declared UTF8 domain")
        };
        // This artifact declares these three literal members, not an ordered
        // comparator. The independent test mask below states the row oracle.
        Ok(matches!(value, "" | "海" | "a\0b"))
    }
}
fn input() -> ArrayRef {
    let original: ArrayRef = Arc::new(StringArray::from(vec![
        Some("unused-prefix"),
        None,
        Some(""),
        Some("海"),
        Some("a\0b"),
        Some("z"),
        Some("港"),
    ]));
    original.slice(1, 6)
}
fn tracker() -> Arc<LayoutProbe> {
    let tracker = LayoutProbe::new("controlled-row-evaluator");
    tracker.reject_above(64 << 20);
    tracker
}
fn evaluate(
    query: &Query,
    input: &ArrayRef,
    tracker: &Arc<LayoutProbe>,
    control: &Control,
) -> ExecutionResult<ControlledRowOutcome> {
    evaluate_rows_controlled(
        RuntimeFilterBindingId::new(7),
        LogicalVersion::new(3),
        query,
        input,
        expression_allocation_host(tracker.clone()),
        control,
    )
}

struct TextMembership;
impl RuntimeFilterArtifactQuery for TextMembership {
    fn data_type(&self) -> &DataType {
        &DataType::Utf8View
    }
    fn matches_null(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
        Ok(true)
    }
    fn has_non_null_matches(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
        Ok(true)
    }
    fn non_null_range_may_match(
        &self,
        _: &ConnectorScalarValue,
        _: &ConnectorScalarValue,
    ) -> Result<bool, RuntimeFilterArtifactQueryError> {
        panic!("unexpected range")
    }
}
impl MembershipBatchQuery for TextMembership {
    fn probe(
        &self,
        values: MembershipValuesRef<'_>,
        hits: &mut [u64],
        control: Option<&dyn KernelEvaluationControl>,
    ) -> Result<(), RuntimeFilterControlledQueryError> {
        let MembershipValuesRef::Utf8(text) = values else {
            panic!("expected text")
        };
        assert_eq!(text, [Some("海"), None, None, Some("unused")]);
        hits[0] = 1;
        control.unwrap().checkpoint(text.len() as u32)?;
        Ok(())
    }
}
#[test]
fn controlled_rows_use_the_installed_view_and_dictionary_layout() {
    use arrow::array::{DictionaryArray, StringViewArray};
    use arrow::datatypes::Int32Type;
    let tracker = tracker();
    let query = Query {
        data_type: DataType::Utf8View,
        ..Query::literals()
    };
    let order: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("海"),
        None,
        None,
        Some("unused"),
    ]));
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(2), Some(0), None, Some(1)]),
            Arc::new(StringArray::from(vec![None, Some("unused"), Some("海")])),
        )
        .unwrap(),
    );
    for carrier in [&order, &dictionary] {
        let membership = super::super::membership::evaluate_membership_rows_controlled(
            RuntimeFilterBindingId::new(7),
            LogicalVersion::FIRST,
            &TextMembership,
            carrier,
            expression_allocation_host(tracker.clone()),
            &Control::running(),
        )
        .unwrap();
        let RuntimeFilterRowEvaluation::Evaluated { mask, selected, .. } =
            membership.outcome().evaluation()
        else {
            panic!("expected text membership")
        };
        assert_eq!(*selected, 3);
        assert_eq!(
            mask.values().iter().collect::<Vec<_>>(),
            [true, true, true, false]
        );
        let result = evaluate(&query, carrier, &tracker, &Control::running()).unwrap();
        let RuntimeFilterRowEvaluation::Evaluated { mask, .. } = result.outcome().evaluation()
        else {
            panic!("the installed text artifact must evaluate both admitted carriers");
        };
        assert_eq!(
            mask.iter().collect::<Vec<_>>(),
            [Some(true), Some(true), Some(true), Some(false)]
        );
    }
    assert_eq!(query.calls.load(Ordering::SeqCst), 8);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn controlled_row_evaluator_uses_only_installed_queries_and_literal_utf8_mask_effect() {
    let tracker = tracker();
    let query = Query::literals();
    let result = evaluate(&query, &input(), &tracker, &Control::running()).unwrap();
    assert_eq!(query.calls.load(Ordering::SeqCst), 6);
    assert_eq!(
        result.outcome().binding_id(),
        RuntimeFilterBindingId::new(7)
    );
    let RuntimeFilterRowEvaluation::Evaluated {
        mask,
        logical_version,
        ..
    } = result.outcome().evaluation()
    else {
        panic!("the declared artifact has an evaluated row mask")
    };
    assert_eq!(*logical_version, LogicalVersion::new(3));
    assert_eq!(
        mask.values().iter().collect::<Vec<_>>(),
        vec![true, true, true, true, false, false]
    );
    assert_eq!(mask.null_count(), 0);
    assert_eq!(
        tracker.current(),
        i64::try_from(mask.values().inner().capacity()).unwrap()
    );
    assert!(
        tracker.current() > 0,
        "the actual synchronous mask carrier retains its stock"
    );
    let effect = result
        .effect_controlled(&Control::running())
        .unwrap()
        .unwrap();
    assert_eq!(effect.binding_id(), RuntimeFilterBindingId::new(7));
    assert_eq!(effect.logical_version(), LogicalVersion::new(3));
    assert_eq!(effect.input_rows(), 6);
    assert_eq!(effect.output_rows(), 4);
    drop(result);
    assert_eq!(tracker.current(), 0);
    // The copied typed effect is a fact; it retains no mask or paying host.
    assert_eq!(effect.output_rows(), 4);
}

#[test]
fn controlled_row_evaluator_refuses_a_missing_port_before_all_null_rows_or_callbacks() {
    let tracker = tracker();
    let query = Query {
        installed: false,
        ..Query::literals()
    };
    let control = Control::running();
    let input: ArrayRef = Arc::new(StringArray::from(vec![None::<&str>; 3]));
    let error = evaluate(&query, &input, &tracker, &control).unwrap_err();
    assert!(
        matches!(error.cause(), ExecutionFailureCause::Kernel(KernelFailure::InvalidProgram(detail))
        if detail.message() == "compiled ordered runtime-filter artifact has no controlled scalar query")
    );
    assert_eq!(query.calls.load(Ordering::SeqCst), 0);
    assert_eq!(control.calls.load(Ordering::SeqCst), 0);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn controlled_row_evaluator_keeps_artifact_advisory_and_contract_kernel_failures_distinct() {
    for (cause, reason) in [
        (
            RuntimeFilterArtifactQueryError::Unsupported,
            RuntimeFilterRowNotEvaluatedReason::ArtifactQueryUnsupported,
        ),
        (
            RuntimeFilterArtifactQueryError::ResourceUnavailable,
            RuntimeFilterRowNotEvaluatedReason::ResourceUnavailable,
        ),
    ] {
        let tracker = tracker();
        let query = Query {
            verdict: Verdict::Artifact(cause),
            ..Query::literals()
        };
        let result = evaluate(&query, &input(), &tracker, &Control::running()).unwrap();
        assert_eq!(
            result.outcome().evaluation(),
            &RuntimeFilterRowEvaluation::NotEvaluated {
                reason,
                observed_version: LogicalVersion::new(3),
            }
        );
        assert_eq!(result.effect_controlled(&Control::running()).unwrap(), None);
        assert_eq!(query.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            tracker.current(),
            0,
            "advisory outcomes retain no partial mask"
        );
    }
    let tracker = tracker();
    let query = Query {
        verdict: Verdict::Artifact(RuntimeFilterArtifactQueryError::ContractViolation),
        ..Query::literals()
    };
    let error = evaluate(&query, &input(), &tracker, &Control::running()).unwrap_err();
    let ExecutionFailureCause::RuntimeFilter(RuntimeFilterFailure::Contract(cause)) = error.cause()
    else {
        panic!("a rejected immutable artifact must preserve its typed contract cause")
    };
    assert_eq!(
        cause.kind(),
        RuntimeFilterContractViolationKind::ContractMismatch
    );
    assert_eq!(
        cause.detail(),
        "runtime-filter artifact query rejected its immutable artifact"
    );
    assert_eq!(tracker.current(), 0);
    for cause in [
        KernelFailure::Cancelled,
        KernelFailure::DeadlineExceeded,
        KernelFailure::ResourceExhausted,
    ] {
        let query = Query {
            verdict: Verdict::Kernel(cause.clone()),
            ..Query::literals()
        };
        let error = evaluate(&query, &input(), &tracker, &Control::running()).unwrap_err();
        assert_eq!(error.cause(), &ExecutionFailureCause::Kernel(cause));
        assert_eq!(query.calls.load(Ordering::SeqCst), 1);
        assert_eq!(tracker.current(), 0);
    }
}

#[test]
fn controlled_row_evaluator_rolls_back_early_and_late_control_refusal() {
    let tracker = tracker();
    let successful = Control::running();
    drop(evaluate(&Query::literals(), &input(), &tracker, &successful).unwrap());
    let calls = successful.calls.load(Ordering::SeqCst);
    assert!(calls > 1);
    assert_eq!(tracker.current(), 0);
    for cause in [KernelFailure::Cancelled, KernelFailure::DeadlineExceeded] {
        for ordinal in [0, calls - 1] {
            let query = Query::literals();
            let control = Control {
                refuse_at: Some(ordinal),
                cause: cause.clone(),
                ..Control::running()
            };
            let error = evaluate(&query, &input(), &tracker, &control).unwrap_err();
            assert_eq!(error.cause(), &ExecutionFailureCause::Kernel(cause.clone()));
            assert_eq!(control.calls.load(Ordering::SeqCst), ordinal + 1);
            assert_eq!(tracker.current(), 0);
        }
    }
}

#[test]
fn controlled_row_evaluator_effect_refusal_returns_no_fact_and_preserves_mask_stock() {
    let tracker = tracker();
    let result = evaluate(&Query::literals(), &input(), &tracker, &Control::running()).unwrap();
    let paid = tracker.current();
    let observation = Control::running();
    assert!(result.effect_controlled(&observation).unwrap().is_some());
    let calls = observation.calls.load(Ordering::SeqCst);
    assert!(calls > 1);
    for ordinal in [0, calls - 1] {
        let control = Control {
            refuse_at: Some(ordinal),
            cause: KernelFailure::DeadlineExceeded,
            ..Control::running()
        };
        let effect = result.effect_controlled(&control);
        assert_eq!(effect, Err(KernelFailure::DeadlineExceeded));
        assert_eq!(control.calls.load(Ordering::SeqCst), ordinal + 1);
        assert_eq!(tracker.current(), paid);
    }
    drop(result);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn controlled_row_evaluator_refuses_a_real_positive_host_limit_as_fatal_resource() {
    let tracker = LayoutProbe::new("controlled-row-evaluator-hard-limit");
    tracker.reject_above(1);
    let query = Query::literals();
    let control = Control::running();
    let error = evaluate(&query, &input(), &tracker, &control).unwrap_err();
    crate::runtime_filter::assert_real_tracker_capacity(&error, 1);
    assert_eq!(query.calls.load(Ordering::SeqCst), 0);
    assert_eq!(tracker.current(), 0);
}

struct Membership {
    matches_null: bool,
    partial_error: Option<RuntimeFilterArtifactQueryError>,
}

impl RuntimeFilterArtifactQuery for Membership {
    fn data_type(&self) -> &DataType {
        &DataType::Int32
    }

    fn matches_null(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
        Ok(self.matches_null)
    }

    fn has_non_null_matches(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
        Ok(true)
    }

    fn non_null_range_may_match(
        &self,
        _: &ConnectorScalarValue,
        _: &ConnectorScalarValue,
    ) -> Result<bool, RuntimeFilterArtifactQueryError> {
        panic!("row evaluation must not query a connector range")
    }
}

impl MembershipBatchQuery for Membership {
    fn probe(
        &self,
        values: MembershipValuesRef<'_>,
        hits: &mut [u64],
        control: Option<&dyn KernelEvaluationControl>,
    ) -> Result<(), RuntimeFilterControlledQueryError> {
        let MembershipValuesRef::Int32(keys) = values else {
            panic!("membership requires Int32")
        };
        let control = control.expect("the controlled path must keep its original control");
        let mut work = EvaluationCheckpoints::new(control);
        for (row, key) in keys.iter().enumerate() {
            if *key == 4 {
                hits[row / 64] |= 1 << (row % 64);
                if let Some(cause) = self.partial_error {
                    return Err(cause.into());
                }
            }
            work.step()?;
        }
        work.finish()?;
        Ok(())
    }
}

fn evaluate_membership(
    query: &Membership,
    input: &ArrayRef,
    tracker: &Arc<LayoutProbe>,
    control: &Control,
) -> ExecutionResult<ControlledRowOutcome> {
    membership::evaluate_membership_rows_controlled(
        RuntimeFilterBindingId::new(9),
        LogicalVersion::new(5),
        query,
        input,
        expression_allocation_host(tracker.clone()),
        control,
    )
}

#[test]
fn controlled_membership_counts_only_logical_rows_and_retains_the_completed_mask() {
    let tracker = tracker();
    for rows in [0, 255, 256, 257] {
        for matches_null in [false, true] {
            let query = Membership {
                matches_null,
                partial_error: None,
            };
            let keys = (0..rows)
                .map(|i| [Some(4), None, Some(1)][i % 3])
                .collect::<Vec<_>>();
            let input: ArrayRef = Arc::new(Int32Array::from(keys));
            let result =
                evaluate_membership(&query, &input, &tracker, &Control::running()).unwrap();
            let RuntimeFilterRowEvaluation::Evaluated { mask, selected, .. } =
                result.outcome().evaluation()
            else {
                panic!("the complete probe must produce a mask")
            };
            let expected: Vec<_> = (0..rows)
                .map(|i| [true, matches_null, false][i % 3])
                .collect();
            assert_eq!(mask.values().iter().collect::<Vec<_>>(), expected);
            assert_eq!(*selected, expected.iter().filter(|&&keep| keep).count());
            assert_eq!(tracker.current(), mask.values().inner().capacity() as i64);
            let effect = result
                .effect_controlled(&Control::running())
                .unwrap()
                .unwrap();
            assert_eq!(effect.binding_id(), RuntimeFilterBindingId::new(9));
            assert_eq!(effect.logical_version(), LogicalVersion::new(5));
            assert_eq!(effect.input_rows(), rows as u64);
            assert_eq!(effect.output_rows(), *selected as u64);
            drop(result);
            assert_eq!(tracker.current(), 0);
        }
    }
}

#[test]
fn controlled_membership_empty_and_all_null_still_require_authorization_and_control() {
    let tracker = tracker();
    let query = Membership {
        matches_null: true,
        partial_error: None,
    };
    for rows in [0, 257] {
        let input: ArrayRef = Arc::new(Int32Array::new_null(rows));
        let refused = Control {
            refuse_at: Some(0),
            ..Control::running()
        };
        let error = evaluate_membership(&query, &input, &tracker, &refused).unwrap_err();
        assert_eq!(
            error.cause(),
            &ExecutionFailureCause::Kernel(KernelFailure::Cancelled)
        );
        assert_eq!(tracker.current(), 0);

        let limited = LayoutProbe::new("membership-evaluation-limit");
        limited.reject_above(1);
        let error = evaluate_membership(&query, &input, &limited, &Control::running()).unwrap_err();
        crate::runtime_filter::assert_real_tracker_capacity(&error, 1);
        assert_eq!(limited.current(), 0);

        let result = evaluate_membership(&query, &input, &tracker, &Control::running()).unwrap();
        assert_eq!(
            result.outcome().effect().unwrap().output_rows(),
            rows as u64
        );
        drop(result);
        assert_eq!(tracker.current(), 0);
    }
}

#[test]
fn controlled_membership_discards_partial_words_on_advisory_or_fatal_failure() {
    let tracker = tracker();
    let input: ArrayRef = Arc::new(Int32Array::from(vec![4; 257]));
    for (cause, reason) in [
        (
            RuntimeFilterArtifactQueryError::Unsupported,
            RuntimeFilterRowNotEvaluatedReason::ArtifactQueryUnsupported,
        ),
        (
            RuntimeFilterArtifactQueryError::ResourceUnavailable,
            RuntimeFilterRowNotEvaluatedReason::ResourceUnavailable,
        ),
    ] {
        let query = Membership {
            matches_null: false,
            partial_error: Some(cause),
        };
        let result = evaluate_membership(&query, &input, &tracker, &Control::running()).unwrap();
        assert_eq!(
            result.outcome().evaluation(),
            &RuntimeFilterRowEvaluation::NotEvaluated {
                reason,
                observed_version: LogicalVersion::new(5),
            }
        );
        assert_eq!(result.effect_controlled(&Control::running()).unwrap(), None);
        assert_eq!(tracker.current(), 0);
    }
    let query = Membership {
        matches_null: false,
        partial_error: Some(RuntimeFilterArtifactQueryError::ContractViolation),
    };
    let error = evaluate_membership(&query, &input, &tracker, &Control::running()).unwrap_err();
    assert!(matches!(
        error.cause(),
        ExecutionFailureCause::RuntimeFilter(RuntimeFilterFailure::Contract(_))
    ));
    assert_eq!(tracker.current(), 0);

    let query = Membership {
        matches_null: false,
        partial_error: None,
    };
    // Refuse the first full block, its one-row tail, or subsequent mask work.
    for (limit, cause) in [
        (255, KernelFailure::Cancelled),
        (256, KernelFailure::DeadlineExceeded),
        (257, KernelFailure::ResourceExhausted),
    ] {
        let control = Control {
            refuse_after: Some(limit),
            cause: cause.clone(),
            ..Control::running()
        };
        let error = evaluate_membership(&query, &input, &tracker, &control).unwrap_err();
        assert_eq!(error.cause(), &ExecutionFailureCause::Kernel(cause));
        assert_eq!(tracker.current(), 0);
    }
}
