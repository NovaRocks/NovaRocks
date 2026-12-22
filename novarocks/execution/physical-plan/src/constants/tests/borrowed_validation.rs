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

//! Observe the internal borrowed reference walk and each pending control checkpoint.

use super::*;
use crate::PlanLimits;

const CAUSES: [CompileControlError; 3] = [
    CompileControlError::Cancelled,
    CompileControlError::DeadlineExceeded,
    CompileControlError::ResourceExhausted,
];
struct BorrowedControl {
    trace: Mutex<Vec<(CompilePhase, u32)>>,
    refusal: Option<(usize, CompileControlError)>,
}
impl BorrowedControl {
    fn new(refusal: Option<(usize, CompileControlError)>) -> Self {
        Self {
            trace: Mutex::new(Vec::new()),
            refusal,
        }
    }
    fn trace(&self) -> Vec<(CompilePhase, u32)> {
        self.trace.lock().unwrap().clone()
    }
}
impl PureCompileControl for BorrowedControl {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        // A hidden private Validate entry is an actual test failure.
        assert_eq!(phase, CompilePhase::Decode);
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        trace.push((phase, units));
        if let Some((refusal, cause)) = self.refusal.clone()
            && at == refusal
        {
            Err(cause)
        } else {
            Ok(())
        }
    }
}
fn borrowed<T>(
    control: &BorrowedControl,
    action: impl FnOnce(&mut CompileCheckpoints<'_>) -> Result<T, ConstantReferenceError>,
) -> Result<T, ConstantReferenceError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Decode)?;
    let result = action(&mut work);
    if matches!(&result, Err(ConstantReferenceError::Control(_))) {
        return result;
    }
    work.finish()?;
    result
}
fn every_prefix(
    action: impl Fn(&mut CompileCheckpoints<'_>) -> Result<(), ConstantReferenceError>,
    expected: Result<(), ConstantReferenceError>,
) -> Vec<(CompilePhase, u32)> {
    let baseline = BorrowedControl::new(None);
    assert_eq!(borrowed(&baseline, &action), expected);
    let trace = baseline.trace();
    assert_eq!(trace.first(), Some(&(CompilePhase::Decode, 0)));
    for cause in CAUSES {
        for at in 0..trace.len() {
            let control = BorrowedControl::new(Some((at, cause.clone())));
            assert_eq!(
                borrowed(&control, &action),
                Err(ConstantReferenceError::Control(cause.clone()))
            );
            assert_eq!(control.trace(), trace[..=at]);
        }
    }
    trace
}
fn table(backing: &ConstantPool, ids: &[u32]) -> ConstantPools {
    let mut pools = ConstantPools::empty();
    for id in ids {
        pools
            .insert(ConstantPoolId::new(*id), backing.clone())
            .unwrap();
    }
    pools
}
// A genuine checked construction fragment. The tests below invoke the actual
// mandatory constant-source gate, not a fabricated complete package.
#[test]
fn borrowed_fragment_scalar_sparse_source_and_closed_ordinary_errors_keep_every_prefix() {
    let backing = plain(Arc::new(Int64Array::from(vec![99, 7])), false);
    let pools = table(&backing, &[0, u32::MAX]);
    let fragment = constant_fragment(
        201,
        &[
            (reference(0, 1), backing.value_type().clone()),
            (reference(u32::MAX, 1), backing.value_type().clone()),
        ],
    );
    every_prefix(
        |w| validate_fragment_constants_in(&fragment, &pools, true, PlanLimits::FROZEN, w),
        Ok(()),
    );
    let c = BorrowedControl::new(None);
    let selected = borrowed(&c, |w| {
        pools
            .resolve_source_observed(reference(u32::MAX, 1), w)
            .map_err(ConstantReferenceError::from)
    })
    .unwrap();
    assert_eq!(selected.ordinal(), 1);
    assert_eq!(selected.try_i64().unwrap(), Some(7));
    assert!(Arc::ptr_eq(selected.pool().array(), backing.array()));
    assert!(Arc::ptr_eq(
        selected.pool().field_ref(),
        backing.field_ref()
    ));

    for (address, ty, expected) in [
        (
            reference(4, 1),
            backing.value_type().clone(),
            ConstantReferenceError::Table(
                novarocks_constant_types::ConstantTableError::MissingPool(ConstantPoolId::new(4)),
            ),
        ),
        (
            reference(0, 2),
            backing.value_type().clone(),
            ConstantReferenceError::Constant(ConstantError::Invalid(
                "constant ordinal is outside its pool",
            )),
        ),
        (
            reference(0, 1),
            FunctionValueType::new(DataType::Int64, true),
            ConstantReferenceError::Table(
                novarocks_constant_types::ConstantTableError::SourceTypeMismatch(reference(0, 1)),
            ),
        ),
    ] {
        let invalid = constant_fragment(202, &[(address, ty)]);
        every_prefix(
            |w| validate_fragment_constants_in(&invalid, &pools, true, PlanLimits::FROZEN, w),
            Err(expected),
        );
    }
    let one = constant_fragment(203, &[(reference(0, 1), backing.value_type().clone())]);
    every_prefix(
        |w| validate_fragment_constants_in(&one, &pools, true, PlanLimits::FROZEN, w),
        Err(ConstantReferenceError::UnusedPools),
    );
    every_prefix(
        |w| validate_fragment_constants_in(&one, &pools, false, PlanLimits::FROZEN, w),
        Ok(()),
    );
}

#[test]
fn borrowed_plan_closes_peer_pools_without_private_fragment_scopes() {
    let backing = plain(Arc::new(Int64Array::from(vec![31, 41])), false);
    let pools = table(&backing, &[0, u32::MAX]);
    let a = constant_fragment(211, &[(reference(0, 1), backing.value_type().clone())]);
    let b = constant_fragment(
        212,
        &[(reference(u32::MAX, 1), backing.value_type().clone())],
    );
    let plan = plan_builder(&[a.clone(), b], pools.clone())
        .finish_observed(&Control::good())
        .unwrap();
    every_prefix(|w| validate_plan_constants_in(&plan, w), Ok(()));
    // This preserves an original mutation/input boundary, not a new checked Plan.
    let parts = plan_builder(&[a], pools).finish_observed(&Control::good());
    assert_eq!(
        parts.unwrap_err(),
        crate::PlanConstructionError::Constants(ConstantReferenceError::UnusedPools)
    );
    let baseline = Control::good();
    validate_plan_constants_observed(&plan, &baseline).unwrap();
    assert!(
        baseline
            .trace()
            .iter()
            .all(|(phase, _)| *phase == CompilePhase::Validate)
    );
}

#[test]
fn borrowed_window_frame_owner_uses_exact_checked_offsets_and_original_current_row_rule() {
    let backing = plain(Arc::new(Int64Array::from(vec![99, 7, 3, 0])), false);
    let pools = table(&backing, &[u32::MAX]);
    let ids = [
        reference(u32::MAX, 1),
        reference(u32::MAX, 2),
        reference(u32::MAX, 3),
    ];
    let frame = crate::WindowFrame {
        units: crate::WindowFrameUnits::Rows,
        start: crate::WindowBound::Preceding(ids[0]),
        end: crate::WindowBound::Preceding(ids[1]),
        exclusion: crate::WindowFrameExclusion::NoOthers,
    };
    // Actual frame/constant owner component; this does not certify a Window kernel.
    every_prefix(|w| validate_window_constants(&pools, &frame, w), Ok(()));
    let reversed = crate::WindowFrame {
        start: frame.end,
        end: frame.start,
        ..frame
    };
    every_prefix(
        |w| validate_window_constants(&pools, &reversed, w),
        Err(ConstantReferenceError::InvalidConsumer(
            "window frame start follows its end after comparing exact constant offsets",
        )),
    );
    every_prefix(
        |w| window_offset_observed(&pools, ids[2], w).map(|_| ()),
        Err(ConstantReferenceError::InvalidConsumer(
            "window constant offset must be a non-negative non-null exact I64/U64; zero requires CURRENT ROW",
        )),
    );
}
