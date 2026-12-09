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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use arrow::{array::Int64Array, datatypes::DataType};

use super::*;
use crate::exec::{
    hash_table::key_index::BulkDomain,
    shared_stage::{
        build_collection::BuildCollection,
        stage_completion::{StageCompletion, StageParticipants},
    },
};
use crate::runtime::observable::Observable;

use super::super::super::tests::{ports, with_content_page, work_owner, work_pages};

#[test]
fn content_preparation_moves_one_original_run_and_its_weights_per_work_page() {
    let (owner, tracker) = work_owner();
    let work = ports(owner.as_ref(), tracker);
    let types = [FunctionValueType::new(DataType::Int64, false)];
    let domain = BulkDomain::new(
        &content_spec(&types, &work).unwrap(),
        work.owner,
        work.control,
    )
    .unwrap();
    let completion = StageCompletion::new(
        StageParticipants {
            inputs: 3,
            finalizers: NonZeroUsize::MIN,
            probes: 1,
            tails: 0,
        },
        None,
        None,
        Arc::new(Observable::new()),
        work.owner,
        work.control,
        contract,
    )
    .unwrap();
    let inputs = BuildCollection::new(completion.clone(), work.owner, work.control).unwrap();
    let frame = Frame {
        domain,
        target_types: types.to_vec(),
        inputs,
        completion,
        _storage: owner.storage_lifetime(),
    };
    let mut conversions = ValueConversionContext::default();
    for slot in 0..3 {
        let mut writer = frame.domain.begin_capture(&capture_work(&work)).unwrap();
        let mut weights = CapturedWeights::new(work.allocator.clone());
        if slot != 0 {
            let values =
                Arc::new(Int64Array::from(vec![slot as i64; slot])) as arrow::array::ArrayRef;
            let readable = readable(ReachableRows::all(slot), &work).unwrap();
            let occurrences = (0..slot).collect::<Vec<_>>();
            let page = writer
                .push_evaluated(
                    EvaluatedPage {
                        arrays: &[values],
                        bindings: &types,
                        readable: &readable,
                        occurrences: &occurrences,
                    },
                    &mut conversions,
                    &capture_work(&work),
                )
                .unwrap();
            weights
                .record(page, &Int8Array::from(vec![1_i8; slot]), &work)
                .unwrap();
        }
        let run = writer.seal(&capture_work(&work)).unwrap();
        frame.inputs.normal_input(slot, (run, weights)).unwrap();
    }
    let BeginStart::Claimed(begin) = frame.inputs.claim_start().unwrap() else {
        panic!("all original capture slots have sealed");
    };
    let mut preparation = BuildPreparation::new(begin, &work).unwrap();
    let pages = work_pages(1);
    with_content_page(pages, 1, &mut conversions, |ctx| {
        assert!(preparation.advance(&frame, ctx, &work).unwrap().is_none());
        assert_eq!(preparation.begin.remaining_inputs(), 3);
    });
    for remaining in [2, 1, 0] {
        with_content_page(pages, 0, &mut conversions, |ctx| {
            assert!(preparation.advance(&frame, ctx, &work).unwrap().is_none());
            assert_eq!(ctx.step_work().visits(), 1);
        });
        assert_eq!(preparation.begin.remaining_inputs(), remaining);
        assert!(frame.completion.published().unwrap().is_none());
    }
    let PreparePhase::Collect(runs) = &preparation.phase else {
        panic!("splitting the original receipts consumed the entire page");
    };
    assert_eq!(
        runs.iter()
            .map(SealedCapture::input_rows)
            .collect::<Vec<_>>(),
        [2, 1, 0],
    );
    assert_eq!(
        preparation
            .weights
            .iter()
            .map(|weights| weights.rows)
            .collect::<Vec<_>>(),
        [2, 1, 0],
    );

    frame.completion.withdraw_if_pending(0).unwrap();
    preparation.begin.withdraw_after_demand_released().unwrap();
    drop(preparation);
    frame.inputs.check().unwrap();
    assert!(frame.completion.published().unwrap().is_none());
}
