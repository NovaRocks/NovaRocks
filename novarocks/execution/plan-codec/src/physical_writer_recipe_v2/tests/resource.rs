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

use super::super::*;
use novarocks_scalar_types::{CompilePhase, PureCompileControl};
use std::sync::Mutex;

fn limits() -> WriterRecipeProjectionLimits {
    WriterRecipeProjectionLimits {
        max_recipes: usize::MAX,
        max_input_fields: usize::MAX,
        max_token_bytes: usize::MAX,
        max_allocation_requests: usize::MAX,
        max_allocation_request_bytes: usize::MAX,
        max_coexisting_source_and_request_bytes: usize::MAX,
        max_work: usize::MAX,
    }
}
struct Control {
    cause: Option<CompileControlError>,
    trace: Mutex<Vec<u32>>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut trace = self.trace.lock().unwrap();
        trace.push(units);
        if trace.len() == 2
            && let Some(cause) = self.cause.clone()
        {
            return Err(cause);
        }
        Ok(())
    }
}
#[test]
fn parent_composition_replaces_current_constructor_facts_and_never_adds_child_source_again() {
    let mut model = Model::new::<wire::FrozenWriterRecipe>(2, 4096).unwrap();
    model.fields(3).unwrap();
    model
        .request(array::<ConnectorWriteFieldRef<'_>>(3).unwrap(), 1)
        .unwrap();
    let base = model.combined(&Default::default(), Some(limits())).unwrap();
    let first = WriterOwnedResourceFacts {
        source_retained_bytes: 5000,
        source_floor: 1024,
        allocation_requests: 4,
        requested_bytes: 128,
        coexistence_bytes: 5128,
        work_units: 64,
    };
    let first_facts = model.combined(&first, Some(limits())).unwrap();
    assert_eq!(
        first_facts.allocation_requests_upper_bound,
        base.allocation_requests_upper_bound + 4
    );
    assert_eq!(
        first_facts.coexisting_source_and_request_bytes_upper_bound,
        4096 + base.allocation_request_bytes_upper_bound + 128
    );
    assert_eq!(model.combined(&first, Some(limits())).unwrap(), first_facts);
    model.complete(first).unwrap();
    assert_eq!(
        model.combined(&Default::default(), Some(limits())).unwrap(),
        first_facts
    );
    let second = WriterOwnedResourceFacts {
        source_retained_bytes: usize::MAX,
        allocation_requests: 2,
        requested_bytes: 32,
        work_units: 9,
        ..Default::default()
    };
    let final_facts = model.combined(&second, Some(limits())).unwrap();
    assert_eq!(
        final_facts.allocation_request_bytes_upper_bound,
        base.allocation_request_bytes_upper_bound + 160
    );
    assert_eq!(
        final_facts.coexisting_source_and_request_bytes_upper_bound,
        4096 + final_facts.allocation_request_bytes_upper_bound
    );
    assert_eq!(
        final_facts.cumulative_work_upper_bound,
        base.cumulative_work_upper_bound + 73
    );
}
#[test]
fn seven_axes_use_actual_index_output_view_layout_and_reject_exact_one_under_without_admitter() {
    let mut model = Model::new::<wire::FrozenWriterRecipe>(2, 4096).unwrap();
    model.fields(3).unwrap();
    model
        .request(array::<ConnectorWriteFieldRef<'_>>(3).unwrap(), 1)
        .unwrap();
    let f = model.combined(&Default::default(), Some(limits())).unwrap();
    assert_eq!(f.recipe_count, 2);
    assert_eq!(f.input_field_count, 3);
    assert_eq!(f.token_bytes, 96);
    assert_eq!(f.allocation_requests_upper_bound, 3);
    assert_eq!(
        f.allocation_request_bytes_upper_bound,
        2 * size_of::<usize>()
            + 2 * size_of::<wire::FrozenWriterRecipe>()
            + 3 * size_of::<ConnectorWriteFieldRef<'_>>()
    );
    let exact = WriterRecipeProjectionLimits {
        max_recipes: 2,
        max_input_fields: 3,
        max_token_bytes: 96,
        max_allocation_requests: f.allocation_requests_upper_bound,
        max_allocation_request_bytes: f.allocation_request_bytes_upper_bound,
        max_coexisting_source_and_request_bytes: f.coexisting_source_and_request_bytes_upper_bound,
        max_work: f.cumulative_work_upper_bound,
    };
    let mut calls = 0;
    model
        .gate(Some(exact), &mut |actual| {
            calls += 1;
            assert_eq!(*actual, f);
            Ok(())
        })
        .unwrap();
    for axis in 0..7 {
        let mut under = exact;
        match axis {
            0 => under.max_recipes -= 1,
            1 => under.max_input_fields -= 1,
            2 => under.max_token_bytes -= 1,
            3 => under.max_allocation_requests -= 1,
            4 => under.max_allocation_request_bytes -= 1,
            5 => under.max_coexisting_source_and_request_bytes -= 1,
            _ => under.max_work -= 1,
        }
        assert!(matches!(
            model.gate(Some(under), &mut |_| {
                calls += 1;
                Ok(())
            }),
            Err(E::Control(CompileControlError::ResourceExhausted))
        ));
    }
    assert_eq!(calls, 1);
}
#[test]
fn unlimited_thresholds_do_not_allow_unrepresentable_field_facts_or_layouts() {
    let mut multiplication = Model::new::<wire::FrozenWriterRecipe>(0, 0).unwrap();
    assert!(matches!(
        multiplication.fields(usize::MAX / 32 + 1),
        Err(E::Control(CompileControlError::ResourceExhausted))
    ));
    let mut count = Model::new::<wire::FrozenWriterRecipe>(0, 0).unwrap();
    count.facts.input_field_count = usize::MAX;
    assert!(matches!(
        count.fields(1),
        Err(E::Control(CompileControlError::ResourceExhausted))
    ));
    let mut tokens = Model::new::<wire::FrozenWriterRecipe>(0, 0).unwrap();
    tokens.facts.token_bytes = usize::MAX - 31;
    assert!(matches!(
        tokens.fields(1),
        Err(E::Control(CompileControlError::ResourceExhausted))
    ));
    assert!(matches!(
        array::<ConnectorWriteFieldRef<'_>>(usize::MAX),
        Err(E::Control(CompileControlError::ResourceExhausted))
    ));
}

#[test]
fn known_field_and_token_gate_precedes_real_pending255_late_control_without_scope_footer() {
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let control = Control {
            cause: Some(cause),
            trace: Mutex::new(Vec::new()),
        };
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let mut actual = [0; 255];
        for (i, dst) in actual.iter_mut().enumerate() {
            *dst = i as u8;
            work.step().unwrap();
        }
        assert_eq!(actual[254], 254);
        let mut model = Model::new::<wire::FrozenWriterRecipe>(1, 4096).unwrap();
        model.fields(320).unwrap();
        let mut cap = limits();
        cap.max_token_bytes = 320 * 32 - 1;
        assert!(matches!(
            model.gate(Some(cap), &mut |_| Ok(())),
            Err(E::Control(CompileControlError::ResourceExhausted))
        ));
        assert_eq!(*control.trace.lock().unwrap(), vec![0]);
    }
}
