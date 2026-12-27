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

//! Force private source layout and reservation failures before product output exists.

use crate::FragmentCompileError;
use crate::testkit::assert_rows::*;
use crate::testkit::trace::Trace;

use novarocks_functions::PureEngineFunctionCatalog;
use novarocks_local_program::{ProgramNodeId, SlotId};
use novarocks_physical_plan::RowCountAssertion;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};

fn functions() -> PureEngineFunctionCatalog {
    crate::fixtures::rng_subset()
}
#[test]
fn assert_rows_leaf_ordinary_shape_tail_and_unrepresentable_reservation_keep_original_primary() {
    let source = fixture(Shape::Global(RowCountAssertion::Le, 1), false).unwrap();
    let program = compile(&source, &functions(), &Control).unwrap();
    let node = &source.package.fragment().nodes()[&source.assertion];
    let layout = program.graph().nodes()[2].output_layout();
    let invoke = |control: &dyn PureCompileControl| {
        crate::assert_rows::lower_assert_rows(
            node,
            ProgramNodeId::new(2),
            layout,
            &[SlotId::new(0)],
            novarocks_local_program::ProgramAssertionApplicability::AllRows,
            control,
        )
    };
    let trace = Trace::new(None, CompileControlError::Cancelled);
    assert!(matches!(
        invoke(&trace),
        Err(FragmentCompileError::Invalid(
            "global assertion source fields differ"
        ))
    ));
    let expected = trace.events.into_inner().unwrap();
    assert_eq!(
        expected,
        vec![
            (CompilePhase::LowerProgram, 0),
            (CompilePhase::LowerProgram, 1)
        ]
    );
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        for at in 0..expected.len() {
            let trace = Trace::new(Some(at), cause.clone());
            assert!(
                matches!(invoke(&trace), Err(FragmentCompileError::Control(actual)) if actual == cause)
            );
            assert_eq!(*trace.events.lock().unwrap(), expected[..=at]);
        }
    }
    let trace = Trace::new(None, CompileControlError::Cancelled);
    let mut work = CompileCheckpoints::try_new(&trace, CompilePhase::LowerProgram).unwrap();
    let mut output = Vec::<u64>::new();
    assert_eq!(
        crate::assert_rows::reserve_vec(&mut output, usize::MAX, &mut work),
        Err(CompileControlError::ResourceExhausted)
    );
    assert!(output.is_empty());
    assert_eq!(
        *trace.events.lock().unwrap(),
        vec![(CompilePhase::LowerProgram, 0)]
    );
    // The individual request Layout is legal, but adding it to a nonempty Vec
    // exceeds the representable array length. This exercises try_reserve's
    // own refusal without requesting a large allocation from the allocator.
    let trace = Trace::new(None, CompileControlError::Cancelled);
    let mut work = CompileCheckpoints::try_new(&trace, CompilePhase::LowerProgram).unwrap();
    let mut output = vec![7_u64];
    work.step().unwrap();
    let additional = isize::MAX as usize / std::mem::size_of::<u64>();
    std::alloc::Layout::array::<u64>(additional).unwrap();
    assert_eq!(
        crate::assert_rows::reserve_vec(&mut output, additional, &mut work),
        Err(CompileControlError::ResourceExhausted)
    );
    assert_eq!(output, vec![7]);
    assert_eq!(
        *trace.events.lock().unwrap(),
        vec![
            (CompilePhase::LowerProgram, 0),
            (CompilePhase::LowerProgram, 1)
        ]
    );
}
