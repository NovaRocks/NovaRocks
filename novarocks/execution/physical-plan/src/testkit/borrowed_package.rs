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

//! Use one Decode control and snapshot trace for checked and deliberately malformed package inputs.

use crate::testkit::package::{package_admission, package_input, parameter_occurrences_fragment};
use crate::*;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, ControlOwnedResourceFacts,
    PureCompileControl, SemanticParameterId, SemanticParameterKey, SemanticParameterRef,
    SemanticParameterValue, SemanticParameters,
};
use std::sync::Mutex;

pub const CAUSES: [CompileControlError; 3] = [
    CompileControlError::Cancelled,
    CompileControlError::DeadlineExceeded,
    CompileControlError::ResourceExhausted,
];
pub struct BorrowedControl {
    trace: Mutex<Vec<(CompilePhase, u32)>>,
    refusal: Option<(usize, CompileControlError)>,
}
impl BorrowedControl {
    pub fn new(refusal: Option<(usize, CompileControlError)>) -> Self {
        Self {
            trace: Mutex::new(Vec::new()),
            refusal,
        }
    }
    pub fn trace(&self) -> Vec<(CompilePhase, u32)> {
        self.trace.lock().unwrap().clone()
    }
}
impl PureCompileControl for BorrowedControl {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Decode, "private Validate scope");
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        if let Some((at, _)) = self.refusal {
            assert!(trace.len() <= at, "callback after refusal");
        }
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
pub fn finished<T>(
    work: CompileCheckpoints<'_>,
    result: Result<T, FragmentPackageError>,
) -> Result<T, FragmentPackageError> {
    if matches!(&result, Err(FragmentPackageError::Control(_))) {
        return result;
    }
    work.finish().map_err(FragmentPackageError::Control)?;
    result
}
pub fn construct(
    input: &FragmentPackageInput,
    control: &BorrowedControl,
) -> Result<FragmentPackage, FragmentPackageError> {
    // Fixture copies precede the caller scope; they are not measured production clone claims.
    let input = input.clone();
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Decode)
        .map_err(FragmentPackageError::Control)?;
    let result =
        FragmentPackage::try_new_in(input, package_admission(), &mut |_| Ok(()), &mut work);
    finished(work, result)
}
pub fn every_prefix(input: &FragmentPackageInput, expected: Result<(), FragmentPackageError>) {
    let baseline = BorrowedControl::new(None);
    assert_eq!(construct(input, &baseline).map(|_| ()), expected);
    let trace = baseline.trace();
    assert_eq!(trace.first(), Some(&(CompilePhase::Decode, 0)));
    for cause in CAUSES {
        for at in 0..trace.len() {
            let c = BorrowedControl::new(Some((at, cause.clone())));
            assert_eq!(
                construct(input, &c).map(|_| ()),
                Err(FragmentPackageError::Control(cause.clone()))
            );
            assert_eq!(c.trace(), trace[..=at]);
        }
    }
}
pub fn parameter_input(
    occurrences: u32,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> FragmentPackageInput {
    let reference = SemanticParameterRef {
        id: SemanticParameterId::new(u32::MAX),
        expected_key: SemanticParameterKey::TimeZone,
    };
    let mut input = package_input(
        parameter_occurrences_fragment(reference, occurrences),
        fixture_constants,
    );
    input.parameters = SemanticParameters::try_new([(
        reference.id,
        SemanticParameterValue::TimeZone(
            novarocks_scalar_types::TimeZoneKey::parse("Asia/Shanghai").unwrap(),
        ),
    )])
    .unwrap();
    input
}
pub type SnapshotTrace = (
    Vec<(ControlOwnedResourceFacts, usize)>,
    Vec<(CompilePhase, u32)>,
);

pub fn snapshots(input: &FragmentPackageInput) -> SnapshotTrace {
    let c = BorrowedControl::new(None);
    let mut snapshots = Vec::new();
    let mut w = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
    let result = FragmentPackage::try_new_in(
        input.clone(),
        package_admission(),
        &mut |facts| {
            snapshots.push((*facts, c.trace().len()));
            Ok(())
        },
        &mut w,
    );
    finished(w, result).unwrap();
    (snapshots, c.trace())
}
