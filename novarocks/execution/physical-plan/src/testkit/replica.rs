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

//! Use the same request shape, control and package admission for replica checks.

use crate::testkit::frozen_calls::{Control, Fixture};
use crate::*;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, PureCompileControl, SemanticParameters,
};
use std::collections::BTreeMap;
use std::sync::Mutex;

pub const CAUSES: [CompileControlError; 3] = [
    CompileControlError::Cancelled,
    CompileControlError::DeadlineExceeded,
    CompileControlError::ResourceExhausted,
];
#[derive(Default)]
pub struct ReplicaControl {
    pub trace: Mutex<Vec<(CompilePhase, u32)>>,
    pub stop: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for ReplicaControl {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, CompilePhase::Validate);
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        if let Some((stop, _)) = self.stop {
            assert!(at <= stop, "callback after original control refusal");
        }
        trace.push((phase, units));
        match self.stop.clone() {
            Some((stop, cause)) if at == stop => Err(cause),
            _ => Ok(()),
        }
    }
}

pub fn prefixes(
    call: impl Fn(&ReplicaControl) -> Result<(), FrozenCallError>,
    success: bool,
    all: bool,
) {
    let good = ReplicaControl::default();
    assert_eq!(call(&good).is_ok(), success);
    let trace = good.trace.lock().unwrap().clone();
    assert!(!trace.is_empty());
    let positions = trace
        .iter()
        .enumerate()
        .filter_map(|(at, (_, units))| {
            (all || at == 0 || at + 1 == trace.len() || *units == 256).then_some(at)
        })
        .collect::<Vec<_>>();
    for at in positions {
        for cause in CAUSES {
            let control = ReplicaControl {
                trace: Mutex::new(vec![]),
                stop: Some((at, cause.clone())),
            };
            assert!(
                matches!(call(&control), Err(FrozenCallError::Control(actual)) if actual == cause),
                "refusal at {at}: {cause:?}"
            );
            assert_eq!(*control.trace.lock().unwrap(), trace[..=at]);
        }
    }
}

pub fn scalar_package_input(fixture: &Fixture) -> FragmentPackageInput {
    FragmentPackageInput {
        constants: ConstantPools::empty(),
        version: PlanVersionId::try_new([71; 16]).unwrap(),
        fragment: fixture.fragment.clone(),

        pruning: FrozenFragmentPruning::try_new(fixture.fragment.id(), vec![], &Control::default())
            .unwrap(),
        cuts: FragmentCuts::default(),
        result: None,
        parameters: SemanticParameters::default(),
        scans: BTreeMap::new(),
        writes: BTreeMap::new(),
        annotations: Box::default(),
        layouts: Default::default(),
    }
}

// Explicit small-fixture source invoice and independent property projection
// ceilings. These are test inputs, not a production default or MEM grant.
pub fn package_admission() -> crate::FragmentPackageAdmission {
    crate::FragmentPackageAdmission {
        plan_limits: crate::PlanLimits::FROZEN,
        source_retained_bytes: 64 * 1024 * 1024,
        property_projection_limits: crate::PropertyProofProjectionLimits {
            max_request_bytes: 16 * 1024 * 1024,
            max_coexisting_bytes: 256 * 1024 * 1024,
            max_projection_work: 16 * 1024 * 1024,
        },
    }
}
