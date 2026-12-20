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

//! Shared package encoding, mutation and observation for receiver contracts.

use super::decode_limits;
use crate::physical_package_v2::{
    PackageDecodeError, PackageEncodeError, decode_fragment_package, encode_fragment_package,
};
use crate::resource_preflight_v2::FragmentDecodeResourceModel;
use novarocks_physical_plan as p;
use novarocks_proto::physical_package_v2 as wire;
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use prost::Message;
use std::{collections::BTreeMap, sync::Mutex};

#[derive(Default)]
pub struct Control {
    pub stop: Option<(usize, CompileControlError)>,
    pub trace: Mutex<Vec<(CompilePhase, u32)>>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        trace.push((phase, units));
        match self.stop.clone() {
            Some((stop, cause)) if stop == at => Err(cause),
            _ => Ok(()),
        }
    }
}

pub fn model() -> FragmentDecodeResourceModel {
    FragmentDecodeResourceModel::try_new(&Control::default()).unwrap()
}
pub fn encode(package: &p::FragmentPackage) -> Result<Vec<u8>, PackageEncodeError> {
    Ok(encode_fragment_package(package, &Control::default())?.encode_to_vec())
}

pub fn mutated(
    package: &p::FragmentPackage,
    change: impl FnOnce(&mut wire::FragmentPackage),
) -> Vec<u8> {
    let mut dto = encode_fragment_package(package, &Control::default()).unwrap();
    change(&mut dto);
    dto.encode_to_vec()
}
pub fn refused(bytes: &[u8]) -> PackageDecodeError {
    decode_fragment_package(bytes, &model(), &decode_limits(), &Control::default())
        .expect_err("receiver must refuse")
}

/// Every checked package of one plan that reads and writes nothing: eager
/// node-local units already sealed by its author and explicit empty pruning tables.
pub fn plan_packages(plan: &p::PhysicalPlan) -> BTreeMap<p::FragmentId, p::FragmentPackage> {
    let setup = Control::default();
    let mut pruning = BTreeMap::new();
    let mut admissions = BTreeMap::new();
    for id in plan.fragments().keys() {
        pruning.insert(
            *id,
            p::FrozenFragmentPruning::try_new(*id, vec![], &setup).unwrap(),
        );
        admissions.insert(
            *id,
            p::FragmentPackageAdmission {
                plan_limits: p::PlanLimits::FROZEN,
                source_retained_bytes: 128 * 1024 * 1024,
                property_projection_limits: p::PropertyProofProjectionLimits {
                    max_request_bytes: 64 * 1024 * 1024,
                    max_coexisting_bytes: 512 * 1024 * 1024,
                    max_projection_work: 128 * 1024 * 1024,
                },
            },
        );
    }
    p::extract_fragment_packages(
        plan,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &pruning,
        &admissions,
        &setup,
    )
    .unwrap()
}
