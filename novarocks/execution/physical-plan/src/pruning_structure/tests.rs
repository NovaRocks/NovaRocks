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

//! Observe the original consumer index and direct validation of multiple targets on one scan.

use super::*;
use crate::testkit::package::package_admission;
use crate::testkit::pruning::*;
use crate::*;
mod owned;
#[test]
fn two_real_domain_targets_share_one_actual_consumer_index() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let (package, enforced) = fixture(false, 1, &mut fixture_constants);
    let mut unenforced = enforced.clone();
    unenforced.target.field = PruningDomainField::Unenforced;
    let single = pruning_table(&package, vec![enforced.clone()]);
    let other = pruning_table(&package, vec![unenforced.clone()]);
    let both = pruning_table(&package, vec![enforced, unenforced]);
    let observed_units = |table: &FrozenFragmentPruning| -> u32 {
        let control = Control::default();
        table.validate_package(&package, &control).unwrap();
        let work = control.work.lock().unwrap();
        work.iter().sum()
    };
    let index_units: u32 = package
        .fragment()
        .nodes()
        .values()
        .map(|node| 1 + node.inputs.len() as u32)
        .sum();
    assert!(index_units > 0);
    assert_eq!(
        observed_units(&both),
        observed_units(&single) + observed_units(&other) - index_units
    );
    let mut input = package.into_input();
    input.pruning = both.clone();
    let installed =
        FragmentPackage::try_new(input, package_admission(), &Control::default()).unwrap();
    assert_eq!(installed.pruning(), &both);
}

#[test]
fn consumer_index_cannot_be_reused_for_a_different_package_with_the_same_fragment_id() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 1, &mut fixture_constants);
    let other = package.clone();
    assert_eq!(package.fragment().id(), other.fragment().id());
    let control = Control::default();
    let mut work = PruningWork::try_new(&control).unwrap();
    let index = PruningConsumerIndex::try_new(&package, &mut work).unwrap();
    assert_eq!(
        PruningDomainStructure::try_new_indexed(&other, &witness, &index, &control, &mut work)
            .unwrap_err(),
        PruningStructureError::WrongSnapshot,
    );
}
