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

//! Inspect private consumer-index identity, package validation and borrowed structural work.

use super::*;
use crate::testkit::pruning_work::*;
fn run_validate(
    table: &FrozenFragmentPruning,
    p: &FragmentPackage,
    c: &OwnerControl,
) -> Result<(), FrozenPruningError> {
    let mut work = CompileCheckpoints::try_new(c, CompilePhase::Decode)?;
    let result = table.validate_package_in(p, &mut work);
    finish(work, result)
}

#[test]
fn pruning_borrowed_structure_consumes_original_predicate_and_one_index_without_private_scopes() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let (package, enforced) = fixture(false, 2, &mut fixture_constants);
    let mut unenforced = enforced.clone();
    unenforced.target.field = PruningDomainField::Unenforced;
    let tables = [
        pruning_table(&package, vec![enforced.clone()]),
        pruning_table(&package, vec![unenforced.clone()]),
        pruning_table(&package, vec![enforced.clone(), unenforced]),
    ];
    let mut sums = Vec::new();
    for table in &tables {
        let c = OwnerControl::default();
        run_validate(table, &package, &c).unwrap();
        sums.push(c.trace.lock().unwrap().iter().map(|(_, n)| *n).sum::<u32>());
        assert_causes(|c| run_validate(table, &package, c));
    }
    let index_units: u32 = package
        .fragment()
        .nodes()
        .values()
        .map(|n| 1 + n.inputs.len() as u32)
        .sum();
    assert_eq!(sums[2], sums[0] + sums[1] - index_units);
    let c = OwnerControl::default();
    let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
    let checked = PruningDomainStructure::try_new_in(&package, &enforced, &mut work).unwrap();
    assert!(std::ptr::eq(checked.package(), &package));
    assert!(std::ptr::eq(checked.witness(), &enforced));
    assert_eq!(checked.sources().len(), 2);
    for (checked, original) in checked.sources().iter().zip(enforced.sources.iter()) {
        assert_eq!(checked.responsibility().anchor(), original.responsibility);
        assert_eq!(checked.context(), original.context);
    }
    work.finish().unwrap();
}

#[test]
fn pruning_borrowed_original_witness_failures_keep_categories_and_all_control_prefixes() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 2, &mut fixture_constants);
    for case in 0..6 {
        let mut bad = witness.clone();
        let expected = match case {
            0 => {
                bad.target.scan = NodeId::new(u32::MAX);
                PruningStructureError::InvalidScan
            }
            1 => {
                bad.target.occurrence = ConnectorReadOccurrenceId::new(18);
                PruningStructureError::InvalidOccurrence
            }
            2 => {
                bad.sources[0].input_path = Box::default();
                PruningStructureError::InvalidPath
            }
            3 => {
                bad.sources[0].context = witness.sources[1].context;
                PruningStructureError::WrongContext
            }
            4 => {
                bad.sources[0].responsibility.use_id = witness.sources[1].responsibility.use_id;
                PruningStructureError::WrongResponsibility
            }
            _ => {
                bad.sources[0].columns[0].column = ScanColumnId::new(1);
                PruningStructureError::InvalidColumn
            }
        };
        let table = pruning_table(&package, vec![bad.clone()]);
        assert_eq!(
            table.validate_package(&package, &Control::default()),
            Err(FrozenPruningError::Structure(expected.clone()))
        );
        assert_eq!(
            run_validate(&table, &package, &OwnerControl::default()),
            Err(FrozenPruningError::Structure(expected))
        );
        assert_causes(|c| run_validate(&table, &package, c));
    }
    let empty = pruning_table(&package, vec![]);
    let c = OwnerControl::default();
    run_validate(&empty, &package, &c).unwrap();
    assert_eq!(
        *c.trace.lock().unwrap(),
        vec![(CompilePhase::Decode, 0), (CompilePhase::Decode, 0)]
    );
    let foreign =
        FrozenFragmentPruning::try_new(FragmentId::new(999), vec![], &Control::default()).unwrap();
    assert_eq!(
        run_validate(&foreign, &package, &OwnerControl::default()),
        Err(FrozenPruningError::WrongFragment)
    );
    assert_causes(|c| run_validate(&foreign, &package, c));
}

#[test]
fn pruning_borrowed_consumer_index_still_refuses_equal_foreign_snapshot() {
    let mut fixture_constants = crate::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 1, &mut fixture_constants);
    let foreign = package.clone();
    let c = OwnerControl::default();
    let mut observed = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
    {
        let mut work = PruningWork::borrowed(&mut observed);
        let index = PruningConsumerIndex::try_new(&package, &mut work).unwrap();
        assert_eq!(
            PruningDomainStructure::try_new_indexed(&foreign, &witness, &index, &c, &mut work)
                .unwrap_err(),
            PruningStructureError::WrongSnapshot
        );
    }
    observed.finish().unwrap();
}

#[test]
fn pruning_borrowed_original_structural_fuel_exact_boundary_has_no_extra_observation() {
    // This is the original structural contains-value law on an actual borrowed
    // list. It is not a valid Fragment output or a Package admission fixture.
    let columns: Vec<_> = (0..MAX_PRUNING_STRUCTURE_WORK)
        .map(|n| {
            ValueId::new(if n + 1 == MAX_PRUNING_STRUCTURE_WORK {
                1
            } else {
                0
            })
        })
        .collect();
    let c = OwnerControl::default();
    let mut observed = CompileCheckpoints::try_new(&c, CompilePhase::Decode).unwrap();
    {
        let mut work = PruningWork::borrowed(&mut observed);
        contains_value(&columns, ValueId::new(1), &mut work).unwrap();
        assert_eq!(work.units, MAX_PRUNING_STRUCTURE_WORK);
        let before = c.trace.lock().unwrap().clone();
        assert_eq!(
            contains_value(&[ValueId::new(1)], ValueId::new(1), &mut work),
            Err(PruningStructureError::TooLarge)
        );
        assert_eq!(work.units, MAX_PRUNING_STRUCTURE_WORK);
        assert_eq!(*c.trace.lock().unwrap(), before);
        work.finish().unwrap(); // Borrowed finish never observes a footer.
        assert_eq!(*c.trace.lock().unwrap(), before);
    }
    observed.finish().unwrap();
}
