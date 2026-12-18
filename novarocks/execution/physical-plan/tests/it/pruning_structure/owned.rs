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

use novarocks_physical_plan::testkit::pruning::{Control, fixture, pruning_table};
use novarocks_physical_plan::testkit::pruning_work::{OwnerControl, assert_causes, finish};
use novarocks_physical_plan::*;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, MAX_CONTROL_USE_REFERENCES};

fn run_count(table: &FrozenFragmentPruning, c: &OwnerControl) -> Result<usize, FrozenPruningError> {
    let mut work = CompileCheckpoints::try_new(c, CompilePhase::Decode)?;
    let result = table.dynamic_items_in(&mut work);
    finish(work, result)
}

#[test]
fn pruning_borrowed_dynamic_count_retains_original_combined_limit_and_caller_scope() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 1, &mut fixture_constants);
    let table = pruning_table(&package, vec![witness.clone()]);
    let old = Control::default();
    let expected = table.dynamic_items_observed(&old).unwrap();
    let c = OwnerControl::default();
    assert_eq!(run_count(&table, &c).unwrap(), expected);
    assert_eq!(expected, 6); // target + source + edge + trace + two values.
    assert_eq!(
        c.trace
            .lock()
            .unwrap()
            .iter()
            .map(|(_, n)| *n)
            .collect::<Vec<_>>(),
        *old.work.lock().unwrap()
    );
    assert_causes(|c| run_count(&table, c).map(|_| ()));
    let empty = pruning_table(&package, vec![]);
    let c = OwnerControl::default();
    assert_eq!(run_count(&empty, &c).unwrap(), 0);
    assert_eq!(
        *c.trace.lock().unwrap(),
        vec![(CompilePhase::Decode, 0), (CompilePhase::Decode, 0)]
    );
    let mut enforced = witness.clone();
    let mut unenforced = witness;
    unenforced.target.field = PruningDomainField::Unenforced;
    let per = (MAX_CONTROL_USE_REFERENCES - 8) / 2;
    enforced.sources[0].columns[0].values = vec![ValueId::new(0); per].into();
    unenforced.sources[0].columns[0].values = vec![ValueId::new(0); per].into();
    let exact = pruning_table(&package, vec![enforced.clone(), unenforced.clone()]);
    assert_eq!(
        run_count(&exact, &OwnerControl::default()).unwrap(),
        MAX_CONTROL_USE_REFERENCES
    );
    // Constructor declaration counting does not certify trace transport.
    unenforced.sources[0].columns[0].values = vec![ValueId::new(0); per + 1].into();
    assert_eq!(
        FrozenFragmentPruning::try_new(
            package.fragment().id(),
            vec![enforced, unenforced],
            &Control::default()
        ),
        Err(FrozenPruningError::TooLarge)
    );
}

#[test]
fn predicate_borrowed_ports_preserve_actual_source_guards_and_all_callback_causes() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (package, witness) = fixture(false, 1, &mut fixture_constants);
    let site = witness.sources[0].responsibility.site;
    for bad in [false, true] {
        let run = |c: &OwnerControl| -> Result<(), FrozenPruningError> {
            let mut observed = CompileCheckpoints::try_new(c, CompilePhase::Decode)?;
            let result = (|| {
                let exact = ExactPredicateResponsibility::try_new_in(
                    package.fragment(),
                    site,
                    &mut observed,
                )
                .map_err(PruningStructureError::from)?;
                assert_eq!(exact.anchor(), witness.sources[0].responsibility);
                let selected = PredicateConjunctSource::try_new_in(
                    package.fragment(),
                    site,
                    if bad { vec![0] } else { vec![] },
                    &mut observed,
                )
                .map_err(PruningStructureError::from)?;
                assert_eq!(selected.context(), witness.sources[0].context);
                Ok(())
            })();
            finish(observed, result)
        };
        if bad {
            assert_eq!(
                run(&OwnerControl::default()),
                Err(FrozenPruningError::Structure(
                    PruningStructureError::Source(PredicateSourceError::NotPositiveConjunction)
                ))
            );
        } else {
            run(&OwnerControl::default()).unwrap();
        }
        assert_causes(run);
    }
}
