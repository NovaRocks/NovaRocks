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

//! Observe private writer requests and input lineage using the Iceberg installation.

use crate::compiler::{SqlAuthoredPhysicalPlan, SqlCompileControl, SqlFunctionCatalog};
use crate::planner::distributed::build::physical_writer_requests::{
    PhysicalWriterRequestError, author_physical_writer_request_observed,
};
use novarocks_functions::testkit::installed_bundles;
use novarocks_iceberg_functions::IcebergFunctionBundle;
use novarocks_physical_plan::{NodeKind, PhysicalCallSite};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};

#[derive(Debug, Eq, PartialEq)]
struct WriterStateSourceObservation {
    partials: usize,
    no_contributions: usize,
    independent_lineages: usize,
    request_errors: Vec<String>,
}

fn observe(
    owner: &SqlAuthoredPhysicalPlan,
    control: &dyn PureCompileControl,
) -> Result<WriterStateSourceObservation, String> {
    let mut observed = WriterStateSourceObservation {
        partials: 0,
        no_contributions: 0,
        independent_lineages: 0,
        request_errors: Vec::new(),
    };
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)
        .map_err(|e| format!("{e:?}"))?;
    for fragment in owner.plan().fragments().values() {
        for node in fragment.nodes().values() {
            if let NodeKind::TableFinish(finish) = &node.kind {
                for (ordinal, call) in finish.final_aggregates.iter().enumerate() {
                    let site = PhysicalCallSite::WriterFinal {
                        node: node.id,
                        call: u32::try_from(ordinal).unwrap(),
                    };
                    let entry = owner
                        .checked_writer_aggregate_source_observed(
                            fragment, node, site, call, &mut work,
                        )
                        .map_err(|e| format!("{e:?}"))?;
                    let request = entry.captured().request();
                    assert_eq!(request.logical_argument_count, 1);
                    assert!(matches!(
                        request.arguments,
                        [novarocks_functions::FunctionArgument::Value { .. }]
                    ));
                    // Request validity and state lineage are independent observations.
                    if let Err(error) = author_physical_writer_request_observed(&entry, &mut work) {
                        if let PhysicalWriterRequestError::Control(cause) = &error {
                            return Err(cause.to_string());
                        }
                        observed.request_errors.push(format!("{error:?}"));
                    }
                    entry
                        .state_inputs_observed(&mut work)
                        .map_err(|e| format!("{e:?}"))?
                        .visit_observed(
                            &mut work,
                            |producer, _, work| {
                                observed.partials += 1;
                                if !producer
                                    .captured()
                                    .logical_identity()
                                    .same_lineage(entry.captured().logical_identity())
                                {
                                    observed.independent_lineages += 1;
                                }
                                work.step()?;
                                Ok(())
                            },
                            |_, _, _, _| Ok(()),
                            |_, work| {
                                observed.no_contributions += 1;
                                work.step()?;
                                Ok(())
                            },
                        )
                        .map_err(|e| format!("{e:?}"))?;
                }
            }
        }
    }
    work.finish().map_err(|e| format!("{e:?}"))?;
    Ok(observed)
}

fn check(counts: &[usize], partials: usize, none: usize, independent: usize) {
    let installed = installed_bundles(&[&IcebergFunctionBundle]);
    let functions = SqlFunctionCatalog::snapshot(installed.metadata());
    let owner =
        super::authored_with_installation(counts, &vec![false; counts.len()], functions, installed);
    let observed = observe(&owner, &SqlCompileControl::unbounded()).unwrap();
    assert!(
        observed.request_errors.is_empty(),
        "fresh exact request author must succeed: {:?}",
        observed.request_errors
    );
    assert_eq!(
        (
            observed.partials,
            observed.no_contributions,
            observed.independent_lineages
        ),
        (partials, none, independent)
    );
}

#[test]
fn numeric_unary_exact_writer_source_independent_two_targets_share_channel() {
    check(&[1, 1], 2, 0, 1);
}

#[test]
fn numeric_unary_exact_writer_source_positive_sparse_no_contribution() {
    check(&[1, 0], 1, 1, 0);
}

#[test]
fn numeric_unary_exact_writer_source_repeated_and_sparse_channel_occurrences() {
    check(&[2, 1], 3, 1, 1);
}
