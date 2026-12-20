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

//! Mutate a private validated recipe map or pass an invalid scan directly to admission.

use crate::testkit::scan::*;
use crate::{FragmentCompileError, compile_fragment, validate_fragment_connectors};
use novarocks_connector_api::ConnectorReadProgramRecipe;
use novarocks_connector_types::*;
use novarocks_functions::PureEngineFunctionCatalog;
use novarocks_physical_plan::{NodeId, *};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
use std::collections::BTreeMap;
use std::sync::Arc;

pub(super) fn functions() -> PureEngineFunctionCatalog {
    crate::fixtures::FUNCTIONS.predicate(novarocks_scalar_types::OperatorFunction::GreaterThan)
}

fn fixture(spec: Spec) -> Fixture {
    build_scan(spec, &functions())
}
#[test]
fn metadata_relation_with_a_non_system_kind_is_invalid() {
    let fixture = fixture(Spec {
        metadata: true,
        kind: ConnectorReadRelationKind::SystemTable,
        ..Spec::slice()
    });
    let mut node = fixture.package.fragment().nodes()[&SCAN].clone();
    let NodeKind::Scan { relation, .. } = &mut node.kind else {
        panic!("scan");
    };
    let Relation::Metadata(metadata) = relation.as_mut() else {
        panic!("metadata");
    };
    metadata.read.relation = ConnectorReadRelationPayload::new(
        ConnectorReadRelationKind::Table,
        payload(&binding(), ConnectorCodecCategory::ReadTable, b"table"),
        payload(&binding(), ConnectorCodecCategory::ReadView, b"view"),
    );
    let mut work = CompileCheckpoints::try_new(&FixtureControl, CompilePhase::Validate).unwrap();
    assert!(matches!(
        crate::scan::admit_scan(&node, None, &mut work),
        Err(FragmentCompileError::Invalid(
            "metadata relation is not a system table"
        ))
    ));
}

#[test]
fn connector_read_recipes_must_cover_exactly_the_scan_nodes() {
    let fixture = fixture(Spec::slice());
    let validated = |edit: fn(&mut BTreeMap<NodeId, ConnectorReadProgramRecipe>)| {
        let mut validated = validate_fragment_connectors(
            Arc::clone(&fixture.package),
            &connectors(),
            &FixtureControl,
        )
        .unwrap();
        edit(&mut validated.reads);
        compile_fragment(validated, &functions(), options(None), &FixtureControl)
    };
    // A scan without its validated recipe is never lowered from the package.
    assert!(matches!(
        validated(|reads| reads.clear()),
        Err(FragmentCompileError::Invalid(
            "scan has no connector read recipe"
        ))
    ));
    // A recipe naming no scan node is not silently dropped.
    assert!(matches!(
        validated(|reads| {
            let recipe = reads[&SCAN].clone();
            reads.insert(NodeId::new(99), recipe);
        }),
        Err(FragmentCompileError::Invalid(
            "connector read recipe names no admitted scan node"
        ))
    ));
}
