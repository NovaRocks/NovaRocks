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

use super::*;
use bytes::Bytes;
use novarocks_connector_api::connector::*;
use novarocks_connector_types::{
    CatalogName, ConnectorTableDefinitionFacts, ConnectorTableHandle, ConnectorTableIdentity,
    ConnectorTablePlanningFacts,
};

pub(in super::super) fn observed(
    planning_pin: ConnectorControlPlanningPin,
    snapshot: i64,
) -> CapturedRefreshSource {
    let context = novarocks_catalog::test_support::test_request_context();
    let identity = ConnectorTableIdentity {
        catalog_name: planning_pin.binding().descriptor().catalog_name.clone(),
        namespace: Arc::from("ns"),
        table: Arc::from("source"),
    };
    let object = ConnectorTableObjectId::try_new(Bytes::from_static(b"stable-object")).unwrap();
    let revision = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
        planning_pin.binding().descriptor().connector_name.clone(),
        &object,
        Some(snapshot),
    )
    .unwrap();
    let observation = crate::domain::storage_observation::MvRefreshBaseObservation::try_new(
        identity.clone(),
        object,
        Some(snapshot),
        &context,
    )
    .unwrap();
    let metadata = novarocks_catalog::test_support::schema::declared_test_metadata(
        ConnectorTableMetadataHeader {
            identity,
            planning_facts: ConnectorTablePlanningFacts::empty(),
            definition_facts: ConnectorTableDefinitionFacts::empty(),
            version: None,
            statistics_data_version: None,
            table: ConnectorTableHandle::try_new(
                planning_pin.binding().descriptor().catalog_name.clone(),
                Bytes::from_static(b"frozen-observation"),
            )
            .unwrap(),
        },
        Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
        ])),
        vec![novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int64,
            false,
        )],
    );
    CapturedRefreshSource::new(
        RefreshSourceSchema::Current,
        TableIdentity {
            catalog: "ice".into(),
            namespace: "ns".into(),
            table: "source".into(),
        },
        planning_pin,
        metadata,
        observation,
        Some(snapshot),
        revision,
    )
}
pub(in super::super) fn planning_pin(epoch: u8) -> ConnectorControlPlanningPin {
    ConnectorControlPlanningPin::new(
        Arc::new(novarocks_catalog::test_support::test_control_binding_for(
            CatalogName::parse("ice").unwrap(),
            epoch,
        )),
        || {},
    )
}

#[test]
fn an_observed_current_schema_cannot_substitute_for_a_completed_to_preparation() {
    let original = observed(planning_pin(7), 17);
    // The complete initial metadata is available, yet no Connector receipt
    // has certified the selected To schema or executable provenance.
    assert!(original.metadata().is_err());
    assert!(original.to_receipt().is_err());
    assert!(original.receipt(None).is_none());
}

#[test]
fn occurrence_aliases_share_the_original_pin_but_other_roots_do_not() {
    let stock = CapturedRefreshSources::default();
    let first = stock.install(observed(planning_pin(7), 17)).unwrap();
    let alias = TableIdentity {
        catalog: "ice".into(),
        namespace: "ns".into(),
        table: "alias".into(),
    };
    stock.bind_alias(alias.clone(), first.clone()).unwrap();
    assert!(Arc::ptr_eq(&first, &stock.require(&alias).unwrap()));
    assert_eq!(stock.require(&alias).unwrap().snapshot, Some(17));
    // A second Current observation cannot replace facts already selected
    // inside this Root, even when its logical name still matches.
    assert!(stock.install(observed(planning_pin(7), 18)).is_err());
    assert_eq!(stock.require(&alias).unwrap().snapshot, Some(17));
    let same_facts_other_root = CapturedRefreshSources::default();
    let independent = same_facts_other_root
        .install(observed(first.planning_pin.clone(), 17))
        .unwrap();
    assert_eq!(first.binding(), independent.binding());
    assert_eq!(first.object, independent.object);
    assert_eq!(first.revision, independent.revision);
    assert!(!Arc::ptr_eq(&first, &independent));
    let other = CapturedRefreshSources::default();
    let second = other.install(observed(planning_pin(8), 18)).unwrap();
    assert!(!Arc::ptr_eq(&first, &second));
    assert_ne!(
        first.planning_pin.binding().incarnation(),
        second.planning_pin.binding().incarnation()
    );
    assert_eq!(second.snapshot, Some(18));
}

#[test]
fn repeated_positions_share_only_the_same_original_selection() {
    use novarocks_sql::planning::catalog::SqlMvReadChoice as Choice;
    let stock = CapturedRefreshSources::default();
    let pin = planning_pin(7);
    for (index, (choice, id)) in [
        (Choice::Current, 17),
        (Choice::Branch("main".into()), 17),
        (Choice::Snapshot(17), 17),
        (Choice::Tag("v".into()), 15),
        (Choice::TimestampMillis(42), 15),
        (Choice::Current, 17),
    ]
    .into_iter()
    .enumerate()
    {
        let mut capture = observed(pin.clone(), id);
        if choice != Choice::Current {
            capture.schema = RefreshSourceSchema::Selected;
        }
        capture.choice = choice;
        stock.install_occurrence(index as u32 + 1, capture).unwrap();
    }
    assert_eq!(stock.bindings().len(), 5);
    let read = |id| stock.occurrence(id).unwrap();
    assert!(Arc::ptr_eq(&read(1), &read(6)));
    assert!(!Arc::ptr_eq(&read(1), &read(2)));
    assert!(!Arc::ptr_eq(&read(2), &read(3)));
    assert!(!Arc::ptr_eq(&read(4), &read(5)));
    assert_eq!(read(4).snapshot, Some(15));
    let owner = |snapshot| {
        let mut value = observed(pin.clone(), snapshot);
        value.reader = novarocks_sql::compiler::CheckSubject::Explicit(
            novarocks_connector_types::ConnectorIdentity::new("owner", vec![]).unwrap(),
        );
        value
    };
    assert!(stock.install_occurrence(7, owner(19)).is_err());
    stock.install_occurrence(7, owner(17)).unwrap();
    stock.install_occurrence(8, owner(17)).unwrap();
    assert!(!Arc::ptr_eq(&read(1), &read(7)));
    assert!(Arc::ptr_eq(&read(7), &read(8)));
    assert!(stock.install_occurrence(9, observed(pin, 19)).is_err());
}
