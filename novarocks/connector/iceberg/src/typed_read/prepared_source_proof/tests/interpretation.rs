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

//! Only integer domains and name mappings in the selected private read schema affect the proof.

use super::super::{NAME_MAPPING_PROPERTY, validate_prepared_endpoint, validate_referenced_specs};
use super::{Active, domain, edit, frozen, used};
use crate::scalar_integer_domain::ScalarIntegerDomain;
use crate::schema_mapping::nominal_declaration::{PROPERTY, encode};
use novarocks_connector_types::ConnectorErrorKind;
use serde_json::json;
use std::collections::{BTreeMap, HashMap};

#[test]
fn nominal_and_default_name_mapping_use_the_existing_policy_authors() {
    let frozen = frozen();
    let domain = domain(&frozen, 20);
    let integers = BTreeMap::from([(1, ScalarIntegerDomain::Int8)]);
    let declared = frozen
        .clone()
        .into_builder(None)
        .set_properties(HashMap::from([(
            PROPERTY.to_string(),
            encode(&integers).unwrap(),
        )]))
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    assert_eq!(
        validate_prepared_endpoint(&frozen, &declared, &domain, None, &Active)
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::CorruptData
    );
    let widened = edit(&declared, |value| {
        value["properties"][PROPERTY] =
            json!(encode(&BTreeMap::from([(1, ScalarIntegerDomain::Int16)])).unwrap());
    });
    assert_eq!(
        validate_prepared_endpoint(&declared, &widened, &domain, None, &Active)
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::CorruptData
    );
    let mapping_changed = edit(&frozen, |json| {
        json["properties"][NAME_MAPPING_PROPERTY] =
            json!(r#"[{"field-id":1,"names":["different"]},{"field-id":2,"names":["value"]}]"#);
    });
    assert_eq!(
        validate_prepared_endpoint(&frozen, &mapping_changed, &domain, None, &Active)
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::CorruptData
    );
    let reformatted = edit(&frozen, |json| {
        json["properties"][NAME_MAPPING_PROPERTY] = json!(
            r#"[ { "names": [ "id" ], "field-id": 1 }, { "names": ["value"], "field-id": 2 } ]"#
        );
    });
    validate_prepared_endpoint(&frozen, &reformatted, &domain, None, &Active).unwrap();
}

#[test]
fn future_field_nominal_mapping_and_default_do_not_change_selected_interpretation() {
    let frozen = frozen();
    let domain = domain(&frozen, 20);
    let declaration = encode(&BTreeMap::from([(3, ScalarIntegerDomain::Int8)])).unwrap();
    let observed = edit(&frozen, |value| {
        let mut schema = value["schemas"][0].clone();
        schema["schema-id"] = json!(1);
        // A future retained field is outside the original To read domain.
        schema["fields"].as_array_mut().unwrap().push(json!({
            "id":3, "name":"future_integer", "required":false, "type":"int"
        }));
        schema["fields"][1]["initial-default"] = json!("future default");
        value["schemas"].as_array_mut().unwrap().push(schema);
        value["current-schema-id"] = json!(1);
        value["last-column-id"] = json!(3);
        value["properties"][PROPERTY] = json!(declaration);
        value["properties"][NAME_MAPPING_PROPERTY] = json!(
            r#"[{"field-id":3,"names":["future_integer"]},{"field-id":2,"names":["value"]},{"field-id":1,"names":["id"]}]"#
        );
    });
    validate_prepared_endpoint(&frozen, &observed, &domain, None, &Active).unwrap();
    let changed = edit(&observed, |value| {
        value["properties"][PROPERTY] =
            json!(encode(&BTreeMap::from([(3, ScalarIntegerDomain::Int16)])).unwrap());
    });
    validate_prepared_endpoint(&observed, &changed, &domain, None, &Active).unwrap();
    validate_referenced_specs(&frozen, &observed, &domain, &used(), &Active).unwrap();
}
