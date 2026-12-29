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
use crate::iceberg::spec::{ListType, MapType};

fn buyer_schema() -> IcebergSchema {
    let text = Type::Primitive(PrimitiveType::String);
    IcebergSchema::builder()
        .with_fields([
            NestedField::optional(
                10,
                "buyer",
                Type::Struct(StructType::new(vec![
                    NestedField::optional(11, "city", text.clone()).into(),
                    NestedField::optional(12, "region", text.clone()).into(),
                    NestedField::optional(13, "tier", text.clone()).into(),
                ])),
            )
            .into(),
            NestedField::optional(
                20,
                "tags",
                Type::List(ListType::new(
                    NestedField::list_element(21, text.clone(), false).into(),
                )),
            )
            .into(),
            NestedField::optional(
                30,
                "labels",
                Type::Map(MapType::new(
                    NestedField::map_key_element(31, text.clone()).into(),
                    NestedField::map_value_element(32, text, false).into(),
                )),
            )
            .into(),
        ])
        .build()
        .unwrap()
}

#[test]
fn nested_identities_follow_the_files_spec_order_and_keep_explicit_nulls() {
    let table = buyer_schema();
    let region = r#"{"field-id":1000,"source-id":12,"name":"market","transform":"identity"}"#;
    let city = r#"{"field-id":1001,"source-id":11,"name":"town","transform":"identity"}"#;
    let cn = Some(Literal::string("CN"));
    for (first, last, values) in [
        (region, city, [None, cn.clone()]),
        (city, region, [cn.clone(), None]),
    ] {
        let spec: PartitionSpec =
            serde_json::from_str(&format!(r#"{{"spec-id":7,"fields":[{first},{last}]}}"#)).unwrap();
        let values = IcebergStruct::from_iter(values);
        let original = FieldSources::new(
            FileFieldIdCoverage::Complete,
            Some(&spec),
            Some(&values),
            &table,
        )
        .unwrap();
        assert_eq!(original.preferred_identity(11, true, false), None);
        assert_eq!(original.preferred_identity(11, false, false), Some(&cn));
        assert_eq!(original.preferred_identity(12, false, false), Some(&None));
        assert_eq!(original.identity(13), None);
        let mapped = FieldSources::new(
            FileFieldIdCoverage::None,
            Some(&spec),
            Some(&values),
            &table,
        )
        .unwrap();
        assert_eq!(mapped.preferred_identity(11, true, false), Some(&cn));
        assert_eq!(mapped.preferred_identity(12, true, false), Some(&None));
        assert!(
            FieldSources::new(
                FileFieldIdCoverage::None,
                Some(&spec),
                Some(&IcebergStruct::empty()),
                &table
            )
            .is_err()
        );
    }
}

#[test]
fn only_struct_reachable_identity_sources_survive_the_schema_change() {
    let table = buyer_schema();
    let spec: PartitionSpec = serde_json::from_str(
        r#"{"spec-id":8,"fields":[
        {"field-id":1000,"source-id":10,"name":"parent","transform":"identity"},
        {"field-id":1001,"source-id":21,"name":"element","transform":"identity"},
        {"field-id":1002,"source-id":31,"name":"key","transform":"identity"},
        {"field-id":1003,"source-id":32,"name":"value","transform":"identity"},
        {"field-id":1004,"source-id":99,"name":"dropped","transform":"identity"},
        {"field-id":1005,"source-id":12,"name":"region_bucket","transform":"bucket[2]"},
        {"field-id":1006,"source-id":11,"name":"city","transform":"identity"}
    ]}"#,
    )
    .unwrap();
    let cn = Some(Literal::string("CN"));
    let values = IcebergStruct::from_iter([None, None, None, None, None, None, cn.clone()]);
    let sources = FieldSources::new(
        FileFieldIdCoverage::None,
        Some(&spec),
        Some(&values),
        &table,
    )
    .unwrap();
    for id in [10, 21, 31, 32, 99, 12] {
        assert_eq!(sources.identity(id), None);
    }
    assert_eq!(sources.identity(11), Some(&cn));
}

#[test]
fn mapped_empty_struct_still_occupies_its_root_slot() {
    // Physical layouts of the empty_struct and missing_buyer ORC files.
    let mapping = crate::schema_mapping::parse_name_mapping(
        r#"[{"field-id":10,"names":["buyer"],"fields":[{"field-id":13,"names":["tier"]}]},{"field-id":1,"names":["order_id"]}]"#,
    ).unwrap();
    let order = Field::new("order_id", DataType::Int64, true);
    let buyer = Field::new("buyer", DataType::Struct(Fields::empty()), true);
    for (fields, slot) in [(vec![buyer, order.clone()], Some(0)), (vec![order], None)] {
        let file = Arc::new(ArrowSchema::new(fields));
        let (coverage, resolved) = super::super::orc::resolve(&file, Some(&mapping)).unwrap();
        assert_eq!(coverage, FileFieldIdCoverage::None);
        let roots = PhysicalIndex::build(&resolved).unwrap();
        assert_eq!(roots.index_of(10), slot);
        assert_eq!(roots.index_of(13), None);
    }
}
