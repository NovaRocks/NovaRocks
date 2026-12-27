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

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::iceberg::spec::{
    FormatVersion, ListType, PartitionSpec, PrimitiveType, SortOrder, TableMetadataBuilder,
};
use crate::schema_mapping::nominal_declaration::PROPERTY;
use novarocks_connector_api::connector::MvSourceFieldCoordinate;
use novarocks_resource_api::stop::StopSource;

use super::*;

fn metadata(fields: Vec<Arc<NestedField>>, properties: HashMap<String, String>) -> TableMetadata {
    metadata_at(fields, properties, FormatVersion::V3)
}

fn metadata_at(
    fields: Vec<Arc<NestedField>>,
    properties: HashMap<String, String>,
    format: FormatVersion,
) -> TableMetadata {
    let schema = Schema::builder()
        .with_fields(fields)
        .build()
        .expect("schema");
    TableMetadataBuilder::new(
        schema,
        PartitionSpec::unpartition_spec().into_unbound(),
        SortOrder::unsorted_order(),
        "file:///mv-source-binding".into(),
        format,
        properties,
    )
    .expect("metadata")
    .assign_uuid(
        "00000000-0000-0000-0000-000000000001"
            .parse()
            .expect("UUID"),
    )
    .build()
    .expect("metadata")
    .metadata
}

fn path(parts: &[(u32, &str)], whole_subtree: bool) -> MvSourceFieldPath {
    MvSourceFieldPath {
        fields: parts
            .iter()
            .map(|(ordinal, name)| MvSourceFieldCoordinate {
                ordinal: *ordinal,
                name: (*name).to_owned(),
            })
            .collect(),
        whole_subtree,
    }
}

fn observe(
    metadata: &TableMetadata,
    paths: &[MvSourceFieldPath],
) -> Result<MvSourceBindingObservation, ConnectorError> {
    let stop = StopSource::new();
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(10),
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("context");
    project_source_binding(
        CatalogName::parse("catalog").expect("instance"),
        metadata,
        metadata.current_schema(),
        metadata.current_snapshot_id(),
        paths,
        &context,
    )
}

fn nested_fields(required: bool, extra_field: bool) -> Vec<Arc<NestedField>> {
    let mut attrs = vec![
        Arc::new(NestedField::new(
            2,
            "x",
            Type::Primitive(PrimitiveType::Long),
            required,
        )),
        Arc::new(NestedField::optional(
            3,
            "tags",
            Type::List(ListType::new(Arc::new(NestedField::list_element(
                4,
                Type::Primitive(PrimitiveType::String),
                false,
            )))),
        )),
    ];
    if extra_field {
        attrs.push(Arc::new(NestedField::optional(
            5,
            "extra",
            Type::Primitive(PrimitiveType::Int),
        )));
    }
    vec![Arc::new(NestedField::optional(
        1,
        "attrs",
        Type::Struct(StructType::new(attrs)),
    ))]
}

#[test]
fn empty_bindings_keep_object_identity_without_io() {
    let source = metadata(nested_fields(true, false), HashMap::new());
    let original = observe(&source, &[]).expect("empty access set");
    let replacement = TableMetadataBuilder::new_from_metadata(source, None)
        .assign_uuid(
            "00000000-0000-0000-0000-000000000002"
                .parse()
                .expect("UUID"),
        )
        .build()
        .expect("replacement")
        .metadata;
    let replacement = observe(&replacement, &[]).expect("replacement access set");

    assert_eq!(original.catalog_instance.as_str(), "catalog");
    assert_eq!(
        original.object_id.as_bytes().as_ref(),
        b"00000000-0000-0000-0000-000000000001"
    );
    assert_eq!(original.object_kind, MvSourceObjectKind::Table);
    assert!(original.paths.is_empty());
    assert_ne!(original.object_fact, replacement.object_fact);
    assert_eq!(original.path_fact, replacement.path_fact);
    assert_eq!(original.type_fact, replacement.type_fact);
}

#[test]
fn nested_selection_preserves_required_and_ignores_unselected_siblings() {
    let source = metadata(nested_fields(true, false), HashMap::new());
    let unrelated = metadata(nested_fields(true, true), HashMap::new());
    let nullable = metadata(nested_fields(false, false), HashMap::new());
    let select_x = path(&[(0, "attrs"), (0, "x")], false);
    let x = observe(&source, std::slice::from_ref(&select_x)).expect("select x");
    let fields = &x.paths[0].fields;
    assert_eq!(fields[0].connector_field_id.as_ref(), &1_i32.to_be_bytes());
    assert_eq!(fields[1].connector_field_id.as_ref(), &2_i32.to_be_bytes());
    assert_eq!(fields[0].kind, MvSourceFieldKind::Struct);
    assert!(!fields[0].required);
    assert_eq!(fields[1].kind, MvSourceFieldKind::Scalar);
    assert!(fields[1].required);

    let same = observe(&unrelated, std::slice::from_ref(&select_x)).expect("unrelated sibling");
    assert_eq!(x, same);
    let changed = observe(&nullable, &[select_x]).expect("new required bit");
    assert_eq!(x.path_fact, changed.path_fact);
    assert_ne!(x.type_fact, changed.type_fact);

    let whole = path(&[(0, "attrs")], true);
    assert_ne!(
        observe(&source, std::slice::from_ref(&whole))
            .expect("whole attrs")
            .type_fact,
        observe(&unrelated, &[whole])
            .expect("larger attrs")
            .type_fact,
    );
    let tags = observe(&source, &[path(&[(0, "attrs"), (1, "tags")], true)]).expect("whole list");
    let novarocks_connector_types::ConnectorSourceType::Iceberg(leaf) = &tags.paths[0].leaf_type;
    assert!(matches!(
        leaf.nodes(),
        [
            novarocks_connector_types::IcebergSourceTypeNode::List {
                element_required: false,
                ..
            },
            novarocks_connector_types::IcebergSourceTypeNode::Primitive(
                novarocks_connector_types::IcebergSourcePrimitive::String
            ),
        ],
    ));
}

#[test]
fn path_set_canonicalization_keeps_request_response_coordinates() {
    let source = metadata(nested_fields(true, false), HashMap::new());
    let x = path(&[(0, "attrs"), (0, "x")], false);
    let tags = path(&[(0, "attrs"), (1, "tags")], true);
    let forward = observe(&source, &[x.clone(), tags.clone()]).expect("forward paths");
    let reversed = observe(&source, &[tags, x.clone(), x]).expect("reordered duplicate path");
    assert_eq!(forward.path_fact, reversed.path_fact);
    assert_eq!(forward.type_fact, reversed.type_fact);
    assert_eq!(
        forward.read_declarations_fact,
        reversed.read_declarations_fact
    );
    assert_eq!(forward.paths[0], reversed.paths[1]);
    assert_eq!(forward.paths[1], reversed.paths[0]);
}

#[test]
fn read_declarations_scope_same_named_leaves_and_subtree_to_their_physical_aliases() {
    let fields = || {
        let parent = |id, name, first| {
            Arc::new(NestedField::optional(
                id,
                name,
                Type::Struct(StructType::new(vec![
                    Arc::new(NestedField::required(
                        first,
                        "id",
                        Type::Primitive(PrimitiveType::Long),
                    )),
                    Arc::new(NestedField::optional(
                        first + 1,
                        "sibling",
                        Type::Primitive(PrimitiveType::Int),
                    )),
                ])),
            ))
        };
        vec![parent(1, "left", 2), parent(4, "right", 5)]
    };
    let observe_alias = |sibling: &str| {
        // Create assigns IDs to both roots before visiting their children.
        let raw = format!(
            r#"[
            {{"field-id":1,"names":["old_left","left"],"fields":[
              {{"field-id":3,"names":["id"]}},{{"field-id":4,"names":["{sibling}"]}}
            ]}},
            {{"field-id":2,"names":["old_right","right"],"fields":[
              {{"field-id":5,"names":["id"]}},{{"field-id":6,"names":["sibling"]}}
            ]}}
        ]"#
        );
        let source = metadata(
            fields(),
            HashMap::from([(TableProperties::PROPERTY_DEFAULT_NAME_MAPPING.into(), raw)]),
        );
        observe(
            &source,
            &[
                path(&[(0, "left"), (0, "id")], false),
                path(&[(1, "right"), (0, "id")], false),
                path(&[(0, "left")], true),
            ],
        )
        .unwrap()
    };
    let before = observe_alias("sibling");
    let after = observe_alias("legacy_sibling");
    for (index, ids, physical) in [(0, [1, 3], "old_left"), (1, [2, 5], "old_right")] {
        let mut expected = writer("novarocks.iceberg.mv-source-path-read");
        expected.sequence(0); // no silent value reinterpretation/defaults
        expected.sequence(0); // no projected defaults on ancestors
        write_ids(&mut expected, &ids);
        expected.boolean(false);
        expected.sequence(2);
        expected.i32(ids[0]);
        expected.boolean(false);
        expected.sequence(2);
        for alias in if index == 0 {
            ["left", physical]
        } else {
            [physical, "right"]
        } {
            expected.text(alias);
        }
        expected.i32(ids[1]);
        expected.boolean(true);
        expected.i32(ids[0]);
        expected.sequence(1);
        expected.text("id");
        assert_eq!(
            before.paths[index]
                .read_declaration
                .canonical_bytes()
                .as_ref(),
            expected.finish()
        );
        assert_eq!(before.paths[index], after.paths[index]);
    }
    assert_ne!(
        before.paths[2].read_declaration,
        after.paths[2].read_declaration
    );
    assert_ne!(before.complete_name_mapping, after.complete_name_mapping);
    assert_eq!(
        before.endpoint_visibility,
        MvSourceEndpointVisibility::NoSnapshot
    );
}

#[test]
fn read_declarations_detect_only_observed_read_changes() {
    let build = |initial, write, integer, other_domain, mapping: &str| {
        let fields = vec![
            Arc::new(
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int))
                    .with_initial_default(Literal::int(initial))
                    .with_write_default(Literal::int(write)),
            ),
            Arc::new(NestedField::optional(
                2,
                "payload",
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                3,
                "raw",
                Type::Primitive(PrimitiveType::Fixed(16)),
            )),
        ];
        let domains = vec![
            serde_json::json!({"id":1, "domain":integer}),
            serde_json::json!({"id":2, "domain":other_domain}),
        ];
        metadata(
            fields,
            HashMap::from([
                (
                    PROPERTY.into(),
                    serde_json::json!({"version":1, "fields":domains}).to_string(),
                ),
                (
                    TableProperties::PROPERTY_DEFAULT_NAME_MAPPING.into(),
                    mapping.into(),
                ),
            ]),
        )
    };
    let map = r#"[{"field-id":1,"names":["id"]}]"#;
    let paths = [
        path(&[(0, "id")], false),
        path(&[(1, "payload")], false),
        path(&[(2, "raw")], false),
    ];
    let original = observe(&build(4, 5, "tinyint", "tinyint", map), &paths).expect("declarations");
    let write_only = observe(
        &build(
            4,
            7,
            "tinyint",
            "tinyint",
            r#"[ { "names": ["id"], "field-id": 1 } ]"#,
        ),
        &paths,
    )
    .expect("write-only and name-mapping spelling");
    assert_eq!(original, write_only);

    for modified in [
        build(6, 5, "tinyint", "tinyint", map),
        build(4, 5, "smallint", "tinyint", map),
        build(4, 5, "tinyint", "smallint", map),
        build(
            4,
            5,
            "tinyint",
            "tinyint",
            r#"[{"field-id":1,"names":["old_id"]}]"#,
        ),
    ] {
        let modified = observe(&modified, &paths).expect("changed declaration");
        assert_eq!(original.object_fact, modified.object_fact);
        assert_eq!(original.path_fact, modified.path_fact);
        assert_eq!(original.type_fact, modified.type_fact);
        assert_ne!(
            original.read_declarations_fact,
            modified.read_declarations_fact
        );
    }

    let only_id = &paths[..1];
    let other_domain_elsewhere = build(4, 5, "tinyint", "smallint", map);
    assert_eq!(
        observe(&build(4, 5, "tinyint", "tinyint", map), only_id).expect("id only"),
        observe(&other_domain_elsewhere, only_id).expect("unconsumed domains"),
    );
}

#[test]
fn bad_coordinates_and_container_descents_are_typed() {
    let source = metadata(nested_fields(true, false), HashMap::new());
    assert_eq!(
        observe(&source, &[path(&[(0, "attrs"), (0, "tags")], false)])
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::NotFound,
    );
    assert_eq!(
        observe(
            &source,
            &[path(&[(0, "attrs"), (1, "tags"), (0, "element")], false)]
        )
        .unwrap_err()
        .kind(),
        ConnectorErrorKind::Unsupported,
    );
    assert_eq!(
        observe(&source, &[path(&[(0, "attrs")], false)])
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::InvalidRequest,
    );
}

#[test]
fn ancestor_default_projects_only_the_consumed_leaf() {
    let build = |selected, sibling| {
        let fields = vec![
            Arc::new(NestedField::optional(
                2,
                "x",
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                3,
                "sibling",
                Type::Primitive(PrimitiveType::Int),
            )),
        ];
        let default = Literal::Struct(
            [Some(Literal::int(selected)), Some(Literal::int(sibling))]
                .into_iter()
                .collect(),
        );
        let attrs = NestedField::optional(1, "attrs", Type::Struct(StructType::new(fields)))
            .with_initial_default(default);
        metadata(vec![Arc::new(attrs)], HashMap::new())
    };

    let selected = path(&[(0, "attrs"), (0, "x")], false);
    let a = observe(&build(1, 2), std::slice::from_ref(&selected)).expect("old default");
    let b = observe(&build(1, 3), std::slice::from_ref(&selected)).expect("new sibling default");
    let c = observe(&build(4, 2), &[selected]).expect("new selected default");
    assert_eq!(a, b);
    assert_eq!(a.type_fact, c.type_fact);
    assert_ne!(a.read_declarations_fact, c.read_declarations_fact);
}

fn source_mapping(raw: &str) -> Vec<u8> {
    let mut fact = writer(MAPPING_DOMAIN);
    fact.text(&crate::schema_mapping::canonical_name_mapping(raw).unwrap());
    fact.finish()
}

fn source_history() -> TableMetadata {
    use crate::iceberg::spec::{Operation, Snapshot, Summary};
    let table = metadata(nested_fields(false, true), HashMap::new());
    let timestamp = table.last_updated_ms();
    let mut builder = TableMetadataBuilder::new_from_metadata(table, None)
        .add_schema(
            Schema::builder()
                .with_fields(nested_fields(false, false))
                .build()
                .unwrap(),
        )
        .unwrap()
        .set_current_schema(-1)
        .unwrap();
    for (id, parent, seq) in [(101, None, 1), (102, Some(101), 2)] {
        let snapshot = Snapshot::builder()
            .with_snapshot_id(id)
            .with_parent_snapshot_id(parent)
            .with_sequence_number(seq)
            .with_timestamp_ms(timestamp + seq)
            .with_schema_id(1)
            .with_manifest_list(format!("memory://history/{id}.avro"))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_row_range(0, 0)
            .build();
        builder = builder.add_snapshot(snapshot).unwrap();
    }
    builder.build().unwrap().metadata
}

#[test]
fn mapping_additions_require_the_published_schema_and_all_earlier_retained_fields() {
    use MvSourceMappingComparison::*;
    let all = source_history();
    let refs = TableMetadataBuilder::new_from_metadata(all.clone(), None)
        .remove_snapshots(&[101])
        .build()
        .unwrap()
        .metadata;
    let old = source_mapping(r#"[{"field-id":1,"names":["attrs"]}]"#);
    let new = source_mapping(
        r#"[{"field-id":1,"names":["attrs"],"fields":[{"field-id":6,"names":["new"]}]}]"#,
    );
    assert_eq!(
        compare_mapping(&refs, false, &old, &new, Some(101)).unwrap(),
        NeedHistory
    );
    assert_eq!(
        compare_mapping(&all, true, &old, &new, Some(101)).unwrap(),
        Same
    );
    assert_eq!(
        compare_mapping(&refs, true, &old, &new, Some(101)).unwrap(),
        Changed
    );
    assert_eq!(
        compare_mapping(&refs, false, &old, &new, None).unwrap(),
        Changed
    );
    for (id, name) in [(2, "x"), (5, "extra")] {
        let added = source_mapping(&format!(
            r#"[{{"field-id":1,"names":["attrs"],"fields":[{{"field-id":{id},"names":["{name}"]}}]}}]"#
        ));
        assert_eq!(
            compare_mapping(&all, true, &old, &added, Some(101)).unwrap(),
            Changed
        );
    }
}

#[test]
fn mapping_edits_and_missing_ids_are_decisive_before_history_loading() {
    use MvSourceMappingComparison::*;
    let table = metadata(nested_fields(false, false), HashMap::new());
    let old = source_mapping(r#"[{"field-id":1,"names":["attrs"]}]"#);
    let equal = source_mapping(r#"[ { "names": ["attrs"], "field-id": 1 } ]"#);
    assert_eq!(
        compare_mapping(&table, false, &old, &equal, Some(101)).unwrap(),
        Same
    );
    for modified in [
        r#"[]"#,
        r#"[{"field-id":1,"names":["attrs","alias"]}]"#,
        r#"[{"field-id":1,"names":[]},{"field-id":6,"names":["attrs"]}]"#,
        r#"[{"field-id":1,"names":["attrs"]},{"names":["without-id"]}]"#,
    ] {
        assert_eq!(
            compare_mapping(&table, false, &old, &source_mapping(modified), Some(101)).unwrap(),
            Changed
        );
    }
    assert!(compare_mapping(&table, false, b"malformed", &old, Some(101)).is_err());
}

#[test]
fn definition_source_rejects_v1_even_when_empty() {
    let table = metadata_at(
        nested_fields(false, false),
        HashMap::new(),
        FormatVersion::V1,
    );
    assert_eq!(
        observe(&table, &[]).unwrap_err().kind(),
        ConnectorErrorKind::Unsupported
    );
}
