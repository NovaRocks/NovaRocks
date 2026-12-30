// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::iceberg::spec::{FormatVersion, PartitionSpec, Schema, SortOrder, TableMetadataBuilder};

const POINTER: &str = "s3://test/data/metadata/v1.metadata.json";

fn metadata(column_doc: &str, comment: &str) -> TableMetadata {
    let fields = [
        NestedField::required(1, "id", Type::Primitive(P::Long)),
        NestedField::optional(2, "amount", Type::Primitive(P::Long)),
        NestedField::optional(3, "label", Type::Primitive(P::String)).with_doc(column_doc),
    ];
    let schema = Schema::builder()
        .with_fields(fields.into_iter().map(Arc::new))
        .build()
        .unwrap();
    TableMetadataBuilder::new(
        schema,
        PartitionSpec::unpartition_spec().into_unbound(),
        SortOrder::unsorted_order(),
        "s3://test/data".to_owned(),
        FormatVersion::V2,
        HashMap::from([("comment".to_owned(), comment.to_owned())]),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata
}

fn record(input: TableInput) -> Table {
    Table::builder()
        .name("orders")
        .set_table_type(input.table_type)
        .set_storage_descriptor(input.storage_descriptor)
        .set_parameters(input.parameters)
        .build()
        .unwrap()
}

#[test]
fn only_current_marked_columns_are_reused_for_listing() {
    let input = table_input(
        "orders",
        Some("alice"),
        &metadata("details", "orders"),
        POINTER,
        HashMap::new(),
        true,
    )
    .unwrap();
    assert_eq!(input.owner(), Some("alice"));
    assert_eq!(input.table_type(), Some("EXTERNAL_TABLE"));
    assert_eq!(
        input.storage_descriptor().unwrap().location(),
        Some("s3://test/data")
    );
    assert_eq!(input.parameters().unwrap()["comment"], "orders");
    let mut table = record(input);
    let columns = table.storage_descriptor().unwrap().columns();
    assert_eq!(columns[0].parameters().unwrap()[TYPE_ID], "bigint");
    assert_eq!(columns[0].parameters().unwrap()[NOT_NULL], "true");
    assert!(columns[1].parameters().is_none());
    assert_eq!(columns[2].r#type(), Some("string"));
    assert_eq!(columns[2].parameters().unwrap()[TYPE_ID], "varchar");
    let found = cached_columns(&table, true).unwrap();
    assert_eq!(found.len(), 3);
    assert!(found[0].not_null);
    assert!(!found[1].not_null);
    assert_eq!(found[1].type_id, "bigint");
    assert_eq!(found[2].comment.as_deref(), Some("details"));
    assert!(cached_columns(&table, false).is_none());
    table
        .parameters
        .as_mut()
        .unwrap()
        .insert(VALID_FOR.into(), "old".into());
    assert!(cached_columns(&table, true).is_none());
    table
        .parameters
        .as_mut()
        .unwrap()
        .insert(VALID_FOR.into(), POINTER.into());
    for col in table
        .storage_descriptor
        .as_mut()
        .unwrap()
        .columns
        .as_mut()
        .unwrap()
    {
        col.parameters = None;
    }
    assert!(cached_columns(&table, true).is_none());
}

#[test]
fn one_ineligible_column_prevents_the_entire_projection() {
    for doc in ["😀".repeat(128), "line\nbreak".into()] {
        let input = table_input(
            "orders",
            None,
            &metadata(&doc, "ok"),
            POINTER,
            HashMap::new(),
            true,
        )
        .unwrap();
        assert!(input.storage_descriptor().unwrap().columns().is_empty());
        assert!(cached_columns(&record(input), true).is_none());
    }
    let input = table_input(
        "orders",
        None,
        &metadata("ok", &"x".repeat(512001)),
        POINTER,
        HashMap::new(),
        true,
    )
    .unwrap();
    let params = input.parameters().unwrap();
    assert!(!params.contains_key("comment"));
    assert_eq!(params[PREVENT_COMMENT], "true");
    assert!(cached_columns(&record(input), true).is_some());
}

#[test]
fn rewriting_without_cache_never_advertises_a_stale_projection() {
    let inherited = HashMap::from([
        (VALID_FOR.into(), "old".into()),
        ("custom".into(), "preserved".into()),
    ]);
    let input = table_input(
        "orders",
        None,
        &metadata("doc", "comment"),
        POINTER,
        inherited,
        false,
    )
    .unwrap();
    let params = input.parameters().unwrap();
    assert_eq!(params["custom"], "preserved");
    assert_eq!(params["metadata_location"], POINTER);
    assert!(!params.contains_key(VALID_FOR));
    assert!(input.storage_descriptor().unwrap().columns().is_empty());
}

#[test]
fn nested_column_type_ids_round_trip_and_reject_unrecognized_types() {
    let ty = Type::Struct(StructType::new(vec![
        Arc::new(NestedField::optional(
            1,
            "A\"B",
            Type::List(ListType::new(Arc::new(NestedField::list_element(
                2,
                Type::Primitive(P::Timestamptz),
                false,
            )))),
        )),
        Arc::new(NestedField::optional(
            3,
            "dims",
            Type::Map(MapType::optional(
                4,
                Type::Primitive(P::String),
                5,
                Type::decimal(9, 3).unwrap(),
            )),
        )),
    ]));
    let (_, id) = spellings(&ty);
    assert_eq!(
        id,
        r#"row("A""B" array(timestamp(6) with time zone),"dims" map(varchar,decimal(9,3)))"#
    );
    let parsed = novarocks_sql_parser::parser::parse_type(&id).unwrap();
    assert_eq!(spellings(&storage_type(&parsed).unwrap()).1, id);
    assert!(storage_type(&novarocks_sql_parser::parser::parse_type("unknown").unwrap()).is_none());
}

#[cfg(unix)]
#[tokio::test]
async fn stale_listing_reads_the_original_document_and_business_reads_ignore_cache() {
    use super::super::tests::install;
    use crate::catalog::{CatalogTableName, ListedColumnSource};
    use crate::testkit::http::{Reply, Script, TestServer};
    use serde_json::json;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v1.metadata.json");
    let pointer = path.to_str().unwrap();
    let observed = metadata("details", "orders");
    std::fs::write(&path, serde_json::to_vec(&observed).unwrap()).unwrap();
    let mut table = json!({
        "Name":"orders",
        "TableType":"EXTERNAL_TABLE",
        "Parameters":{"table_type":"ICEBERG","metadata_location":pointer,"trino_table_metadata_info_valid_for":"old"},
        "StorageDescriptor":{"Columns":[{"Name":"outdated","Type":"bigint","Parameters":{"trino_type_id":"bigint"}}]}
    });
    let listing = Reply::json(200, &json!({"TableList":[table]}));
    table["Parameters"][VALID_FOR] = json!(pointer);
    let point = Reply::json(200, &json!({"Table":table}));
    let server = TestServer::start(Script::new().on_sequence("POST", "/", vec![listing, point]));
    let client = install(&server, "1").await.unwrap();
    let entry = client
        .discover(vec!["db".into()], true)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let (version, source) = entry
        .columns
        .unwrap()
        .resolve(client.binding.clone())
        .await
        .unwrap();
    assert_eq!(version, pointer);
    let ListedColumnSource::Metadata(loaded) = source else {
        panic!("stale cache was used")
    };
    assert_eq!(loaded.uuid(), observed.uuid());
    assert_eq!(server.requests().len(), 1);
    let loaded = client
        .observe(
            CatalogTableName::new("db", "orders"),
            client.binding.clone(),
        )
        .await
        .unwrap();
    assert_eq!(loaded.metadata().uuid(), observed.uuid());
    assert_eq!(loaded.metadata_location(), Some(pointer));
    assert_eq!(server.requests().len(), 2);
}
