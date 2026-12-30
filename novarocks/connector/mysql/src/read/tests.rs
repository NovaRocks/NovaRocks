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
use crate::config::tests::column;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorName, ConnectorValueType,
};
use novarocks_scalar_types::ValueTypeStorageLifetime;

pub(super) fn table() -> Table {
    let mut a = column("int", "int");
    a.name = "A".into();
    let mut b = a.clone();
    b.name = "b".into();
    b.ordinal = 2;
    Table {
        id: [1; 16],
        remote: ("Shop".into(), "Orders".into()),
        query: None,
        plan: None,
        columns: vec![a, b],
        row_count: "$rows".into(),
        suffix: String::new(),
        decimals: "MAP_TO_NUMBER".into(),
        rounding: "UNNECESSARY".into(),
        scale: 0,
        unsupported: "IGNORE".into(),
        forced: BTreeSet::new(),
        zero: false,
    }
}
fn assign(id: Id, index: Option<u32>) -> Assignment<Key> {
    Assignment::try_new("x", Key(id, index), ConnectorValueType::Integer).unwrap()
}
fn runtime() -> Runtime {
    Runtime {
        binding: ConnectorReadBinding::new(
            CatalogHandle::new(
                CatalogName::parse("shop").unwrap(),
                CatalogVersion::from_bytes([1; 32]),
            ),
            ConnectorName::parse(crate::CONNECTOR_NAME).unwrap(),
        ),
        catalog: None,
    }
}

#[test]
fn projection_binds_occurrences_and_changes_the_selection() {
    let t = table();
    let a = assign(t.id, Some(1));
    let b = assign(t.id, Some(2));
    let p = t.project(&[b.clone(), a, b]).unwrap();
    assert_eq!(
        p.columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        ["b", "A", "b"]
    );
    let schema = p
        .schema(&mut ConnectorReadSchemaCreation::new(
            ValueTypeStorageLifetime::pure(),
            &mut |_| Ok(()),
            &mut |_| Ok(()),
        ))
        .unwrap();
    assert_eq!(schema.schema().fields().len(), 3);
    assert_eq!(schema.schema().field(1).name(), "a");
    assert_ne!(
        p.facts().unwrap().selection_digest(),
        t.facts().unwrap().selection_digest()
    );
    let rows = t.project(&[assign(t.id, None)]).unwrap();
    assert!(rows.bound().unwrap().is_empty());
    assert_eq!(rows.keys(), [Key(t.id, None)]);
    assert!(t.project(&[assign([2; 16], Some(1))]).is_err());
    assert!(t.project(&[assign(t.id, Some(3))]).is_err());
    assert!(
        t.project(&[assign(t.id, None), assign(t.id, Some(1))])
            .is_err()
    );
}

#[test]
fn each_read_has_one_remotely_accessible_split() {
    let mut single = Single(Some(Split([1; 16], None)), None);
    let filter = DynamicFilterSnapshot::all_complete();
    assert!(single.next_batch(0, &filter).unwrap().is_empty());
    assert!(!single.is_finished());
    let batch = single.next_batch(3, &filter).unwrap();
    assert!(batch.no_more_splits());
    assert_eq!(batch.splits().len(), 1);
    assert!(batch.splits()[0].is_remotely_accessible());
    assert!(single.is_finished());
    assert!(single.next_batch(1, &filter).unwrap().is_empty());
    let mut single = Single(Some(Split([2; 16], None)), None);
    single.close().unwrap();
    assert!(single.next_batch(1, &filter).unwrap().no_more_splits());
}

#[tokio::test]
async fn cannot_reopen_from_a_table_name() {
    use novarocks_connector_types::{
        ConnectorControlRuntimeId, ConnectorTableHandle, ConnectorTableIdentity,
        LocalConnectorBindingEpoch, LocalConnectorBindingKey,
    };
    let mut r = runtime();
    let key = LocalConnectorBindingKey {
        catalog_name: r.binding.catalog_handle().catalog_name().clone(),
        incarnation: LocalConnectorBindingEpoch::from_bytes([2; 16]),
    };
    let config = Arc::new(
        crate::config::tests::parse(&[("query.comment-format", "$QUERY_ID $SOURCE")]).unwrap(),
    );
    r.catalog = Some(Arc::new(Catalog::new(
        key.clone(),
        ConnectorControlRuntimeId::from_bytes([1; 16]),
        config,
    )));
    let session =
        ConnectorSession::try_new("query", "reader", "UTC", "en", std::time::SystemTime::now())
            .unwrap();
    let req = ConnectorReadRelationPreparationRequest::new(
        SchemaTableName::try_new("shop", "orders").unwrap(),
        ConnectorReadRelationPreparationKind::Table {
            version: ConnectorReadRelationVersion::Current,
            reference: None,
        },
    );
    assert!(r.prepare_relation(&session, &req).await.is_err());
    let t = table();
    let original = ConnectorReadOriginalTableObservation {
        table: ConnectorTableHandle::try_new(
            key.catalog_name.clone(),
            serde_json::to_vec(&t.remote).unwrap().into(),
        )
        .unwrap(),
        source: novarocks_connector_api::connector::ConnectorProcessLocalPayload::new(
            key.clone(),
            Arc::new(Binding {
                query: None,
                pushdown: novarocks_connector_types::RelationPushdown::Automatic,
                key: key.clone(),
                identity: ConnectorTableIdentity {
                    catalog_name: key.catalog_name.clone(),
                    namespace: "shop".into(),
                    table: "orders".into(),
                },
                remote: t.remote.clone(),
                columns: t.bound().unwrap(),
                row_count: t.row_count.into(),
            }),
        ),
    };
    let req = req.with_original_table(original);
    let session = session.with_source("source");
    let first = r.prepare_relation(&session, &req).await.unwrap().unwrap();
    let second = r.prepare_relation(&session, &req).await.unwrap().unwrap();
    assert_ne!(first.id, second.id);
    assert_eq!(first.suffix, " /*query source*/");
    assert_eq!(first.remote, t.remote);
}

#[test]
fn codec_validates_envelopes_and_preserves_projection_order_without_io() {
    use novarocks_connector_api::connector::{ConnectorReadWireDecoder, ConnectorReadWireEncoder};
    use novarocks_connector_types::ConnectorReadRelationKind;
    struct Control;
    impl novarocks_scalar_types::PureCompileControl for Control {
        fn checkpoint(
            &self,
            _: novarocks_scalar_types::CompilePhase,
            _: u32,
        ) -> Result<(), novarocks_scalar_types::CompileControlError> {
            Ok(())
        }
    }
    let adapter = ReadRuntimeAdapter::new(Arc::new(runtime()));
    let codec = codec::Codec(adapter.clone());
    let table = table();
    let selected = table
        .project(&[assign(table.id, Some(2)), assign(table.id, Some(1))])
        .unwrap();
    let keys = selected.keys();
    let mut query = selected.clone();
    query.query = Some(crate::native::NativeQuery::new(
        "SELECT private_value".into(),
        &[crate::Column::new(crate::ColumnType::MYSQL_TYPE_LONG).with_name(b"a")],
    ));
    assert!(!format!("{query:?}").contains("private_value"));
    let relation = |kind| {
        ConnectorReadRelation::new(
            kind,
            adapter.wrap_table(query.clone()),
            adapter.wrap_transaction(()),
        )
    };
    assert!(
        codec
            .encode_relation_payload(&relation(ConnectorReadRelationKind::Table))
            .is_err()
    );
    let payload = codec
        .encode_relation_payload(&relation(ConnectorReadRelationKind::TableFunction))
        .unwrap();
    let decoded = codec.decode_relation_payload(&payload, &Control).unwrap();
    assert_eq!(decoded.kind(), ConnectorReadRelationKind::TableFunction);
    assert_eq!(adapter.table(decoded.table()).unwrap().keys(), keys);
    let handle = ConnectorReadRelation::new(
        ConnectorReadRelationKind::Table,
        adapter.wrap_table(selected),
        adapter.wrap_transaction(()),
    );
    let wire = codec.encode_relation_payload(&handle).unwrap();
    let received = codec.decode_relation_payload(&wire, &Control).unwrap();
    assert_eq!(adapter.table(received.table()).unwrap().keys(), keys);
    let first = codec
        .encode_column_payload(&adapter.wrap_column(keys[0].clone()))
        .unwrap();
    let back = codec.decode_column_payload(&first, &Control).unwrap();
    assert_eq!(adapter.column(&back).unwrap(), &keys[0]);
    assert!(codec.decode_column_payload(wire.table(), &Control).is_err());
    let mut other = runtime();
    other.binding = ConnectorReadBinding::new(
        CatalogHandle::new(
            CatalogName::parse("shop").unwrap(),
            CatalogVersion::from_bytes([2; 32]),
        ),
        ConnectorName::parse(crate::CONNECTOR_NAME).unwrap(),
    );
    let foreign = codec::Codec(ReadRuntimeAdapter::new(Arc::new(other)));
    assert!(foreign.decode_relation_payload(&wire, &Control).is_err());
}
