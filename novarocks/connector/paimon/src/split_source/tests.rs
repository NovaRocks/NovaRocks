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
use crate::{
    recipe::Recipe,
    wire::{dto::PaimonSdkPayload, read::PaimonReadWireCodec},
};
use novarocks_connector_api::connector::{
    ConnectorDecodeContext, ConnectorPrivateDecoder, ConnectorPrivateEncoder,
    read_stack::ConnectorReadSplitFacts,
};
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory as Category,
    ConnectorDecodeLedger, ConnectorDecodeLimits, ConnectorEnvelopeHeader, ConnectorName,
};
use novarocks_resource_api::stop::StopSource;
use paimon::{
    DataSplit, DeletionFile, Plan, RowRange,
    spec::{BinaryRow, BinaryTableStats, DataFileMeta},
};
use prost::Message;
use std::time::{Duration, Instant};

fn request() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(10),
        StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
}

fn unit(id: i64) -> DataSplit {
    let file = DataFileMeta {
        file_name: format!("f-{id}.parquet"),
        file_size: 1024,
        row_count: 2,
        min_key: vec![255, 0],
        max_key: vec![3, 5],
        key_stats: BinaryTableStats::empty(),
        value_stats: BinaryTableStats::empty(),
        min_sequence_number: 0,
        max_sequence_number: 3,
        schema_id: 0,
        level: 0,
        extra_files: vec!["file.index".into()],
        creation_time: None,
        delete_row_count: Some(1),
        embedded_index: Some(vec![2, 255, 4]),
        file_source: Some(0),
        value_stats_cols: Some(vec!["a".into()]),
        external_path: None,
        first_row_id: Some(0),
        write_cols: None,
        column_max_sequence_numbers: None,
    };
    DataSplit::builder()
        .with_snapshot(42)
        .with_partition(BinaryRow::from_bytes(1, vec![13; 16]))
        .with_bucket(0)
        .with_bucket_path("s3://lake/root/db.db/t/bucket-0".into())
        .with_total_buckets(1)
        .with_data_files(vec![file.clone(), file])
        .with_data_deletion_files(vec![
            None,
            Some(DeletionFile::new(
                "s3://lake/root/db.db/t/index/x".into(),
                4,
                8,
                Some(1),
            )),
        ])
        .with_raw_convertible(false)
        .with_row_ranges(vec![RowRange::new(0, 1)])
        .build()
        .unwrap()
        .with_scores(vec![0.125, 0.75])
        .unwrap()
}

fn header(category: Category, generation: u8) -> ConnectorEnvelopeHeader {
    ConnectorEnvelopeHeader::new(
        ConnectorName::parse("paimon").unwrap(),
        CatalogHandle::new(
            CatalogName::parse("lake").unwrap(),
            CatalogVersion::from_bytes([generation; 32]),
        ),
        category,
    )
}
fn budget(max: usize) -> ConnectorDecodeLedger {
    ConnectorDecodeLedger::new(
        ConnectorDecodeLimits::try_new(1 << 20, max, 1 << 20, 100000, 32).unwrap(),
    )
}

#[test]
fn wire_contract_preserves_complete_units_and_refuses_bad_envelopes() {
    let sdk = unit(0);
    let split = PaimonSplit::freeze([5; 32], sdk.clone()).unwrap();
    let codec = PaimonReadWireCodec;
    let body = codec.encode_private(&split).unwrap();
    let h = header(Category::ReadSplit, 1);
    let restore = |data: &[u8], size, max| {
        let facts =
            ConnectorReadSplitFacts::new(true, vec![], None::<&str>, split.split_weight(), size);
        codec.decode_split_private(
            data,
            &facts,
            &mut ConnectorDecodeContext::new(&h, &mut budget(max)),
        )
    };
    let size = split.retained_size_in_bytes();
    let decoded = restore(&body, size, 1 << 20).unwrap();
    assert_eq!(decoded.unit.as_ref(), &sdk);
    assert_eq!(decoded.id, split.id);
    assert_eq!(codec.encode_private(&decoded).unwrap(), body);
    assert!(restore(&body, size + 1, 1 << 20).is_err());
    assert!(restore(&body, size, 8).is_err());
    for case in 0..6 {
        let mut envelope = PaimonSdkPayload::decode(body.clone()).unwrap();
        match case {
            0 => envelope.kind = 1,
            1 => envelope.revision = 1,
            2 => envelope.representation.push('x'),
            3 => envelope.recipe_id.clear(),
            4 => envelope.body.clear(),
            _ => {
                let mut raw: serde_json::Value = serde_json::from_slice(&envelope.body).unwrap();
                raw["query_auth_required"] = true.into();
                envelope.body = serde_json::to_vec(&raw).unwrap();
            }
        }
        assert!(restore(&envelope.encode_to_vec(), size, 1 << 20).is_err());
    }
    let mut duplicate = body.to_vec();
    duplicate.extend([0x68, 2]);
    assert!(restore(&duplicate, size, 1 << 20).is_err());
    assert!(restore(&[8, 1], size, 1 << 20).is_err());
    if let Ok(nonfinite) = unit(1).with_scores(vec![f32::INFINITY, 1.0]) {
        assert!(PaimonSplit::freeze([1; 32], nonfinite).is_err());
    }
}

fn recipe() -> Recipe {
    Recipe{
        choices:Default::default(),
        catalog:"lake".into(),generation:[1;32],origin:[7;32],database:"db".into(),name:"t".into(),
        location:"s3://lake/root/db.db/t".into(),branch:"main".into(),
        schema:serde_json::from_value(serde_json::json!({
            "version":3,"id":2,"fields":[{"id":0,"name":"id","type":"INT"},{"id":4,"name":"name","type":"STRING"}],
            "highestFieldId":4,"partitionKeys":[],"primaryKeys":[],"options":{"file.format":"parquet"},"comment":null
        })).unwrap(),snapshot:None,projection:vec![4,0],
    }
}

#[test]
fn wire_contract_rejects_wrong_owner_and_credentials_and_keeps_empty_explicit() {
    let view = PaimonReadView::encode(recipe()).unwrap();
    assert!(view.snapshot_id().is_none());
    assert_ne!(view.id, view.project(vec![0, 4]).unwrap().id);
    let repeat = view.project(vec![4, 4, 0]).unwrap();
    assert_eq!(repeat.keys().unwrap().len(), 3);
    assert_eq!(repeat.inputs().unwrap(), view.keys().unwrap());
    let narrow = view.project(vec![4]).unwrap();
    assert_eq!(narrow.inputs().unwrap()[0].field_id(), 4);
    assert_eq!(narrow.inputs().unwrap().len(), 1);
    assert_eq!(
        view.project(vec![]).unwrap().inputs().unwrap(),
        view.columns().unwrap()
    );
    assert!(view.project(vec![9]).is_err());
    let codec = PaimonReadWireCodec;
    let bytes = codec.encode_private(&view).unwrap();
    let decode = |v, raw: &[u8]| -> Result<PaimonReadView, _> {
        codec.decode_private(
            raw,
            &mut ConnectorDecodeContext::new(&header(Category::ReadView, v), &mut budget(1 << 20)),
        )
    };
    let restored = decode(1, &bytes).unwrap();
    assert_eq!(restored.projection(), &[4, 0]);
    assert_eq!(restored.schema_id(), 2);
    assert!(restored.snapshot_id().is_none());
    assert!(decode(2, &bytes).is_err());
    let mut envelope = PaimonSdkPayload::decode(bytes).unwrap();
    envelope.body.push(b' ');
    assert!(decode(1, &envelope.encode_to_vec()).is_err());
    let mut private = recipe();
    private.schema = private
        .schema
        .copy_with_options([("s3.secret-key".into(), "hidden".into())].into());
    assert!(PaimonReadView::encode(private).is_err());
}

#[tokio::test]
async fn one_pending_plan_owns_every_split_until_delivery_or_close() {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let mut source = Source::new(
        request(),
        [1; 32],
        Some(42),
        Box::pin(async move { Ok(rx.await.unwrap()) }),
    );
    assert!(
        source
            .poll(&mut Context::from_waker(std::task::Waker::noop()), 2)
            .is_pending()
    );
    tx.send(Plan::from_splits(Some(42), vec![unit(0), unit(1), unit(2)]))
        .unwrap();
    let batch = source.batch(2).await.unwrap();
    assert_eq!(batch.splits().len(), 2);
    assert!(!batch.no_more_splits());
    assert_eq!(*batch.splits()[0].unit, unit(0));
    assert_eq!(*batch.splits()[1].unit, unit(1));
    assert!(source.held_split_bytes() > 0);
    assert_eq!(source.profile.splits_emitted, 2);
    let tail = source.batch(2).await.unwrap();
    assert!(tail.no_more_splits());
    assert_eq!(*tail.splits()[0].unit, unit(2));
    assert!(source.finished());
    assert_eq!(source.held_split_bytes(), 0);
    assert_eq!(source.profile.files_pruned, 0);
    let mut empty = Source::new(
        request(),
        [2; 32],
        None,
        Box::pin(async { Ok(Plan::from_splits(None, vec![])) }),
    );
    assert!(empty.batch(1).await.unwrap().no_more_splits());
    let (tx, rx) = tokio::sync::oneshot::channel();
    let mut waiting = Source::new(
        request(),
        [3; 32],
        None,
        Box::pin(async move { Ok(rx.await.unwrap()) }),
    );
    assert!(
        waiting
            .poll(&mut Context::from_waker(std::task::Waker::noop()), 1)
            .is_pending()
    );
    waiting.stop();
    waiting.stop();
    assert!(tx.is_closed());
    assert!(!waiting.finished());
    assert!(waiting.batch(1).await.is_err());
    let mut slow = Source::new(
        request(),
        [4; 32],
        Some(42),
        Box::pin(async { Ok(Plan::from_splits(Some(42), vec![unit(0), unit(1)])) }),
    );
    assert_eq!(slow.batch(1).await.unwrap().splits().len(), 1);
    slow.stop();
    assert!(!slow.finished());
    assert_eq!(slow.held_split_bytes(), 0);
}

#[test]
fn output_order_and_count_use_stable_fields_and_preserve_sdk_deletes() {
    let view = PaimonReadView::encode(recipe()).unwrap();
    let keys = view.keys().unwrap();
    assert_eq!(keys[0].output_ordinal(), 1);
    assert_eq!(keys[1].output_ordinal(), 0);
    assert_eq!(
        view.project(vec![]).unwrap().keys().unwrap(),
        vec![crate::read_layout::count().unwrap()]
    );
    assert!(crate::read_layout::admit_split(&unit(7)).is_ok());
    let mut bad = recipe();
    let mut schema = serde_json::to_value(&bad.schema).unwrap();
    schema["primaryKeys"] = serde_json::json!(["id"]);
    bad.schema = serde_json::from_value(schema).unwrap();
    assert!(PaimonReadView::encode(bad).unwrap().columns().is_ok());
}

#[test]
fn typed_relation_and_column_cross_the_role_boundary_only_for_this_catalog() {
    use crate::{read::Runtime, read_compiler::Codec};
    use novarocks_connector_api::connector::{
        ConnectorReadWireDecoder, ConnectorReadWireEncoder,
        read_stack::{ConnectorReadRelation, adapter::ReadRuntimeAdapter},
    };
    use novarocks_connector_types::{ConnectorReadBinding, ConnectorReadRelationKind};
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
    let make = |version| {
        ReadRuntimeAdapter::new(Arc::new(Runtime {
            binding: ConnectorReadBinding::new(
                header(Category::ReadTable, version).catalog().clone(),
                ConnectorName::parse("paimon").unwrap(),
            ),
            catalog: None,
            request: None,
        }))
    };
    let adapter = make(1);
    let worker = make(1);
    let binding = Codec(adapter.clone());
    let receiver = Codec(worker.clone());
    let t = PaimonReadView::encode(recipe()).unwrap();
    let key = t.keys().unwrap().remove(0);
    let relation = ConnectorReadRelation::new(
        ConnectorReadRelationKind::Table,
        adapter.wrap_table(t.clone()),
        adapter.wrap_transaction(()),
    );
    let payload = binding.encode_relation_payload(&relation).unwrap();
    let decoded = receiver
        .decode_relation_payload(&payload, &Control)
        .unwrap();
    assert_eq!(
        worker.table(decoded.table()).unwrap().recipe_id(),
        t.recipe_id()
    );
    assert!(
        Codec(make(2))
            .decode_relation_payload(&payload, &Control)
            .is_err()
    );
    let encoded = binding
        .encode_column_payload(&adapter.wrap_column(key.clone()))
        .unwrap();
    let got = receiver.decode_column_payload(&encoded, &Control).unwrap();
    assert_eq!(worker.column(&got).unwrap(), &key);
    assert!(
        receiver
            .decode_column_payload(payload.table(), &Control)
            .is_err()
    );
}
