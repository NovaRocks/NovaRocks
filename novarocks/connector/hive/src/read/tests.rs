// SPDX-License-Identifier: Apache-2.0

//! Observe private scan data before it is wrapped by the runtime adapter.
use super::*;

#[test]
fn private_ranges_and_projection_are_bound_to_one_relation() {
    let t = Table {
        statistics: None,
        metadata_kind: None,
        metadata: None,
        file_domains: Default::default(),
        path_filter: None,
        id: [5; 16],
        source: Some(SchemaTableName::try_new("sales", "orders").unwrap()),
        directory: Some(Directory::Data("s3a://warehouse/db/flat".into())),
        recursive: false,
        by_name: true,
        partitions: None,
        blocked: false,
        splittable: true,
        columns: vec![FieldRead {
            paths: Vec::new(),
            name: "amount".into(),
            ordinal: 0,
            ty: PhysicalType::File(HiveType::Scalar(Scalar::Bigint)),
        }],
        row_count: "$rows".into(),
    };
    let split = FileSplit {
        weight: SplitWeight::try_from_raw(13).unwrap(),
        partition: None,
        id: t.id,
        path: "s3a://warehouse/db/flat/file".into(),
        size: 77,
        modified_ms: -1,
        start: 0,
        length: 77,
    };
    let read: Table = serde_json::from_slice(&serde_json::to_vec(&t).unwrap()).unwrap();
    assert!(read.source.is_none());
    let mut part: FileSplit = serde_json::from_slice(&serde_json::to_vec(&split).unwrap()).unwrap();
    assert!(part.belongs_to(&read));
    assert_eq!(part.split_weight().raw_value(), 13);
    assert_eq!(part.modified_ms, -1);
    assert_eq!(read.keys(), [Key(t.id, Some(0))]);
    part.path = "s3a://warehouse/db/flat2/file".into();
    assert!(!part.belongs_to(&read));
    part.path = split.path;
    part.id = [4; 16];
    assert!(!part.belongs_to(&read));
}

#[test]
fn envelopes_reject_foreign_catalogs_and_inconsistent_ranges() {
    use novarocks_connector_api::connector::{ConnectorReadWireDecoder, ConnectorReadWireEncoder};
    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogVersion, ConnectorName,
        ConnectorReadRelationKind as Relation, ConnectorValueType,
    };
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
    let role = |v| {
        ReadRuntimeAdapter::new(Arc::new(Runtime {
            binding: ConnectorReadBinding::new(
                CatalogHandle::new(
                    CatalogName::parse("sales").unwrap(),
                    CatalogVersion::from_bytes([v; 32]),
                ),
                ConnectorName::parse(crate::CONNECTOR_NAME).unwrap(),
            ),
            catalog: None,
            listing: None,
            request: None,
        }))
    };
    let fe = role(1);
    let be = role(1);
    let settings = crate::properties::parquet::Settings::parse(&Default::default()).unwrap();
    let session = ConnectorSession::try_new("probe", "reader", "UTC", "en", std::time::UNIX_EPOCH)
        .unwrap()
        .try_with_properties(std::collections::BTreeMap::from([(
            "parquet_use_column_index".into(),
            novarocks_connector_types::ConnectorValue::Boolean(false),
        )]))
        .unwrap();
    let execution = settings.freeze(&session).unwrap();
    let encoder = codec::Codec(fe.clone());
    let decoder = codec::Codec(be.clone());
    let id = [2; 16];
    let t = Table {
        statistics: None,
        metadata_kind: None,
        metadata: None,
        file_domains: Default::default(),
        path_filter: None,
        id,
        source: Some(SchemaTableName::try_new("sales", "orders").unwrap()),
        directory: Some(Directory::Data("s3://bucket/path".into())),
        recursive: false,
        by_name: true,
        partitions: None,
        blocked: false,
        splittable: true,
        columns: ["a", "b"]
            .into_iter()
            .enumerate()
            .map(|(ordinal, name)| FieldRead {
                paths: Vec::new(),
                ordinal,
                name: name.into(),
                ty: PhysicalType::File(HiveType::Scalar(Scalar::Bigint)),
            })
            .collect(),
        row_count: "$rows".into(),
    };
    let column =
        |index| Assignment::try_new("slot", Key(id, index), ConnectorValueType::BigInt).unwrap();
    for selected in [
        t.project(&[column(Some(1)), column(Some(0))], true)
            .unwrap(),
        t.project(&[column(None)], true).unwrap(),
    ] {
        assert_eq!(selected.source, t.source);
        let keys = selected.keys();
        let relation = ConnectorReadRelation::new(
            Relation::Table,
            fe.wrap_table(selected),
            fe.wrap_transaction(()),
        );
        let relation = fe.bind_read_execution(relation, execution).unwrap();
        let wire = encoder.encode_relation_payload(&relation).unwrap();
        let r = decoder.decode_relation_payload(&wire, &Control).unwrap();
        assert_eq!(be.read_execution(&r).unwrap(), Some(&execution));
        assert_eq!(be.table(r.table()).unwrap().keys(), keys);
        for key in keys {
            let c = encoder
                .encode_column_payload(&fe.wrap_column(key.clone()))
                .unwrap();
            assert_eq!(
                be.column(&decoder.decode_column_payload(&c, &Control).unwrap())
                    .unwrap(),
                &key
            );
        }
        assert!(
            codec::Codec(role(2))
                .decode_relation_payload(&wire, &Control)
                .is_err()
        );
        assert!(
            decoder
                .decode_column_payload(wire.table(), &Control)
                .is_err()
        );
    }
    let mut nested = t.clone();
    nested.columns[1].ty = PhysicalType::File(
        HiveType::parse("struct<id:int,names:array<string>>", "NANOSECONDS")
            .unwrap()
            .unwrap(),
    );
    let subfield = |i| {
        Assignment::try_new(
            "customer",
            Key(id, Some(1)),
            ConnectorValueType::NonComparable,
        )
        .unwrap()
        .with_row_paths(&[vec![i]])
    };
    for enabled in [true, false] {
        let projected = nested
            .project(&[subfield(1), column(Some(0)), subfield(0)], enabled)
            .unwrap();
        let expected = projected.columns.clone();
        let relation = ConnectorReadRelation::new(
            Relation::Table,
            fe.wrap_table(projected),
            fe.wrap_transaction(()),
        );
        let relation = fe.bind_read_execution(relation, execution).unwrap();
        let wire = encoder.encode_relation_payload(&relation).unwrap();
        let relation = decoder.decode_relation_payload(&wire, &Control).unwrap();
        let fields = &be.table(relation.table()).unwrap().columns;
        assert_eq!(fields, &expected);
        assert_eq!(
            fields[0].paths,
            if enabled { vec![vec![1]] } else { vec![] }
        );
        assert_eq!(
            fields[2].paths,
            if enabled { vec![vec![0]] } else { vec![] }
        );
    }
    for (start, length, ok) in [
        (0, 100, true),
        (100, 1, true),
        (99, 3, false),
        (0, 0, false),
        (u64::MAX, 4, false),
    ] {
        let s = fe.wrap_split(Split::File(Box::new(FileSplit {
            weight: SplitWeight::try_from_raw(13).unwrap(),
            partition: None,
            id,
            path: "s3://bucket/path/part".into(),
            size: 101,
            modified_ms: 500,
            start,
            length,
        })));
        let wire = encoder.encode_split_payload(&s).unwrap();
        assert_eq!(
            decoder
                .decode_split_payload(&wire, s.facts(), &Control)
                .is_ok(),
            ok
        );
    }
}
