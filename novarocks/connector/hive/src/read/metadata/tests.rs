// SPDX-License-Identifier: Apache-2.0

//! Check the private split projection independently of SQL result rendering.
use super::*;
use arrow_array::{Array, StringViewArray};
use novarocks_connector_api::connector::{
    ConnectorReservationBackend, ConnectorResourceCheckpoint, ConnectorResourceLedger,
};
use novarocks_hive_metastore::Parameters;

#[test]
fn partition_split_size_survives_cloning_and_wire_decode() {
    let mut batch = Batch::new([2; 16], MetadataTable::Partitions, &[0]);
    for value in ["007", "7", "8"] {
        batch.append(&[value.to_owned()]).unwrap();
    }
    batch.columns.reserve(10);
    batch.columns[0].values.reserve(10);
    batch.columns[0].values[0].reserve(10);
    let split = Split::Metadata(batch);
    let size = split.retained_size_in_bytes();
    assert_eq!(split.clone().retained_size_in_bytes(), size);
    let decoded: Split = serde_json::from_slice(&serde_json::to_vec(&split).unwrap()).unwrap();
    assert_eq!(decoded.retained_size_in_bytes(), size);
}

struct Ledger;
struct Reservation(u64);

impl ConnectorResourceLedger for Ledger {
    fn checkpoint(&self) -> Result<ConnectorResourceCheckpoint, Error> {
        Ok(ConnectorResourceCheckpoint::new(1))
    }

    fn try_reserve(
        &self,
        class: ConnectorResourceClass,
        bytes: u64,
    ) -> Result<Box<dyn ConnectorReservationBackend>, Error> {
        assert_eq!(class, ConnectorResourceClass::ReaderOutput);
        Ok(Box::new(Reservation(bytes)))
    }
}

impl ConnectorReservationBackend for Reservation {
    fn bytes(&self) -> u64 {
        self.0
    }

    fn try_grow(&mut self, additional: u64) -> Result<(), Error> {
        self.0 += additional;
        Ok(())
    }

    fn shrink_to(&mut self, bytes: u64) -> Result<(), Error> {
        self.0 = bytes;
        Ok(())
    }
}

fn worker(kind: MetadataTable, columns: Vec<FieldRead>) -> Table {
    Table {
        id: [3; 16],
        statistics: None,
        metadata_kind: Some(kind),
        metadata: None,
        file_domains: Default::default(),
        path_filter: None,
        directory: None,
        recursive: false,
        by_name: true,
        source: None,
        partitions: None,
        splittable: false,
        blocked: false,
        columns,
        row_count: "$rows".into(),
    }
}

#[tokio::test]
async fn property_slots_follow_original_keys_and_only_requested_values_travel() {
    let params = Parameters::from([
        ("a".into(), "not requested".into()),
        ("Z".into(), "007".into()),
        ("zebra".into(), "a'b".into()),
    ]);
    let values = properties(Some(&params))
        .into_iter()
        .map(|(_, v)| v.to_owned())
        .collect::<Vec<_>>();
    assert_eq!(values, ["007", "not requested", "a'b"]);
    let fields = [(2, "zebra"), (0, "z"), (2, "zebra")].map(|(ordinal, name)| FieldRead {
        ordinal,
        name: name.into(),
        paths: Vec::new(),
        ty: PhysicalType::Property,
    });
    let table = worker(MetadataTable::Properties, fields.to_vec());
    let mut stream = batches(
        Arc::new(Prepared::Properties(values)),
        table.id,
        vec![2, 0, 2],
        FileCancellation::new(),
    );
    let wire = serde_json::to_string(&stream.next().await.unwrap().unwrap()).unwrap();
    assert!(!wire.contains("not requested"));
    assert!(stream.next().await.is_none());
    let mut batch: Batch = serde_json::from_str(&wire).unwrap();
    assert!(batch.valid());
    let resources = ConnectorExecutionResources::from_admitted_ledger(Arc::new(Ledger));
    let mut reader = pages(&table, &batch, &resources).unwrap();
    let page = reader.next().await.unwrap().unwrap();
    assert_eq!(page.position_count(), 1);
    assert_eq!(
        page.output_memory_bytes(),
        Some(page.retained_size_in_bytes())
    );
    for (channel, expected) in ["a'b", "007", "a'b"].into_iter().enumerate() {
        let strings = page
            .block(channel)
            .unwrap()
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(strings.value(0), expected);
    }
    assert!(reader.next().await.is_none());
    assert_eq!(reader.metrics().completed_positions, 1);
    assert_eq!(reader.metrics().completed_bytes, 0);
    batch.id = [4; 16];
    assert!(pages(&table, &batch, &resources).is_err());
    batch.columns[0].values.clear();
    assert!(!batch.valid());
}

#[tokio::test]
async fn empty_properties_still_supply_one_count_row() {
    let table = worker(MetadataTable::Properties, Vec::new());
    let mut stream = batches(
        Arc::new(Prepared::Properties(Vec::new())),
        table.id,
        Vec::new(),
        FileCancellation::new(),
    );
    let batch = stream.next().await.unwrap().unwrap();
    assert!(batch.valid());
    assert!(stream.next().await.is_none());
    let resources = ConnectorExecutionResources::from_admitted_ledger(Arc::new(Ledger));
    let mut reader = pages(&table, &batch, &resources).unwrap();
    let page = reader.next().await.unwrap().unwrap();
    assert_eq!(page.position_count(), 1);
    let counts = page
        .block(0)
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(counts.value(0), 1);
}

#[test]
fn partition_keys_use_the_name_parser_including_null_and_empty_rules() {
    let keys = ["007", "7", "", "__HIVE_DEFAULT_PARTITION__"].map(String::from);
    let ints = columns::array(&PhysicalType::Partition(Scalar::Integer), &keys).unwrap();
    let ints = ints.as_any().downcast_ref::<Int32Array>().unwrap();
    assert_eq!(
        ints.iter().collect::<Vec<_>>(),
        [Some(7), Some(7), Some(0), None]
    );
    let strings =
        columns::array(&PhysicalType::Partition(Scalar::String), &[r"\N".into()]).unwrap();
    assert_eq!(strings.null_count(), 0);
    let decimal = columns::array(
        &PhysicalType::Partition(Scalar::Decimal(5, 2)),
        &["1.20BD".into()],
    )
    .unwrap();
    assert_eq!(decimal.data_type(), &DataType::Decimal128(5, 2));
    assert!(columns::array(&PhysicalType::Partition(Scalar::Integer), &["bad".into()]).is_err());
}

#[test]
fn counting_partitions_is_batched_and_can_stop_before_the_next_window() {
    let names = partition::MetadataPartitions::integer_names(vec!["p=7".into(); PAGE_ROWS + 1]);
    let prepared = Arc::new(Prepared::Partitions(Box::new(names)));
    let stop = FileCancellation::new();
    let mut source = Source(Some(batches(prepared, [3; 16], Vec::new(), stop.clone())));
    let filter = DynamicFilterSnapshot::new(TupleDomain::all(), true);
    assert!(source.next_batch(0, &filter).unwrap().is_empty());
    let batch = source.next_batch(1, &filter).unwrap();
    let [Split::Metadata(rows)] = batch.splits() else {
        panic!("expected one metadata batch")
    };
    assert_eq!(rows.rows, PAGE_ROWS);
    assert!(rows.columns.is_empty());
    stop.cancel();
    assert!(source.next_batch(1, &filter).is_err());
    source.close().unwrap();
    assert!(source.is_finished());
}
