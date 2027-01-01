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

use novarocks_connector_api::connector::read_stack::{ConnectorTableHandle, SchemaTableName};
use novarocks_connector_api::connector::{
    ConnectorDecodeContext, ConnectorPrivateDecoder, ConnectorPrivateEncoder,
};
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorDecodeLedger,
    ConnectorDecodeLimits, ConnectorEnvelopeHeader, ConnectorName,
};
use novarocks_paimon::domain::{PaimonBucketMode, PaimonColumn, PaimonMergeEngine, PaimonTable};
use novarocks_paimon::schema::PaimonDataType;
use novarocks_paimon::wire::read::PaimonReadWireCodec;

fn header(category: ConnectorCodecCategory) -> ConnectorEnvelopeHeader {
    ConnectorEnvelopeHeader::new(
        ConnectorName::parse("paimon").unwrap(),
        CatalogHandle::new(
            CatalogName::try_from_canonical("lake").unwrap(),
            CatalogVersion::from_bytes([7; 32]),
        ),
        category,
    )
}

fn decode_context(
    category: ConnectorCodecCategory,
) -> (ConnectorEnvelopeHeader, ConnectorDecodeLedger) {
    (
        header(category),
        ConnectorDecodeLedger::new(
            ConnectorDecodeLimits::try_new(1 << 20, 1 << 20, 1 << 20, 10_000, 16).unwrap(),
        ),
    )
}

#[test]
fn table_and_column_round_trip_as_distinct_private_types() {
    let codec = PaimonReadWireCodec;
    let table = PaimonTable::try_new(
        SchemaTableName::try_new("db", "events").unwrap(),
        "s3://warehouse/db.db/events",
        PaimonMergeEngine::Deduplicate,
        PaimonBucketMode::Dynamic,
        vec![1],
        vec![],
    )
    .unwrap();
    let payload = codec.encode_private(&table).unwrap();
    let (header, mut ledger) = decode_context(ConnectorCodecCategory::ReadTable);
    let decoded: PaimonTable = codec
        .decode_private(
            &payload,
            &mut ConnectorDecodeContext::new(&header, &mut ledger),
        )
        .unwrap();
    assert_eq!(decoded.schema_table_name().table_name(), "events");
    assert_eq!(decoded.primary_key_field_ids(), [1]);

    let column = PaimonColumn::try_new(1, "id", PaimonDataType::Int64, false, 0).unwrap();
    let payload = codec.encode_private(&column).unwrap();
    let (header, mut ledger) = decode_context(ConnectorCodecCategory::ReadColumn);
    let decoded: PaimonColumn = codec
        .decode_private(
            &payload,
            &mut ConnectorDecodeContext::new(&header, &mut ledger),
        )
        .unwrap();
    assert_eq!(decoded, column);
}
