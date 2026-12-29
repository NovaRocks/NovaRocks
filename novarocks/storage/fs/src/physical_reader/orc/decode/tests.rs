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

//! Observe the upstream decoder before the production projection rejects
//! an entire class of values. The corpus README records the raw streams.

use std::io::Cursor;
use std::path::Path;

use arrow::array::{AsArray, Decimal128Array};
use arrow::datatypes::DataType;
use orc_rust::reader::metadata::read_metadata_async;

use super::*;

fn first_decoder(name: &str) -> Box<dyn ArrayBatchDecoder> {
    decoder(name, None)
}

fn decoder(name: &str, output: Option<DataType>) -> Box<dyn ArrayBatchDecoder> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data/writer-corpus/orc")
        .join(format!("{name}.orc"));
    let mut file = Cursor::new(std::fs::read(path).unwrap());
    futures::executor::block_on(async {
        let metadata = read_metadata_async(&mut file).await.unwrap();
        let stripe = Stripe::new_async(
            &mut file,
            &metadata,
            metadata.root_data_type(),
            &metadata.stripe_metadatas()[0],
        )
        .await
        .unwrap();
        let column = &stripe.columns()[0];
        let output = output.unwrap_or_else(|| column.data_type().to_arrow_data_type());
        array_decoder_factory(column, &output, &stripe).unwrap()
    })
}

fn decimal(sample: &str) -> Result<Option<i128>, OrcError> {
    let batch = first_decoder(&format!("decimal_{sample}")).next_batch(1, None)?;
    Ok(decimal_value(batch))
}

fn decimal_value(batch: ArrayRef) -> Option<i128> {
    assert_eq!(batch.data_type(), &DataType::Decimal128(9, 2));
    let values = batch.as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert_eq!(values.len(), 1);
    values.is_valid(0).then(|| values.value(0))
}

#[test]
fn decimal_scale_and_failure_evidence_at_the_sdk_boundary() {
    let exact = decimal("exact").unwrap();
    assert_eq!(exact, Some(123));
    assert_eq!(decimal("up").unwrap(), Some(1230));
    assert_eq!(decimal("down").unwrap(), exact);
    assert_eq!(decimal("negative").unwrap(), Some(-123));
    assert_eq!(decimal("null").unwrap(), None);

    // These inputs have no valid DECIMAL(9,2) result. Report both
    // undetected loss and rejection so an SDK update can be reassessed.
    for sample in ["remainder", "precision", "overflow"] {
        let mut decoder = first_decoder(&format!("decimal_{sample}"));
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| decoder.next_batch(1, None)))
        {
            Ok(Ok(batch)) => {
                let value = decimal_value(batch);
                eprintln!(
                    "ORC SDK accepted invalid decimal {sample}: {value:?}, indistinguishable from exact: {}",
                    value == exact
                );
            }
            Ok(Err(error)) => eprintln!("ORC SDK rejected decimal {sample}: {error}"),
            Err(_) => eprintln!("ORC SDK panicked on decimal {sample}"),
        }
    }
}

#[test]
fn empty_struct_needs_an_explicit_length_and_validity() {
    let mut decoder = first_decoder("empty_struct");
    for valid in [true, false] {
        match decoder.next_batch(1, None) {
            Ok(batch) => {
                let value = batch.as_struct();
                assert_eq!(value.num_columns(), 0);
                assert_eq!(value.len(), 1);
                assert_eq!(value.is_valid(0), valid);
            }
            Err(OrcError::Arrow {
                source: ArrowError::InvalidArgumentError(reason),
                ..
            }) => {
                eprintln!("ORC SDK could not construct an empty STRUCT: {reason}");
                return;
            }
            Err(error) => panic!("unexpected empty STRUCT decoder error: {error}"),
        }
    }
}

#[test]
fn sdk_wide_timestamp_requires_only_the_submillisecond_adjustment() {
    let mut decoder = decoder("time_utc", Some(DataType::Decimal128(38, 9)));
    let batch = decoder.next_batch(8, None).unwrap();
    let values = batch.as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [
            Some(-1_000_000_000),
            Some(-999_999_000),
            None,
            Some(-1_999_000_000),
            Some(1_000),
            Some(10_413_792_000_123_456_000),
            Some(1_583_650_799_000_000_000),
            Some(1_583_650_800_000_000_000),
        ]
    );
}
