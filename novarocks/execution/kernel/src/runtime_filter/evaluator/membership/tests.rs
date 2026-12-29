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
use arrow::array::Int32Array;
use arrow_buffer::NullBuffer;
use novarocks_connector_types::ConnectorScalarValue;

struct Four {
    match_null: bool,
}

impl RuntimeFilterArtifactQuery for Four {
    fn data_type(&self) -> &DataType {
        &DataType::Int32
    }

    fn matches_null(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
        Ok(self.match_null)
    }

    fn has_non_null_matches(&self) -> Result<bool, RuntimeFilterArtifactQueryError> {
        Ok(true)
    }

    fn non_null_range_may_match(
        &self,
        _: &ConnectorScalarValue,
        _: &ConnectorScalarValue,
    ) -> Result<bool, RuntimeFilterArtifactQueryError> {
        panic!("row evaluation should not request a range")
    }
}

impl MembershipBatchQuery for Four {
    fn probe(
        &self,
        values: MembershipValuesRef<'_>,
        hits: &mut [u64],
        _: Option<&dyn KernelEvaluationControl>,
    ) -> Result<(), RuntimeFilterControlledQueryError> {
        let MembershipValuesRef::Int32(keys) = values else {
            panic!("expected Int32 keys");
        };
        assert_eq!(hits.len(), keys.len().div_ceil(64));
        // Deliberately leave the padding set and query the raw NULL slots.
        hits.fill(u64::MAX);
        for (row, key) in keys.iter().enumerate() {
            if *key != 4 {
                hits[row / 64] &= !(1_u64 << (row % 64));
            }
        }
        Ok(())
    }
}

#[test]
fn values_and_validity_keep_their_own_offsets() {
    for null_offset in [1, 7] {
        for padding in [4, -1] {
            let mut values = vec![4, 4, 4];
            values.extend((0..65).map(|row| match row {
                0 | 63 => padding,
                1 | 64 => 4,
                _ => 1,
            }));
            let valid = (0..null_offset + 65)
                .map(|i| i != null_offset && i != null_offset + 63)
                .collect::<BooleanBuffer>();
            let data = ArrayData::builder(DataType::Int32)
                .len(65)
                .offset(3)
                .add_buffer(Buffer::from_vec(values))
                .nulls(Some(NullBuffer::new(valid.slice(null_offset, 65))))
                .build()
                .unwrap();

            for match_null in [false, true] {
                let query = Four { match_null };
                let batch = Batch {
                    query: &query,
                    control: None,
                    null_mask: if match_null { u64::MAX } else { 0 },
                };
                let mut words = [0; 2];
                let selected = batch.fixed(&data, &mut words).unwrap();
                let first = if match_null { (1_u64 << 63) | 3 } else { 2 };
                assert_eq!(words, [first.to_le(), 1_u64.to_le()]);
                assert_eq!(selected, if match_null { 4 } else { 2 });
            }
        }
    }
}

#[test]
fn cut_batches_have_the_same_logical_rows_and_clean_tail_bits() {
    for keys in [
        vec![Some(4); 257],
        vec![Some(1); 257],
        vec![None; 257],
        (0..257).map(|i| [Some(4), None, Some(1)][i % 3]).collect(),
    ] {
        let input: ArrayRef = Arc::new(Int32Array::from(keys.clone()));
        for match_null in [false, true] {
            let expected: Vec<_> = keys
                .iter()
                .map(|key| key.map_or(match_null, |k| k == 4))
                .collect();
            for width in [63, 64, 65, 257] {
                let mut actual = Vec::new();
                let mut selected = 0;
                for start in (0..keys.len()).step_by(width).chain([keys.len()]) {
                    let len = width.min(keys.len() - start);
                    let slice = input.slice(start, len);
                    let (mask, count) = probe_mask(&Four { match_null }, &slice, None).unwrap();
                    assert_eq!(mask.len(), len);
                    assert_eq!(mask.values().offset(), 0);
                    let all_bits: usize = mask
                        .values()
                        .inner()
                        .as_slice()
                        .iter()
                        .map(|byte| byte.count_ones() as usize)
                        .sum();
                    assert_eq!(all_bits, count);
                    actual.extend(mask.values().iter());
                    selected += count;
                }
                assert_eq!(actual, expected);
                assert_eq!(selected, expected.iter().filter(|&&bit| bit).count());
            }
        }
    }
}
