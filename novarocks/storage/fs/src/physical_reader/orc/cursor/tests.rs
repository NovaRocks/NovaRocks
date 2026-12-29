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

#[test]
fn a_split_keeps_the_original_directory_index_and_row_base() {
    let stripes = [3, 265].map(|offset| OrcStripe {
        ordinal: usize::from(offset == 265),
        offset,
        index_length: 108,
        data_length: 25,
        footer_length: 129,
        first_row: if offset == 3 { 0 } else { 2 },
        row_count: 2,
    });
    let range = FileReadRange::bounded(265, 1).unwrap();
    let mut cursor = Cursor::new(range, 961, &stripes).unwrap();
    let stripe = &stripes[cursor.next().unwrap()];
    assert_eq!((stripe.ordinal, stripe.first_row), (1, 2));
    assert_eq!(cursor.next(), None);

    let gap = FileReadRange::bounded(4, 261).unwrap();
    assert_eq!(Cursor::new(gap, 961, &stripes).unwrap().next(), None);
}
