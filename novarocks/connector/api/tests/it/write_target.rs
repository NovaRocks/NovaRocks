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

use novarocks_connector_api::connector::write_stack::{
    target_ordinal_from_wire, target_ordinal_to_wire,
};

#[test]
fn ordinals_round_trip_through_the_signed_wire_carrier() {
    for wire in [0, 4096, i32::MAX] {
        let target = target_ordinal_from_wire(wire).unwrap();
        assert_eq!(target_ordinal_to_wire(target), wire);
    }
    assert!(target_ordinal_from_wire(-1).is_err());
}
