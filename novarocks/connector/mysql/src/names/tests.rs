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
fn rules_map_original_identifiers_and_refuse_colliding_destinations() {
    let rules=MappingRules::parse(br#"{"schemas":[{"remoteSchema":"Shop","mapping":"store"}],"tables":[{"remoteSchema":"Shop","remoteTable":"Orders","mapping":"purchases"}]}"#).unwrap();
    assert_eq!(rules.public(None, "Shop"), "store");
    assert_eq!(rules.public(Some("Shop"), "Orders"), "purchases");
    assert_eq!(rules.public(Some("Elsewhere"), "Orders"), "orders");
    assert!(MappingRules::parse(br#"{"schemas":[{"remoteSchema":"A","mapping":"db"},{"remoteSchema":"B","mapping":"db"}],"tables":[]}"#).is_err());
}
