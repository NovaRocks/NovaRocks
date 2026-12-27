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

use novarocks_scalar_types::{ValueLogicalType, ValueTypeError};

#[test]
fn logical_metadata_requires_the_exact_declared_spelling() {
    use ValueLogicalType::*;
    assert_eq!(Physical.metadata_value(), None);
    for (domain, name) in [
        (Json, "json"),
        (Variant, "variant"),
        (Object, "object"),
        (Percentile, "percentile"),
        (LargeInt, "largeint"),
        (Uuid, "uuid"),
        (Number, "number"),
    ] {
        assert_eq!(domain.metadata_value(), Some(name));
        assert_eq!(ValueLogicalType::from_metadata_value(name), Ok(domain));
        for invalid in [
            name.to_ascii_uppercase(),
            format!(" {name}"),
            format!("{name} "),
        ] {
            assert_eq!(
                ValueLogicalType::from_metadata_value(&invalid),
                Err(ValueTypeError::UnknownLogicalMetadata)
            );
        }
    }
    for invalid in ["", "   ", "unknown", "physical"] {
        assert_eq!(
            ValueLogicalType::from_metadata_value(invalid),
            Err(ValueTypeError::UnknownLogicalMetadata)
        );
    }
}
