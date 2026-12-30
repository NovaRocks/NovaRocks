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

use arrow_schema::DataType;
use novarocks_scalar_types::{
    ValueField, ValueKind, ValueLogicalType, ValueTypeError, ValueTypeRef, ValueTypeStorageLifetime,
};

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
        (IpAddress, "ipaddress"),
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

#[test]
fn a_type_requires_values_when_any_position_excludes_null() {
    let storage = ValueTypeStorageLifetime::pure();
    let ty = |kind, nullable| ValueTypeRef::try_new(kind, nullable, storage.clone()).unwrap();
    let int = |nullable| ty(ValueKind::Scalar(DataType::Int32), nullable);
    let row = |item: ValueTypeRef, nullable| {
        ty(
            ValueKind::Struct(Box::new([
                ValueField::new("free", int(true), storage.clone()),
                ValueField::new("item", item, storage.clone()),
            ])),
            nullable,
        )
    };
    assert!(!int(true).requires_values());
    assert!(int(false).requires_values());
    assert!(!row(ty(ValueKind::List(int(true)), true), true).requires_values());
    assert!(row(ty(ValueKind::List(int(false)), true), true).requires_values());
    // A map key is always present, so a nullable map still has a required value.
    let map = ValueKind::Map {
        key: int(false),
        value: int(true),
    };
    assert!(ty(map, true).requires_values());

    // Only the root flag of a copy changes the answer for the root.
    for (item, below) in [(true, false), (false, true)] {
        let source = row(int(item), true);
        assert_eq!(source.requires_values(), below);
        for copy in [
            source.with_nullable(false, storage.clone()).unwrap(),
            source
                .with_nullable_observed::<novarocks_scalar_types::owned_resources::layout::LayoutResourceError>(
                    false,
                    storage.clone(),
                    |_| Ok(()),
                    |_| Ok(()),
                )
                .unwrap(),
        ] {
            assert!(copy.requires_values());
            let back = copy.with_nullable(true, storage.clone()).unwrap();
            assert_eq!(back.requires_values(), below);
        }
    }
}
