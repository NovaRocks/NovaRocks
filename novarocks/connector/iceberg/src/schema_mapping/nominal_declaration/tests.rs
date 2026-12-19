// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use crate::iceberg::spec::NestedField;
use std::sync::Arc;
#[test]
fn declarations_freeze_exact_ids_and_do_not_promote_equal_width_storage() {
    let schema = Schema::builder()
        .with_fields([
            Arc::new(NestedField::optional(
                7,
                "h",
                Type::Primitive(PrimitiveType::Binary),
            )),
            Arc::new(NestedField::optional(
                8,
                "n",
                Type::Primitive(PrimitiveType::Fixed(16)),
            )),
        ])
        .build()
        .unwrap();
    assert!(
        from_properties(&schema, &HashMap::new())
            .unwrap()
            .is_empty()
    );
    let properties = HashMap::from([(
        PROPERTY.into(),
        encode(&BTreeMap::from([(7, NominalSourceDomain::Hll)])).unwrap(),
    )]);
    assert_eq!(
        from_properties(&schema, &properties).unwrap(),
        BTreeMap::from([(7, NominalSourceDomain::Hll),])
    );
    let invalid = HashMap::from([(
        PROPERTY.into(),
        encode(&BTreeMap::from([(8, NominalSourceDomain::Bitmap)])).unwrap(),
    )]);
    let error = from_properties(&schema, &invalid).unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::CorruptData);
    assert!(error.message().contains("8"));
}

mod discovery;
