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

use super::super::{ValueType, full_source_argument, full_source_type, published_value_type};
use arrow::datatypes::{DataType, Field};
use novarocks_scalar_types::{FunctionArgumentType, NR_LOGICAL_TYPE_KEY, ValueLogicalType};
use std::sync::Arc;

fn semantic(carrier: DataType, logical: ValueLogicalType) -> ValueType {
    ValueType::try_with_logical_type(carrier, false, logical).unwrap()
}
#[test]
fn contract_decoration_projection_preserves_all_declared_root_domains() {
    for source in [
        semantic(DataType::LargeBinary, ValueLogicalType::Json),
        semantic(DataType::LargeBinary, ValueLogicalType::Variant),
        semantic(DataType::Binary, ValueLogicalType::Hll),
        semantic(DataType::LargeBinary, ValueLogicalType::Bitmap),
        semantic(DataType::Binary, ValueLogicalType::Object),
        semantic(DataType::LargeBinary, ValueLogicalType::Percentile),
        semantic(DataType::FixedSizeBinary(16), ValueLogicalType::LargeInt),
        semantic(DataType::FixedSizeBinary(16), ValueLogicalType::Uuid),
        ValueType::new(DataType::Int64, false),
    ] {
        let projected = full_source_type(&source);
        assert_eq!(projected, source);
        projected.validate().unwrap();
        let mut nullable = source.clone();
        nullable = nullable.with_nullable(true).unwrap();
        let published = published_value_type(&source, &nullable);
        assert_eq!(published, nullable);
    }
}
#[test]
fn contract_full_source_type_keeps_nested_names_metadata_and_lambda_domains() {
    let source_shape = DataType::List(Arc::new(
        Field::new("connector_item", DataType::LargeBinary, true).with_metadata(
            std::collections::HashMap::<String, String>::from([
                (NR_LOGICAL_TYPE_KEY.to_string(), "json".to_string()),
                ("iceberg.field.id".to_string(), "19".to_string()),
            ]),
        ),
    ));
    let source = ValueType::try_from_typed_binding(
        crate::execution_value_type::execution_value_type_from_declaration(
            &novarocks_catalog_types::schema::SqlType::Array(Box::new(
                novarocks_catalog_types::schema::SqlType::Json,
            )),
            &source_shape,
            false,
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        )
        .unwrap(),
    )
    .unwrap();
    let projected = full_source_type(&source);
    let DataType::List(field) = &projected.data_type() else {
        panic!("list projection");
    };
    assert_eq!(field.name(), "item");
    assert_eq!(field.data_type(), &DataType::LargeBinary);
    assert!(field.is_nullable());
    assert!(field.metadata().is_empty());
    assert_eq!(
        projected.child_at(0).unwrap().logical_type(),
        ValueLogicalType::Json
    );
    let DataType::List(original_source_field) = &source_shape else {
        unreachable!()
    };
    assert_eq!(original_source_field.metadata()["iceberg.field.id"], "19");
    assert_eq!(projected, source);
    assert_eq!(projected.logical_type(), ValueLogicalType::Physical);
    projected.validate().unwrap();
    let json = semantic(DataType::LargeBinary, ValueLogicalType::Json);
    let variant = semantic(DataType::LargeBinary, ValueLogicalType::Variant);
    let lambda = FunctionArgumentType::Lambda {
        parameter_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(
            vec![json.clone(), source.clone()].into_boxed_slice(),
        ),
        result_type: variant.clone(),
    };
    let FunctionArgumentType::Lambda {
        parameter_types,
        result_type,
    } = full_source_argument(&lambda)
    else {
        panic!("lambda projection");
    };
    assert_eq!(parameter_types[0], json);
    assert_eq!(parameter_types[1], projected);
    assert_eq!(result_type, variant);
}
