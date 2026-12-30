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
use novarocks_result_types::{RenderField, RenderPresentation, RenderType};
use novarocks_scalar_types::{
    FunctionValueType, ValueLogicalType,
    result_render_type::{render_field_matches_declaration, render_field_matches_storage},
};

#[test]
fn hyperloglog_declaration_requires_its_nominal_type_and_binary_storage() {
    let field = |render_type| RenderField {
        render_type,
        nullable: true,
        presentation: RenderPresentation::TrinoValue,
    };
    let sketch = field(RenderType::HyperLogLog);
    let ty = FunctionValueType::try_with_logical_type(
        DataType::Binary,
        true,
        ValueLogicalType::HyperLogLog,
    )
    .unwrap();
    assert!(render_field_matches_declaration(&sketch, &ty));
    assert!(!render_field_matches_declaration(
        &field(RenderType::Binary),
        &ty
    ));
    assert!(!render_field_matches_declaration(
        &sketch,
        &FunctionValueType::new(DataType::Binary, true)
    ));
    for carrier in [DataType::BinaryView, DataType::LargeBinary] {
        assert!(!render_field_matches_storage(&sketch, &carrier, true));
    }
}

#[test]
fn qdigest_and_tdigest_preserve_the_domain_on_shared_binary_storage() {
    use RenderType as R;
    use ValueLogicalType as L;
    let declarations = [
        (R::QDigestBigint, L::QDigestBigint),
        (R::QDigestReal, L::QDigestReal),
        (R::QDigestDouble, L::QDigestDouble),
        (R::TDigest, L::TDigest),
        (R::SetDigest, L::SetDigest),
        (R::HyperLogLog, L::HyperLogLog),
        (R::Binary, L::Physical),
    ];
    for (render_type, expected) in &declarations {
        let render = RenderField {
            render_type: render_type.clone(),
            nullable: true,
            presentation: RenderPresentation::TrinoValue,
        };
        for (_, logical) in &declarations {
            let declared =
                FunctionValueType::try_with_logical_type(DataType::Binary, true, *logical).unwrap();
            assert_eq!(
                render_field_matches_declaration(&render, &declared),
                logical == expected
            );
        }
    }
}

#[test]
fn color_and_integer_require_distinct_declarations_on_int32_storage() {
    let color =
        FunctionValueType::try_with_logical_type(DataType::Int32, true, ValueLogicalType::Color)
            .unwrap();
    let integer = FunctionValueType::new(DataType::Int32, true);
    for (render_type, is_color) in [
        (RenderType::Color, true),
        (RenderType::SignedInteger(32), false),
    ] {
        let field = RenderField {
            render_type,
            nullable: true,
            presentation: RenderPresentation::TrinoValue,
        };
        assert_eq!(render_field_matches_declaration(&field, &color), is_color);
        assert_eq!(
            render_field_matches_declaration(&field, &integer),
            !is_color
        );
        assert!(!render_field_matches_storage(
            &field,
            &DataType::Int64,
            true
        ));
    }
}

#[test]
fn sixteen_byte_render_declarations_authenticate_the_nominal_type_and_width() {
    for (render_type, expected) in [
        (RenderType::Uuid, ValueLogicalType::Uuid),
        (RenderType::IpAddress, ValueLogicalType::IpAddress),
    ] {
        let render = RenderField {
            render_type,
            nullable: true,
            presentation: RenderPresentation::TrinoValue,
        };
        for logical in [
            ValueLogicalType::Uuid,
            ValueLogicalType::IpAddress,
            ValueLogicalType::LargeInt,
            ValueLogicalType::Physical,
        ] {
            let declaration = FunctionValueType::try_with_logical_type(
                DataType::FixedSizeBinary(16),
                true,
                logical,
            )
            .unwrap();
            assert_eq!(
                render_field_matches_declaration(&render, &declaration),
                logical == expected
            );
        }
        for carrier in [DataType::FixedSizeBinary(15), DataType::Binary] {
            assert!(!render_field_matches_storage(&render, &carrier, true));
        }
        assert!(!render_field_matches_storage(
            &render,
            &DataType::FixedSizeBinary(16),
            false
        ));
    }
}

#[test]
fn json_value_render_requires_its_own_large_binary_declaration() {
    let render = RenderField {
        render_type: RenderType::Json,
        nullable: true,
        presentation: RenderPresentation::TrinoValue,
    };
    for (logical, valid) in [
        (ValueLogicalType::Json, true),
        (ValueLogicalType::Variant, false),
        (ValueLogicalType::Physical, false),
    ] {
        let declaration =
            FunctionValueType::try_with_logical_type(DataType::LargeBinary, true, logical).unwrap();
        assert_eq!(
            render_field_matches_declaration(&render, &declaration),
            valid
        );
    }
    assert!(!render_field_matches_storage(
        &render,
        &DataType::Utf8,
        true
    ));
    assert!(!render_field_matches_storage(
        &render,
        &DataType::Binary,
        true
    ));
}
