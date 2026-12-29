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
use crate::iceberg::spec::Schema;
use std::sync::Arc;

#[test]
fn independently_promotes_defaults_through_schema_json() {
    for (initial, write) in [
        (Some(7), Some(9)),
        (Some(7), None),
        (None, Some(9)),
        (None, None),
    ] {
        let mut field = NestedField::optional(17, "rating", Type::Primitive(PrimitiveType::Int));
        field.initial_default = initial.map(Literal::int);
        field.write_default = write.map(Literal::int);
        promote_field(&mut field, Type::Primitive(PrimitiveType::Long)).unwrap();
        let schema = Schema::builder()
            .with_fields([Arc::new(field)])
            .build()
            .unwrap();
        let schema: Schema = serde_json::from_slice(&serde_json::to_vec(&schema).unwrap()).unwrap();
        let rating = schema.field_by_id(17).unwrap();
        assert_eq!(rating.name, "rating");
        assert_eq!(rating.initial_default, initial.map(Literal::long));
        assert_eq!(rating.write_default, write.map(Literal::long));
    }
}

#[test]
fn promotes_real_decimal_and_date_defaults_in_target_units() {
    use PrimitiveType as T;
    let decimal = Literal::Primitive(PrimitiveLiteral::Int128(-123));
    for (source, target, before, after) in [
        (
            T::Float,
            T::Double,
            Literal::float(0.1_f32),
            Literal::double(0.1_f32),
        ),
        (
            T::Decimal {
                precision: 4,
                scale: 2,
            },
            T::Decimal {
                precision: 9,
                scale: 2,
            },
            decimal.clone(),
            decimal,
        ),
        (
            T::Date,
            T::Timestamp,
            Literal::date(-1),
            Literal::timestamp(-86_400_000_000),
        ),
        (
            T::Date,
            T::TimestampNs,
            Literal::date(1),
            Literal::timestamp(86_400_000_000_000),
        ),
    ] {
        let mut field =
            NestedField::optional(2, "v", Type::Primitive(source)).with_initial_default(before);
        promote_field(&mut field, Type::Primitive(target)).unwrap();
        assert_eq!(field.initial_default, Some(after));
        assert!(field.write_default.is_none());
    }
}

#[test]
fn unrepresentable_write_default_leaves_the_field_unchanged() {
    let mut field = NestedField::optional(3, "day", Type::Primitive(PrimitiveType::Date))
        .with_initial_default(Literal::date(0))
        .with_write_default(Literal::date(200_000));
    let original = field.clone();
    assert!(promote_field(&mut field, Type::Primitive(PrimitiveType::TimestampNs)).is_err());
    assert_eq!(field, original);
}
