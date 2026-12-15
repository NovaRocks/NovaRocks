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

use arrow_schema::{DataType, Field};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, FunctionValueType as Ty,
    PureCompileControl, ValueTypeStorageLifetime, assignment_common_value_type,
    trino_common_type_with_construction,
};
use std::sync::Arc;

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}
fn list(ty: DataType, n: bool) -> DataType {
    DataType::List(Arc::new(Field::new_list_field(ty, n)))
}
fn large(ty: DataType) -> DataType {
    DataType::LargeList(Arc::new(Field::new_list_field(ty, false)))
}
fn fixed(n: i32) -> DataType {
    DataType::FixedSizeList(Arc::new(Field::new_list_field(DataType::Int32, false)), n)
}
fn sorted() -> DataType {
    DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Int32, false),
                    Field::new("value", DataType::Int64, false),
                ]
                .into(),
            ),
            false,
        )),
        true,
    )
}
fn row(ty: DataType, number: DataType) -> DataType {
    DataType::Struct(
        vec![
            Field::new("nested", ty, false),
            Field::new("number", number, false),
        ]
        .into(),
    )
}
fn common(l: &Ty, r: &Ty) -> Option<Ty> {
    trino_common_type_with_construction::<std::convert::Infallible>(
        l,
        r,
        ValueTypeStorageLifetime::pure(),
        None,
    )
    .unwrap()
}
fn check(l: &Ty, r: &Ty, expected: &Ty) {
    for (a, b) in [(l, r), (r, l)] {
        let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
        let direct = common(a, b);
        let assignment = assignment_common_value_type(a, b, &mut work);
        work.finish().unwrap();
        eprintln!(
            "{:?} + {:?} => {:?}, {:?}",
            a.data_type(),
            b.data_type(),
            direct.as_ref().map(Ty::data_type),
            assignment.as_ref().map(Ty::data_type)
        );
        assert_eq!(direct.as_ref(), Some(expected));
        assert_eq!(&assignment.unwrap(), expected);
    }
}
#[test]
fn nested_binary_uses_views_regardless_of_shared_semantics() {
    let offsets = Ty::new(list(list(DataType::Binary, true), true), false);
    let view = Ty::new(list(list(DataType::BinaryView, true), true), false);
    for shared in [true, false] {
        let other = if shared {
            Ty::try_from_typed_binding(
                offsets
                    .typed_binding()
                    .with_ordinary_execution_layout(ValueTypeStorageLifetime::pure())
                    .unwrap(),
            )
            .unwrap()
        } else {
            view.clone()
        };
        let a = offsets.child_at(0).unwrap();
        let b = other.child_at(0).unwrap();
        assert_eq!(a.value_type().shares_storage(b.value_type()), shared);
        check(&a, &b, &view.child_at(0).unwrap());
        check(&offsets, &other, &view);
        check(&offsets, &offsets, &view);
        check(
            &offsets,
            &Ty::new(DataType::Null, true),
            &view.with_nullable(true).unwrap(),
        );
    }
}
fn same_shape(input: DataType, output: DataType) {
    let a = Ty::new(input.clone(), false);
    for (index, b) in [
        a.clone(),
        Ty::new(input.clone(), false),
        Ty::new(input.clone(), true),
    ]
    .iter()
    .enumerate()
    {
        assert_eq!(a.value_type().shares_storage(b.value_type()), index == 0);
        check(&a, b, &Ty::new(output.clone(), b.nullable()));
        check(
            &Ty::new(list(input.clone(), false), false),
            &Ty::new(list(input.clone(), b.nullable()), false),
            &Ty::new(list(output.clone(), b.nullable()), false),
        );
    }
    check(
        &Ty::new(row(input.clone(), DataType::Int16), false),
        &Ty::new(row(input, DataType::Int64), false),
        &Ty::new(row(output, DataType::Int64), false),
    );
}
#[test]
fn large_string_common_layout() {
    same_shape(DataType::LargeUtf8, DataType::Utf8View);
}
#[test]
fn variable_list_common_layout() {
    same_shape(large(DataType::Int32), large(DataType::Int32));
    let wide = Ty::new(large(DataType::Int32), false);
    check(&Ty::new(list(DataType::Int32, false), false), &wide, &wide);
}
#[test]
fn sorted_map_common_layout() {
    same_shape(sorted(), sorted());
}
#[test]
fn fixed_list_common_layout() {
    assert!(common(&Ty::new(fixed(2), false), &Ty::new(fixed(3), false)).is_none());
    same_shape(fixed(2), fixed(2));
}

#[test]
fn equal_width_does_not_merge_nominal_domains() {
    use novarocks_scalar_types::ValueLogicalType;
    let nominal =
        |domain| Ty::try_with_logical_type(DataType::FixedSizeBinary(16), false, domain).unwrap();
    let uuid = nominal(ValueLogicalType::Uuid);
    let large = nominal(ValueLogicalType::LargeInt);
    for (left, right) in [(&uuid, &large), (&large, &uuid)] {
        assert!(common(left, right).is_none());
        let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
        assert!(assignment_common_value_type(left, right, &mut work).is_err());
        work.finish().unwrap();
    }
}
