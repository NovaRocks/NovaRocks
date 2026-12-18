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

mod mapping;

use super::fixtures::{
    Control, DUPLICATE, PackageResult, projection, repeat_first, result_package, validation,
    value_root,
};
use arrow_array::{Array, ListArray, MapArray, StringArray, StructArray};
use arrow_schema::{DataType, Field};
use novarocks_expression_types::ExprKind;
use novarocks_physical_plan::{
    testkit::{constant_fixture::ConstantFixture, unit_fixture::seal_pure_unit},
    *,
};
use novarocks_scalar_types::CompilePhase;
use std::sync::Arc;

#[derive(Clone, Copy)]
enum Shape {
    EmptyMappings,
    BadPassthrough,
    BadValueNullability,
    BadScalar,
    BadMapOrder,
    ZeroBounds,
    MissingCollectionPool,
    BadCollectionOrdinal,
    BadCollectionType,
    BadCollectionNullable,
}

fn list_type() -> DataType {
    DataType::List(Arc::new(Field::new("item", DataType::Int32, false)))
}
fn map_type() -> DataType {
    DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("key", DataType::Utf8, false)),
                    Arc::new(Field::new("value", DataType::Utf8, false)),
                ]
                .into(),
            ),
            false,
        )),
        false,
    )
}
fn checked_list_pool(first: i32, nullable: bool, wrong_type: bool) -> ConstantPool {
    let (ty, data) = if wrong_type {
        let field = Arc::new(Field::new("item", DataType::Int64, false));
        let raw = ListArray::from_iter_primitive::<arrow_array::types::Int64Type, _, _>([
            Some(vec![Some(9999)]),
            Some(vec![Some(i64::from(first)), Some(-2)]),
            Some(vec![Some(i64::from(first) + 1), Some(-2)]),
        ]);
        let array = ListArray::try_new(
            field.clone(),
            raw.offsets().clone(),
            raw.values().clone(),
            None,
        )
        .unwrap();
        (
            ValueType::new(DataType::List(field), nullable),
            array.to_data(),
        )
    } else {
        let DataType::List(field) = list_type() else {
            unreachable!()
        };
        let raw = ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>([
            Some(vec![Some(9999)]),
            Some(vec![Some(first), Some(-2)]),
            Some(vec![Some(first + 1), Some(-2)]),
        ]);
        let array = ListArray::try_new(
            field.clone(),
            raw.offsets().clone(),
            raw.values().clone(),
            None,
        )
        .unwrap();
        (
            ValueType::new(DataType::List(field), nullable),
            array.to_data(),
        )
    };
    ConstantPool::try_new(
        Arc::new(ty.try_to_field("original-special-list").unwrap()),
        ty,
        data,
        validation(),
        CompilePhase::Validate,
        &Control,
    )
    .unwrap()
}
fn checked_map_pool(bad_order: bool) -> ConstantPool {
    let ty = ValueType::new(map_type(), false);
    let DataType::Map(entries, _) = &ty.data_type() else {
        unreachable!()
    };
    let DataType::Struct(fields) = entries.data_type() else {
        unreachable!()
    };
    let keys = if bad_order {
        vec!["unused", "zz", "z", "a", "z", "a"]
    } else {
        vec!["unused", "zz", "a", "z", "a", "z"]
    };
    let children = StructArray::try_new(
        fields.clone(),
        vec![
            Arc::new(StringArray::from(keys)),
            Arc::new(StringArray::from(vec![
                "unused", "unused", "λ\0", "tail", "λ\0", "tail",
            ])),
        ],
        None,
    )
    .unwrap();
    let offsets = ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>([
        Some(vec![Some(0), Some(0)]),
        Some(vec![Some(0), Some(0)]),
        Some(vec![Some(0), Some(0)]),
    ]);
    let array = MapArray::try_new(
        entries.clone(),
        offsets.offsets().clone(),
        children,
        None,
        false,
    )
    .unwrap();
    ConstantPool::try_new(
        Arc::new(ty.try_to_field("original-special-map").unwrap()),
        ty,
        array.to_data(),
        validation(),
        CompilePhase::Validate,
        &Control,
    )
    .unwrap()
}

fn fixture(shape: Shape) -> PackageResult {
    let fid = FragmentId::new(79);
    let unpivot = NodeId::new(901);
    let integer = ValueType::new(DataType::Int64, false);
    let nullable = ValueType::new(DataType::Int64, true);
    let text = ValueType::new(DataType::Utf8, false);
    let mut builder = FragmentBuilder::new(fid);
    let mut scalars = ConstantFixture::new();
    let initial = projection(
        &mut builder,
        [
            (scalars.i64(7, &integer), integer.clone()),
            (scalars.null(&nullable), nullable.clone()),
            (scalars.utf8("source", &text), text.clone()),
        ],
    );
    let child = repeat_first(
        &mut builder,
        &initial,
        [integer.clone(), nullable.clone(), text],
    );
    let mut constants = scalars.into_pools();
    let pool_id = ConstantPoolId::new(u32::MAX);
    let scalar_type = ValueType::new(DataType::Utf8, true);
    let data = StringArray::from(vec![Some("unused"), Some("selected-λ\0"), None]).to_data();
    let field = Arc::new(Field::new(
        "original-pool",
        data.data_type().clone(),
        scalar_type.nullable(),
    ));
    let pool = ConstantPool::try_new(
        field,
        scalar_type.clone(),
        data,
        validation(),
        CompilePhase::Validate,
        &Control,
    )?;
    let selected = ConstantReference {
        pool: pool_id,
        ordinal: 1,
    };
    let null = ConstantReference {
        pool: pool_id,
        ordinal: 2,
    };
    let mut output = Vec::new();
    // The original Physical owner requires passthroughs, value, then literals.
    // Both passthrough outputs still name the same proven child source.
    let types = [
        ValueType::new(DataType::Utf8, false),
        ValueType::new(DataType::Utf8, false),
        if matches!(shape, Shape::BadValueNullability) {
            integer.clone()
        } else {
            nullable.clone()
        },
        scalar_type.clone(),
        ValueType::new(list_type(), false),
        ValueType::new(map_type(), false),
    ];
    for (ordinal, ty) in types.into_iter().enumerate() {
        output.push(
            builder
                .add_value(
                    ty,
                    ValueOrigin::NodeOutput {
                        node: unpivot,
                        output_ordinal: ordinal as u32,
                    },
                )
                .unwrap(),
        );
    }
    let passthrough = vec![
        (
            if matches!(shape, Shape::BadPassthrough) {
                child[0]
            } else {
                child[3]
            },
            output[0],
        ),
        (child[3], output[1]),
    ];
    let actual_mappings = if matches!(shape, Shape::EmptyMappings) {
        0
    } else {
        2
    };
    constants.insert(pool_id, pool)?;
    let map_pool_id = ConstantPoolId::new(u32::MAX - 1);
    // Both nonzero ordinals refer to the same original list backing.
    let list_pool_id = ConstantPoolId::new(u32::MAX - 3);
    if actual_mappings != 0 {
        constants.insert(
            map_pool_id,
            checked_map_pool(matches!(shape, Shape::BadMapOrder)),
        )?;
        constants.insert(
            list_pool_id,
            checked_list_pool(
                0,
                matches!(shape, Shape::BadCollectionNullable),
                matches!(shape, Shape::BadCollectionType),
            ),
        )?;
    }
    let mut items = Vec::new();
    for index in 0..actual_mappings {
        let list_reference = ConstantReference {
            pool: if matches!(shape, Shape::MissingCollectionPool) {
                ConstantPoolId::new(u32::MAX - 2)
            } else {
                list_pool_id
            },
            ordinal: if matches!(shape, Shape::BadCollectionOrdinal) {
                42
            } else {
                1 + index
            },
        };
        let scalar_kind = if matches!(shape, Shape::BadScalar) {
            ExprKind::input(child[3])
        } else if index == 0 {
            ExprKind::Constant(selected)
        } else {
            ExprKind::Constant(null)
        };

        let scalar_ty = if matches!(shape, Shape::BadScalar) {
            ValueType::new(DataType::Utf8, false)
        } else {
            scalar_type.clone()
        };
        let scalar_root = value_root(&mut builder, unpivot, scalar_ty, scalar_kind);
        items.push(UnpivotValueMapping {
            input: if index == 0 { child[0] } else { child[2] },
            constants: vec![
                UnpivotConstant::Scalar(scalar_root),
                UnpivotConstant::Int32List(list_reference),
                UnpivotConstant::Utf8Map(ConstantReference {
                    pool: map_pool_id,
                    ordinal: 1 + index,
                }),
            ]
            .into_boxed_slice(),
        });
    }
    let spec = UnpivotSpec {
        passthrough: passthrough.clone().into_boxed_slice(),
        value_output: output[2],
        literal_outputs: vec![output[3], output[4], output[5]].into_boxed_slice(),
        mappings: items.into_boxed_slice(),
        max_output_rows: if matches!(shape, Shape::ZeroBounds) {
            0
        } else {
            1024
        },
        max_output_bytes: 1 << 20,
    };
    let passthrough_map = passthrough.into_iter().collect();
    builder
        .add_row_rewriting(
            unpivot,
            DUPLICATE,
            Some(&passthrough_map),
            output.into_boxed_slice(),
            NodeKind::Unpivot { spec },
        )
        .unwrap();
    if actual_mappings != 0 {
        seal_pure_unit(&mut builder, unpivot);
    }

    result_package(builder, fid, unpivot, constants, 1, 79)
}

#[test]
fn unpivot_real_static_author_refuses_nonliteral_constant_domain_nullability_map_order_and_zero_bounds()
 {
    for shape in [
        Shape::EmptyMappings,
        Shape::BadPassthrough,
        Shape::BadValueNullability,
        Shape::BadScalar,
        Shape::BadMapOrder,
        Shape::ZeroBounds,
    ] {
        let error = match fixture(shape) {
            Ok(_) => panic!("malformed static source must be refused by its original owner"),
            Err(error) => error,
        };
        let expected = match shape {
            Shape::EmptyMappings => "unpivot requires mappings",
            Shape::BadPassthrough => "unpivot passthrough changes the value type",
            Shape::BadValueNullability => "unpivot value output nullability differs",
            Shape::BadScalar => "Unpivot scalar root must name a checked constant definition",
            Shape::BadMapOrder => "unpivot map keys must be non-empty and strictly increasing",
            Shape::ZeroBounds => "unpivot row/byte bounds are zero",
            _ => unreachable!(),
        };
        assert!(
            error.to_string().contains(expected),
            "original semantic fault must remain: {error}"
        );
        assert!(
            error.downcast_ref::<FragmentStructureError>().is_some()
                || error.downcast_ref::<FragmentPackageError>().is_some(),
            "unexpected original rejection: {error}"
        );
    }
}

#[test]
fn unpivot_special_reference_missing_pool_and_ordinal_are_exact_package_errors() {
    for shape in [Shape::MissingCollectionPool, Shape::BadCollectionOrdinal] {
        let error = match fixture(shape) {
            Ok(_) => panic!("invalid actual source reference must not publish a package"),
            Err(error) => error,
        };
        let Some(FragmentPackageError::Constant(error)) =
            error.downcast_ref::<FragmentPackageError>()
        else {
            panic!("reference fault must reach its exact package owner: {error}");
        };
        match shape {
            Shape::MissingCollectionPool => assert!(matches!(error,
                ConstantReferenceError::Table(novarocks_constant_types::ConstantTableError::MissingPool(id)) if id.get()==u32::MAX-2)),
            Shape::BadCollectionOrdinal => assert!(matches!(
                error,
                ConstantReferenceError::Constant(ConstantError::Invalid(
                    "constant ordinal is outside its pool"
                ))
            )),
            _ => unreachable!(),
        }
    }
}

#[test]
fn unpivot_special_reference_source_full_type_and_nullable_promise_are_mandatory() {
    for shape in [Shape::BadCollectionType, Shape::BadCollectionNullable] {
        let error = match fixture(shape) {
            Ok(_) => panic!("an invalid original special source must not publish a package"),
            Err(error) => error,
        };
        assert!(
            matches!(
                error.downcast_ref::<FragmentPackageError>(),
                Some(FragmentPackageError::Constant(
                    ConstantReferenceError::InvalidConsumer(
                        "Unpivot collection source differs from its exact non-null special type"
                    )
                ))
            ),
            "actual source profile must refuse before output or selected payload: {error}"
        );
    }
}
