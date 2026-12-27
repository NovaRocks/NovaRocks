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

use super::fixtures::{
    DUPLICATE, NestedInput, PackageResult, nested_input, repeat_first, result_package,
};
use novarocks_physical_plan::{
    AssertionApplicability, FragmentId, FragmentPackageError, FragmentStructureError, NodeId,
    RowCountAssertion, RowCountAssertionSpec,
};

#[derive(Clone, Copy)]
enum Shape {
    EmptySubject,
    EmptyKeys,
    EmptyLabel,
    WrongLabelCount,
    EmptyMessage,
    ForeignKey,
}

fn fixture(shape: Shape) -> PackageResult {
    let fid = FragmentId::new(81);
    let assertion = NodeId::new(901);
    let NestedInput {
        mut builder,
        constants,
        values: initial_values,
        types,
    } = nested_input(fid, Default::default());
    let child = repeat_first(&mut builder, &initial_values, types);
    let spec = match shape {
        Shape::EmptySubject => RowCountAssertionSpec::Global {
            subject: "".into(),
            desired_rows: 1,
            comparison: RowCountAssertion::Le,
        },
        shape => {
            let mut keys = if matches!(shape, Shape::EmptyKeys) {
                vec![]
            } else {
                vec![child[2], child[0], child[3], child[0]]
            };
            if matches!(shape, Shape::ForeignKey) {
                keys[0] = initial_values[0];
            }
            let mut labels = (0..keys.len())
                .map(|index| format!("label_{index}_λ\0").into_boxed_str())
                .collect::<Vec<_>>();
            if matches!(shape, Shape::EmptyLabel) {
                labels[1] = "".into();
            }
            if matches!(shape, Shape::WrongLabelCount) {
                labels.pop();
            }
            RowCountAssertionSpec::PerKeyAtMostOne {
                declared_violation: None,
                applicability: AssertionApplicability::AllRows,
                keys: keys.into_boxed_slice(),
                labels: labels.into_boxed_slice(),
                message: if matches!(shape, Shape::EmptyMessage) {
                    "".into()
                } else {
                    "actual duplicate key: λ\0".into()
                },
            }
        }
    };
    builder
        .add_assert_one_row(assertion, DUPLICATE, spec)
        .unwrap();

    result_package(builder, fid, assertion, constants, 1, 81)
}

#[test]
fn assert_rows_original_static_owner_refuses_empty_and_foreign_source_fields() {
    for (shape, expected) in [
        (
            Shape::EmptySubject,
            "global row-count assertion subject is empty",
        ),
        (
            Shape::EmptyKeys,
            "keyed row-count assertion requires matching non-empty keys and labels",
        ),
        (
            Shape::WrongLabelCount,
            "keyed row-count assertion requires matching non-empty keys and labels",
        ),
        (
            Shape::EmptyLabel,
            "keyed row-count assertion labels and message must be non-empty",
        ),
        (
            Shape::EmptyMessage,
            "keyed row-count assertion labels and message must be non-empty",
        ),
        (
            Shape::ForeignKey,
            "keyed row-count assertion key is absent from its exact child port",
        ),
    ] {
        let error = match fixture(shape) {
            Ok(_) => panic!("invalid authored source"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains(expected),
            "original exact rejection: {error}"
        );
        assert!(
            error.downcast_ref::<FragmentStructureError>().is_some()
                || error.downcast_ref::<FragmentPackageError>().is_some()
        );
    }
}
