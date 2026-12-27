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

//! Check the internal property comparison for conditional partition masks.

use super::super::*;
fn requirement(applies: u32) -> crate::PhysicalProperties {
    crate::PhysicalProperties {
        local: crate::LocalLayout::Unknown,
        distribution: Distribution::ConditionalKey {
            applies: ValueId::new(applies),
            keys: Box::new([ValueId::new(10)]),
            scheme: crate::HashPartitionScheme {
                space: novarocks_scalar_types::PartitionSpaceId::try_new([1; 32]).unwrap(),
                count: crate::PartitionCountParameter {
                    id: novarocks_scalar_types::PartitionCountParameterId::try_new([2; 32])
                        .unwrap(),
                    admissible: crate::PartitionCountDomain {
                        min: 1,
                        max: 16,
                        requires_power_of_two: false,
                    },
                },
                definition: crate::HashDefinition {
                    algorithm: novarocks_scalar_types::PartitionHashAlgorithm::HierarchicalV1,
                },
            },
        },
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}
#[test]
fn applicability_is_part_of_the_exact_requirement() {
    let expected = requirement(1);
    assert!(properties_satisfy(&expected, &expected));
    assert!(!properties_satisfy(&requirement(2), &expected));
    let mut hash = expected.clone();
    let Distribution::ConditionalKey { keys, scheme, .. } = hash.distribution else {
        unreachable!()
    };
    hash.distribution = Distribution::Hash { keys, scheme };
    assert!(!properties_satisfy(&hash, &expected));
    assert!(!properties_satisfy(&expected, &hash));
    assert!(!distribution_colocates_by(
        &expected.distribution,
        &[ValueId::new(10)]
    ));
    let keys = [ValueId::new(10)];
    assert!(assertion_keys_are_colocated(
        &expected.distribution,
        &keys,
        crate::AssertionApplicability::WhenTrue(ValueId::new(1))
    ));
    assert!(!assertion_keys_are_colocated(
        &expected.distribution,
        &keys,
        crate::AssertionApplicability::WhenTrue(ValueId::new(2))
    ));
    assert!(!assertion_keys_are_colocated(
        &expected.distribution,
        &keys,
        crate::AssertionApplicability::AllRows
    ));
    assert!(!assertion_keys_are_colocated(
        &hash.distribution,
        &keys,
        crate::AssertionApplicability::WhenTrue(ValueId::new(1))
    ));
}
