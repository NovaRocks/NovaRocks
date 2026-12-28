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

use novarocks_physical_plan::*;
use std::collections::BTreeMap;

fn distribution() -> Distribution {
    Distribution::ConditionalKey {
        applies: ValueId::new(1),
        keys: Box::new([ValueId::new(2)]),
        scheme: HashPartitionScheme {
            space: novarocks_scalar_types::PartitionSpaceId::try_new([1; 32]).unwrap(),
            count: PartitionCountParameter {
                id: novarocks_scalar_types::PartitionCountParameterId::try_new([2; 32]).unwrap(),
                admissible: PartitionCountDomain {
                    min: 1,
                    max: 16,
                    requires_power_of_two: false,
                },
            },
            definition: HashDefinition {
                algorithm: novarocks_scalar_types::PartitionHashAlgorithm::HierarchicalV1,
            },
        },
    }
}

#[test]
fn conditional_partition_references_mask_without_claiming_an_all_rows_hash() {
    let distribution = distribution();
    assert_eq!(
        distribution.value_references().collect::<Vec<_>>(),
        [ValueId::new(1), ValueId::new(2)]
    );
    let Distribution::ConditionalKey { keys, scheme, .. } = distribution.clone() else {
        unreachable!()
    };
    assert_ne!(distribution, Distribution::Hash { keys, scheme });
    let props = PhysicalProperties {
        local: novarocks_physical_plan::LocalLayout::Unknown,
        distribution,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    };
    assert_eq!(
        derive_project_output_properties(&props, &[ValueId::new(2)], true).distribution,
        Distribution::Unconstrained
    );
    let remap = BTreeMap::from([
        (ValueId::new(1), ValueId::new(3)),
        (ValueId::new(2), ValueId::new(4)),
    ]);
    assert_eq!(
        remap_properties_through_values(&props, &remap)
            .distribution
            .value_references()
            .collect::<Vec<_>>(),
        [ValueId::new(3), ValueId::new(4)]
    );
}
