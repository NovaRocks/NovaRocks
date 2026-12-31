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

use crate::units::{root_definition, root_use};
use arrow_array::LargeBinaryArray;
use arrow_schema::DataType;
use novarocks_local_compiler::testkit::fragment::*;
use novarocks_local_compiler::testkit::ordering::sort_package as package;
use novarocks_local_compiler::testkit::values::{checked_pool, compile_options, connectors};
use novarocks_local_compiler::{FragmentCompileError, compile_fragment};
use novarocks_local_program::{LocalSortMode, PartitionRank, ProgramNodeId, ProgramNodeKind};
use novarocks_physical_plan::{FragmentPackage, NodeId, SortMode};
use novarocks_scalar_types::{PureCompileControl, ValueLogicalType};
use std::sync::Arc;

fn compile(
    package: Arc<FragmentPackage>,
    control: &dyn PureCompileControl,
) -> Result<novarocks_local_program::LocalProgram, FragmentCompileError> {
    compile_fragment(
        connectors(package),
        &crate::fragment_fixture::rng_subset(),
        compile_options(),
        control,
    )
}
#[test]
fn global_sort_public_compile_preserves_keys_occurrences_channels_and_inactive_fields() {
    let pool = integer_pool();
    let package = package(&pool, 3, false, SortMode::Global, false);
    let program = compile(package, &Control::good()).unwrap();
    let ProgramNodeKind::Sort {
        input,
        order_by,
        mode: LocalSortMode::Full,
    } = program.graph().nodes()[1].kind()
    else {
        panic!("global sort")
    };
    assert_eq!(input.index(), 0);
    assert_eq!(
        order_by
            .iter()
            .map(|k| (k.asc, k.nulls_first))
            .collect::<Vec<_>>(),
        [(false, true), (true, false), (false, true)]
    );
    assert!(
        order_by
            .iter()
            .all(|key| root_definition(&program, key.expr)
                == root_definition(&program, order_by[0].expr))
    );
    assert_eq!(
        program.graph().nodes()[0].output_layout().slots(),
        program.graph().nodes()[1].output_layout().slots()
    );
    let refs = order_by.iter().map(|key| key.expr).collect::<Vec<_>>();
    assert_eq!(
        refs.iter().map(|r| r.root.get()).collect::<Vec<_>>(),
        [0, 1, 2]
    );
    let unit = program.unit(refs[0].unit).unwrap();
    assert_eq!(unit.roots().len(), 3);
    assert_eq!(unit.control_flow().uses().len(), 3);
    assert!(
        refs.iter()
            .all(|r| unit.input(root_use(&program, *r)).is_some())
    );
}
#[test]
fn a_lane_sort_keeps_the_input_layout_and_the_complete_key_sequence() {
    let pool = integer_pool();
    let program = compile(
        package(&pool, 2, false, SortMode::Lanes, false),
        &Control::good(),
    )
    .unwrap();
    let nodes = program.graph().nodes();
    let ProgramNodeKind::Sort {
        input,
        order_by,
        mode: LocalSortMode::Lanes,
    } = nodes[1].kind()
    else {
        panic!("lane sort")
    };
    assert_eq!(
        order_by
            .iter()
            .map(|key| (key.asc, key.nulls_first))
            .collect::<Vec<_>>(),
        [(false, true), (true, false)]
    );
    assert_eq!(
        nodes[input.index()].output_layout().slots(),
        nodes[1].output_layout().slots()
    );
}
#[test]
fn global_sort_downstream_project_filter_limit_keep_original_ordered_source() {
    let pool = checked_pool(
        Arc::new(LargeBinaryArray::from(vec![
            Some(b"\x02\x80\x01\x00".as_slice()),
            None,
            Some(b"\x02\x60\x06\x01\x4a\x01\x00\x00\x00".as_slice()),
        ])),
        true,
        ValueLogicalType::Json,
    );
    let package = package(&pool, 2, true, SortMode::Global, false);
    assert!(
        package.fragment().nodes()[&NodeId::new(9)]
            .output_properties
            .ordering
            .len()
            == 2
    );
    let program = compile(package, &Control::good()).unwrap();
    let ProgramNodeKind::Sort { order_by, .. } = program.graph().nodes()[1].kind() else {
        panic!("missing global sort")
    };
    for key in order_by {
        let unit = program.unit(key.expr.unit).unwrap();
        assert_eq!(unit.input(root_use(&program, key.expr)).unwrap().ordinal, 1);
    }
    assert_eq!(program.graph().nodes().len(), 5);
    assert!(matches!(
        program.graph().nodes()[2].kind(),
        ProgramNodeKind::Filter { .. }
    ));
    assert!(matches!(
        program.graph().nodes()[3].kind(),
        ProgramNodeKind::Project { .. }
    ));
    assert!(matches!(
        program.graph().nodes()[4].kind(),
        ProgramNodeKind::Limit {
            limit: Some(1),
            offset: 0,
            scope: novarocks_local_program::LimitScope::WholeInput,
            ..
        }
    ));
    for node in program.graph().nodes() {
        assert_eq!(
            node.output_layout().schema().field(0).data_type(),
            &DataType::LargeBinary
        );
    }
    assert!(program.units().iter().flat_map(|unit|unit.types().iter()).any(|ty| matches!(ty,novarocks_scalar_types::FunctionArgumentType::Value(ty) if ty.logical_type()==ValueLogicalType::Json && ty.nullable())));
}
#[test]
fn partition_topn_sort_preserves_keys_limit_ranking_and_root_bindings() {
    use novarocks_physical_plan::PartitionTopNType;
    for (kind, expected) in [
        (PartitionTopNType::RowNumber, PartitionRank::RowNumber),
        (PartitionTopNType::Rank, PartitionRank::Rank),
        (PartitionTopNType::DenseRank, PartitionRank::DenseRank),
    ] {
        let source = integer_pool();
        let package = package(
            &source,
            1,
            false,
            SortMode::PartitionTopN {
                partition_by: Box::default(),
                limit: 2,
                kind,
            },
            false,
        );
        let program = compile(package, &Control::good()).unwrap();
        let node = ProgramNodeId::new(1);
        let ProgramNodeKind::Sort {
            input,
            order_by,
            mode:
                LocalSortMode::PartitionTopN {
                    partition_by,
                    limit,
                    rank,
                },
        } = program.graph().nodes()[node.index()].kind()
        else {
            panic!("partition TopN")
        };
        assert_eq!(input.index(), 0);
        assert_eq!(limit.get(), 2);
        assert_eq!(*rank, expected);
        assert_eq!((order_by.len(), partition_by.len()), (1, 1));
        assert!(partition_by[0].asc && !partition_by[0].nulls_first);
        assert!(!order_by[0].asc && order_by[0].nulls_first);
        assert_eq!(partition_by[0].expr.unit, order_by[0].expr.unit);
        assert_ne!(partition_by[0].expr.root, order_by[0].expr.root);
        assert_eq!(
            crate::units::input_ordinal(&program, partition_by[0].expr),
            0
        );
        assert_eq!(crate::units::input_ordinal(&program, order_by[0].expr), 0);
    }
}
#[test]
fn analytic_sort_leads_with_its_partition_keys_and_binds_their_roots() {
    let source = integer_pool();
    let package = package(
        &source,
        1,
        false,
        SortMode::Analytic {
            known_prefix: 0,
            partition_by: Box::default(),
        },
        false,
    );
    let program = compile(package, &Control::good()).unwrap();
    let sort = ProgramNodeId::new(1);
    let ProgramNodeKind::Sort {
        order_by,
        mode:
            LocalSortMode::Partitioned {
                known_prefix: 0,
                partition_by: partition_exprs,
            },
        ..
    } = program.graph().nodes()[sort.index()].kind()
    else {
        panic!("analytic sort lowers to the local sort owner");
    };
    assert_eq!((order_by.len(), partition_exprs.len()), (1, 1));
    // Partition keys keep their own frozen direction and NULL placement.
    assert!(partition_exprs[0].asc && !partition_exprs[0].nulls_first);
    assert!(!order_by[0].asc && order_by[0].nulls_first);
    for reference in partition_exprs
        .iter()
        .map(|key| key.expr)
        .chain(order_by.iter().map(|key| key.expr))
    {
        let unit = program.unit(reference.unit).unwrap();
        let root = unit.root(reference.root).unwrap();
        assert!(unit.control_flow().root_use_ids().contains(&root.use_id));
    }
}
