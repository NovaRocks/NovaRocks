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

//! What a row pattern node may read and what it promises to its consumer.

use arrow_schema::DataType;
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_physical_plan::testkit::ordering::{
    SourceDistribution, append_exchange_source_with_layout, contains_error, ordering,
};
use novarocks_physical_plan::testkit::plan::{dop, ty};
use novarocks_physical_plan::testkit::unit_fixture::DefinitionFixture;
use novarocks_physical_plan::*;
use novarocks_scalar_types::{
    EvaluationDemand, RowPattern, RowPatternLabel, RowPatternNavigation, RowPatternOutput,
    RowPatternRead, RowPatternSkip, RowPatternSource, RowPatternTerm,
};

/// `PARTITION BY key ORDER BY order MEASURES A.order PATTERN (A)`.
fn finish(
    ordered: bool,
    change: impl FnOnce(&mut FragmentBuilder, &mut RowPatternSpec, [ValueId; 2]),
) -> Result<Fragment, ValidationErrors> {
    let mut builder = FragmentBuilder::new(FragmentId::new(404));
    let (source, key, order, _) = append_exchange_source_with_layout(
        &mut builder,
        404,
        SourceDistribution::Hash(73),
        ordered,
        |key| LocalLayout::Hash(Box::from([key])),
    );
    let node = builder.reserve_node_id().unwrap();
    let label = RowPatternLabel::new(0);
    let mut spec = RowPatternSpec {
        partition_by: Box::from([key]),
        order_by: Box::from([ordering(order, NullOrdering::Last)]),
        labels: Box::from(["A".into()]),
        pattern: RowPattern::try_new(Box::from([RowPatternTerm::Label(label)])).unwrap(),
        skip: RowPatternSkip::PastLastRow,
        output: RowPatternOutput::OneRow,
        reads: Box::default(),
        definitions: Box::default(),
        measures: Box::from([RowPatternRead {
            source: RowPatternSource::Input(order),
            navigation: RowPatternNavigation {
                labels: Box::from([label]),
            },
            output: read_output(
                &mut builder,
                true,
                ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: 2,
                },
            ),
        }]),
    };
    change(&mut builder, &mut spec, [key, order]);
    builder.add_row_pattern(node, source, spec).unwrap();
    builder.finish_fixture_definition(
        node,
        FragmentSink::Noop,
        PipelineDopDomain { min: 2, ..dop() },
        StagePlacementPolicy::Singleton,
    )
}

fn read_output(builder: &mut FragmentBuilder, nullable: bool, origin: ValueOrigin) -> ValueId {
    builder
        .add_value(ty(DataType::Int64, nullable), origin)
        .unwrap()
}

#[test]
fn a_match_keeps_its_partition_but_promises_no_order() {
    let fragment = finish(true, |_, _, _| {}).unwrap();
    let node = &fragment.nodes()[&fragment.root()];
    let input = &fragment.nodes()[&node.inputs[0]];
    assert_eq!(
        node.output_properties.distribution,
        input.output_properties.distribution
    );
    assert_eq!(node.output_properties.local, input.output_properties.local);
    assert!(node.output_properties.ordering.is_empty());
    assert_eq!(node.output.columns.len(), 3);
}

#[test]
fn the_input_must_be_ordered_by_the_exact_keys() {
    assert!(finish(false, |_, _, _| {}).is_err());
    // A partition can follow any order of its keys, but the rows inside it
    // must follow the written one.
    let descending = finish(true, |_, spec, _| {
        spec.order_by[0].direction = SortDirection::Descending;
    });
    assert!(descending.is_err());
    let swapped = finish(true, |_, spec, [key, order]| {
        spec.partition_by = Box::from([order]);
        spec.order_by = Box::from([ordering(key, NullOrdering::First)]);
    });
    assert!(swapped.is_err());
}

#[test]
fn labels_must_be_declared_once() {
    let unknown = finish(true, |_, spec, _| {
        spec.pattern =
            RowPattern::try_new(Box::from([RowPatternTerm::Label(RowPatternLabel::new(1))]))
                .unwrap();
    });
    assert!(contains_error(
        unknown,
        "row pattern uses an undeclared label"
    ));
    let repeated = finish(true, |_, spec, _| {
        spec.labels = Box::from(["A".into(), "A".into()]);
    });
    assert!(contains_error(
        repeated,
        "row pattern labels must be present and distinct"
    ));
    let navigation = finish(true, |_, spec, _| {
        spec.measures[0].navigation.labels = Box::from([RowPatternLabel::new(1)]);
    });
    assert!(contains_error(
        navigation,
        "row pattern read must name ascending declared labels"
    ));
    let label = RowPatternLabel::new;
    for target in [vec![], vec![label(1)], vec![label(0), label(0)]] {
        let skip = finish(true, |_, spec, _| {
            spec.skip = RowPatternSkip::ToLast(target.into());
        });
        assert!(contains_error(
            skip,
            "row pattern skip must name ascending declared labels"
        ));
    }
}

#[test]
fn a_read_admits_null_and_names_its_own_output() {
    for (nullable, output_ordinal) in [(false, 2), (true, 1)] {
        let read = finish(true, |builder, spec, _| {
            let node = match builder.value(spec.measures[0].output).unwrap().origin {
                ValueOrigin::NodeOutput { node, .. } => node,
                _ => unreachable!(),
            };
            spec.measures[0].output = read_output(
                builder,
                nullable,
                ValueOrigin::NodeOutput {
                    node,
                    output_ordinal,
                },
            );
        });
        assert!(read.is_err(), "{nullable} {output_ordinal}");
    }
}

#[test]
fn a_match_value_has_its_own_type_and_position() {
    let label = RowPatternLabel::new(0);
    for (source, labels, accepted) in [
        (RowPatternSource::MatchNumber, vec![], true),
        // The number belongs to the match, not to one of its rows.
        (RowPatternSource::MatchNumber, vec![label], false),
        // The output is a bigint and a name is a varchar.
        (RowPatternSource::Classifier, vec![label], false),
    ] {
        let read = finish(true, |_, spec, _| {
            spec.measures[0].source = source;
            spec.measures[0].navigation.labels = labels.clone().into();
        });
        assert_eq!(read.is_ok(), accepted, "{source:?} {labels:?}");
    }
}

#[test]
fn unmatched_rows_leave_no_room_for_an_exclusion() {
    let label = RowPatternTerm::Label(RowPatternLabel::new(0));
    for (output, accepted) in [
        (RowPatternOutput::OneRow, true),
        (RowPatternOutput::AllRowsShowEmpty, true),
        (RowPatternOutput::AllRowsWithUnmatched, false),
    ] {
        let excluded = finish(true, |_, spec, _| {
            let terms = Box::from([label, RowPatternTerm::Excluded]);
            spec.pattern = RowPattern::try_new(terms).unwrap();
            spec.output = output;
        });
        assert_eq!(excluded.is_ok(), accepted, "{output:?}");
    }
}

#[test]
fn a_condition_must_be_boolean() {
    let result = finish(true, |builder, spec, [_, order]| {
        let node = match builder.value(spec.measures[0].output).unwrap().origin {
            ValueOrigin::NodeOutput { node, .. } => node,
            _ => unreachable!(),
        };
        let output = read_output(
            builder,
            true,
            ValueOrigin::RowPatternRead { node, ordinal: 0 },
        );
        spec.reads = Box::from([RowPatternRead {
            source: RowPatternSource::Input(order),
            navigation: RowPatternNavigation::current(),
            output,
        }]);
        let condition = builder
            .define(node, ty(DataType::Int64, true), ExprKind::input(output))
            .unwrap();
        let root =
            builder.root_definition(node, condition, EvaluationDemand::Value, RootScope::Port(0));
        spec.definitions = Box::from([(RowPatternLabel::new(0), root)]);
    });
    assert!(result.is_err());
}
