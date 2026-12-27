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

//! Check private admission on writer nodes altered after validation.

use crate::testkit::writer::*;
use crate::writer::admit_writer_family;
use crate::{FragmentCompileError, validate_fragment_connectors};
use novarocks_iceberg_functions::{
    ICEBERG_THETA_AGGREGATE_NAME, ICEBERG_THETA_IMPLEMENTATION_IDENTITY,
    ICEBERG_THETA_STATE_FORMAT_IDENTITY, IcebergFunctionBundle,
};
use novarocks_physical_plan::{NodeId, *};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
use std::num::NonZeroUsize;
use std::sync::Arc;

fn unsupported(error: FragmentCompileError) -> &'static str {
    match error {
        FragmentCompileError::Unsupported { feature, .. } => feature,
        other => panic!("expected an explicit refusal, got {other:?}"),
    }
}

/// A partitioned writer input is co-located per instance only, so without a
/// compiled local shuffle it runs on one driver.
#[test]
fn a_partitioned_writer_input_is_refused_at_more_than_one_driver() {
    let fixture = fixture();
    let mut control =
        CompileCheckpoints::try_new(&FixtureControl, CompilePhase::LowerProgram).unwrap();
    let recipe =
        validate_fragment_connectors(Arc::clone(&fixture.writer), &connectors(), &FixtureControl)
            .unwrap();
    let recipe = recipe.writes().get(&fixture.writer_node).cloned();
    let mut writer = fixture.writer.fragment().nodes()[&fixture.writer_node].clone();
    let NodeKind::TableWriter { target } = &mut writer.kind else {
        unreachable!()
    };
    target.required_distribution = Distribution::Hash {
        keys: Box::from([target.input[0]]),
        scheme: HashPartitionScheme {
            space: PartitionSpaceId::try_new([41; 32]).unwrap(),
            count: PartitionCountParameter {
                id: PartitionCountParameterId::try_new([42; 32]).unwrap(),
                admissible: PartitionCountDomain {
                    min: 1,
                    max: 64,
                    requires_power_of_two: true,
                },
            },
            definition: HashDefinition::exchange(),
        },
    };
    admit_writer_family(
        &fixture.writer,
        &writer,
        recipe.as_ref(),
        NonZeroUsize::new(1).unwrap(),
        &mut control,
    )
    .unwrap();
    let error = admit_writer_family(
        &fixture.writer,
        &writer,
        recipe.as_ref(),
        NonZeroUsize::new(2).unwrap(),
        &mut control,
    )
    .unwrap_err();
    assert_eq!(
        unsupported(error),
        "partitioned writer input at pipeline DOP > 1"
    );
    control.finish().unwrap();
}

/// Neither family runs below its fragment root: one writer per fragment, and
/// a finish never shares a fragment with a writer.
#[test]
fn a_writer_family_node_below_its_fragment_root_is_refused() {
    let fixture = fixture();
    let mut control =
        CompileCheckpoints::try_new(&FixtureControl, CompilePhase::LowerProgram).unwrap();
    let recipe =
        validate_fragment_connectors(Arc::clone(&fixture.writer), &connectors(), &FixtureControl)
            .unwrap();
    let recipe = recipe.writes().get(&fixture.writer_node).cloned();
    let mut writer = fixture.writer.fragment().nodes()[&fixture.writer_node].clone();
    writer.id = NodeId::new(fixture.writer_node.get() + 100);
    let error = admit_writer_family(
        &fixture.writer,
        &writer,
        recipe.as_ref(),
        NonZeroUsize::new(1).unwrap(),
        &mut control,
    )
    .unwrap_err();
    assert!(unsupported(error).contains("one writer per fragment"));
    control.finish().unwrap();
}

/// Writer statistics shapes the compiled path does not own are refused by
/// name before any channel exists: a non-Partial writer call, a partial call
/// over a value outside its target input, more than one logical argument, a
/// and a non-Final finish call.
#[test]
fn unsupported_writer_statistics_shapes_are_refused_by_name() {
    let fixture = statistics_fixture(
        &IcebergFunctionBundle,
        ICEBERG_THETA_AGGREGATE_NAME,
        ICEBERG_THETA_IMPLEMENTATION_IDENTITY,
        ICEBERG_THETA_STATE_FORMAT_IDENTITY,
    );
    let mut control =
        CompileCheckpoints::try_new(&FixtureControl, CompilePhase::LowerProgram).unwrap();
    let dop = NonZeroUsize::new(1).unwrap();
    let recipe =
        validate_fragment_connectors(Arc::clone(&fixture.writer), &connectors(), &FixtureControl)
            .unwrap();
    let recipe = recipe.writes().get(&fixture.writer_node).cloned();
    let writer = fixture.writer.fragment().nodes()[&fixture.writer_node].clone();
    admit_writer_family(&fixture.writer, &writer, recipe.as_ref(), dop, &mut control).unwrap();
    let refuse = |edit: &dyn Fn(&mut WriterTarget), control: &mut CompileCheckpoints<'_>| {
        let mut writer = writer.clone();
        let NodeKind::TableWriter { target } = &mut writer.kind else {
            unreachable!()
        };
        edit(target);
        unsupported(
            admit_writer_family(&fixture.writer, &writer, recipe.as_ref(), dop, control)
                .unwrap_err(),
        )
    };
    assert_eq!(
        refuse(
            &|target| target.partial_aggregates[0].binding.phase = AggregatePhase::Single,
            &mut control
        ),
        "writer partial aggregate outside its Partial phase"
    );
    assert_eq!(
        refuse(
            &|target| target.partial_aggregates[1].input = target.output_schema.fields[0].value,
            &mut control
        ),
        "writer partial aggregate over a value outside its target input"
    );
    assert_eq!(
        refuse(
            &|target| target.partial_aggregates[0].binding.logical_argument_count = 2,
            &mut control
        ),
        "writer aggregate over other than one logical value argument"
    );

    let finish = fixture.finish.fragment().nodes()[&fixture.finish_node].clone();
    admit_writer_family(&fixture.finish, &finish, None, dop, &mut control).unwrap();
    let refuse = |edit: &dyn Fn(&mut WriterFinishSpec), control: &mut CompileCheckpoints<'_>| {
        let mut finish = finish.clone();
        let NodeKind::TableFinish(spec) = &mut finish.kind else {
            unreachable!()
        };
        edit(spec);
        unsupported(admit_writer_family(&fixture.finish, &finish, None, dop, control).unwrap_err())
    };
    assert_eq!(
        refuse(
            &|spec| spec.final_aggregates[0].binding.phase = AggregatePhase::Partial,
            &mut control
        ),
        "writer final aggregate outside its Final phase"
    );
    assert_eq!(
        refuse(
            &|spec| spec.final_aggregates[0].input = spec.input_schema.fields[2].value,
            &mut control
        ),
        "writer final aggregate over a value outside its auxiliary writer channels"
    );
    let mut invalid = finish.clone();
    let NodeKind::TableFinish(spec) = &mut invalid.kind else {
        unreachable!()
    };
    spec.input_schema.fields[1].role = novarocks_physical_plan::WriterRelationFieldRole::RowCount;
    assert!(matches!(
        admit_writer_family(&fixture.finish, &invalid, None, dop, &mut control),
        Err(FragmentCompileError::Invalid(
            "writer target ordinal must be non-null Int32 at position 1"
        ))
    ));
    control.finish().unwrap();
}

#[test]
fn writer_statistics_read_projected_values_and_reject_the_original_source_port() {
    let fixture = statistics_fixture(
        &IcebergFunctionBundle,
        ICEBERG_THETA_AGGREGATE_NAME,
        ICEBERG_THETA_IMPLEMENTATION_IDENTITY,
        ICEBERG_THETA_STATE_FORMAT_IDENTITY,
    );
    let writer = &fixture.writer.fragment().nodes()[&fixture.writer_node];
    let NodeKind::TableWriter { target } = &writer.kind else {
        unreachable!()
    };
    for (ordinal, call) in target.partial_aggregates.iter().enumerate() {
        assert_eq!(call.input, target.target_fields[ordinal].projected);
        assert_ne!(call.input, target.target_fields[ordinal].input);
        assert_eq!(
            fixture.writer.fragment().values()[&call.input].ty,
            target.target_fields[ordinal].ty
        );
    }
    let mut control =
        CompileCheckpoints::try_new(&FixtureControl, CompilePhase::LowerProgram).unwrap();
    let mut invalid = writer.clone();
    let NodeKind::TableWriter { target } = &mut invalid.kind else {
        unreachable!()
    };
    target.partial_aggregates[0].input = target.target_fields[0].input;
    let recipe =
        validate_fragment_connectors(Arc::clone(&fixture.writer), &connectors(), &FixtureControl)
            .unwrap();
    assert_eq!(
        unsupported(
            admit_writer_family(
                &fixture.writer,
                &invalid,
                recipe.writes().get(&fixture.writer_node),
                NonZeroUsize::new(1).unwrap(),
                &mut control
            )
            .unwrap_err()
        ),
        "writer partial aggregate over a value outside its target input"
    );

    // Both compiler stages must diagnose the first used projection and
    // preserve the missing auxiliary tail even with a same-value prefix.
    use crate::writer_statistics::{admit_partial_calls, lower_partial_calls};
    use novarocks_local_program::SlotId;
    use novarocks_scalar_types::{ValueSchemaCreation, ValueTypeStorageLifetime};
    let NodeKind::TableWriter { target: original } = &writer.kind else {
        unreachable!()
    };
    let mut target = original.clone();
    let projection = [SlotId::new(90), SlotId::new(3)];
    let output = [101, 102, 103, 104, 105, 106].map(SlotId::new);
    let mut check = |target: &WriterTarget, expected_admission: &str, expected_lowering: &str| {
        assert!(
            matches!(admit_partial_calls(writer,target,&mut control),Err(FragmentCompileError::Invalid(reason)) if reason==expected_admission)
        );
        let mut request = |_: std::alloc::Layout| Ok::<_, ()>(());
        let mut opaque = |_: usize| Ok::<_, ()>(());
        let mut creation =
            ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut request, &mut opaque);
        assert!(
            matches!(lower_partial_calls(target,&projection,&output,&mut control,&mut creation),Err(crate::FragmentCreationError::Compile(FragmentCompileError::Invalid(reason))) if reason==expected_lowering)
        );
    };
    target.output_schema.fields[0].value = target.partial_aggregates[1].output;
    target.output_schema.fields[5].role = WriterRelationFieldRole::CommitFragment;
    target.target_fields[1].projected = target.target_fields[0].projected;
    let duplicate = "writer partial aggregate input has duplicate projected owners";
    check(&target, duplicate, duplicate);
    target.target_fields[1].projected = original.target_fields[1].projected;
    check(
        &target,
        "writer partial aggregate output is not an auxiliary writer relation field",
        "writer partial aggregate output has no multiplex channel",
    );
    control.finish().unwrap();
}
