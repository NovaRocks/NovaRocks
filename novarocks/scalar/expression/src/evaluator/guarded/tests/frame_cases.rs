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

use crate::evaluator::CompiledExpressionInstance;
use crate::test_catalogue::{Collection, Text, Value, installed};
use crate::{
    EvaluationInput,
    testkit::{
        PassThroughCallHost,
        frame_fixtures::{
            Control, FrameFixture,
            guarded::{Shape, batch, decimal_batch, program},
        },
    },
};
use arrow::array::{Array, Decimal128Array, Int64Array};
use novarocks_functions::{ScalarInvocationActivation, ScalarInvocationScope, Selection};

fn instance(program: &FrameFixture) -> CompiledExpressionInstance {
    CompiledExpressionInstance::try_new(program.unit.clone(), program.root, &Control).unwrap()
}

#[test]
fn dictionary_reuse_proof_tracks_all_changing_arguments_and_original_guards() {
    use crate::evaluator::{ObservedControl, Work, dictionary_reuse};
    use crate::testkit::{
        constant_policy,
        expression_text::{TextColumn, TextContext, type_with_bigint},
    };
    use arrow::datatypes::DataType;
    use novarocks_expression_types::{RootOrdinal, ValueId};
    use novarocks_scalar_types::{
        CompileCheckpoints, CompilePhase, DecimalOverflowPolicy, FunctionValueType,
        SemanticParameters,
    };

    let definitions = [
        ("city", DataType::Utf8View),
        ("label", DataType::Utf8View),
        ("flag", DataType::Boolean),
    ];
    let columns = definitions
        .into_iter()
        .enumerate()
        .map(|(ordinal, (name, carrier))| TextColumn {
            name: name.into(),
            value: ValueId::new(ordinal as u32),
            value_type: FunctionValueType::new(carrier, true),
        })
        .collect::<Vec<_>>();
    let functions = installed(&[&Text, &Collection, &Value]);
    let parameters = SemanticParameters::default();
    let context = TextContext {
        functions: &functions,
        constant_policy: constant_policy(),
        decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
        parameters: &parameters,
    };
    for (sql, root_has_proof, eligible_calls) in [
        ("reverse(upper(city))", true, 2),
        ("cardinality(split(city, ','))", true, 2),
        ("cardinality(split(city, ',', max_parts))", true, 2),
        // Non-identity casts remain outside the dictionary proof.
        ("cardinality(split(city, ',', 2))", false, 0),
        ("cardinality(split(city, ',', BIGINT '2'))", false, 0),
        ("cardinality(split(city,label))", false, 0),
        ("concat(city, label)", false, 0),
        ("concat_ws(city,city,city)", true, 1),
        ("concat(city,city)", true, 1),
        ("url_encode(city)", true, 1),
        (
            "CASE WHEN flag THEN upper(city) ELSE reverse(city) END",
            false,
            2,
        ),
        (r#"TRY("normalize"(city, 'invalid form'))"#, false, 1),
    ] {
        let text = type_with_bigint(sql, ("max_parts", 2), &columns, &context, &Control).unwrap();
        let mut compile =
            CompileCheckpoints::try_new(&Control, CompilePhase::LowerProgram).unwrap();
        let program = crate::compile_expr_set_pure(
            text.unit(),
            text.environment(),
            crate::ScopeLayouts {
                ports: text.layout().map_or(&[], std::slice::from_ref),
                all_ports: None,
            },
            context.constant_policy,
            context.functions,
            &mut compile,
        )
        .unwrap();
        compile.finish().unwrap();
        let root = program.root(RootOrdinal::new(0)).unwrap();
        let evaluation = ObservedControl {
            original: &Control,
            refused: false.into(),
            operation_aborted: false.into(),
        };
        let mut work: Work<'_, '_> = Work {
            control: &evaluation,
            pending: 0,
            scalar_host: None,
        };
        let eligible =
            dictionary_reuse::classify(&program, root.use_id, root.scope, &mut work).unwrap();
        assert_eq!(eligible.contains_key(&root.use_id), root_has_proof, "{sql}");
        assert_eq!(
            eligible
                .keys()
                .filter(|id| program.calls().contains_key(id))
                .count(),
            eligible_calls,
            "{sql}"
        );
        let city = columns[0].value;
        let city_ordinal = program
            .scope(root.scope)
            .unwrap()
            .columns()
            .iter()
            .find(|column| column.value == city)
            .unwrap()
            .ordinal as usize;
        assert!(
            eligible
                .values()
                .all(|proof| proof.input_ordinal == city_ordinal)
        );
    }
}

#[test]
fn guarded_constant_rng_stays_uninstantiated_until_coalesce_really_needs_it() {
    let program = program(crate::test_catalogue::guarded(), Shape::Random);
    let mut evaluator = instance(&program);
    let true_only = batch(&program, vec![Some(true); 3], vec![Some(1); 3]);
    let output = evaluator
        .evaluate(
            EvaluationInput::Batch {
                batch: &true_only,
                source: None,
            },
            ScalarInvocationScope::new(Selection::all(3), Selection::all(3)),
            ScalarInvocationActivation::Activated,
            &Control,
            &mut PassThroughCallHost,
        )
        .unwrap();
    let values = output
        .values()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert!(values.iter().all(|value| value == Some(0)));
    assert_eq!(evaluator.instances.len(), 1);
    let false_only = batch(&program, vec![Some(false); 2], vec![None; 2]);
    let output = evaluator
        .evaluate(
            EvaluationInput::Batch {
                batch: &false_only,
                source: None,
            },
            ScalarInvocationScope::new(Selection::all(2), Selection::all(2)),
            ScalarInvocationActivation::Activated,
            &Control,
            &mut PassThroughCallHost,
        )
        .unwrap();
    let values = output
        .values()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(values.iter().collect::<Vec<_>>(), vec![Some(0); 2]);
    assert_eq!(evaluator.instances.len(), 2);
}

#[test]
fn empty_guarded_selection_creates_no_kernel_instance_and_does_not_advance_rng() {
    let program = program(crate::test_catalogue::guarded(), Shape::Random);
    let mut evaluator = instance(&program);
    let input = batch(&program, vec![Some(false); 3], vec![None; 3]);
    let rows = [];
    let output = evaluator
        .evaluate(
            EvaluationInput::Batch {
                batch: &input,
                source: None,
            },
            {
                let rows = Selection::try_sparse(3, &rows).unwrap();
                ScalarInvocationScope::new(rows, rows)
            },
            ScalarInvocationActivation::Activated,
            &Control,
            &mut PassThroughCallHost,
        )
        .unwrap();
    assert!(output.values().is_empty());
    assert!(output.errors().is_empty());
    assert!(evaluator.instances.is_empty());
    let one = batch(&program, vec![None], vec![None]);
    let output = evaluator
        .evaluate(
            EvaluationInput::Batch {
                batch: &one,
                source: None,
            },
            ScalarInvocationScope::new(Selection::all(1), Selection::all(1)),
            ScalarInvocationActivation::Activated,
            &Control,
            &mut PassThroughCallHost,
        )
        .unwrap();
    assert_eq!(
        output
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        0
    );
    assert_eq!(evaluator.instances.len(), 1);
}

#[test]
fn only_false_or_null_if_rows_never_instantiate_guarded_round_even_with_valid_overflow_values() {
    let program = program(crate::test_catalogue::guarded(), Shape::Decimal);
    let mut evaluator = instance(&program);
    let input = decimal_batch(
        &program,
        vec![Some(false), None],
        vec![Some(10_i128.pow(38) - 1); 2],
        vec![Some(17); 2],
    );
    let output = evaluator
        .evaluate(
            EvaluationInput::Batch {
                batch: &input,
                source: None,
            },
            ScalarInvocationScope::new(Selection::all(2), Selection::all(2)),
            ScalarInvocationActivation::Activated,
            &Control,
            &mut PassThroughCallHost,
        )
        .unwrap();
    assert!(output.errors().is_empty());
    assert!(evaluator.instances.is_empty());
    assert_eq!(
        output
            .values()
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(17), Some(17)]
    );
}

#[test]
fn child_masks_preserve_parent_coordinates_when_only_a_prefix_survives() {
    use crate::evaluator::{ObservedControl, Positions, Work};
    use std::sync::atomic::AtomicBool;
    let control = ObservedControl {
        original: &Control,
        refused: AtomicBool::new(false),
        operation_aborted: AtomicBool::new(false),
    };
    let mut work: Work<'_, '_> = Work {
        control: &control,
        pending: 0,
        scalar_host: None,
    };
    let rows = [1, 3, 5];
    let parent = Positions::Sparse(rows.to_vec());
    for keep in [vec![0, 1, 2], vec![0, 1], vec![0, 2], vec![2], vec![]] {
        let mut child = Positions::default();
        for &ordinal in &keep {
            child.keep(ordinal, &mut work).unwrap();
        }
        child.finish_subset(rows.len(), &mut work).unwrap();
        let relative = child.selection(rows.len(), || work.step()).unwrap();
        assert_eq!(relative.batch_rows(), rows.len());
        assert!(relative.iter().eq(keep.iter().copied()));
        let original = parent.select(&child, &mut work).unwrap();
        assert!(original.iter().eq(keep.iter().map(|&p| rows[p])));
    }
}
