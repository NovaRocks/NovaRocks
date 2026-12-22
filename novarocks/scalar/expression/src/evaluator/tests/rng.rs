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

use super::super::{CompiledExpressionInstance, EvaluationInput, ExprEvaluationFailure};
use crate::testkit::{
    PassThroughCallHost,
    rng_fixture::{RuntimeControl, source_unit},
};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use novarocks_expression_types::RootOrdinal;
use novarocks_functions::{
    KernelFailure, ScalarInvocationActivation, ScalarInvocationScope, Selection,
};

#[test]
fn oversized_actual_empty_port_domain_is_refused_before_controller_allocation() {
    let unit = source_unit();
    let root = RootOrdinal::new(0);
    let schema = unit.scopes()[0].schema().clone();
    assert!(schema.fields().is_empty());
    let input = RecordBatch::try_new_with_options(
        schema,
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(usize::MAX)),
    )
    .unwrap();
    let mut evaluator = CompiledExpressionInstance::try_new(unit, root, &RuntimeControl).unwrap();
    assert!(matches!(
        evaluator.evaluate(
            EvaluationInput::Batch {
                batch: &input,
                source: None
            },
            ScalarInvocationScope::new(Selection::all(usize::MAX), Selection::all(usize::MAX)),
            ScalarInvocationActivation::Activated,
            &RuntimeControl,
            &mut PassThroughCallHost
        ),
        Err(ExprEvaluationFailure::Kernel(
            KernelFailure::ResourceExhausted
        ))
    ));
    assert!(evaluator.instances.is_empty());
    assert!(matches!(
        evaluator.evaluate(
            EvaluationInput::Batch {
                batch: &input,
                source: None
            },
            ScalarInvocationScope::new(Selection::all(usize::MAX), Selection::all(usize::MAX)),
            ScalarInvocationActivation::Activated,
            &RuntimeControl,
            &mut PassThroughCallHost
        ),
        Err(ExprEvaluationFailure::Kernel(KernelFailure::InstanceFailed))
    ));
}

#[test]
fn original_rand_instance_visits_every_demanded_occurrence_of_a_repeated_mapped_value() {
    use super::super::{ObservedControl, Value, Work, evaluate_scalar, mapped, scalar_invocation};
    use crate::testkit::rng_fixture::{BoundMode, rng_unit};
    use arrow::{array::Int64Array, datatypes::DataType};
    use novarocks_functions::PreparedPureKernel;
    use std::collections::BTreeMap;
    use std::sync::{Arc, atomic::AtomicBool};

    let unit = rng_unit(
        crate::test_catalogue::random(),
        BoundMode::Input,
        false,
        false,
    );
    let use_id = unit.root(RootOrdinal::new(0)).unwrap().use_id;
    let PreparedPureKernel::Scalar(prepared) = unit.calls()[&use_id].prepared() else {
        panic!("expected the actual installed RAND owner");
    };
    assert!(
        prepared
            .contract()
            .effects()
            .observable_effects
            .rng_sampling
    );
    assert_eq!(
        prepared.contract().effects().instance_state,
        novarocks_scalar_types::FunctionInstanceState::ScalarInstance
    );
    let mut repeated = mapped::MappedValues::new(&DataType::Int64, 1, 3, None).unwrap();
    let bound = repeated
        .push_source(Arc::new(Int64Array::from(vec![1])))
        .unwrap();
    for _ in 0..3 {
        repeated.push(Some((bound, 0))).unwrap();
    }
    let children = [Value::Mapped(repeated)];
    let mut host = PassThroughCallHost;
    let observed = ObservedControl {
        original: &RuntimeControl,
        refused: AtomicBool::new(false),
        operation_aborted: AtomicBool::new(false),
    };
    let mut work = Work {
        control: &observed,
        pending: 0,
        scalar_host: Some(&mut host),
    };
    let mut instances = BTreeMap::new();
    let selection = Selection::try_sparse(6, &[0, 2, 5]).unwrap();
    let (result, seen) = scalar_invocation::observe_calls(|| {
        evaluate_scalar(
            use_id,
            scalar_invocation::PreparedCall::Kernel(prepared),
            &children,
            selection,
            ScalarInvocationActivation::Activated,
            None,
            &mut instances,
            None,
            &mut work,
        )
        .unwrap()
    });
    let Some(scalar_invocation::LeafCallObservation::Admission(
        crate::ScalarCallPhase::Body,
        facts,
    )) = seen.first()
    else {
        panic!("expected RAND output admission before reading the selected rows")
    };
    assert_eq!(facts.requests(), 8 + selection.len());
    assert!(facts.bytes() >= 3 * size_of::<i64>());
    assert_eq!(
        &seen[1..],
        [scalar_invocation::LeafCallObservation::Rows {
            explicit_actual_domain: false,
            actual: vec![0, 2, 5],
            demand: vec![0, 2, 5],
        }]
    );
    assert!(result.errors().is_empty());
    assert_eq!(
        result
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [Some(0), Some(0), Some(0)]
    );
    assert_eq!(instances.len(), 1);
}

#[test]
fn two_compiled_roots_share_structure_and_keep_separate_actual_demand() {
    use super::super::EvaluationBatch;
    use crate::testkit::rng_fixture::{BoundMode, rng_unit};
    use arrow::array::{BooleanArray, Int64Array};
    use std::sync::Arc;

    let unit = rng_unit(
        crate::test_catalogue::random(),
        BoundMode::Input,
        true,
        false,
    );
    let input = RecordBatch::try_new(
        unit.scopes()[0].schema().clone(),
        vec![
            Arc::new(Int64Array::from(vec![999; 3])),
            Arc::new(Int64Array::from(vec![Some(1), Some(0), None])),
            Arc::new(BooleanArray::from(vec![true; 3])),
        ],
    )
    .unwrap();
    let batch = EvaluationBatch::new(EvaluationInput::Batch {
        batch: &input,
        source: None,
    });
    for (root, rows, errors) in [(0, &[0, 2][..], 0), (1, &[1][..], 1)] {
        let mut instance = CompiledExpressionInstance::try_new(
            unit.clone(),
            RootOrdinal::new(root),
            &RuntimeControl,
        )
        .unwrap();
        let selection = Selection::try_sparse(3, rows).unwrap();
        let result = instance
            .evaluate_on_batch(
                &batch,
                ScalarInvocationScope::new(selection, selection),
                ScalarInvocationActivation::Activated,
                &RuntimeControl,
                &mut PassThroughCallHost,
            )
            .unwrap();
        assert_eq!(result.errors().len(), errors);
        assert_eq!(result.values().len(), rows.len());
        assert_eq!(batch.structure_inspections(), 1);
    }
}
