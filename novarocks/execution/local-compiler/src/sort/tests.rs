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

//! Inject missing root IDs directly at the sort component and sample its own callback trace.

use crate::fixtures::rng_subset as functions;
use crate::sort::lower_sort;
use crate::testkit::fragment::*;
use crate::testkit::ordering::{is_control, sort_package as package};
use crate::testkit::values::{compile_options, connectors};
use crate::{FragmentCompileError, compile_fragment};

use novarocks_local_program::{ProgramNodeId, ProgramNodeKind};
use novarocks_physical_plan::{FragmentPackage, NodeId, SortMode};
use novarocks_scalar_types::{CompileControlError, PureCompileControl};
use std::collections::BTreeMap;
use std::sync::Arc;

fn compile(
    package: Arc<FragmentPackage>,
    control: &dyn PureCompileControl,
) -> Result<novarocks_local_program::LocalProgram, FragmentCompileError> {
    compile_fragment(
        connectors(package),
        &functions(),
        compile_options(),
        control,
    )
}
fn component(
    package: &FragmentPackage,
    control: &dyn PureCompileControl,
    missing: bool,
) -> Result<(ProgramNodeKind, novarocks_local_program::StaticLayout), FragmentCompileError> {
    let good = compile(Arc::new(package.clone()), &Control::good()).unwrap();
    let layout = good.graph().nodes()[0].output_layout();
    let physical = &package.fragment().nodes()[&NodeId::new(0)];
    let novarocks_physical_plan::NodeKind::Sort { order_by, .. } = &physical.kind else {
        panic!("Sort")
    };
    let ProgramNodeKind::Sort {
        order_by: local, ..
    } = good.graph().nodes()[1].kind()
    else {
        panic!("compiled Sort")
    };
    let mut ids = order_by
        .iter()
        .zip(local)
        .map(|(source, local)| (source.expr, local.expr))
        .collect::<BTreeMap<_, _>>();
    if missing {
        ids.clear();
    }
    lower_sort(
        &package.fragment().nodes()[&NodeId::new(0)],
        ProgramNodeId::new(0),
        layout,
        &ids,
        control,
    )
}
#[test]
fn global_sort_component_success_and_missing_key_every_actual_control_prefix() {
    let package = package(&integer_pool(), 2, false, SortMode::Global, false);
    for missing in [false, true] {
        let baseline = Control::good();
        let result = component(&package, &baseline, missing);
        if missing {
            assert!(matches!(
                result,
                Err(FragmentCompileError::Invalid("missing sort key expression"))
            ));
        } else {
            result.unwrap();
        }
        let trace = baseline.trace();
        assert!(trace.last().unwrap().1 > 0);
        for at in 1..=trace.len() {
            for cause in [
                CompileControlError::Cancelled,
                CompileControlError::DeadlineExceeded,
                CompileControlError::ResourceExhausted,
            ] {
                let control = Control::refusing(at, cause.clone());
                let error = component(&package, &control, missing).unwrap_err();
                assert!(is_control(&error, cause));
                assert_eq!(control.trace(), trace[..at]);
            }
        }
    }
}
#[test]
fn global_sort_public_compilation_all_actual_first_causes_and_wide_key_quantum() {
    let package = package(&integer_pool(), 1, false, SortMode::Global, false);
    let baseline = Control::good();
    compile(package.clone(), &baseline).unwrap();
    let trace = baseline.trace();
    for at in 1..=trace.len() {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Control::refusing(at, cause.clone());
            let error = compile(package.clone(), &control).unwrap_err();
            assert!(is_control(&error, cause));
            assert_eq!(control.trace(), trace[..at]);
        }
    }
    let wide = self::package(&integer_pool(), 320, false, SortMode::Global, false);
    let baseline = Control::good();
    let (kind, _) = component(&wide, &baseline, false).unwrap();
    assert!(matches!(kind,ProgramNodeKind::Sort {order_by,..} if order_by.len()==320));
    let trace = baseline.trace();
    let positions: Vec<_> = trace
        .iter()
        .enumerate()
        .filter_map(|(i, (_, n))| (*n == 256).then_some(i + 1))
        .collect();
    assert!(!positions.is_empty());
    for at in positions.into_iter().chain([1, trace.len()]) {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let control = Control::refusing(at, cause.clone());
            assert!(is_control(
                &component(&wide, &control, false).unwrap_err(),
                cause
            ));
            assert_eq!(control.trace(), trace[..at]);
        }
    }
}
