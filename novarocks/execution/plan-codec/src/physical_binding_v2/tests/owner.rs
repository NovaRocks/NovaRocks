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

use super::super::*;
use crate::physical_binding_v2::testkit::{
    CAUSES,
    owner::{Control, SOURCE as B, limits, scalar, values},
    type_limits,
};
use crate::physical_type_v2::{decode_type_table, encode_type_table_sources};
use novarocks_scalar_types::{FunctionArgumentType, FunctionId, FunctionKind, FunctionOverloadId};
use std::alloc::Layout;

#[test]
fn known_header_index_and_clone_requests_win_before_pending_control() {
    let c = Control::default();
    let v = values();
    let sources = encode_type_table_sources(&v, &[], type_limits(), &c).unwrap();
    let types = decode_type_table(sources.as_wire(), type_limits(), &c).unwrap();
    let f = scalar(
        FunctionKind::Scalar,
        vec![FunctionArgumentType::Value(v[2].1.clone())],
        v[0].1.clone(),
    );
    let ids = [ArgumentTypeIds::Value(u32::MAX)];
    let inputs = [FunctionBindingInput {
        id: u32::MAX,
        source: BindingSource::Scalar(&f),
        arguments: &ids,
        result: ResultTypeIds::Scalar(0),
    }];
    let raw = encode_function_bindings(&sources, &inputs, B, limits(), &c)
        .unwrap()
        .into_wire();
    let original: &dyn PureCompileControl = &c;
    let headers = prepare_function_binding_headers(&raw, &types, B, limits(), original).unwrap();
    for pending in [0, 254, 255] {
        for cause in CAUSES {
            for stage in 0..3 {
                c.arm(Some((1, cause.clone())));
                let mut work =
                    CompileCheckpoints::try_new(original, CompilePhase::Validate).unwrap();
                for _ in 0..pending {
                    work.step().unwrap();
                }
                let mut l = limits();
                l.max_allocation_requests = 0;
                let out = match stage {
                    0 => encode_function_bindings_in(
                        &sources,
                        &inputs,
                        B,
                        l,
                        &mut |_| Ok(()),
                        &mut work,
                    )
                    .map(|_| ()),
                    1 => prepare_function_binding_headers_in(
                        &raw,
                        &types,
                        B,
                        l,
                        &mut |_| Ok(()),
                        &mut work,
                    )
                    .map(|_| ()),
                    _ => prepare_function_bindings_materialization_in(
                        &headers,
                        B * 2,
                        l,
                        &mut |_| Ok(()),
                        &mut work,
                    )
                    .map(|_| ()),
                };
                assert!(matches!(
                    out,
                    Err(BindingCodecError::Control(
                        CompileControlError::ResourceExhausted
                    ))
                ));
                assert_eq!(c.trace(), [(CompilePhase::Validate, 0)]);
            }
        }
    }
    // Actual decoded namespace lookup captures the Dictionary loan before its
    // completed callback. Pending work is a private caller-meter seam, not a
    // claim about arbitrary std BTree lookup internal cooperation.
    for pending in [0, 254, 255] {
        for cause in CAUSES {
            c.arm(Some((2, cause)));
            let mut work = CompileCheckpoints::try_new(original, CompilePhase::Validate).unwrap();
            let mut model = MaterializationModel::for_composition(1, 4, B * 2, 0);
            model.facts.type_reference_count = 1;
            let mut observed_parent = false;
            let mut parent = |facts: &BindingProjectionFacts| {
                if facts.type_reference_count == 1 {
                    observed_parent = true;
                    assert_eq!(facts.allocation_requests_upper_bound, 0);
                    assert_eq!(facts.request_bytes_upper_bound, 0);
                    return Err(CompileControlError::ResourceExhausted);
                }
                Ok(())
            };
            let result = materialize::value_captured(
                &types,
                u32::MAX,
                &mut |source, work| {
                    assert!(std::ptr::eq(source, types.value_type(u32::MAX).unwrap()));
                    assert_eq!(
                        c.trace(),
                        [(CompilePhase::Validate, 0), (CompilePhase::Validate, 0)]
                    );
                    for _ in 0..pending {
                        work.step()?;
                    }
                    model.count_owned_type_clone_in(source, limits(), &mut parent, work)
                },
                &mut work,
            );
            assert!(matches!(
                result,
                Err(BindingCodecError::Control(
                    CompileControlError::ResourceExhausted
                ))
            ));
            assert!(observed_parent);
            assert_eq!(
                c.trace(),
                [(CompilePhase::Validate, 0), (CompilePhase::Validate, 0)]
            );
        }
    }
    c.arm(None);
    // Root Vec/Box, argument Vec/Box/holder, and two identity Box/Arc
    // pairs are known before lookup. The normalized type clone allocates zero.
    let base_bytes = 2 * Layout::array::<(u32, MaterializedFunctionBinding)>(1)
        .unwrap()
        .size()
        + 2 * Layout::array::<FunctionArgumentType>(1).unwrap().size()
        + f.function_id.as_str().len()
        + f.overload.as_str().len();
    let expected_bytes = base_bytes
        + novarocks_scalar_types::FunctionArgumentTypes::storage_allocation_layout()
            .unwrap()
            .size()
        + FunctionId::storage_allocation_layout().unwrap().size()
        + FunctionOverloadId::storage_allocation_layout()
            .unwrap()
            .size();
    let mut capture_at = None;
    let mut work = CompileCheckpoints::try_new(original, CompilePhase::Validate).unwrap();
    let mut observe = |facts: &BindingProjectionFacts| {
        if facts.allocation_requests_upper_bound == 9 {
            assert_eq!(facts.request_bytes_upper_bound, expected_bytes);
            capture_at.get_or_insert(c.trace().len());
        }
        Ok(())
    };
    prepare_function_bindings_materialization_in(
        &headers,
        B * 2,
        limits(),
        &mut observe,
        &mut work,
    )
    .unwrap();
    work.finish().unwrap();
    let baseline = c.trace();
    let capture_at = capture_at.expect("actual guarded backing request capture");
    assert!(capture_at < baseline.len());
    for stop in
        std::iter::once(None).chain(CAUSES.into_iter().map(|cause| Some((capture_at, cause))))
    {
        c.arm(stop);
        let mut work = CompileCheckpoints::try_new(original, CompilePhase::Validate).unwrap();
        let mut rejected = None;
        let mut parent = |facts: &BindingProjectionFacts| {
            // Refuse the first actual backing/holder prefix, before further
            // work or an ordinary footer can publish a later cause.
            if facts.allocation_requests_upper_bound > 8 {
                assert_eq!(facts.allocation_requests_upper_bound, 9);
                assert_eq!(facts.request_bytes_upper_bound, expected_bytes);
                rejected = Some(c.trace().len());
                Err(CompileControlError::ResourceExhausted)
            } else {
                Ok(())
            }
        };
        let result = prepare_function_bindings_materialization_in(
            &headers,
            B * 2,
            limits(),
            &mut parent,
            &mut work,
        );
        assert!(matches!(
            result,
            Err(BindingCodecError::Control(
                CompileControlError::ResourceExhausted
            ))
        ));
        assert_eq!(rejected, Some(capture_at));
        assert_eq!(c.trace(), baseline[..capture_at]);
    }
    c.arm(None);
    // Independent index request: one usize per actual definition, not MAX ID.
    let c = Control::default();
    let original: &dyn PureCompileControl = &c;
    c.arm(None);
    let mut work = CompileCheckpoints::try_new(original, CompilePhase::Validate).unwrap();
    let headers =
        prepare_function_binding_headers_in(&raw, &types, B, limits(), &mut |_| Ok(()), &mut work)
            .unwrap();
    assert_eq!(headers.facts().allocation_requests_upper_bound, 1);
    assert_eq!(
        headers.facts().request_bytes_upper_bound,
        Layout::array::<usize>(1).unwrap().size()
    );
    let token = prepare_function_bindings_materialization_in(
        &headers,
        B * 2,
        limits(),
        &mut |_| Ok(()),
        &mut work,
    )
    .unwrap();
    // Output Vec+Box (2), argument Vec+Box+holder (3), and two ID
    // Box+Arc pairs (4). The normalized FVT clone has no new allocation.
    assert_eq!(token.facts().allocation_requests_upper_bound, 2 + 3 + 4);
    assert_eq!(token.facts().request_bytes_upper_bound, expected_bytes);
}
