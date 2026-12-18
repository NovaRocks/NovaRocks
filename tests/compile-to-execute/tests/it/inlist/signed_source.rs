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

//! Signed IN source/ordered lifecycle probes. UNRUN until serialized root tests.
//! Formal host MEM grants and the Utf8 Variant environment remain separate gates.
use arrow::datatypes::{DataType, Field};
use novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue;
use novarocks_expression::StaticExprKind;
use novarocks_scalar_types::{CompileControlError, CompilePhase, ControlShape, PureCompileControl};
use novarocks_sql_testkit::signed_inlist_source_in;
use novarocks_sql_testkit::sql_source_with_single_field_and_core_residuals_in;
use novarocks_test_compile_to_execute::programs::compiled_signed_inlist_root;

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, n: u32) -> Result<(), CompileControlError> {
        assert!(n <= 256);
        Ok(())
    }
}
#[test]
fn inlist_signed_actual_source_definitions_ordered_uses_guards_and_exact_recipe() {
    let (program, site) = compiled_signed_inlist_root(
        &signed_inlist_source_in(
            crate::fixtures::product_functions(),
            "SELECT k IN (k,-k,k) FROM t0",
            DataType::Int64,
        ),
        &installed_builtin_owner_catalogue(),
    );
    let unit = program.unit(site.unit).unwrap();
    let flow = unit.control_flow();
    let occurrence = &flow.uses()[&unit.root(site.root).unwrap().use_id];
    assert_eq!(occurrence.control, ControlShape::CandidateGroup);
    assert_eq!(occurrence.arguments.len(), 4);
    assert_ne!(occurrence.arguments[0], occurrence.arguments[1]);
    assert_ne!(occurrence.arguments[1], occurrence.arguments[3]);
    let definition = unit.definitions().node(occurrence.definition).unwrap();
    let StaticExprKind::BoundCall { args, .. } = definition.kind() else {
        panic!("actual original IN definition");
    };
    // SQL's original lowering owns each definition. Repeated lexical `k`
    // does not authorize this test to invent CSE or an aliasing receipt.
    let (child, values) = args.split_first().unwrap();
    assert_eq!(flow.uses()[&occurrence.arguments[0]].definition, *child);
    assert_eq!(values.len(), 3);
    for (ordinal, candidate) in values.iter().enumerate() {
        assert_eq!(
            flow.uses()[&occurrence.arguments[ordinal + 1]].definition,
            *candidate
        );
    }
    for ordinal in 1..4 {
        let child = &flow.uses()[&occurrence.arguments[ordinal]];
        assert_eq!(
            child.context.demand,
            novarocks_scalar_types::EvaluationDemand::Value
        );
        assert_eq!(
            flow.regions()[&child.context.region].guard.unwrap().kind,
            novarocks_scalar_types::GuardKind::CandidateAfterSource {
                ordinal: (ordinal - 1) as u32
            }
        );
    }
    let novarocks_functions::PreparedPureKernel::Membership(prepared) =
        unit.calls()[&occurrence.context.use_id].prepared()
    else {
        panic!("selected membership owner")
    };
    assert_eq!(
        prepared.comparison().source_type().data_type(),
        &DataType::Int64
    );
    assert_eq!(prepared.call().logical_argument_count(), 2);
    let novarocks_functions::FunctionResultType::Scalar(result) =
        &prepared.call().selected().result_type
    else {
        panic!("selected membership is scalar");
    };
    assert_eq!(result.data_type(), &DataType::Boolean);
    assert!(result.nullable());
}

#[test]
fn inlist_signed_actual_original_control_codec_roundtrip_and_invalid_ordered_use() {
    for sql in [
        "SELECT k IN (1,5,NULL) FROM t0",
        "SELECT k NOT IN (1,5,NULL) FROM t0",
    ] {
        let source = sql_source_with_single_field_and_core_residuals_in(
            crate::fixtures::product_functions(),
            sql,
            Field::new("k", DataType::Int64, true),
        );
        let mut seen = 0;
        for fragment in source.plan().fragments().values() {
            for node in fragment.nodes().values() {
                let Some(unit) = fragment.unit(node.id) else {
                    continue;
                };
                let mut encoded =
                    novarocks_plan_codec::physical_control_v2::encode_expression_control(
                        unit.control_flow(),
                        &Control,
                    )
                    .unwrap();
                let decoded = novarocks_plan_codec::physical_control_v2::decode_expression_control(
                    unit.definitions(),
                    &encoded,
                    &Control,
                )
                .unwrap();
                assert_eq!(&decoded, unit.control_flow());
                assert_eq!(decoded.root_use_ids(), unit.control_flow().root_use_ids());
                // Root declarations are unit-owned; control wire retains uses.
                for (root, use_id) in unit.roots().iter().zip(unit.root_use_ids()) {
                    assert_eq!(decoded.uses()[use_id].definition, root.definition);
                    assert_eq!(decoded.uses()[use_id].context.demand, root.demand);
                }
                let before = seen;
                for (&id, invocation) in unit.control_flow().uses() {
                    if invocation.control == ControlShape::CandidateGroup {
                        let emitted = encoded
                            .uses
                            .iter_mut()
                            .find(|entry| entry.id == id.get())
                            .unwrap();
                        assert_eq!(emitted.argument_use_ids.len(), 4);
                        emitted.argument_use_ids.truncate(1);
                        seen += 1;
                    }
                }
                if seen != before {
                    assert!(
                        novarocks_plan_codec::physical_control_v2::decode_expression_control(
                            unit.definitions(),
                            &encoded,
                            &Control
                        )
                        .is_err()
                    );
                }
            }
        }
        assert_eq!(seen, 1);
    }
}
