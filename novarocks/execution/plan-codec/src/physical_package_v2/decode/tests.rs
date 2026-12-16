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

use super::*;
use crate::physical_package_v2::definition_sources::tests::{
    change_stream_packages, cv_package, repeated_change_stream_packages, rich_package,
    values_package, values_package_with_pool, writer_constant_package, writer_finish_package,
};
use crate::physical_package_v2::encode::{PackageEncodeError, encode_fragment_package};
use crate::physical_package_v2::provider_sources::tests::checked_read;
use crate::physical_package_v2::test_support::decode_limits;
use crate::physical_type_v2::PackageTypeMaterializationScope;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use prost::Message;
use std::sync::Mutex;

#[derive(Default)]
struct Control {
    stop: Option<(usize, CompileControlError)>,
    trace: Mutex<Vec<(CompilePhase, u32)>>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        let mut trace = self.trace.lock().unwrap();
        let at = trace.len();
        trace.push((phase, units));
        match self.stop.clone() {
            Some((stop, cause)) if stop == at => Err(cause),
            _ => Ok(()),
        }
    }
}

fn model() -> FragmentDecodeResourceModel {
    FragmentDecodeResourceModel::try_new(&Control::default()).unwrap()
}
fn encode(package: &p::FragmentPackage) -> Result<Vec<u8>, PackageEncodeError> {
    Ok(encode_fragment_package(package, &Control::default())?.encode_to_vec())
}

#[test]
fn json_constants_validate_only_reachable_nominal_cells() {
    use arrow::array::{Array, LargeBinaryArray, StructArray};
    use arrow::datatypes::{DataType, Field};
    use novarocks_scalar_types::{
        FunctionValueType, ValueField, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef,
        ValueTypeStorageLifetime,
    };
    use std::sync::Arc;

    let field = Arc::new(Field::new("doc", DataType::LargeBinary, true));
    let plain = Arc::new(Field::new("bytes", DataType::LargeBinary, true));
    // The second JSON item has a valid root extent but an invalid boolean
    // value. Ordinary binary contents have no JSON meaning.
    let source = Arc::new(LargeBinaryArray::from(vec![
        b"\x02\x20".as_slice(),
        b"\x02\x42\x02".as_slice(),
    ]));
    let binary = Arc::new(LargeBinaryArray::from(vec![b"text".as_slice(); 2]));
    let pure = ValueTypeStorageLifetime::pure();
    let json = ValueTypeRef::try_new(
        ValueKind::Nominal(ValueLogicalType::Json),
        true,
        pure.clone(),
    )
    .unwrap();
    let binary_type = ValueTypeRef::try_new(ValueKind::Binary, true, pure.clone()).unwrap();
    let structure = ValueTypeRef::try_new(
        ValueKind::Struct(
            vec![
                ValueField::new("doc", json, pure.clone()),
                ValueField::new("bytes", binary_type, pure.clone()),
            ]
            .into(),
        ),
        true,
        pure.clone(),
    )
    .unwrap();
    let control = Control::default();
    for valid in [false, true] {
        let array = StructArray::new(
            vec![field.clone(), plain.clone()].into(),
            vec![source.clone(), binary.clone()],
            Some(vec![true, valid].into()),
        );
        let layout = ValueLayout::try_new(array.data_type(), pure.clone()).unwrap();
        let ty = FunctionValueType::try_from_value(structure.clone(), layout).unwrap();
        let root = Arc::new(Field::new("c", array.data_type().clone(), true));
        let pool = p::ConstantPool::try_new(
            root,
            ty,
            array.to_data(),
            crate::physical_package_v2::CONSTANT_POLICY_FIXTURE,
            CompilePhase::Decode,
            &control,
        )
        .unwrap();
        let mut pools = p::ConstantPools::empty();
        pools.insert(p::ConstantPoolId::new(1), pool).unwrap();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
        let result = super::validate_nominal_binary_constants_in(&pools, &mut work);
        if valid {
            assert!(matches!(
                result,
                Err(super::PhysicalConstantCodecError::JsonValue(
                    novarocks_functions::json_value::JsonValueError::Scalar
                ))
            ));
        } else {
            result.unwrap();
        }
    }
}

#[test]
fn package_wire_validates_reachable_json_in_nullable_row_array_map() {
    use arrow::array::{Array, LargeBinaryArray, ListArray, MapArray, StringArray, StructArray};
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::{DataType, Field};
    use novarocks_functions::json_value::JsonValueError;
    use novarocks_scalar_types::{
        FunctionValueType, ValueField, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef,
        ValueTypeStorageLifetime,
    };
    use std::sync::Arc;

    let json_null = b"\x02\x20".as_slice();
    // The item has the full boolean extent, but value 2 is outside its domain.
    let damaged = b"\x02\x42\x02".as_slice();
    let source = |second| {
        let docs = Arc::new(LargeBinaryArray::from(vec![json_null, second, json_null]));
        let keys = Arc::new(StringArray::from(vec!["k"; docs.len()]));
        StructArray::new(
            vec![
                Arc::new(Field::new("key", DataType::Utf8, false)),
                Arc::new(Field::new("value", DataType::LargeBinary, true)),
            ]
            .into(),
            vec![keys, docs],
            None,
        )
    };
    let entries = source(damaged);
    let entries_field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
    let storage = ValueTypeStorageLifetime::pure();
    let value = |kind, nullable| ValueTypeRef::try_new(kind, nullable, storage.clone()).unwrap();
    let json = value(ValueKind::Nominal(ValueLogicalType::Json), true);
    let map = value(
        ValueKind::Map {
            key: value(ValueKind::String, false),
            value: json,
        },
        true,
    );
    let list = value(ValueKind::List(map), true);
    let row = value(
        ValueKind::Struct(Box::from([ValueField::new("docs", list, storage.clone())])),
        true,
    );

    let validity = |valid| Some(vec![true, valid, true].into());
    let model = model();
    let control = Control::default();
    for (row_valid, list_valid, map_valid) in [
        (false, true, true),
        (true, false, true),
        (true, true, false),
        (true, true, true),
    ] {
        let maps = MapArray::new(
            entries_field.clone(),
            OffsetBuffer::from_lengths([1, 1, 1]),
            entries.clone(),
            validity(map_valid),
            false,
        );
        let lists = ListArray::new(
            Arc::new(Field::new("item", maps.data_type().clone(), true)),
            OffsetBuffer::from_lengths([1, 1, 1]),
            Arc::new(maps),
            validity(list_valid),
        );
        let rows = StructArray::new(
            vec![Arc::new(Field::new(
                "docs",
                lists.data_type().clone(),
                true,
            ))]
            .into(),
            vec![Arc::new(lists)],
            validity(row_valid),
        );
        let layout = ValueLayout::try_new(rows.data_type(), storage.clone()).unwrap();
        let ty = FunctionValueType::try_from_value(row.clone(), layout).unwrap();
        let root = Arc::new(Field::new("cells", rows.data_type().clone(), true));
        let pool = p::ConstantPool::try_new(
            root,
            ty.clone(),
            rows.to_data(),
            crate::physical_package_v2::CONSTANT_POLICY_FIXTURE,
            CompilePhase::Validate,
            &control,
        )
        .unwrap();
        let package = values_package_with_pool(rows.len(), 1, pool);
        if row_valid && list_valid && map_valid {
            assert!(matches!(
                encode(&package),
                Err(PackageEncodeError::Constant(
                    PhysicalConstantCodecError::JsonValue(JsonValueError::Scalar)
                ))
            ));
            // Build valid IPC through the normal writer, then introduce the
            // contradictory boolean byte at the transport boundary.
            let valid = b"\x02\x42\x01".as_slice();
            let maps = MapArray::new(
                entries_field.clone(),
                OffsetBuffer::from_lengths([1, 1, 1]),
                source(valid),
                validity(true),
                false,
            );
            let lists = ListArray::new(
                Arc::new(Field::new("item", maps.data_type().clone(), true)),
                OffsetBuffer::from_lengths([1, 1, 1]),
                Arc::new(maps),
                validity(true),
            );
            let rows = StructArray::new(
                vec![Arc::new(Field::new(
                    "docs",
                    lists.data_type().clone(),
                    true,
                ))]
                .into(),
                vec![Arc::new(lists)],
                validity(true),
            );
            let root = Arc::new(Field::new("cells", rows.data_type().clone(), true));
            let pool = p::ConstantPool::try_new(
                root,
                ty.clone(),
                rows.to_data(),
                crate::physical_package_v2::CONSTANT_POLICY_FIXTURE,
                CompilePhase::Validate,
                &control,
            )
            .unwrap();
            let mut bytes = encode(&values_package_with_pool(rows.len(), 1, pool)).unwrap();
            let needle = [json_null, valid, json_null].concat();
            let at = bytes
                .windows(needle.len())
                .position(|slice| slice == needle)
                .unwrap();
            bytes[at + json_null.len() + 2] = 2;
            assert!(matches!(
                decode_fragment_package(&bytes, &model, &decode_limits(), &control),
                Err(PackageDecodeError::Constant(
                    PhysicalConstantCodecError::JsonValue(JsonValueError::Scalar)
                ))
            ));
        } else {
            let bytes = encode(&package).unwrap();
            let decoded =
                decode_fragment_package(&bytes, &model, &decode_limits(), &control).unwrap();
            let pool = &decoded.constants().entries()[&p::ConstantPoolId::new(0)];
            assert_eq!(pool.value_type(), &ty);
            let rows = pool.array().as_any().downcast_ref::<StructArray>().unwrap();
            let lists = rows.column(0).as_any().downcast_ref::<ListArray>().unwrap();
            let maps = lists.values().as_any().downcast_ref::<MapArray>().unwrap();
            let docs = maps
                .values()
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap();
            assert_eq!(
                (rows.is_valid(1), lists.is_valid(1), maps.is_valid(1)),
                (row_valid, list_valid, map_valid)
            );
            assert_eq!(
                [docs.value(0), docs.value(1), docs.value(2)],
                [json_null, damaged, json_null]
            );
        }
    }
}

fn fixtures() -> Vec<(&'static str, p::FragmentPackage)> {
    let mut fixtures = vec![
        ("rich", rich_package()),
        ("cv", cv_package()),
        ("writer", writer_constant_package()),
        ("finish", writer_finish_package()),
        ("data-read", checked_read(false)),
        ("metadata-read", checked_read(true)),
    ];
    for package in change_stream_packages() {
        let name = match package.fragment().id().get() {
            1 => "change-stream-writer",
            2 => "logical-change-finish",
            3 => "independent-router-summary",
            _ => panic!("the fixture must have exactly its three declared fragments"),
        };
        fixtures.push((name, package));
    }
    for package in repeated_change_stream_packages() {
        let name = match package.fragment().id().get() {
            1 => "repeated-change-stream-writer",
            2 => "repeated-logical-change-finish",
            3 => "repeated-independent-router-summary",
            _ => unreachable!(),
        };
        fixtures.push((name, package));
    }
    fixtures
}

// Lossless and canonical: sender bytes decode through the generated preflight
// and the original constructors into a checked package whose own encoding is
// byte-identical. No component is defaulted, re-derived or dropped.
#[test]
fn whole_package_roundtrip_is_byte_identical_through_original_constructors() {
    let model = model();
    for (name, package) in fixtures() {
        let bytes = encode(&package).unwrap_or_else(|e| panic!("{name}: {e}"));
        let decoded =
            decode_fragment_package(&bytes, &model, &decode_limits(), &Control::default())
                .unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(decoded.fragment(), package.fragment(), "{name}");
        assert_eq!(decoded.cuts(), package.cuts(), "{name}");
        assert_eq!(
            decoded.fragment().nodes().len(),
            package.fragment().nodes().len(),
            "{name}"
        );
        assert_eq!(decoded.scans().len(), package.scans().len(), "{name}");
        assert_eq!(decoded.writes().len(), package.writes().len(), "{name}");
        assert_eq!(
            decoded.result().is_some(),
            package.result().is_some(),
            "{name}"
        );
        let again = encode(&decoded).unwrap_or_else(|e| panic!("{name} re-encode: {e}"));
        assert_eq!(
            again, bytes,
            "{name}: decode∘encode is the identity on sender bytes"
        );
    }
}

// Many-row VALUES lists and wide projections carry hundreds of strict scalar
// type roots. The sender charges each root's validator by its actual type
// size, so such a package fits the sender's allocation-request ceiling and
// its bytes survive the receiver and a re-encode unchanged.
#[test]
fn many_scalar_type_roots_roundtrip_byte_identically() {
    let model = model();
    for (rows, columns) in [(60, 1), (400, 1), (1000, 1), (1, 400)] {
        let name = format!("{rows}x{columns}");
        let package = values_package(rows, columns);
        let dto = encode_fragment_package(&package, &Control::default())
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let roots = dto.types.as_ref().unwrap().value_types.len();
        assert_eq!(roots, rows * columns + 2 * columns + 1, "{name}");
        let bytes = dto.encode_to_vec();
        let decoded =
            decode_fragment_package(&bytes, &model, &decode_limits(), &Control::default())
                .unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(decoded.fragment(), package.fragment(), "{name}");
        assert_eq!(encode(&decoded).unwrap(), bytes, "{name}");
    }
}

/// Nested Arrow fields (List item, Map entries and their Struct children)
/// carried by one data type, counted on the original value type.
fn nested_fields(ty: &arrow::datatypes::DataType) -> usize {
    use arrow::datatypes::DataType;
    match ty {
        DataType::List(field) | DataType::LargeList(field) | DataType::Map(field, _) => {
            1 + nested_fields(field.data_type())
        }
        DataType::Struct(fields) => fields
            .iter()
            .map(|field| 1 + nested_fields(field.data_type()))
            .sum(),
        _ => 0,
    }
}

// The finisher fragment of a checked writer plan: the writer's multiplexed
// result relation arrives over an ExchangeSource and feeds a TableFinish
// whose root write-result schema carries List and Map fields. The receiver
// reproduces its TableFinish exactly and the sender its bytes.
#[test]
fn finish_package_roundtrips_byte_identically_with_its_exact_table_finish() {
    let package = writer_finish_package();
    let finish = package
        .fragment()
        .nodes()
        .values()
        .find(|node| matches!(node.kind, p::NodeKind::TableFinish(_)))
        .expect("finish fixture has a TableFinish")
        .clone();
    assert!(package.writes().is_empty() && package.scans().is_empty());
    let bytes = encode(&package).unwrap();
    let decoded = decode_fragment_package(&bytes, &model(), &decode_limits(), &Control::default())
        .unwrap_or_else(|error| panic!("finish package receives: {error:?}"));
    assert_eq!(decoded.fragment().nodes()[&finish.id], finish);
    assert_eq!(
        decoded.fragment().values(),
        package.fragment().values(),
        "imported and derived writer values are reproduced"
    );
    assert_eq!(encode(&decoded).unwrap(), bytes);
}

// The receiver publishes through the caller-scope Package constructor with
// its host admission. Each nested field's logical metadata lookup is charged
// against that retained-source invoice; the charge must stay linear in it.
// With a source-sized key length, two nested fields under the 2 GiB receiver
// invoice overflowed the work meter and the finish package was refused.
#[test]
fn caller_scope_package_admission_charges_nested_field_lookups_linearly() {
    let package = writer_finish_package();
    let nested: usize = package
        .fragment()
        .values()
        .values()
        .map(|value| nested_fields(value.ty.data_type()))
        .sum();
    assert!(nested >= 2, "the fixture carries {nested} nested fields");
    let source = 2 * 1024 * 1024 * 1024;
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Decode).unwrap();
    let mut peak = 0usize;
    let readmitted = p::FragmentPackage::try_new_input_derived_in(
        package.clone().into_input(),
        decode_limits().plan_limits,
        source,
        &mut |facts| {
            peak = peak.max(facts.cumulative_work_upper_bound);
            Ok(())
        },
        &mut work,
    )
    .unwrap_or_else(|error| panic!("caller-scope admission: {error:?}"));
    work.finish().unwrap();
    assert_eq!(
        readmitted.fragment().nodes(),
        package.fragment().nodes(),
        "the original constructor publishes the same fragment"
    );
    // Linear: far below the about 2 * source^2 a source-sized key charged
    // for each nested field.
    let per_field_quadratic = source.saturating_mul(2).saturating_mul(source);
    assert!(peak < per_field_quadratic / 1024, "peak work {peak}");
}

fn mutated(
    package: &p::FragmentPackage,
    change: impl FnOnce(&mut wire::FragmentPackage),
) -> Vec<u8> {
    let mut dto = encode_fragment_package(package, &Control::default()).unwrap();
    change(&mut dto);
    dto.encode_to_vec()
}
fn refused(bytes: &[u8]) -> PackageDecodeError {
    decode_fragment_package(bytes, &model(), &decode_limits(), &Control::default())
        .expect_err("receiver must refuse")
}

#[test]
fn higher_order_claim_preserves_exact_body_and_rejects_non_control_null_policies() {
    use novarocks_expression_types::UnitError;
    use novarocks_proto::physical_semantics_v2::NullBehavior;
    use novarocks_scalar_types::{
        ArgumentControl, EffectContractError, EvaluationDemand, FunctionNullBehavior,
    };

    let package = rich_package();
    let unit = package
        .fragment()
        .nodes()
        .values()
        .find_map(|node| node.expressions.as_ref())
        .expect("rich fixture has a scalar call unit");
    let selected = unit.claims().keys().next().copied().unwrap();
    let call = &unit.control_flow().uses()[&selected];
    let wrapper = call.arguments[0];
    let body = unit.control_flow().uses()[&wrapper].arguments[0];
    let decoded = decode_fragment_package(
        &encode(&package).unwrap(),
        &model(),
        &decode_limits(),
        &Control::default(),
    )
    .unwrap();
    let unit = decoded
        .fragment()
        .nodes()
        .values()
        .find_map(|node| node.expressions.as_ref())
        .unwrap();
    let claim = &unit.claims()[&selected];
    assert_eq!(
        claim.effects.null_behavior,
        FunctionNullBehavior::ControlDefined
    );
    assert_eq!(
        claim.effects.argument_control,
        ArgumentControl::HigherOrder {
            body_ordinal: 0,
            body_demand: EvaluationDemand::Value,
        }
    );
    assert_eq!(unit.control_flow().uses()[&selected].arguments[0], wrapper);
    assert_eq!(unit.control_flow().uses()[&wrapper].arguments[0], body);
    assert_eq!(decoded.fragment(), package.fragment());

    for null_behavior in [NullBehavior::Strict, NullBehavior::CalledOnNull] {
        let bytes = mutated(&package, |dto| {
            let claims = dto
                .fragment
                .as_mut()
                .unwrap()
                .nodes
                .iter_mut()
                .filter_map(|node| node.expressions.as_mut())
                .find_map(|unit| {
                    unit.claims
                        .as_mut()
                        .filter(|claims| !claims.entries.is_empty())
                })
                .expect("encoded rich fixture has its selected claims");
            for claim in &mut claims.entries {
                claim.effects.as_mut().unwrap().null_behavior = null_behavior as i32;
            }
        });
        let error = refused(&bytes);
        assert!(
            matches!(&error, PackageDecodeError::Expression(
                ExpressionCodecError::ConstructedUnit(problem),
            ) if matches!(problem.cause(), UnitError::Effects(EffectContractError::ControlMismatch))),
            "{null_behavior:?}: {error:?}"
        );
    }
}

#[test]
fn change_stream_package_refuses_role_and_cut_downgrades() {
    let package = change_stream_packages()
        .into_iter()
        .find(|package| package.fragment().id().get() == 3)
        .unwrap();
    type PackageMutation = fn(&mut wire::FragmentPackage);
    let cases: [(&str, PackageMutation); 13] = [
        ("summary uses relational root", |dto| {
            dto.cuts
                .as_mut()
                .unwrap()
                .outbound
                .iter_mut()
                .find(|cut| cut.edge_id == Some(9))
                .unwrap()
                .source_port = wire::FragmentOutputPort::Root as i32;
        }),
        ("summary permits withdrawal", |dto| {
            dto.cuts
                .as_mut()
                .unwrap()
                .outbound
                .iter_mut()
                .find(|cut| cut.edge_id == Some(9))
                .unwrap()
                .delivery = wire::DeliveryRequirement::DemandDriven as i32;
        }),
        ("summary payload becomes ordinary relation", |dto| {
            let cut = dto
                .cuts
                .as_mut()
                .unwrap()
                .outbound
                .iter_mut()
                .find(|cut| cut.edge_id == Some(9))
                .unwrap();
            cut.payload = Some(wire::outbound_fragment_cut::Payload::Relational(
                novarocks_proto::physical_control_v2::Empty {},
            ));
            cut.source_port = wire::FragmentOutputPort::Root as i32;
            cut.delivery = wire::DeliveryRequirement::DemandDriven as i32;
        }),
        ("summary field type is absent", |dto| {
            dto.cuts
                .as_mut()
                .unwrap()
                .outbound
                .iter_mut()
                .find(|cut| cut.edge_id == Some(9))
                .unwrap()
                .projection[0]
                .value_type_id = None;
        }),
        ("summary field uses the Int8 effect type", |dto| {
            let fragment = dto.fragment.as_ref().unwrap();
            let Some(wire::fragment_sink::Kind::Router(router)) =
                &fragment.sink.as_ref().unwrap().kind
            else {
                panic!()
            };
            let effect_type = fragment
                .values
                .iter()
                .find(|value| Some(value.id) == router.effect_value_id)
                .unwrap()
                .value_type_id;
            dto.cuts
                .as_mut()
                .unwrap()
                .outbound
                .iter_mut()
                .find(|cut| cut.edge_id == Some(9))
                .unwrap()
                .projection[0]
                .value_type_id = effect_type;
        }),
        ("summary aliases two destination declarations", |dto| {
            let cut = dto
                .cuts
                .as_mut()
                .unwrap()
                .outbound
                .iter_mut()
                .find(|cut| cut.edge_id == Some(9))
                .unwrap();
            cut.destination_imports[1].destination_value_id =
                cut.destination_imports[0].destination_value_id;
        }),
        ("missing mandatory stage policy", |dto| {
            dto.fragment.as_mut().unwrap().stage_placement = None;
        }),
        ("missing mandatory input completion policy", |dto| {
            dto.fragment.as_mut().unwrap().input_completion = 0;
        }),
        ("unknown input completion policy", |dto| {
            dto.fragment.as_mut().unwrap().input_completion = i32::MAX;
        }),
        ("zero explicit stage cap", |dto| {
            dto.fragment
                .as_mut()
                .unwrap()
                .stage_placement
                .as_mut()
                .unwrap()
                .kind = Some(wire::stage_placement_policy::Kind::Spread(
                wire::SpreadStagePlacement {
                    max_instances: Some(0),
                },
            ));
        }),
        ("missing independent summary", |dto| {
            dto.fragment.as_mut().unwrap().summaries.clear();
        }),
        ("missing colocation declaration", |dto| {
            let Some(wire::fragment_sink::Kind::Router(router)) =
                &mut dto.fragment.as_mut().unwrap().sink.as_mut().unwrap().kind
            else {
                panic!()
            };
            router.routes[0].requirements.as_mut().unwrap().colocation = None;
        }),
        ("missing layout declaration", |dto| {
            let Some(wire::fragment_sink::Kind::Router(router)) =
                &mut dto.fragment.as_mut().unwrap().sink.as_mut().unwrap().kind
            else {
                panic!()
            };
            router.routes[0].requirements.as_mut().unwrap().layout = None;
        }),
    ];
    for (name, change) in cases {
        let error = refused(&mutated(&package, change));
        assert!(
            !matches!(error, PackageDecodeError::Control(_)),
            "{name}: malformed contracts must not become control/capacity failures: {error}"
        );
    }
}

#[test]
fn logical_finish_package_requires_both_distinct_role_inputs() {
    let package = change_stream_packages()
        .into_iter()
        .find(|package| package.fragment().id().get() == 2)
        .unwrap();
    for case in 0..5 {
        let bytes = mutated(&package, |dto| {
            let finish = dto
                .fragment
                .as_mut()
                .unwrap()
                .nodes
                .iter_mut()
                .find_map(|node| match &mut node.kind {
                    Some(wire::physical_node::Kind::TableFinish(finish)) => Some(finish),
                    _ => None,
                })
                .unwrap();
            match case {
                0 => finish.summaries[0].input = None,
                1 => finish.summaries[0].input = finish.writer_results_input,
                2 => finish.summaries[0].columns = None,
                3 => finish.count_mode = wire::FinishCountMode::WriterReported as i32,
                4 => {
                    let columns = finish.summaries[0].columns.as_mut().unwrap();
                    columns.value_ids[2] = columns.value_ids[0];
                }
                _ => unreachable!(),
            }
        });
        let error = refused(&bytes);
        assert!(
            !matches!(error, PackageDecodeError::Control(_)),
            "case {case}: {error}"
        );
    }
}

#[test]
fn change_stream_receiver_preserves_each_interrupted_control_prefix() {
    let model = model();
    for package in change_stream_packages() {
        let bytes = encode(&package).unwrap();
        let control = Control::default();
        decode_fragment_package(&bytes, &model, &decode_limits(), &control).unwrap();
        let trace = control.trace.lock().unwrap().clone();
        assert!(trace.len() > 2);
        for at in [0, trace.len() / 2, trace.len() - 1] {
            for cause in [
                CompileControlError::Cancelled,
                CompileControlError::DeadlineExceeded,
                CompileControlError::ResourceExhausted,
            ] {
                let stop = Control {
                    stop: Some((at, cause.clone())),
                    ..Default::default()
                };
                assert!(
                    matches!(decode_fragment_package(&bytes, &model, &decode_limits(), &stop),
                    Err(PackageDecodeError::Control(actual)) if actual == cause)
                );
                assert_eq!(*stop.trace.lock().unwrap(), trace[..=at]);
            }
        }
    }
}

#[test]
fn retired_root_contract_field_is_refused_before_constant_frames() {
    let package = cv_package();
    let valid = encode(&package).unwrap();
    decode_fragment_package(&valid, &model(), &decode_limits(), &Control::default()).unwrap();
    let bad_constant = mutated(&package, |dto| {
        dto.constants[0].arrow_ipc = vec![0xff];
    });
    assert!(matches!(
        refused(&bad_constant),
        PackageDecodeError::Constant(_)
    ));

    for mut bytes in [valid, bad_constant] {
        // Retired FragmentPackage.required was a nested message.
        prost::encoding::bytes::encode(2, &vec![0x08, 60], &mut bytes);
        assert!(matches!(
            refused(&bytes),
            PackageDecodeError::Wire(PackageWireError::InvalidSource(
                "package contains a retired wire field"
            ))
        ));
    }
}

#[test]
fn retired_connector_header_field_is_refused_in_a_valid_read_package() {
    use prost::encoding::{bytes, uint32};

    let original = encode(&checked_read(false)).unwrap();
    decode_fragment_package(&original, &model(), &decode_limits(), &Control::default()).unwrap();
    let original_dto = wire::FragmentPackage::decode(original.as_slice()).unwrap();
    let mut dto = original_dto.clone();
    let definition = dto.provider_payloads.pop().unwrap();
    let payload = definition.payload.unwrap();
    let mut header = payload.header.unwrap().encode_to_vec();

    uint32::encode(4, &23, &mut header);
    let mut encoded_payload = Vec::new();
    bytes::encode(1, &header, &mut encoded_payload);
    bytes::encode(2, &payload.payload, &mut encoded_payload);
    let mut encoded_definition = Vec::new();
    uint32::encode(1, &definition.id, &mut encoded_definition);
    bytes::encode(2, &encoded_payload, &mut encoded_definition);

    let mut encoded = dto.encode_to_vec();
    bytes::encode(10, &encoded_definition, &mut encoded);
    assert_eq!(
        wire::FragmentPackage::decode(encoded.as_slice()).unwrap(),
        original_dto
    );
    assert!(matches!(
        refused(&encoded),
        PackageDecodeError::Wire(PackageWireError::InvalidSource(
            "package contains a retired wire field"
        ))
    ));
}

#[test]
fn type_source_spare_counts_only_unused_slots_in_both_namespaces() {
    let mut package = wire::FragmentPackage::default();
    assert_eq!(type_source_spare_bytes(&package).unwrap(), 0);
    let entries = &mut package.types.get_or_insert_default().fields;
    entries.reserve(7);
    entries.push(Default::default());
    let expected = (entries.capacity() - 1) * size_of_val(&entries[0]);
    let source = package.source_fields.get_or_insert_default();
    let entries = &mut source.shape.get_or_insert_default().carriers;
    entries.reserve(9);
    entries.push(Default::default());
    let expected = expected + (entries.capacity() - 1) * size_of_val(&entries[0]);
    assert_eq!(type_source_spare_bytes(&package).unwrap(), expected);
}

#[test]
fn complete_packages_round_trip_logical_depth_and_wide_constant_geometry() {
    use arrow::{
        array::{Array, ArrayRef, Int64Array, MapArray, StructArray},
        buffer::OffsetBuffer,
        datatypes::{DataType, Field},
    };
    use novarocks_scalar_types::{FunctionValueType, MAX_VALUE_TYPE_DEPTH};
    use std::sync::Arc;

    let leaf: ArrayRef = Arc::new(Int64Array::from(vec![73]));
    let map = (1..MAX_VALUE_TYPE_DEPTH).fold(Arc::clone(&leaf), |value, _| {
        let key = Arc::new(Field::new("key", DataType::Int64, false));
        let field = Arc::new(Field::new("value", value.data_type().clone(), true));
        let entries = StructArray::new(
            vec![key, field].into(),
            vec![Arc::new(Int64Array::from(vec![9])), value],
            None,
        );
        Arc::new(
            MapArray::try_new(
                Arc::new(Field::new("entries", entries.data_type().clone(), false)),
                OffsetBuffer::new(vec![0, 1].into()),
                entries,
                None,
                false,
            )
            .unwrap(),
        )
    });
    let wide = |child: ArrayRef| -> ArrayRef {
        let fields = (0..64)
            .map(|i| Field::new(format!("f{i}"), child.data_type().clone(), true))
            .collect::<Vec<_>>();
        Arc::new(StructArray::new(fields.into(), vec![child; 64], None))
    };
    let width = wide(wide(leaf));
    for carrier in [map, width] {
        let control = Control::default();
        let field = Arc::new(Field::new("original", carrier.data_type().clone(), true));
        let value = FunctionValueType::try_from_field(&field).unwrap();
        let pool = p::ConstantPool::try_new(
            Arc::clone(&field),
            value,
            carrier.to_data(),
            novarocks_constant_types::ConstantValidation::INPUT_DERIVED,
            CompilePhase::Validate,
            &control,
        )
        .unwrap();
        let original = values_package_with_pool(1, 1, pool);
        let bytes = encode(&original).unwrap();
        let recovered =
            decode_fragment_package(&bytes, &model(), &decode_limits(), &control).unwrap();
        let pool = recovered
            .constants()
            .entries()
            .get(&p::ConstantPoolId::new(0))
            .unwrap();
        assert_eq!(pool.field(), field.as_ref());
        assert_eq!(pool.array().as_ref(), carrier.as_ref());
    }
}

#[test]
fn current_package_refuses_a_legacy_eos_after_a_valid_constant_record() {
    let package = cv_package();
    let bytes = mutated(&package, |dto| {
        dto.constants[0]
            .arrow_ipc
            .extend([255, 255, 255, 255, 0, 0, 0, 0]);
    });
    assert!(matches!(refused(&bytes), PackageDecodeError::Constant(_)));
}

#[test]
fn original_revision_47_stream_is_refused_by_the_current_receiver() {
    // Original cv_package emitted at a9b7293be9 through the public package
    // encoder. The old payload contains Schema, one RecordBatch, and EOS.
    let bytes = include_bytes!("fixtures/revision_47_constant_package.pb");
    let old = wire::FragmentPackage::decode(bytes.as_slice()).unwrap();
    assert_eq!(old.constants.len(), 1);
    let frame = &old.constants[0].arrow_ipc;
    assert_eq!(frame[..4], [0xff; 4]);
    assert_eq!(frame[frame.len() - 8..], [255, 255, 255, 255, 0, 0, 0, 0]);
    assert!(matches!(
        refused(bytes),
        PackageDecodeError::Wire(PackageWireError::InvalidSource(
            "package contains a retired wire field"
        ))
    ));
}

#[test]
fn original_revision_46_sender_package_is_refused_by_the_current_receiver() {
    // Emitted by the original cv_package fixture at 2cc1ed48f62e.
    // Includes the removed original call request and package source-policy
    // fields. Keep the original bytes, including the old field numbers.
    let bytes = include_bytes!("fixtures/revision_46_constant_package.pb");
    assert!(matches!(
        refused(bytes),
        PackageDecodeError::Wire(PackageWireError::InvalidSource(
            "package contains a retired wire field"
        ))
    ));
}

#[test]
fn absent_required_components_are_refused_without_defaults() {
    let package = rich_package();
    type PackageMutation = fn(&mut wire::FragmentPackage);
    let cases: [(&str, PackageMutation); 7] = [
        ("fragment", |d| d.fragment = None),
        ("expression_control", |d| {
            d.fragment
                .as_mut()
                .unwrap()
                .nodes
                .iter_mut()
                .find_map(|node| node.expressions.as_mut())
                .unwrap()
                .control = None;
        }),
        ("calls", |d| d.calls = None),
        ("pruning", |d| d.pruning = None),
        ("parameters", |d| d.parameters = None),
        ("cuts", |d| d.cuts = None),
        ("call_requests", |d| {
            d.fragment.as_mut().unwrap().call_requests = None;
        }),
    ];
    for (name, change) in cases {
        let error = refused(&mutated(&package, change));
        assert!(
            !matches!(error, PackageDecodeError::Control(_)),
            "{name}: absence is an ordinary refusal, got {error}"
        );
    }
}

#[test]
fn duplicate_node_ids_and_malformed_bytes_are_refused() {
    let package = rich_package();
    let duplicate = mutated(&package, |d| {
        let fragment = d.fragment.as_mut().unwrap();
        let first = fragment.nodes[0].clone();
        fragment.nodes.push(first);
    });
    assert!(matches!(
        refused(&duplicate),
        PackageDecodeError::Invalid(_)
    ));
    let mut truncated = encode(&package).unwrap();
    truncated.truncate(truncated.len() / 2);
    assert!(!matches!(
        refused(&truncated),
        PackageDecodeError::Control(_)
    ));
    // An unused constant pool is not silently accepted by the original
    // closed-pool publication law.
    let cv = cv_package();
    let extra = mutated(&cv, |d| {
        let mut pool = d.constants[0].clone();
        pool.id = pool.id.wrapping_sub(1);
        d.constants.push(pool);
    });
    assert!(!matches!(refused(&extra), PackageDecodeError::Control(_)));
}

#[test]
fn oversized_input_is_refused_by_byte_admission_before_any_dto() {
    let bytes = encode(&rich_package()).unwrap();
    let mut limits = decode_limits();
    limits.wire.max_input_bytes = bytes.len() - 1;
    let error = decode_fragment_package(&bytes, &model(), &limits, &Control::default())
        .expect_err("over byte limit");
    assert!(matches!(
        error,
        PackageDecodeError::Control(CompileControlError::ResourceExhausted)
            | PackageDecodeError::Wire(_)
    ));
}

// Package decoding and the original provider validation share the caller's
// control; every refusal keeps the exact completed prefix.
#[test]
fn caller_control_cause_stays_primary_across_the_receiver() {
    let package = checked_read(true);
    let bytes = encode(&package).unwrap();
    let control = Control::default();
    decode_fragment_package(&bytes, &model(), &decode_limits(), &control).unwrap();
    let trace = control.trace.lock().unwrap().clone();
    let callbacks = trace.len();
    assert!(callbacks > 2);
    assert!(
        trace
            .iter()
            .any(|(phase, _)| *phase == CompilePhase::Decode)
    );
    assert!(
        trace
            .iter()
            .any(|(phase, _)| *phase == CompilePhase::ProviderValidation)
    );
    assert!(trace.iter().all(|(phase, _)| matches!(
        phase,
        CompilePhase::Decode | CompilePhase::ProviderValidation
    )));
    for at in [0, callbacks / 3, callbacks / 2, callbacks - 1] {
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            let stop = Control {
                stop: Some((at, cause.clone())),
                ..Default::default()
            };
            assert!(
                matches!(
                    decode_fragment_package(&bytes, &model(), &decode_limits(), &stop),
                    Err(PackageDecodeError::Control(actual)) if actual == cause
                ),
                "position {at}"
            );
            assert_eq!(*stop.trace.lock().unwrap(), trace[..=at]);
        }
    }
}

/// Every checked package of one plan that reads and writes nothing: eager
/// node-local units already sealed by its author and explicit empty pruning tables.
fn plan_packages(plan: &p::PhysicalPlan) -> BTreeMap<p::FragmentId, p::FragmentPackage> {
    let setup = Control::default();
    let mut pruning = BTreeMap::new();
    let mut admissions = BTreeMap::new();
    for id in plan.fragments().keys() {
        pruning.insert(
            *id,
            p::FrozenFragmentPruning::try_new(*id, vec![], &setup).unwrap(),
        );
        admissions.insert(
            *id,
            p::FragmentPackageAdmission {
                plan_limits: p::PlanLimits::FROZEN,
                source_retained_bytes: 128 * 1024 * 1024,
                property_projection_limits: p::PropertyProofProjectionLimits {
                    max_request_bytes: 64 * 1024 * 1024,
                    max_coexisting_bytes: 512 * 1024 * 1024,
                    max_projection_work: 128 * 1024 * 1024,
                },
            },
        );
    }
    p::extract_fragment_packages(
        plan,
        &BTreeMap::new(),
        &BTreeMap::new(),
        &pruning,
        &admissions,
        &setup,
    )
    .unwrap()
}

// Each package carries its own slice of the plan-global runtime-filter
// binding numbering. The whole-package wire preserves it exactly, and the
// receiver's package law refuses identities the plan never gave the slice.
#[test]
fn runtime_filter_package_roundtrips_its_plan_binding_slice_byte_identically() {
    use p::RuntimeFilterBindingRole::{Consumer, Producer};
    let plan = crate::runtime_filter_test_support::finish_ordered_join_build_filter_plan();
    let numbered = p::runtime_filter_bindings(&plan).unwrap();
    let join_fragment = p::FragmentId::new(42);
    let filter = p::RuntimeFilterId::new(40);
    assert_eq!(
        numbered
            .iter()
            .map(|binding| (binding.binding_id, binding.fragment, binding.role))
            .collect::<Vec<_>>(),
        [
            (1, join_fragment, Producer(0)),
            (2, join_fragment, Consumer(0))
        ]
    );
    let packages = plan_packages(&plan);
    assert_eq!(packages.len(), 3);
    for (id, package) in &packages {
        let slice = numbered
            .iter()
            .filter(|binding| binding.fragment == *id)
            .map(p::RuntimeFilterBinding::cut)
            .collect::<Vec<_>>();
        assert_eq!(
            &*package.cuts().runtime_filter_bindings,
            slice,
            "{}",
            id.get()
        );
        let bytes = encode(package).unwrap_or_else(|e| panic!("{}: {e}", id.get()));
        let decoded =
            decode_fragment_package(&bytes, &model(), &decode_limits(), &Control::default())
                .unwrap_or_else(|e| panic!("{}: {e}", id.get()));
        assert_eq!(decoded.cuts(), package.cuts(), "{}", id.get());
        assert_eq!(encode(&decoded).unwrap(), bytes, "{}", id.get());
    }

    let package = &packages[&join_fragment];
    let dto = encode_fragment_package(package, &Control::default()).unwrap();
    let wire_bindings = &dto.cuts.as_ref().unwrap().runtime_filter_bindings;
    use wire::runtime_filter_binding_cut::Role;
    assert_eq!(
        wire_bindings
            .iter()
            .map(|binding| (binding.binding_id, binding.runtime_filter_id, binding.role))
            .collect::<Vec<_>>(),
        [
            (Some(1), Some(filter.get()), Some(Role::ProducerIndex(0))),
            (Some(2), Some(filter.get()), Some(Role::ConsumerIndex(0))),
        ]
    );
    let structure = |error: PackageDecodeError| match error {
        PackageDecodeError::Package(p::FragmentPackageError::Structure(errors)) => errors,
        other => panic!("binding table was not refused by the package law: {other}"),
    };
    let swapped = refused(&mutated(package, |d| {
        let bindings = &mut d.cuts.as_mut().unwrap().runtime_filter_bindings;
        bindings[0].binding_id = Some(2);
        bindings[1].binding_id = Some(1);
    }));
    let errors = structure(swapped);
    assert!(
        errors.errors().iter().any(|error| error.path()
            == "fragments[42].cuts.runtime_filter_bindings[1]"
            && error.message()
                == "runtime-filter binding identities of one fragment are not consecutive"),
        "{errors}"
    );
    let dropped = refused(&mutated(package, |d| {
        d.cuts.as_mut().unwrap().runtime_filter_bindings.pop();
    }));
    let errors = structure(dropped);
    assert!(
        errors.errors().iter().any(|error| error.path()
            == "fragments[42].cuts.runtime_filter_bindings"
            && error.message() == "local consumer 0 of runtime filter 40 has no binding"),
        "{errors}"
    );
    // A shapeless entry is refused by the cut codec before any package law.
    let shapeless = refused(&mutated(package, |d| {
        d.cuts.as_mut().unwrap().runtime_filter_bindings[0].role = None;
    }));
    assert!(
        matches!(shapeless, PackageDecodeError::Node(_)),
        "{shapeless}"
    );
}

struct TypeScope {
    calls: usize,
    ran: usize,
    refuse: bool,
}
impl PackageTypeMaterializationScope for TypeScope {
    type HostError = u32;
    fn materialize<C, B>(
        &mut self,
        _: &PackageTypeProjectionFacts,
        body: B,
    ) -> Result<crate::physical_type_v2::DecodedTypeTable, ProjectionFailure<C, u32>>
    where
        C: From<TypeCodecError>,
        B: FnOnce() -> Result<crate::physical_type_v2::DecodedTypeTable, C>,
    {
        self.calls += 1;
        if self.refuse {
            return Err(ProjectionFailure::Host(79));
        }
        self.ran += 1;
        body().map_err(ProjectionFailure::Codec)
    }
}
#[test]
fn whole_package_type_host_keeps_original_bytes_and_every_checkpoint() {
    let model = model();
    for (name, package) in fixtures() {
        let bytes = encode(&package).unwrap();
        let direct = Control::default();
        let expected = decode_fragment_package(&bytes, &model, &decode_limits(), &direct).unwrap();
        let hosted = Control::default();
        let mut host = TypeScope {
            calls: 0,
            ran: 0,
            refuse: false,
        };
        let actual = decode_fragment_package_with_type_host(
            &bytes,
            &model,
            &decode_limits(),
            &hosted,
            &mut host,
        )
        .unwrap_or_else(|error| panic!("{name}: {error:?}"));
        assert_eq!(
            encode(&actual).unwrap(),
            encode(&expected).unwrap(),
            "{name}"
        );
        assert_eq!(
            *hosted.trace.lock().unwrap(),
            *direct.trace.lock().unwrap(),
            "{name}"
        );
        assert_eq!((host.calls, host.ran), (2, 2), "{name}");
    }
}
#[test]
fn whole_package_type_host_refusal_is_nominal_without_completion_callback() {
    let bytes = encode(&rich_package()).unwrap();
    let model = model();
    let mut host = TypeScope {
        calls: 0,
        ran: 0,
        refuse: true,
    };
    let original = Control::default();
    assert!(matches!(
        decode_fragment_package_with_type_host(
            &bytes,
            &model,
            &decode_limits(),
            &original,
            &mut host
        ),
        Err(ProjectionFailure::Host(79))
    ));
    let length = original.trace.lock().unwrap().len();
    // This callback would refuse the ordinary footer. It must never be called
    // after the same host refusal, or replace that original nominal cause.
    let stop = Control {
        stop: Some((length, CompileControlError::Cancelled)),
        trace: Mutex::new(Vec::new()),
    };
    let mut host = TypeScope {
        calls: 0,
        ran: 0,
        refuse: true,
    };
    assert!(matches!(
        decode_fragment_package_with_type_host(&bytes, &model, &decode_limits(), &stop, &mut host),
        Err(ProjectionFailure::Host(79))
    ));
    assert_eq!(stop.trace.lock().unwrap().len(), length);
    assert_eq!((host.calls, host.ran), (1, 0));
    let mut host = TypeScope {
        calls: 0,
        ran: 0,
        refuse: false,
    };
    assert!(matches!(
        decode_fragment_package_with_type_host(
            &[0x80],
            &model,
            &decode_limits(),
            &Control::default(),
            &mut host
        ),
        Err(ProjectionFailure::Codec(_))
    ));
    assert_eq!((host.calls, host.ran), (0, 0));
}

#[test]
fn json_path_package_preserves_definition_recipe_custody_and_all_guards() {
    use novarocks_function_types::json_path::JsonPathStep;
    use novarocks_scalar_types::GuardKind;

    let package = super::super::definition_sources::tests::json_path_package();
    let bytes = encode(&package).unwrap();
    let decoded =
        decode_fragment_package(&bytes, &model(), &decode_limits(), &Control::default()).unwrap();
    assert_eq!(encode(&decoded).unwrap(), bytes);
    assert_eq!(decoded.fragment(), package.fragment());
    let unit = decoded.fragment().nodes()[&p::NodeId::new(0)]
        .expressions
        .as_ref()
        .unwrap();
    let request = &unit.requests()[&p::ExprId::new(0)];
    let path = request.json_path.as_ref().unwrap();
    let JsonPathStep::Literal { value, value_type } = &path.parts().nodes[1].step else {
        panic!("original literal type and address were lost");
    };
    assert_eq!(value.pool, p::ConstantPoolId::new(u32::MAX));
    assert_eq!(value.ordinal, 1);
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    assert!(
        decoded
            .constants()
            .resolve_observed(*value, value_type, &mut work)
            .is_ok()
    );
    work.finish().unwrap();
    let guards = unit
        .control_flow()
        .regions()
        .values()
        .filter_map(|region| region.guard.as_ref())
        .map(|guard| guard.kind)
        .collect::<Vec<_>>();
    assert_eq!(
        guards,
        [
            GuardKind::JsonPathAfterInput { ordinal: 0 },
            GuardKind::JsonPathEmptyDefault,
            GuardKind::JsonPathErrorDefault,
        ]
    );
}

#[test]
fn json_path_package_refuses_missing_payload_and_foreign_references() {
    use novarocks_function_types::json_path::JsonPathContractError;
    use novarocks_proto::call_request as call;

    let package = super::super::definition_sources::tests::json_path_package();
    type MutateUnit = fn(&mut wire::ExpressionUnit);
    let mutations: [MutateUnit; 6] = [
        |unit| unit.requests[0].json_path = None,
        |unit| {
            let path = unit.requests[0].json_path.as_mut().unwrap();
            path.nodes[0].kind = Some(call::json_path_node::Kind::Parameter(0));
        },
        |unit| {
            let path = unit.requests[0].json_path.as_mut().unwrap();
            path.result_value_type_id = path.inputs[0].value_type_id;
        },
        |unit| {
            let path = unit.requests[0].json_path.as_mut().unwrap();
            path.result_value_type_id = Some(u32::MAX);
        },
        |unit| {
            let path = unit.requests[0].json_path.as_mut().unwrap();
            let Some(call::json_path_node::Kind::Literal(literal)) = &mut path.nodes[1].kind else {
                panic!("literal fixture missing");
            };
            literal.constant.as_mut().unwrap().row_ordinal = 9;
        },
        |unit| {
            let path = unit.requests[0].json_path.as_mut().unwrap();
            let Some(call::json_path_node::Kind::Binary(binary)) = &mut path.nodes[2].kind else {
                panic!("arithmetic fixture missing");
            };
            binary.operands.as_mut().unwrap().left = Some(1);
        },
    ];
    for (i, change) in mutations.into_iter().enumerate() {
        let bytes = mutated(&package, |dto| {
            change(
                dto.fragment.as_mut().unwrap().nodes[0]
                    .expressions
                    .as_mut()
                    .unwrap(),
            )
        });
        let error = refused(&bytes);
        let matched = match i {
            0 | 2 => matches!(error, PackageDecodeError::Expression(_)),
            1 => matches!(
                error,
                PackageDecodeError::CallRequests(CallRequestCodecError::JsonPath(
                    JsonPathContractError::ParameterReference
                ))
            ),
            3 => matches!(
                error,
                PackageDecodeError::CallRequests(CallRequestCodecError::InvalidShape(_))
            ),
            4 => matches!(
                error,
                PackageDecodeError::CallRequests(CallRequestCodecError::Constant(_))
            ),
            5 => matches!(
                error,
                PackageDecodeError::CallRequests(CallRequestCodecError::JsonPath(
                    JsonPathContractError::NodeReference
                ))
            ),
            _ => unreachable!(),
        };
        assert!(matched, "{i}: {error:?}");
    }
}

#[test]
fn json_path_package_requires_its_function_guard_and_environment_owners() {
    use novarocks_proto::{call_request as call, physical_control_v2 as control};

    let package = super::super::definition_sources::tests::json_path_package();
    let ordinary = mutated(&package, |dto| {
        dto.function_bindings[0].function_id = "fixture/ordinary-scalar".into();
    });
    assert!(matches!(
        refused(&ordinary),
        PackageDecodeError::Expression(_)
    ));

    let wrong_guard = mutated(&package, |dto| {
        let flow = dto.fragment.as_mut().unwrap().nodes[0]
            .expressions
            .as_mut()
            .unwrap()
            .control
            .as_mut()
            .unwrap();
        let default = flow
            .regions
            .iter_mut()
            .filter_map(|region| region.guard.as_mut())
            .find(|guard| {
                guard.kind
                    == Some(control::region_guard::Kind::Simple(
                        control::SimpleGuard::JsonPathEmptyDefault as i32,
                    ))
            })
            .unwrap();
        default.kind = Some(control::region_guard::Kind::Simple(
            control::SimpleGuard::JsonPathErrorDefault as i32,
        ));
    });
    assert!(matches!(
        refused(&wrong_guard),
        PackageDecodeError::Expression(_) | PackageDecodeError::ExpressionControl(_),
    ));

    let missing_environment = mutated(&package, |dto| {
        let path = dto.fragment.as_mut().unwrap().nodes[0]
            .expressions
            .as_mut()
            .unwrap()
            .requests[0]
            .json_path
            .as_mut()
            .unwrap();
        let Some(call::json_path_call::Policy::Value(policy)) = &mut path.policy else {
            panic!("value fixture missing");
        };
        let Some(call::json_path_dispatch::Kind::StaticRecipe(recipe)) =
            &mut policy.conversion.as_mut().unwrap().kind
        else {
            panic!("static conversion fixture missing");
        };
        recipe.environment[0].id = Some(u32::MAX);
    });
    assert!(matches!(
        refused(&missing_environment),
        PackageDecodeError::Package(p::FragmentPackageError::Parameter(_)),
    ));
}

#[test]
fn number_constants_roundtrip_and_reject_damaged_carriers() {
    use arrow::array::{Array, ArrayRef, LargeBinaryArray, ListArray, StructArray};
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::{DataType, Field};
    use novarocks_scalar_types::{
        FunctionValueType, Number, NumberError, ValueField, ValueKind, ValueLayout,
        ValueLogicalType, ValueTypeRef, ValueTypeStorageLifetime,
    };
    use std::sync::Arc;

    let control = Control::default();
    let storage = ValueTypeStorageLifetime::pure();
    let value_type = |kind| ValueTypeRef::try_new(kind, true, storage.clone()).unwrap();
    let number_type = value_type(ValueKind::Nominal(ValueLogicalType::Number));
    let values = [
        "12345678901234567890123456789012345678901",
        "0",
        "NaN",
        "-Infinity",
        "+Infinity",
    ]
    .map(|text| text.parse::<Number>().unwrap());
    let mut items = values
        .iter()
        .map(|value| Some(value.as_bytes()))
        .chain([None])
        .collect::<Vec<_>>();

    let package = |array: ArrayRef, value| {
        let layout = ValueLayout::try_new(array.data_type(), storage.clone()).unwrap();
        let ty = FunctionValueType::try_from_value(value, layout).unwrap();
        let pool = p::ConstantPool::try_new(
            Arc::new(Field::new("c", array.data_type().clone(), true)),
            ty,
            array.to_data(),
            crate::physical_package_v2::CONSTANT_POLICY_FIXTURE,
            CompilePhase::Validate,
            &control,
        )
        .unwrap();
        values_package_with_pool(array.len(), 1, pool)
    };

    let rows = |items: &[Option<&[u8]>], covered| {
        let list = ListArray::new(
            Arc::new(Field::new("item", DataType::LargeBinary, true)),
            OffsetBuffer::from_lengths([items.len()]),
            Arc::new(LargeBinaryArray::from(items.to_vec())),
            None,
        );
        let array = StructArray::new(
            vec![Arc::new(Field::new(
                "numbers",
                list.data_type().clone(),
                true,
            ))]
            .into(),
            vec![Arc::new(list)],
            Some(vec![covered].into()),
        );
        let list_type = value_type(ValueKind::List(number_type.clone()));
        let ty = value_type(ValueKind::Struct(Box::from([ValueField::new(
            "numbers",
            list_type,
            storage.clone(),
        )])));
        (Arc::new(array) as ArrayRef, ty)
    };
    let flat = Arc::new(LargeBinaryArray::from(items.clone())) as ArrayRef;
    let (nested, nested_type) = rows(&items, true);
    let model = model();
    for (array, ty) in [(flat, number_type.clone()), (nested, nested_type)] {
        let mut bytes = encode(&package(Arc::clone(&array), ty.clone())).unwrap();
        let decoded = decode_fragment_package(&bytes, &model, &decode_limits(), &control).unwrap();
        let pool = &decoded.constants().entries()[&p::ConstantPoolId::new(0)];
        assert_eq!(pool.value_type().value_type(), &ty);
        assert_eq!(pool.array().to_data(), array.to_data());
        let wide = values[0].as_bytes();
        let at = bytes
            .windows(wide.len())
            .position(|slice| slice == wide)
            .unwrap();
        bytes[at] = 2;
        assert!(matches!(
            decode_fragment_package(&bytes, &model, &decode_limits(), &control),
            Err(PackageDecodeError::Constant(
                PhysicalConstantCodecError::NumberValue(NumberError::InvalidCarrier)
            )),
        ));
    }

    items[0] = Some(b"\x02\x00\x40\x01");
    let (array, ty) = rows(&items, true);
    assert!(matches!(
        encode(&package(array, ty)),
        Err(PackageEncodeError::Constant(
            PhysicalConstantCodecError::NumberValue(NumberError::InvalidCarrier)
        )),
    ));
    let (array, ty) = rows(&items, false);
    let bytes = encode(&package(array, ty)).unwrap();
    decode_fragment_package(&bytes, &model, &decode_limits(), &control).unwrap();
}

#[test]
fn limit_phases_roundtrip_actual_packages_and_prove_the_local_cut() {
    use p::{
        DeliveryRequirement, Distribution, Edge, EdgeDestination, EdgeId, EdgeKind,
        EdgePartitioning, EdgeSource, FragmentBuilder, FragmentId, FragmentOutputPort,
        FragmentSink, LimitPhase, LimitSequenceId, NodeKind, OutputRole, PipelineDopDomain,
        PlanBuilder, PlanVersionId, RowMultiplicity, StagePlacementPolicy,
    };
    let [producer, consumer] = [FragmentId::new(1), FragmentId::new(2)];
    let gather = EdgeId::new(1);
    let sequence = LimitSequenceId::new(0);
    let dop = PipelineDopDomain {
        min: 1,
        max: 4,
        requires_power_of_two: false,
    };
    let mut source = FragmentBuilder::new(producer);
    let values = source.reserve_node_id().unwrap();
    source
        .add_values(
            values,
            Box::from([Box::<[novarocks_expression_types::RootOrdinal]>::default()]),
            Box::default(),
        )
        .unwrap();
    let single = source.reserve_node_id().unwrap();
    source
        .add_limit(single, values, Some(30), 0, LimitPhase::Single)
        .unwrap();
    let partial = source.reserve_node_id().unwrap();
    source
        .add_limit(
            partial,
            single,
            Some(15),
            0,
            LimitPhase::Partial { sequence },
        )
        .unwrap();

    let mut receiver = FragmentBuilder::new(consumer);
    let exchange = receiver.reserve_node_id().unwrap();
    receiver
        .add_exchange_source(
            exchange,
            gather,
            Box::default(),
            Box::default(),
            Distribution::Singleton,
            RowMultiplicity::SingleCopy,
        )
        .unwrap();
    let final_node = receiver.reserve_node_id().unwrap();
    receiver
        .add_limit(
            final_node,
            exchange,
            Some(10),
            5,
            LimitPhase::Final { sequence },
        )
        .unwrap();

    let mut plan = PlanBuilder::new(PlanVersionId::try_new([18; 16]).unwrap());
    plan.add_fragment(
        source
            .finish_definition(
                partial,
                FragmentSink::Stream { edge: gather },
                dop,
                StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    )
    .unwrap();
    plan.add_fragment(
        receiver
            .finish_definition(
                final_node,
                FragmentSink::Noop,
                dop,
                StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    )
    .unwrap();
    plan.add_edge(Edge {
        id: gather,
        role: OutputRole::Relational,
        kind: EdgeKind::Stream,
        delivery: DeliveryRequirement::DemandDriven,
        source: EdgeSource {
            fragment: producer,
            port: FragmentOutputPort::Root,
            projection: Box::default(),
        },
        destination: EdgeDestination {
            fragment: consumer,
            node: exchange,
            receive_mapping: Box::default(),
        },
        partitioning: EdgePartitioning {
            source: Distribution::Singleton,
            destination: Distribution::Singleton,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    })
    .unwrap();
    let packages = plan_packages(&plan.finish().unwrap());
    for (fragment, nodes) in [
        (
            producer,
            vec![
                (single, LimitPhase::Single, 30, 0),
                (partial, LimitPhase::Partial { sequence }, 15, 0),
            ],
        ),
        (
            consumer,
            vec![(final_node, LimitPhase::Final { sequence }, 10, 5)],
        ),
    ] {
        let package = &packages[&fragment];
        let bytes = encode(package).unwrap();
        let decoded =
            decode_fragment_package(&bytes, &model(), &decode_limits(), &Control::default())
                .unwrap();
        for (node, phase, limit, offset) in nodes {
            assert_eq!(
                decoded.fragment().nodes()[&node].kind,
                NodeKind::Limit {
                    phase,
                    limit: Some(limit),
                    offset
                }
            );
        }
        assert_eq!(encode(&decoded).unwrap(), bytes);

        let withheld = mutated(package, |dto| {
            let cuts = dto.cuts.as_mut().unwrap();
            let must_drain = wire::DeliveryRequirement::MustDrain as i32;
            if fragment == producer {
                cuts.outbound[0].delivery = must_drain;
            } else {
                cuts.inbound[0].delivery = must_drain;
            }
        });
        assert!(
            refused(&withheld)
                .to_string()
                .contains("demand-driven ordinary gather")
        );
        for phase in [None, Some(wire::LimitPhase { kind: None })] {
            let without_phase = mutated(package, |dto| {
                let root = dto
                    .fragment
                    .as_mut()
                    .unwrap()
                    .nodes
                    .iter_mut()
                    .find(|node| {
                        node.id
                            == if fragment == producer {
                                partial.get()
                            } else {
                                final_node.get()
                            }
                    })
                    .unwrap();
                let Some(wire::physical_node::Kind::Limit(limit)) = &mut root.kind else {
                    panic!("limit fixture")
                };
                limit.phase = phase;
            });
            assert!(refused(&without_phase).to_string().contains("limit phase"));
        }
    }
}
