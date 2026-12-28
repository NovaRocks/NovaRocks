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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::{PathDataError, PathEvaluationError, PathItem, PreparedJsonPath};
use crate::json_value::{self, JsonWork, Kind, Node, Scalar};
use crate::opaque_memory::OpaqueAllocationHost;
use crate::{AggregateStateAllocator, KernelFailure, UnaccountedAggregateStateAllocator};
use arrow_schema::DataType;
use novarocks_function_types::json_path::{
    JsonPathCall, JsonPathCallParts, JsonPathContractError, JsonPathInput, JsonPathInputFormat,
    JsonPathItemsError, JsonPathMethod, JsonPathMode, JsonPathNesting, JsonPathNode,
    JsonPathNodeId, JsonPathOutput, JsonPathPolicy, JsonPathQueryBehavior, JsonPathRegexFlags,
    JsonPathRows, JsonPathStep, JsonPathSubscript, JsonPathWrapper,
};
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, FunctionValueType, ValueLogicalType, ValueTypeStorageLifetime,
};
use std::{alloc::Layout, cell::Cell, ptr::NonNull, sync::Arc};

#[test]
fn json_value_and_cast_store_the_same_character_prefix() {
    use crate::{EvaluatedArgument, PreparedCastRecipe, Selection, testkit::EvaluationRecorder};
    use arrow_array::{ArrayRef, StringArray};
    use novarocks_scalar_types::{
        CharacterKind::{Char, Varchar},
        CharacterType, TrinoCastMode, ValueKind, ValueLayout, ValueTypeRef,
    };

    let character = |kind, width| {
        let storage = ValueTypeStorageLifetime::pure();
        let kind = ValueKind::BoundedCharacter(CharacterType::new(kind, width).unwrap());
        FunctionValueType::try_from_value(
            ValueTypeRef::try_new(kind, true, storage.clone()).unwrap(),
            ValueLayout::try_new(&DataType::Utf8, storage).unwrap(),
        )
        .unwrap()
    };
    let control = EvaluationRecorder::new(false, None);
    for (kind, width, input, expected) in [
        (Char, 2, "a", "a"),
        (Char, 2, "a x", "a"),
        (Char, 2, "中 界", "中"),
        (Char, 2, " a", " a"),
        (Char, 2, "  ", ""),
        (Char, 0, "a", ""),
        (Char, 5, "a  b ", "a  b"),
        (Char, 2, "a\t", "a\t"),
        (Char, 2, "a\u{a0}", "a\u{a0}"),
        (Varchar, 2, "a x", "a "),
        (Varchar, 5, "a  ", "a  "),
    ] {
        let target = character(kind, width);
        let cast = PreparedCastRecipe::try_new_trino(
            &character(Varchar, 8),
            &target,
            TrinoCastMode::Explicit,
            crate::binding_test_control(),
        )
        .unwrap();
        let source: ArrayRef = Arc::new(StringArray::from(vec![input]));
        let converted = cast
            .evaluate_selected(
                EvaluatedArgument::Column(&source),
                Selection::all(1),
                &[],
                &control,
            )
            .unwrap();
        assert!(converted.errors().is_empty());
        let cast_value = converted
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0);
        assert_eq!(cast_value, expected);

        let ledger = Ledger::default();
        let mut work = Work::new(&ledger);
        let bytes = json_value::parse(&serde_json::to_string(input).unwrap(), &mut work).unwrap();
        let before = ledger.live.get();
        let super::PathScalarResult::Text(value) = super::scalar_result::convert_path_value(
            &json_item(&bytes),
            &target,
            crate::temporal_cast::Facts::default(),
            &control,
            &mut work,
        )
        .unwrap() else {
            panic!("expected text")
        };
        assert_eq!(value.as_bytes(), cast_value.as_bytes());
        assert_eq!(ledger.live.get() - before, expected.len());
        drop(value);
        assert_eq!(ledger.live.get(), before);
    }
}

#[test]
fn returning_temporal_charges_one_borrow_and_observes_both_parser_boundaries() {
    use crate::KernelEvaluationControl;
    use novarocks_scalar_types::{
        TemporalPrecision, TemporalType, ValueKind, ValueLayout, ValueTypeRef,
    };

    struct Control;
    impl KernelEvaluationControl for Control {
        fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
            Ok(())
        }
        fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
            unreachable!()
        }
    }

    let precision = TemporalPrecision::MICROSECONDS;
    let long_digits = "0".repeat(4096);
    let long_trim = "\u{3000}".repeat(4096);
    let temporal = |ty: TemporalType| {
        let storage = ValueTypeStorageLifetime::pure();
        let value = ValueTypeRef::try_new(ValueKind::Temporal(ty), false, storage.clone()).unwrap();
        let layout = ValueLayout::try_from_normalized_arrow(ty.carrier(), storage).unwrap();
        FunctionValueType::try_from_value(value, layout).unwrap()
    };
    let cases = [
        (
            temporal(TemporalType::Timestamp(precision)),
            format!("1969-12-31 23:59:59.9999995{long_digits}"),
        ),
        (
            temporal(TemporalType::Timestamp(precision)),
            format!("+{long_digits}2024-02-29"),
        ),
        (
            temporal(TemporalType::TimestampWithTimeZone(precision)),
            format!("{long_trim}2024-03-10 02:30 America/New_York"),
        ),
        (
            temporal(TemporalType::TimeWithTimeZone(precision)),
            format!("23:59:59.9999995{long_digits} +05:30"),
        ),
        (
            temporal(TemporalType::Time(precision)),
            format!("12:30:59.1{}", " ".repeat(4096)),
        ),
        (
            FunctionValueType::new(DataType::Date32, false),
            format!("{long_trim}2024-02-29"),
        ),
    ];
    for (target, text) in cases {
        let item = PathItem::Scalar(Scalar::String(&text));
        let ledger = Ledger::default();
        let mut work = Work::new(&ledger);
        let facts = crate::temporal_cast::Facts::default();
        let complete =
            super::scalar_result::convert_path_value(&item, &target, facts, &Control, &mut work);
        assert!(
            matches!(
                complete,
                Ok(super::PathScalarResult::Temporal(_) | super::PathScalarResult::Date(_))
            ),
            "{target:?}"
        );
        assert_eq!(work.lengths, [text.len()]);
        assert_eq!(work.steps, 3);
        for stop_at in 1..=3 {
            let mut work = Work::new(&ledger);
            work.stop_at = Some(stop_at);
            let cancelled = super::scalar_result::convert_path_value(
                &item, &target, facts, &Control, &mut work,
            );
            assert!(matches!(
                cancelled,
                Err(super::PathOutputError::Host(KernelFailure::Cancelled))
            ));
            assert_eq!(work.steps, stop_at);
            assert_eq!(work.lengths, [text.len()]);
        }
        assert_eq!(ledger.live.get(), 0);
    }
}

struct PrepareHost;

#[test]
fn double_method_uses_java_varchar_conversion_and_observes_lexical_work() {
    use super::operations::numeric_or_text_double;

    let ledger = Ledger::default();
    let cases = [
        ("\u{1f}\t+0x1.8P1d\n\u{0}", 3.0),
        ("-.5F", -0.5),
        ("1.", 1.0),
        ("-NaN", f64::NAN),
        ("+Infinity", f64::INFINITY),
        ("-1e1000000", f64::NEG_INFINITY),
        ("-1e-1000000", -0.0),
        ("-0e+1000000", -0.0),
    ];
    let mut work = Work::new(&ledger);
    for (text, expected) in cases {
        let actual = numeric_or_text_double(Scalar::String(text), &mut work).unwrap();
        assert_eq!(
            actual.map(f64::to_bits),
            Some(expected.to_bits()),
            "{text:?}"
        );
    }
    for text in ["nan", "inf", "NaNd", "0e+", "1e+-1", "0x1", "\u{3000}1.0"] {
        assert_eq!(
            numeric_or_text_double(Scalar::String(text), &mut work).unwrap(),
            None,
            "{text:?}"
        );
    }

    let digits = "0".repeat(4096);
    let midpoint = format!("1.00000000000000011102230246251565404236316680908203125{digits}1");
    for (text, expected) in [
        (midpoint, f64::from_bits(1.0f64.to_bits() + 1)),
        (format!("0x1.{digits}8p+1F"), 2.0),
        (format!("\t\u{0}{}1", " ".repeat(4096)), 1.0),
        (format!("1e{digits}2"), 100.0),
    ] {
        assert_eq!(
            numeric_or_text_double(Scalar::String(&text), &mut work).unwrap(),
            Some(expected)
        );
        let mut interrupted = Work::new(&ledger);
        interrupted.stop_at = Some(1024);
        assert!(matches!(
            numeric_or_text_double(Scalar::String(&text), &mut interrupted),
            Err(KernelFailure::Cancelled)
        ));
        assert_eq!(interrupted.steps, 1024);
        assert_eq!(ledger.live.get(), 0);
    }

    for (precision, scale, coefficient, expected_bits) in [
        (
            28,
            1,
            8_018_090_285_993_802_837_525_488_373,
            0x4584_b9ed_544a_5615,
        ),
        (
            38,
            37,
            10_000_000_000_000_001_110_223_024_625_156_540_423,
            1.0f64.to_bits(),
        ),
        (
            38,
            37,
            10_000_000_000_000_001_110_223_024_625_156_540_424,
            1.0f64.to_bits() + 1,
        ),
    ] {
        let value = Scalar::Decimal {
            precision,
            scale,
            coefficient,
        };
        let actual = numeric_or_text_double(value, &mut work).unwrap();
        assert_eq!(actual.map(f64::to_bits), Some(expected_bits));
    }
}

#[test]
fn default_datetime_observes_cancel_inside_literal_parsers() {
    let timestamp = format!("2024-01-02 01:02:03.1200{}UTC", " ".repeat(4096));
    let time = format!("01:02:03.1200{}", "\t".repeat(4096));
    let ledger = Ledger::default();
    for (text, stop_at) in [(&timestamp, 1024), (&time, time.len() + 1024)] {
        let mut work = Work::new(&ledger);
        assert!(matches!(
            super::datetime::evaluate(text, &mut work),
            Ok(Some(Scalar::Temporal { .. }))
        ));
        assert!(work.steps > stop_at);
        let mut work = Work::new(&ledger);
        work.stop_at = Some(stop_at);
        assert!(matches!(
            super::datetime::evaluate(text, &mut work),
            Err(KernelFailure::Cancelled)
        ));
        assert_eq!(work.steps, stop_at);
        assert_eq!(ledger.live.get(), 0);
    }
}

impl AggregateStateAllocator for PrepareHost {
    fn opaque_allocation_host(&self) -> Option<&dyn OpaqueAllocationHost> {
        Some(self)
    }

    fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
        UnaccountedAggregateStateAllocator.allocate(layout)
    }

    unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
        // SAFETY: these are the block and layout returned by this host.
        unsafe { UnaccountedAggregateStateAllocator.release(block, layout) }
    }
}

impl OpaqueAllocationHost for PrepareHost {
    fn reserve_opaque(&self, _bytes: usize) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn release_opaque(&self, _bytes: usize) {}
}

#[derive(Default)]
struct Ledger {
    live: Cell<usize>,
    peak: Cell<usize>,
}

impl Ledger {
    fn reserve(&self, bytes: usize) -> Grant<'_> {
        let live = self.live.get() + bytes;
        self.live.set(live);
        self.peak.set(self.peak.get().max(live));
        Grant {
            ledger: self,
            bytes,
        }
    }
}

struct Grant<'a> {
    ledger: &'a Ledger,
    bytes: usize,
}

impl Drop for Grant<'_> {
    fn drop(&mut self) {
        self.ledger.live.set(self.ledger.live.get() - self.bytes);
    }
}

struct Work<'a> {
    lengths: Vec<usize>,
    ledger: &'a Ledger,
    steps: usize,
    stop_at: Option<usize>,
    output: Vec<Grant<'a>>,
}

impl<'a> Work<'a> {
    fn new(ledger: &'a Ledger) -> Self {
        Self {
            ledger,
            lengths: Vec::new(),
            steps: 0,
            stop_at: None,
            output: Vec::new(),
        }
    }
}

impl crate::json_value::JsonScalarWork for Work<'_> {
    fn advance(&mut self, bytes: usize) -> Result<(), KernelFailure> {
        self.lengths.push(bytes);
        self.step()
    }
    fn flush(&mut self) -> Result<(), KernelFailure> {
        self.step()
    }
}

impl<'a> JsonWork for Work<'a> {
    type Reservation = Grant<'a>;

    fn step(&mut self) -> Result<(), KernelFailure> {
        self.steps += 1;
        if self.stop_at == Some(self.steps) {
            Err(KernelFailure::Cancelled)
        } else {
            Ok(())
        }
    }

    fn reserve(&mut self, bytes: usize) -> Result<Self::Reservation, KernelFailure> {
        Ok(self.ledger.reserve(bytes))
    }

    fn reserve_output(&mut self, bytes: usize) -> Result<(), KernelFailure> {
        self.output.push(self.ledger.reserve(bytes));
        Ok(())
    }
}

/// A JSON document followed by `integers` PASSING values.
fn path_inputs(integers: usize) -> Box<[JsonPathInput]> {
    let json_item = JsonPathInput {
        value_type: FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            ValueLogicalType::Json,
        )
        .unwrap(),
        format: JsonPathInputFormat::JsonValue,
    };
    let integer = JsonPathInput {
        value_type: FunctionValueType::new(DataType::Int32, false),
        format: JsonPathInputFormat::SqlValue,
    };
    [json_item]
        .into_iter()
        .chain(std::iter::repeat_n(integer, integers))
        .collect()
}

fn prepared(call: JsonPathCall) -> PreparedJsonPath {
    let mut work = CompileCheckpoints::try_new(
        crate::binding_test_control(),
        CompilePhase::FunctionSpecialization,
    )
    .unwrap();
    PreparedJsonPath::prepare(call, None, None, Arc::new(PrepareHost), &mut work).unwrap()
}

fn path(mode: JsonPathMode, nodes: Vec<JsonPathNode>, integers: usize) -> PreparedJsonPath {
    let mut work = CompileCheckpoints::try_new(
        crate::binding_test_control(),
        CompilePhase::FunctionSpecialization,
    )
    .unwrap();
    let parts = JsonPathCallParts {
        mode,
        inputs: path_inputs(integers),
        nodes: nodes.into_boxed_slice(),
        result_type: FunctionValueType::new(DataType::Utf8View, true),
        policy: JsonPathPolicy::Query {
            on_empty: JsonPathQueryBehavior::Null,
            on_error: JsonPathQueryBehavior::Error,
            wrapper: JsonPathWrapper::Unconditional,
            output: JsonPathOutput::Text { omit_quotes: false },
        },
        children: Box::default(),
    };
    prepared(JsonPathCall::try_new(parts, ValueTypeStorageLifetime::pure(), &mut work).unwrap())
}

fn node(subtree_start: u32, step: JsonPathStep) -> JsonPathNode {
    JsonPathNode {
        subtree_start,
        step,
    }
}

fn id(ordinal: u32) -> JsonPathNodeId {
    JsonPathNodeId::new(ordinal)
}

fn member(base: u32, name: &str) -> JsonPathStep {
    JsonPathStep::Member {
        base: id(base),
        key: Some(name.into()),
    }
}

fn array(base: u32, bounds: &[(u32, Option<u32>)]) -> JsonPathStep {
    JsonPathStep::Array {
        base: id(base),
        subscripts: bounds
            .iter()
            .map(|&(start, end)| JsonPathSubscript {
                start: id(start),
                end: end.map(id),
            })
            .collect(),
    }
}

fn json_item(bytes: &[u8]) -> PathItem<'_> {
    PathItem::JsonValue(Node::from_root(bytes).unwrap())
}

fn value(item: PathItem<'_>) -> Scalar<'_> {
    match item {
        PathItem::JsonValue(node) => {
            let Kind::Scalar(scalar) = node.kind().unwrap() else {
                panic!("expected json_item scalar")
            };
            scalar
        }
        PathItem::Scalar(scalar) => scalar,
        other => panic!("expected scalar, got {other:?}"),
    }
}

fn integer(item: PathItem<'_>) -> i32 {
    let Scalar::Integer(value) = value(item) else {
        panic!("expected JSON integer")
    };
    value
}

#[test]
fn json_path_strict_later_member_stage_cannot_overtake_earlier_stage_error() {
    let path = path(
        JsonPathMode::Strict,
        vec![
            node(0, JsonPathStep::Context),
            node(0, member(0, "a")),
            node(0, array(1, &[])),
            node(0, member(2, "b")),
            node(0, member(3, "c")),
        ],
        0,
    );
    let ledger = Ledger::default();
    let mut input_work = Work::new(&ledger);
    let bytes = json_value::parse(r#"{"a":[{"b":{}},{"unrelated":1}]}"#, &mut input_work).unwrap();
    let base = ledger.live.get();
    let mut row = Work::new(&ledger);
    assert!(matches!(
        path.evaluate(&[Some(json_item(&bytes))], &mut row),
        Err(PathEvaluationError::Data(PathDataError::MissingMember("b")))
    ));
    assert_eq!(ledger.live.get(), base);
}

#[test]
fn json_path_descendant_keeps_enclosing_duplicates_before_nested_values() {
    let path = path(
        JsonPathMode::Strict,
        vec![
            node(0, JsonPathStep::Context),
            node(
                0,
                JsonPathStep::Descendant {
                    base: id(0),
                    key: "k".into(),
                },
            ),
        ],
        0,
    );
    let ledger = Ledger::default();
    let mut input_work = Work::new(&ledger);
    let bytes = json_value::parse(
        r#"{"k":"outer","z":[{"k":"left"},{"more":{"k":"deep"}}],"k":"tail"}"#,
        &mut input_work,
    )
    .unwrap();
    let base = ledger.live.get();
    let mut row = Work::new(&ledger);
    let result = path.evaluate(&[Some(json_item(&bytes))], &mut row).unwrap();
    let actual = result
        .items()
        .iter()
        .map(|&item| {
            let PathItem::JsonValue(borrowed) = item else {
                panic!("traversal did not retain source-backed view")
            };
            let start = borrowed.item_bytes().as_ptr() as usize;
            assert!(
                (bytes.as_ptr() as usize..bytes.as_ptr() as usize + bytes.len()).contains(&start)
            );
            let Scalar::String(text) = value(item) else {
                panic!("expected JSON string")
            };
            text
        })
        .collect::<Vec<_>>();
    assert_eq!(actual, ["outer", "tail", "left", "deep"]);
    assert!(ledger.live.get() > base);
    drop(result);
    assert_eq!(ledger.live.get(), base);
}

#[test]
fn json_path_array_last_range_and_repeated_subscript_preserve_positions() {
    let path = path(
        JsonPathMode::Strict,
        vec![
            node(0, JsonPathStep::Context),
            node(1, JsonPathStep::Parameter(1)),
            node(2, JsonPathStep::Last),
            node(3, JsonPathStep::Parameter(1)),
            node(0, array(0, &[(1, Some(2)), (3, None)])),
        ],
        1,
    );
    let ledger = Ledger::default();
    let mut input_work = Work::new(&ledger);
    let bytes = json_value::parse("[10,20,30]", &mut input_work).unwrap();
    let mut row = Work::new(&ledger);
    let one = PathItem::Scalar(Scalar::Integer(1));
    let result = path
        .evaluate(&[Some(json_item(&bytes)), Some(one)], &mut row)
        .unwrap();
    assert_eq!(
        result
            .items()
            .iter()
            .copied()
            .map(integer)
            .collect::<Vec<_>>(),
        [20, 30, 20]
    );
    drop(result);
    let three = PathItem::Scalar(Scalar::Integer(3));
    assert!(matches!(
        path.evaluate(&[Some(json_item(&bytes)), Some(three)], &mut row),
        Err(PathEvaluationError::Data(PathDataError::ArrayBounds {
            begin: 3,
            end: 2
        }))
    ));
}

#[test]
fn json_path_keyvalue_advances_for_empty_and_repeated_original_objects() {
    let path = path(
        JsonPathMode::Strict,
        vec![
            node(0, JsonPathStep::Context),
            node(1, JsonPathStep::Parameter(1)),
            node(2, JsonPathStep::Parameter(2)),
            node(3, JsonPathStep::Parameter(3)),
            node(4, JsonPathStep::Parameter(4)),
            node(5, JsonPathStep::Parameter(2)),
            node(
                0,
                array(0, &[(1, None), (2, None), (3, None), (4, None), (5, None)]),
            ),
            node(
                0,
                JsonPathStep::Method {
                    base: id(6),
                    method: JsonPathMethod::KeyValue,
                },
            ),
        ],
        4,
    );
    let ledger = Ledger::default();
    let mut input_work = Work::new(&ledger);
    let bytes = json_value::parse(r#"[{},{"a":1},{},{"b":2,"b":3}]"#, &mut input_work).unwrap();
    let input = [
        Some(json_item(&bytes)),
        Some(PathItem::Scalar(Scalar::Integer(0))),
        Some(PathItem::Scalar(Scalar::Integer(1))),
        Some(PathItem::Scalar(Scalar::Integer(2))),
        Some(PathItem::Scalar(Scalar::Integer(3))),
    ];
    let mut row = Work::new(&ledger);
    let result = path.evaluate(&input, &mut row).unwrap();
    let actual = result
        .items()
        .iter()
        .map(|item| {
            let PathItem::GeneratedObject(index) = item else {
                panic!("expected a generated keyvalue object")
            };
            let entry = result.object(*index).unwrap();
            (entry.name, integer(entry.value), entry.id)
        })
        .collect::<Vec<_>>();
    assert_eq!(actual, [("a", 1, 1), ("b", 2, 3), ("b", 3, 3), ("a", 1, 4)]);
}

#[test]
fn json_path_regex_predicate_observes_later_unknown_after_a_match() {
    let path = path(
        JsonPathMode::Strict,
        vec![
            node(0, JsonPathStep::Context),
            node(0, array(0, &[])),
            node(2, JsonPathStep::Current),
            node(2, member(2, "k")),
            node(2, array(3, &[])),
            node(
                2,
                JsonPathStep::LikeRegex {
                    value: id(4),
                    pattern: "a".into(),
                    flags: JsonPathRegexFlags::default(),
                },
            ),
            node(2, JsonPathStep::IsUnknown(id(5))),
            node(
                0,
                JsonPathStep::Filter {
                    base: id(1),
                    predicate: id(6),
                },
            ),
            node(0, member(7, "marker")),
        ],
        0,
    );
    let ledger = Ledger::default();
    let mut input_work = Work::new(&ledger);
    let bytes = json_value::parse(
        r#"[{"k":["a",7],"marker":10},{"k":["a","b"],"marker":20},{"k":["b"],"marker":30}]"#,
        &mut input_work,
    )
    .unwrap();
    let mut row = Work::new(&ledger);
    let result = path.evaluate(&[Some(json_item(&bytes))], &mut row).unwrap();
    assert_eq!(
        result
            .items()
            .iter()
            .copied()
            .map(integer)
            .collect::<Vec<_>>(),
        [10]
    );
}

#[test]
fn json_path_cancellation_inside_source_key_observation_refunds_row_scratch() {
    let key = "a".repeat(128 * 1024);
    let path = path(
        JsonPathMode::Strict,
        vec![node(0, JsonPathStep::Context), node(0, member(0, &key))],
        0,
    );
    let ledger = Ledger::default();
    let mut input_work = Work::new(&ledger);
    let bytes = json_value::parse(&format!("{{\"{key}\":7}}"), &mut input_work).unwrap();
    let base_bytes = ledger.live.get();
    assert!(base_bytes >= bytes.len());

    let mut finished = Work::new(&ledger);
    let result = path
        .evaluate(&[Some(json_item(&bytes))], &mut finished)
        .unwrap();
    assert_eq!(
        result
            .items()
            .iter()
            .copied()
            .map(integer)
            .collect::<Vec<_>>(),
        [7]
    );
    assert!(finished.steps > 256);
    drop(result);
    assert_eq!(ledger.live.get(), base_bytes);

    let mut interrupted = Work::new(&ledger);
    interrupted.stop_at = Some(finished.steps / 2);
    assert!(matches!(
        path.evaluate(&[Some(json_item(&bytes))], &mut interrupted),
        Err(PathEvaluationError::Host(KernelFailure::Cancelled))
    ));
    assert_eq!(interrupted.stop_at, Some(interrupted.steps));
    assert_eq!(ledger.live.get(), base_bytes);
    assert!(matches!(
        Node::from_root(&bytes).unwrap().kind(),
        Ok(Kind::Object(_))
    ));
    drop(bytes);
    drop(input_work);
    assert_eq!(ledger.live.get(), 0);
}

/// A JSON_TABLE path over a JSON document and `integers` PASSING values, with
/// the children combined as an omitted plan does.
fn items_call(
    mode: JsonPathMode,
    nodes: Vec<JsonPathNode>,
    integers: usize,
    on_error: JsonPathItemsError,
    children: Vec<JsonPathCall>,
) -> Result<JsonPathCall, JsonPathContractError> {
    let rows = match children.len() {
        0 => None,
        1 => Some(JsonPathRows::Path),
        count => Some(JsonPathRows::Union(vec![JsonPathRows::Path; count].into())),
    };
    let nested = rows.map(|rows| JsonPathNesting { outer: true, rows });
    planned_call(mode, nodes, integers, on_error, nested, children)
}

fn planned_call(
    mode: JsonPathMode,
    nodes: Vec<JsonPathNode>,
    integers: usize,
    on_error: JsonPathItemsError,
    nested: Option<JsonPathNesting>,
    children: Vec<JsonPathCall>,
) -> Result<JsonPathCall, JsonPathContractError> {
    let policy = JsonPathPolicy::Items { on_error, nested };
    let mut work = CompileCheckpoints::try_new(
        crate::binding_test_control(),
        CompilePhase::FunctionSpecialization,
    )
    .unwrap();
    JsonPathCall::try_new(
        JsonPathCallParts {
            mode,
            inputs: path_inputs(integers),
            nodes: nodes.into_boxed_slice(),
            // A tree that names too many paths has no type of its own.
            result_type: super::path_items_type(&policy, &children)
                .unwrap_or_else(|_| FunctionValueType::new(DataType::LargeBinary, true)),
            policy,
            children: children.into(),
        },
        ValueTypeStorageLifetime::pure(),
        &mut work,
    )
}

fn wildcard_nodes() -> Vec<JsonPathNode> {
    vec![node(0, JsonPathStep::Context), node(0, array(0, &[]))]
}

fn member_wildcard_nodes(name: &str) -> Vec<JsonPathNode> {
    vec![
        node(0, JsonPathStep::Context),
        node(0, member(0, name)),
        node(0, array(1, &[])),
    ]
}

/// Evaluate a path tree, naming the kind of the row error it refuses with.
fn select<'l>(
    path: &PreparedJsonPath,
    inputs: &[Option<PathItem<'_>>],
    work: &mut Work<'l>,
) -> Result<Result<super::PathItems<Grant<'l>>, &'static str>, KernelFailure> {
    path.evaluate_items(inputs, work, &mut |error, _| {
        Ok(match error {
            super::PathItemsError::Path(_) => "path",
            super::PathItemsError::Output(_) => "output",
        })
    })
}

fn item_text(value: &[u8]) -> String {
    match Node::from_root(value).unwrap().kind().unwrap() {
        Kind::Null => "null".into(),
        Kind::Scalar(scalar) => format!("{scalar:?}"),
        Kind::Array(array) => format!("array {}", array.len()),
        Kind::Object(object) => format!("object {}", object.len()),
    }
}

#[test]
fn path_items_keep_their_boundaries_types_and_reservations() {
    let texts = |items: &super::PathItems<Grant<'_>>| -> Vec<String> {
        let values = items.rows.iter().filter_map(|row| row.value.as_ref());
        values
            .map(|(_, value)| item_text(value.as_bytes()))
            .collect()
    };
    let empty_on_error = JsonPathItemsError::Empty;
    let wildcard = prepared(
        items_call(
            JsonPathMode::Lax,
            wildcard_nodes(),
            0,
            empty_on_error,
            vec![],
        )
        .unwrap(),
    );
    let ledger = Ledger::default();
    let mut input_work = Work::new(&ledger);
    let bytes = json_value::parse(r#"[1,null,"x",[2,3],{"a":4}]"#, &mut input_work).unwrap();
    let empty = json_value::parse("[]", &mut input_work).unwrap();
    let base = ledger.live.get();
    let total = {
        let mut work = Work::new(&ledger);
        let items = select(&wildcard, &[Some(json_item(&bytes))], &mut work)
            .unwrap()
            .unwrap();
        // A selected array stays one item; it is not spread into its elements.
        assert_eq!(
            texts(&items),
            ["Integer(1)", "null", "String(\"x\")", "array 2", "object 1"]
        );
        assert!(items.rows.iter().all(|row| row.arrays.is_empty()));
        let values = items.rows.iter().filter_map(|row| row.value.as_ref());
        let encoded: usize = values.map(|(_, value)| value.as_bytes().len()).sum();
        assert!(ledger.live.get() >= base + encoded);
        let total = work.steps;
        let none = select(&wildcard, &[Some(json_item(&empty))], &mut work)
            .unwrap()
            .unwrap();
        assert!(none.rows.is_empty());
        total
    };
    assert_eq!(ledger.live.get(), base);

    // A typed parameter keeps its scalar type inside the item.
    let parameter = prepared(
        items_call(
            JsonPathMode::Lax,
            vec![node(0, JsonPathStep::Parameter(1))],
            1,
            empty_on_error,
            vec![],
        )
        .unwrap(),
    );
    {
        let mut work = Work::new(&ledger);
        let date = PathItem::Scalar(Scalar::Date(19_000));
        let items = select(
            &parameter,
            &[Some(json_item(&bytes)), Some(date)],
            &mut work,
        )
        .unwrap()
        .unwrap();
        assert_eq!(texts(&items), [format!("{:?}", Scalar::Date(19_000))]);
    }

    for stop_at in 1..=total {
        let mut work = Work::new(&ledger);
        work.stop_at = Some(stop_at);
        assert!(matches!(
            select(&wildcard, &[Some(json_item(&bytes))], &mut work),
            Err(KernelFailure::Cancelled)
        ));
    }
    assert_eq!(ledger.live.get(), base);
}

/// Each row as `first field:position item[array|array]`.
fn row_texts(items: &super::PathItems<Grant<'_>>) -> String {
    let rows: Vec<_> = items
        .rows
        .iter()
        .map(|row| {
            let arrays: Vec<_> = row.arrays.iter().map(row_texts).collect();
            let value = row
                .value
                .as_ref()
                .map(|(position, value)| format!("{position} {}", item_text(value.as_bytes())));
            let value = value.unwrap_or_default();
            format!("{}:{value}[{}]", row.first, arrays.join("|"))
        })
        .collect();
    rows.join(",")
}

#[test]
fn nested_paths_read_each_parent_item_in_declaration_order() {
    use JsonPathItemsError::{Empty, Error};
    let children = |on_error| {
        let leaf = items_call(JsonPathMode::Lax, wildcard_nodes(), 0, on_error, vec![]).unwrap();
        vec![
            items_call(
                JsonPathMode::Lax,
                member_wildcard_nodes("a"),
                0,
                on_error,
                vec![leaf],
            )
            .unwrap(),
            // A missing member fails only this path.
            items_call(
                JsonPathMode::Strict,
                member_wildcard_nodes("b"),
                0,
                on_error,
                vec![],
            )
            .unwrap(),
        ]
    };
    let nested = |on_error| {
        let nodes = wildcard_nodes();
        prepared(items_call(JsonPathMode::Lax, nodes, 0, on_error, children(on_error)).unwrap())
    };
    let ledger = Ledger::default();
    let mut input_work = Work::new(&ledger);
    let document = r#"[{"a":[[1,2],null],"b":[3]},{"b":[]},{"a":[4]},{}]"#;
    let bytes = json_value::parse(document, &mut input_work).unwrap();
    let base = ledger.live.get();
    let input = [Some(json_item(&bytes))];

    let lenient = nested(Empty);
    let total = {
        let mut work = Work::new(&ledger);
        let items = select(&lenient, &input, &mut work).unwrap().unwrap();
        assert_eq!(
            row_texts(&items),
            "0:1 object 2[\
                0:1 array 2[0:1 Integer(1)[],0:2 Integer(2)[]],\
                0:2 null[0:1 null[]],\
                3:1 Integer(3)[]],\
             0:2 object 1[],\
             0:3 object 1[0:1 Integer(4)[0:1 Integer(4)[]]],\
             0:4 object 0[]"
        );
        work.steps
    };
    assert_eq!(ledger.live.get(), base);
    {
        let mut work = Work::new(&ledger);
        assert_eq!(
            select(&nested(Error), &input, &mut work).unwrap().err(),
            Some("path")
        );
    }
    assert_eq!(ledger.live.get(), base);
    for stop_at in 1..=total {
        let mut work = Work::new(&ledger);
        work.stop_at = Some(stop_at);
        assert!(matches!(
            select(&lenient, &input, &mut work),
            Err(KernelFailure::Cancelled)
        ));
    }
    assert_eq!(ledger.live.get(), base);

    // A child repeats its parent's policy and reads nothing but the item.
    for child in [
        items_call(JsonPathMode::Lax, wildcard_nodes(), 0, Error, vec![]),
        items_call(JsonPathMode::Lax, wildcard_nodes(), 1, Empty, vec![]),
    ] {
        assert!(matches!(
            items_call(
                JsonPathMode::Lax,
                wildcard_nodes(),
                0,
                Empty,
                vec![child.unwrap()]
            ),
            Err(JsonPathContractError::ChildPath)
        ));
    }
}

#[test]
fn plans_drop_items_and_stop_cross_products_at_the_first_empty_factor() {
    use JsonPathItemsError::{Empty, Error};
    use JsonPathRows::{Cross, Path, Union};
    let leaf = |mode, name: &str, on_error| {
        items_call(mode, member_wildcard_nodes(name), 0, on_error, vec![]).unwrap()
    };
    let plan = |outer, rows, on_error, children: Vec<JsonPathCall>| {
        let nested = Some(JsonPathNesting { outer, rows });
        let nodes = wildcard_nodes();
        planned_call(JsonPathMode::Lax, nodes, 0, on_error, nested, children)
    };
    let lax = |names: &[&str]| -> Vec<_> {
        names
            .iter()
            .map(|name| leaf(JsonPathMode::Lax, name, Error))
            .collect()
    };
    let ledger = Ledger::default();
    let mut input_work = Work::new(&ledger);
    let document = r#"[{"a":[1],"b":[2,3]},{"a":[4]},{"b":[5],"c":[6]}]"#;
    let bytes = json_value::parse(document, &mut input_work).unwrap();
    let base = ledger.live.get();
    let input = [Some(json_item(&bytes))];
    let text = |path: JsonPathCall| {
        let mut work = Work::new(&ledger);
        let selected = select(&prepared(path), &input, &mut work).unwrap();
        selected.map(|items| row_texts(&items))
    };

    let cross = || Cross([Path, Path].into());
    assert_eq!(
        text(plan(true, cross(), Error, lax(&["a", "b"])).unwrap()).unwrap(),
        "0:1 object 2[0:1 Integer(1)[]|0:1 Integer(2)[],0:2 Integer(3)[]],\
         0:2 object 1[],0:3 object 2[]"
    );
    // INNER drops items but keeps the positions of the remaining ones.
    let union = || Union([Path, cross()].into());
    assert_eq!(
        text(plan(false, union(), Error, lax(&["c", "a", "b"])).unwrap()).unwrap(),
        "0:1 object 2[2:[0:1 Integer(1)[]|0:1 Integer(2)[],0:2 Integer(3)[]]],\
         0:3 object 2[0:1 Integer(6)[]]"
    );
    // A factor after an empty one is not evaluated, so it cannot fail.
    let strict = || leaf(JsonPathMode::Strict, "missing", Error);
    let none = || leaf(JsonPathMode::Lax, "missing", Error);
    assert_eq!(
        text(plan(false, cross(), Error, vec![none(), strict()]).unwrap()),
        Ok(String::new())
    );
    assert_eq!(
        text(plan(false, cross(), Error, vec![strict(), none()]).unwrap()),
        Err("path")
    );
    assert_eq!(
        text(plan(false, union(), Error, vec![strict(), none(), none()]).unwrap()),
        Err("path")
    );
    assert_eq!(ledger.live.get(), base);

    // The combination names every child once and its groups are flat.
    for (rows, children) in [
        (Path, vec![]),
        (cross(), lax(&["a"])),
        (Cross([Path].into()), lax(&["a"])),
        (Cross([cross(), Path].into()), lax(&["a", "b", "c"])),
        (Path, vec![leaf(JsonPathMode::Lax, "a", Empty)]),
    ] {
        assert!(matches!(
            plan(true, rows, Error, children),
            Err(JsonPathContractError::ChildPath)
        ));
    }
}
