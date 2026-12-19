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

//! Inspect the writer-only nullability comparison, internal metadata limits and canonical key sort.

use super::*;
use crate::testkit::{
    OriginalControl, causes,
    layout::{complete, typed_fixture, value},
};
use arrow_schema::{DataType, Field};
use novarocks_scalar_types::{ValueKind, ValueLogicalType};

#[test]
fn writer_projection_preserves_complete_channels_with_independent_root_null_obligations() {
    fn list(kind: ValueKind, child_nullable: bool, nullable: bool) -> TypedValueBinding {
        complete(
            value(ValueKind::List(value(kind, child_nullable)), nullable),
            &DataType::List(Arc::new(Field::new(
                "item",
                DataType::LargeBinary,
                child_nullable,
            ))),
        )
    }
    fn declared(
        binding: TypedValueBinding,
        name: &str,
        slot: u32,
        unique: Option<i32>,
    ) -> StaticLayout {
        let schema = Arc::new(Schema::new(vec![Field::new(
            name,
            binding.data_type().clone(),
            binding.nullable(),
        )]));
        typed_fixture(
            schema,
            Arc::from([SlotId::new(slot)]),
            vec![(binding, unique)],
            &OriginalControl::default(),
        )
        .unwrap()
    }
    let execution = declared(
        list(ValueKind::Nominal(ValueLogicalType::Json), false, true),
        "document",
        1,
        Some(9),
    );
    let connector = declared(
        list(ValueKind::Nominal(ValueLogicalType::Json), false, false),
        "document",
        1,
        Some(9),
    );
    assert_ne!(
        execution.identity().unwrap(),
        connector.identity().unwrap(),
        "the exact public/exchange identity is unchanged"
    );
    assert!(
        !execution.typed_projection_matches(&[], &connector).unwrap(),
        "ordinary projected ports keep exact root NULL guarantees"
    );
    assert!(
        execution.writer_projection_matches(&connector).unwrap(),
        "the connector's NOT NULL remains a separate runtime row obligation"
    );
    assert!(connector.writer_projection_matches(&execution).unwrap());
    for wrong in [
        declared(
            list(ValueKind::Binary, false, false),
            "document",
            1,
            Some(9),
        ),
        declared(
            list(ValueKind::Nominal(ValueLogicalType::Json), true, false),
            "document",
            1,
            Some(9),
        ),
        declared(
            list(ValueKind::Nominal(ValueLogicalType::Json), false, false),
            "renamed",
            1,
            Some(9),
        ),
        declared(
            list(ValueKind::Nominal(ValueLogicalType::Json), false, false),
            "document",
            2,
            Some(9),
        ),
        declared(
            list(ValueKind::Nominal(ValueLogicalType::Json), false, false),
            "document",
            1,
            Some(10),
        ),
    ] {
        assert!(
            !execution.writer_projection_matches(&wrong).unwrap(),
            "logical domain, child NULL, names, slot identity and unique identity remain exact"
        );
    }
    let control = OriginalControl::default();
    assert!(
        execution
            .writer_projection_matches_for_compile(&connector, &control)
            .unwrap()
    );
    let trace = control.trace.lock().unwrap().clone();
    assert!(!trace.is_empty());
    for cause in causes() {
        for prefix in 0..trace.len() {
            let stopped = OriginalControl {
                stop: Some((prefix, cause.clone())),
                ..OriginalControl::default()
            };
            assert_eq!(
                execution.writer_projection_matches_for_compile(&connector, &stopped),
                Err(LayoutCompileError::Control(cause.clone()))
            );
            assert_eq!(
                stopped.trace.lock().unwrap().as_slice(),
                &trace[..=prefix],
                "the original first control cause has no trailing comparison/footer"
            );
        }
    }
}

#[test]
fn rejects_unbounded_expanded_schema_profile() {
    let mut item = value(ValueKind::String, true);
    let mut carrier = DataType::Utf8;
    for _ in 1..MAX_SLOT_METADATA_DEPTH {
        item = value(ValueKind::List(item), true);
        carrier = DataType::List(Arc::new(Field::new("item", carrier, true)));
    }
    let count = MAX_SLOT_METADATA_NODES / MAX_SLOT_METADATA_DEPTH + 1;
    let binding = complete(item, &carrier);
    let roots = vec![(binding, None); count];
    let original_source = Arc::new(Schema::new(
        (0..count)
            .map(|i| Field::new(format!("v{i}"), DataType::Utf8, true))
            .collect::<Vec<_>>(),
    ));
    let slots: Arc<[SlotId]> = Arc::from(
        (0..count)
            .map(|i| SlotId::new(i as u32))
            .collect::<Vec<_>>(),
    );
    let control = OriginalControl::default();
    assert!(matches!(
        typed_fixture(
            original_source.clone(),
            slots.clone(),
            roots.clone(),
            &control
        ),
        Err(LayoutCompileError::Layout(
            LayoutError::ValueBindingMismatch
        ))
    ));
    let schema = Arc::new(Schema::new(
        (0..count)
            .map(|i| Field::new(format!("v{i}"), carrier.clone(), true))
            .collect::<Vec<_>>(),
    ));
    let result = typed_fixture(schema, slots, roots, &control);
    assert!(matches!(
        result,
        Err(LayoutCompileError::Layout(
            LayoutError::TooManyMetadataNodes
        ))
    ));
    assert_eq!(original_source.fields().len(), count);
}

#[test]
fn compile_layout_canonical_key_sort_has_independent_lexical_oracle_and_control() {
    let prefix = "a".repeat(300);
    let keys = [
        format!("{prefix}z"),
        "".into(),
        "é".into(),
        format!("{prefix}a"),
        "b".into(),
    ];
    let mut expected = keys.to_vec();
    expected.sort();
    let entries = || {
        keys.iter()
            .cloned()
            .map(|key| (key, serde_json::Value::Null))
            .collect::<Vec<_>>()
    };
    let baseline = OriginalControl::default();
    let mut actual = entries();
    compile(&baseline, |work| sort_entries(&mut actual, work)).unwrap();
    assert_eq!(
        actual
            .iter()
            .map(|entry| entry.0.clone())
            .collect::<Vec<_>>(),
        expected
    );
    let trace = baseline.trace.lock().unwrap().clone();
    let quantum = trace.iter().position(|(_, units)| *units == 256).unwrap();
    for cause in causes() {
        let control = OriginalControl {
            trace: Default::default(),
            stop: Some((quantum, cause.clone())),
        };
        assert_eq!(
            compile(&control, |work| sort_entries(&mut entries(), work)),
            Err(LayoutCompileError::Control(cause))
        );
        assert_eq!(*control.trace.lock().unwrap(), trace[..=quantum]);
    }
}
