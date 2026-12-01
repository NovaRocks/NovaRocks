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

use super::*;

const DICTIONARY: &[u8] = &[1, 2, 0, 1, 2, b'a', b'b'];
// The names are sorted. The array for a comes after the integer for b.
const REORDERED_OBJECT: &[u8] = &[2, 2, 0, 1, 2, 0, 8, 12, 9, 3, 1, 0, 2, 12, 3];

#[test]
fn names_select_exact_children_in_nonmonotonic_object() {
    let root = VariantRef::from_parts(DICTIONARY, REORDERED_OBJECT).unwrap();
    let ValueKind::Object(object) = root.value().kind() else {
        panic!("expected object");
    };
    assert_eq!(object.child_range(0).unwrap(), Some(9..15));
    assert_eq!(object.child_range(1).unwrap(), Some(7..9));
    let b = root
        .field_observed("b", |_| Ok::<_, VariantError>(()))
        .unwrap()
        .unwrap();
    assert_eq!(b.value().bytes(), &[12, 9]);
    assert!(matches!(
        b.value().kind(),
        ValueKind::Primitive(Primitive::Int8(9))
    ));
    let a = root
        .field_observed("a", |_| Ok::<_, VariantError>(()))
        .unwrap()
        .unwrap();
    assert_eq!(a.element(0).unwrap().unwrap().value().bytes(), &[12, 3]);
    assert!(a.element(1).unwrap().is_none());
    assert!(
        root.field_observed("A", |_| Ok::<_, VariantError>(()))
            .unwrap()
            .is_none()
    );

    let mut envelope = Vec::new();
    for segment in b.envelope().unwrap().segments() {
        envelope.extend_from_slice(segment);
    }
    let result = VariantRef::from_serialized(&envelope).unwrap();
    assert_eq!(result.dictionary().bytes(), DICTIONARY);
    assert_eq!(result.value().bytes(), &[12, 9]);
}

#[test]
fn roots_and_selected_offsets_are_checked() {
    assert!(VariantRef::from_parts(&EMPTY_METADATA, &[0, 0]).is_err());
    assert!(VariantRef::from_parts(&[], &[0]).is_err());
    assert!(VariantRef::from_parts(&EMPTY_METADATA, &[]).is_err());
    assert!(VariantRef::from_serialized(&[4, 0, 0, 0, 1, 0, 0, 0, 0]).is_err());

    let mut object = REORDERED_OBJECT.to_vec();
    object[4] = 8;
    let root = VariantRef::from_parts(DICTIONARY, &object).unwrap();
    let ValueKind::Object(object) = root.value().kind() else {
        panic!("expected object");
    };
    assert!(object.child(0).is_err());

    let root = VariantRef::from_parts(&EMPTY_METADATA, &[3, 1, 0, 2, 0, 0]).unwrap();
    assert!(root.element(0).is_err());
}

#[test]
fn selected_text_reports_utf8_and_work_refusals() {
    let root = VariantRef::from_parts(&EMPTY_METADATA, &[5, 0xff]).unwrap();
    let ValueKind::Primitive(text) = root.value().kind() else {
        panic!("expected text");
    };
    assert!(matches!(text.as_text(), Err(VariantError::Utf8(_))));

    let metadata = [1, 1, 0, 1, 0xff];
    let root = VariantRef::from_parts(&metadata, &[2, 1, 0, 0, 1, 0]).unwrap();
    assert!(matches!(
        root.field_observed("a", |_| Ok::<_, VariantError>(())),
        Err(VariantError::Utf8(_))
    ));

    #[derive(Debug, PartialEq, Eq)]
    enum Stop {
        Cancelled,
        Format(VariantError),
    }
    impl From<VariantError> for Stop {
        fn from(error: VariantError) -> Self {
            Self::Format(error)
        }
    }
    let root = VariantRef::from_parts(DICTIONARY, REORDERED_OBJECT).unwrap();
    let result = root.field_observed("a", |_| Err(Stop::Cancelled));
    assert!(matches!(result, Err(Stop::Cancelled)));
}

#[test]
fn width_is_limited_by_the_envelope_field() {
    let width: u32 = 18_000_000;
    let mut bytes = vec![16 << 2];
    bytes.extend(width.to_le_bytes());
    bytes.resize(5 + width as usize, b'x');
    let root = VariantRef::from_parts(&EMPTY_METADATA, &bytes).unwrap();
    let ValueKind::Primitive(text) = root.value().kind() else {
        panic!("expected text");
    };
    assert_eq!(text.as_text().unwrap().unwrap().len(), width as usize);

    let failure = envelope_size(3, u32::MAX as usize).unwrap_err();
    let fact = failure.failure_fact();
    assert_eq!(fact.class(), FailureClass::Representation);
    let extent = fact.representation().unwrap();
    assert_eq!(extent.required, Some(MAX_PAYLOAD + 3));
    assert_eq!(extent.extent_limit, Some(MAX_PAYLOAD));
}
