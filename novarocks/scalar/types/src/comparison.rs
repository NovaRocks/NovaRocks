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

use arrow_schema::DataType;

use crate::{
    CharacterKind, CharacterType, TemporalType, ValueKind, ValueLogicalType, ValueTypeError,
    ValueTypeRef,
};

pub const JSON_GROUP_REPRESENTATIVE_NAME: &str = "__json_group_representative";
pub const JSON_GROUP_REPRESENTATIVE_ID: &str = "builtin.aggregate/__json_group_representative/v1";

/// Relations used for complete, typed values. SQL equality can be unknown.
/// Identity is a total equivalence, including for NULL and NaN.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyRelation {
    Equal,
    Identical,
}

/// A nested MAP lookup can be indeterminate even when its result is consumed
/// by a larger comparison that can still prove inequality.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyComparison {
    True,
    False,
    Unknown,
    Indeterminate,
}

impl From<bool> for KeyComparison {
    fn from(value: bool) -> Self {
        if value { Self::True } else { Self::False }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UnsupportedKeyType {
    Json,
    Variant,
    Nominal(ValueLogicalType),
    Scalar,
    Union,
}

/// Leaf interpretation comes from the complete value declaration. A physical
/// byte width or an Arrow field annotation never assigns nominal semantics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyLeaf {
    Null,
    Boolean,
    Signed,
    Float32,
    Float64,
    Decimal128,
    Decimal256,
    Bytes,
    Number,
    Json,
    Character(CharacterType),
    FixedBytes,
    Variant,
    Temporal(TemporalType),
}

pub fn key_leaf(ty: &ValueTypeRef) -> Result<Option<KeyLeaf>, UnsupportedKeyType> {
    key_leaf_in_relation(ty, false)
}

/// Classify a leaf for a caller that explicitly supplies JSON key preparation.
pub fn key_leaf_with_json(ty: &ValueTypeRef) -> Result<Option<KeyLeaf>, UnsupportedKeyType> {
    key_leaf_in_relation(ty, true)
}

fn key_leaf_in_relation(
    ty: &ValueTypeRef,
    admits_json: bool,
) -> Result<Option<KeyLeaf>, UnsupportedKeyType> {
    let leaf = match ty.kind() {
        ValueKind::List(_)
        | ValueKind::FixedSizeList { .. }
        | ValueKind::Struct(_)
        | ValueKind::Map { .. } => return Ok(None),
        ValueKind::Union(_) => return Err(UnsupportedKeyType::Union),
        ValueKind::String | ValueKind::Binary => KeyLeaf::Bytes,
        ValueKind::BoundedCharacter(character) => KeyLeaf::Character(*character),
        ValueKind::Temporal(temporal) => KeyLeaf::Temporal(*temporal),
        ValueKind::Nominal(
            ValueLogicalType::LargeInt | ValueLogicalType::Uuid | ValueLogicalType::IpAddress,
        ) => KeyLeaf::FixedBytes,
        ValueKind::Nominal(ValueLogicalType::Color) => KeyLeaf::Signed,
        ValueKind::Nominal(ValueLogicalType::Number) => KeyLeaf::Number,
        ValueKind::Nominal(ValueLogicalType::Json) if admits_json => KeyLeaf::Json,
        ValueKind::Nominal(ValueLogicalType::Json) => return Err(UnsupportedKeyType::Json),
        ValueKind::Nominal(ValueLogicalType::Variant) => return Err(UnsupportedKeyType::Variant),
        ValueKind::Nominal(nominal) => return Err(UnsupportedKeyType::Nominal(*nominal)),
        ValueKind::Scalar(carrier) => match carrier {
            DataType::Null => KeyLeaf::Null,
            DataType::Boolean => KeyLeaf::Boolean,
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::Timestamp(_, _) => KeyLeaf::Signed,
            DataType::Float32 => KeyLeaf::Float32,
            DataType::Float64 => KeyLeaf::Float64,
            DataType::Decimal128(_, _) => KeyLeaf::Decimal128,
            DataType::Decimal256(_, _) => KeyLeaf::Decimal256,
            DataType::FixedSizeBinary(_) => KeyLeaf::FixedBytes,
            _ => return Err(UnsupportedKeyType::Scalar),
        },
    };
    Ok(Some(leaf))
}

/// Ordering depends on the full declaration, including children that a
/// particular input batch might never reach (for example, an empty ARRAY).
pub fn is_orderable_observed<E>(
    ty: &ValueTypeRef,
    mut observe: impl FnMut(usize) -> Result<(), E>,
) -> Result<bool, E> {
    fn visit<E>(
        ty: &ValueTypeRef,
        observe: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<bool, E> {
        observe(1)?;
        // COLOR supports equality on its signed key, but has no SQL ordering.
        if matches!(ty.kind(), ValueKind::Nominal(ValueLogicalType::Color)) {
            return Ok(false);
        }
        match key_leaf(ty) {
            Ok(Some(_)) => return Ok(true),
            Err(_) => return Ok(false),
            Ok(None) if matches!(ty.kind(), ValueKind::Map { .. }) => return Ok(false),
            Ok(None) => {}
        }
        for index in 0..ty.child_count() {
            if !visit(ty.child_type_at(index).expect("declared child"), observe)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
    visit(ty, &mut observe)
}

impl KeyRelation {
    /// Validate the entire typed domain independently of any sampled values.
    /// The nested result keeps capability refusal separate from caller control.
    pub fn validate_type_observed<E>(
        self,
        ty: &ValueTypeRef,
        observe: impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Result<(), UnsupportedKeyType>, E> {
        validate_relation_type_observed(ty, false, false, false, observe)
            .map(|result| result.map(|_| ()))
    }

    /// Admit Variant value leaves while retaining the original MAP key domain.
    pub fn validate_with_variant_leaves_observed<E>(
        self,
        ty: &ValueTypeRef,
        variant_leaves: bool,
        observe: impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Result<(), UnsupportedKeyType>, E> {
        validate_relation_type_observed(ty, false, variant_leaves, false, observe)
            .map(|result| result.map(|_| ()))
    }

    /// Admit JSON leaves in value positions and report whether one is present.
    /// MAP keys retain their original type domain at every nesting depth.
    pub fn validate_type_with_json_observed<E>(
        self,
        ty: &ValueTypeRef,
        observe: impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Result<bool, UnsupportedKeyType>, E> {
        validate_relation_type_observed(ty, true, false, false, observe)
    }

    /// SQL comparison has independent authors for JSON and Variant value leaves.
    pub fn validate_with_json_and_variant_leaves_observed<E>(
        self,
        ty: &ValueTypeRef,
        observe: impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Result<bool, UnsupportedKeyType>, E> {
        validate_relation_type_observed(ty, true, true, false, observe)
    }

    /// Collection kernels supply both comparison and hashing for nominal leaves,
    /// including the keys of a MAP used as an element.
    pub fn validate_collection_key_observed<E>(
        self,
        ty: &ValueTypeRef,
        observe: impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Result<bool, UnsupportedKeyType>, E> {
        validate_relation_type_observed(ty, true, true, true, observe)
    }
}

fn validate_relation_type_observed<E>(
    ty: &ValueTypeRef,
    admits_json: bool,
    admits_variant: bool,
    nested_keys: bool,
    mut observe: impl FnMut(usize) -> Result<(), E>,
) -> Result<Result<bool, UnsupportedKeyType>, E> {
    fn visit<E>(
        ty: &ValueTypeRef,
        admits_json: bool,
        admits_variant: bool,
        nested_keys: bool,
        observe: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Result<bool, UnsupportedKeyType>, E> {
        observe(1)?;
        match key_leaf_in_relation(ty, admits_json) {
            Ok(Some(leaf)) => return Ok(Ok(leaf == KeyLeaf::Json)),
            Err(UnsupportedKeyType::Variant) if admits_variant => return Ok(Ok(false)),
            Err(error) => return Ok(Err(error)),
            Ok(None) => {}
        }
        let mut has_json = false;
        for index in 0..ty.child_count() {
            let map_key = !nested_keys && index == 0 && matches!(ty.kind(), ValueKind::Map { .. });
            let result = visit(
                ty.child_type_at(index).expect("declared child"),
                admits_json && !map_key,
                admits_variant && !map_key,
                nested_keys,
                observe,
            )?;
            match result {
                Ok(child_has_json) => has_json |= child_has_json,
                Err(error) => return Ok(Err(error)),
            };
        }
        Ok(Ok(has_json))
    }

    visit(ty, admits_json, admits_variant, nested_keys, &mut observe)
}

/// Compare the complete value domains consumed by an already selected
/// relation. The values retain independent layout and NULL declarations.
/// ROW comparisons address fields by their position.
pub fn key_domains_match_observed<E: From<ValueTypeError>>(
    left: &ValueTypeRef,
    right: &ValueTypeRef,
    mut observe: impl FnMut(usize) -> Result<(), E>,
) -> Result<bool, E> {
    fn matches<E: From<ValueTypeError>>(
        left: &ValueTypeRef,
        right: &ValueTypeRef,
        observe: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<bool, E> {
        observe(1)?;
        let local = match (left.kind(), right.kind()) {
            (ValueKind::List(_), ValueKind::List(_))
            | (ValueKind::Map { .. }, ValueKind::Map { .. }) => true,
            (
                ValueKind::FixedSizeList { length: a, .. },
                ValueKind::FixedSizeList { length: b, .. },
            ) => a == b,
            (ValueKind::Struct(a), ValueKind::Struct(b)) => a.len() == b.len(),
            (ValueKind::Scalar(a), ValueKind::Scalar(b)) => {
                crate::arrow_data_types_equal_borrowed_observed(a, b, || observe(1))?
            }
            (ValueKind::Temporal(a), ValueKind::Temporal(b)) => a == b,
            (ValueKind::BoundedCharacter(a), ValueKind::BoundedCharacter(b)) => a == b,
            (ValueKind::Nominal(a), ValueKind::Nominal(b)) => a == b,
            (ValueKind::String, ValueKind::String) | (ValueKind::Binary, ValueKind::Binary) => true,
            _ => false,
        };
        if !local {
            return Ok(false);
        }
        for index in 0..left.child_count() {
            if !matches(
                left.child_type_at(index).expect("checked shape"),
                right.child_type_at(index).expect("checked shape"),
                observe,
            )? {
                return Ok(false);
            }
        }
        Ok(true)
    }
    matches(left, right, &mut observe)
}

/// The key bytes for an already validated character value. CHAR removes
/// trailing U+0020 padding. VARCHAR retains all source bytes.
pub fn key_character_bytes_observed<E>(
    character: CharacterType,
    mut bytes: &[u8],
    mut observe: impl FnMut(usize) -> Result<(), E>,
) -> Result<&[u8], E> {
    if character.kind() == CharacterKind::Varchar {
        return Ok(bytes);
    }
    while !bytes.is_empty() {
        let block = bytes.len().min(64 * 1024);
        observe(block)?;
        if let Some(last) = bytes[bytes.len() - block..]
            .iter()
            .rposition(|&byte| byte != b' ')
        {
            return Ok(&bytes[..bytes.len() - block + last + 1]);
        }
        bytes = &bytes[..bytes.len() - block];
    }
    Ok(bytes)
}

/// The common `IDENTICAL` float leaf of the existing grouping and map domains.
pub fn canonical_f64_bits(value: f64) -> u64 {
    if value.is_nan() {
        0x7ff8_0000_0000_0000
    } else if value == 0.0 {
        0
    } else {
        value.to_bits()
    }
}

/// See [`canonical_f64_bits`].
pub fn canonical_f32_bits(value: f32) -> u32 {
    if value.is_nan() {
        0x7fc0_0000
    } else if value == 0.0 {
        0
    } else {
        value.to_bits()
    }
}

/// Frozen ordinary scalar operation; never interpreted from a runtime name.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ComparisonOperator {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}
impl ComparisonOperator {
    pub fn apply(self, ordering: std::cmp::Ordering) -> bool {
        match self {
            Self::Eq => ordering == std::cmp::Ordering::Equal,
            Self::Ne => ordering != std::cmp::Ordering::Equal,
            Self::Lt => ordering == std::cmp::Ordering::Less,
            Self::Le => ordering != std::cmp::Ordering::Greater,
            Self::Gt => ordering == std::cmp::Ordering::Greater,
            Self::Ge => ordering != std::cmp::Ordering::Less,
        }
    }
    pub fn is_ordering(self) -> bool {
        matches!(self, Self::Lt | Self::Le | Self::Gt | Self::Ge)
    }
}

/// The equality relation proved by the author of an extracted join key.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum JoinKeyMatch {
    Grouping,
    IeeeFloat,
    /// Ordinary equality between two explicitly prepared JSON keys.
    JsonCanonical,
    VariantV1,
}

pub const JSON_CANONICAL_VIEW_FUNCTION_ID: &str = "builtin.scalar/__json_canonical_key_view/v1";

impl JoinKeyMatch {
    pub fn supports(
        self,
        carrier: &DataType,
        domain: crate::ValueLogicalType,
        null_safe: bool,
    ) -> bool {
        match self {
            Self::Grouping => {
                !matches!(domain, ValueLogicalType::Json | ValueLogicalType::Variant)
                    && (null_safe || domain != ValueLogicalType::Number)
            }
            Self::VariantV1 => {
                domain == ValueLogicalType::Variant && carrier == &DataType::LargeBinary
            }
            Self::IeeeFloat => {
                !null_safe
                    && domain == crate::ValueLogicalType::Physical
                    && matches!(carrier, DataType::Float32 | DataType::Float64)
            }
            Self::JsonCanonical => {
                !null_safe
                    && domain == ValueLogicalType::Physical
                    && *carrier == DataType::BinaryView
            }
        }
    }

    pub fn supports_typed(self, input: &crate::FunctionValueType, null_safe: bool) -> bool {
        self.supports(input.data_type(), input.logical_type(), null_safe)
            && (self != Self::Grouping
                || (!input.value_type().contains_json_leaf()
                    && !crate::contains_variant(input.value_type())
                    && (null_safe || !input.value_type().contains_number_leaf())))
    }

    pub const fn supports_null_aware(self) -> bool {
        matches!(self, Self::Grouping | Self::VariantV1)
    }

    /// A membership index hashes one complete key using identity. The probe
    /// handles top-level NULL separately and applies its member predicate to
    /// candidates. This does not grant ordinary JOIN equality to these keys.
    pub fn supports_hash_mark(self, input: &crate::FunctionValueType) -> bool {
        match self {
            Self::Grouping => {
                let Ok(validated) = KeyRelation::Identical
                    .validate_type_observed(input.value_type(), |_| {
                        Ok::<_, std::convert::Infallible>(())
                    });
                validated.is_ok()
            }
            Self::VariantV1 => self.supports_typed(input, false),
            Self::IeeeFloat | Self::JsonCanonical => false,
        }
    }
}

/// Ordered key semantics shared by this release. Direction and NULL placement
/// belong to each key. Optional reductions install a subset of the domain.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum OrderedComparisonAlgorithm {
    /// Compare complete declarations. IEEE zero signs and NaN payloads are
    /// peers, CHAR uses virtual right padding, and temporal values use their
    /// relation key. ARRAY and ROW compare reachable members in order.
    ScalarOrderV1,
}

impl OrderedComparisonAlgorithm {
    pub const fn stable_name(self) -> &'static str {
        match self {
            Self::ScalarOrderV1 => "novarocks.scalar-order.v1",
        }
    }

    pub fn supports_value_type(self, ty: &crate::FunctionValueType) -> bool {
        let Ok(supported) =
            is_orderable_observed(ty.value_type(), |_| Ok::<_, std::convert::Infallible>(()));
        supported
    }

    /// Grouped-state TopN compares plain text bytes and signed scalars.
    pub fn supports_grouped_state_key(self, ty: &crate::FunctionValueType) -> bool {
        if matches!(ty.value_type().kind(), ValueKind::BoundedCharacter(character) if character.kind() == CharacterKind::Char)
        {
            return false;
        }
        let identity = if crate::is_largeint_data_type(ty.data_type()) {
            ty.logical_type() == crate::ValueLogicalType::LargeInt
        } else {
            ty.logical_type() == crate::ValueLogicalType::Physical
        };
        identity && self.supports_order_key(ty.data_type())
    }

    /// Ordered runtime filters interpret a frozen temporal declaration through
    /// its relation key. The declaration distinguishes same-width carriers.
    pub fn supports_runtime_filter_key(self, ty: &crate::FunctionValueType) -> bool {
        match (self, ty.value_type().temporal()) {
            (Self::ScalarOrderV1, Some(temporal)) => temporal.carrier() == *ty.data_type(),
            (_, None) => self.supports_grouped_state_key(ty),
        }
    }

    fn supports_order_key(self, data_type: &DataType) -> bool {
        match self {
            Self::ScalarOrderV1 => {
                matches!(
                    data_type,
                    DataType::Boolean
                        | DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::Utf8
                        | DataType::Utf8View
                        | DataType::Date32
                        | DataType::Timestamp(_, _)
                        | DataType::Decimal128(_, _)
                ) || crate::is_largeint_data_type(data_type)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::DataType;

    use super::OrderedComparisonAlgorithm;

    #[test]
    fn hash_mark_requires_a_complete_typed_identity_domain() {
        use super::JoinKeyMatch;
        use crate::{FunctionValueType, ValueLogicalType};

        let binary = FunctionValueType::new(DataType::Binary, true);
        let large_binary = FunctionValueType::new(DataType::LargeBinary, true);
        let variant = FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            ValueLogicalType::Variant,
        )
        .unwrap();
        assert!(JoinKeyMatch::Grouping.supports_hash_mark(&binary));
        assert!(!JoinKeyMatch::Grouping.supports_hash_mark(&variant));
        assert!(JoinKeyMatch::VariantV1.supports_hash_mark(&variant));
        assert!(!JoinKeyMatch::VariantV1.supports_hash_mark(&large_binary));
        assert!(
            !JoinKeyMatch::IeeeFloat
                .supports_hash_mark(&FunctionValueType::new(DataType::Float64, true))
        );
    }

    #[test]
    fn setdigest_and_arrays_of_setdigest_are_not_orderable_like_binary() {
        use super::*;
        use crate::{FunctionValueType, ValueTypeStorageLifetime};

        let digest = FunctionValueType::try_with_logical_type(
            DataType::Binary,
            true,
            ValueLogicalType::SetDigest,
        )
        .unwrap();
        let array = ValueTypeRef::try_new(
            ValueKind::List(digest.value_type().clone()),
            false,
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap();
        let order = OrderedComparisonAlgorithm::ScalarOrderV1;
        assert!(order.supports_value_type(&FunctionValueType::new(DataType::Binary, true)));
        assert!(!order.supports_value_type(&digest));
        assert!(!is_orderable_observed(&array, |_| Ok::<_, ()>(())).unwrap());
    }

    #[test]
    fn color_equality_does_not_grant_ordering_to_nested_declarations() {
        use super::*;
        use crate::{FunctionValueType, ValueTypeStorageLifetime};

        let color = FunctionValueType::try_with_logical_type(
            DataType::Int32,
            true,
            ValueLogicalType::Color,
        )
        .unwrap();
        let list = ValueTypeRef::try_new(
            ValueKind::List(color.value_type().clone()),
            false,
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap();
        for ty in [color.value_type(), &list] {
            assert_eq!(
                KeyRelation::Equal.validate_type_observed(ty, |_| Ok::<_, ()>(())),
                Ok(Ok(()))
            );
            assert!(!is_orderable_observed(ty, |_| Ok::<_, ()>(())).unwrap());
        }
    }

    #[test]
    fn complete_key_capability_keeps_known_unsupported_nominal_domains() {
        use super::*;
        use crate::{FunctionValueType, ValueTypeStorageLifetime};

        let json = FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            ValueLogicalType::Json,
        )
        .unwrap();
        let inner = ValueTypeRef::try_new(
            ValueKind::List(json.value_type().clone()),
            false,
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap();
        let mut visited = 0;
        let mut observe = |n| {
            visited += n;
            Ok::<_, &str>(())
        };
        assert_eq!(
            KeyRelation::Equal.validate_type_observed(&inner, &mut observe),
            Ok(Err(UnsupportedKeyType::Json))
        );
        assert_eq!(visited, 2);
        assert_eq!(
            KeyRelation::Equal.validate_type_with_json_observed(&inner, |_| Ok::<(), &str>(())),
            Ok(Ok(true))
        );
        let map = ValueTypeRef::try_new(
            ValueKind::Map {
                key: inner,
                value: json.value_type().clone(),
            },
            false,
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap();
        assert_eq!(
            KeyRelation::Identical.validate_type_with_json_observed(&map, |_| Ok::<(), &str>(())),
            Ok(Err(UnsupportedKeyType::Json))
        );
        assert_eq!(
            KeyRelation::Identical.validate_collection_key_observed(&map, |_| Ok::<(), &str>(())),
            Ok(Ok(true))
        );
        assert_eq!(
            KeyRelation::Identical.validate_type_observed(&map, |_| Err("original work")),
            Err("original work")
        );
        let string = FunctionValueType::new(DataType::Utf8, true);
        assert_eq!(key_leaf(string.value_type()), Ok(Some(KeyLeaf::Bytes)));
    }

    #[test]
    fn shared_float_leaves_preserve_the_existing_grouping_bits() {
        use super::*;
        assert_eq!(canonical_f32_bits(-0.0), 0);
        assert_eq!(canonical_f32_bits(f32::from_bits(0xffc0_005a)), 0x7fc0_0000);
        assert_eq!(canonical_f32_bits(-5.0), (-5.0f32).to_bits());
        assert_eq!(canonical_f64_bits(-0.0), 0);
        assert_eq!(
            canonical_f64_bits(f64::from_bits(0xfff8_0000_0000_005a)),
            0x7ff8_0000_0000_0000
        );
        assert_eq!(canonical_f64_bits(-5.0), (-5.0f64).to_bits());
    }

    #[test]
    fn scalar_comparator_has_stable_identity_and_closed_domain() {
        let algorithm = OrderedComparisonAlgorithm::ScalarOrderV1;
        assert_eq!(algorithm.stable_name(), "novarocks.scalar-order.v1");
        assert!(algorithm.supports_order_key(&DataType::Int64));
        assert!(algorithm.supports_order_key(&DataType::Boolean));
        assert!(algorithm.supports_order_key(&DataType::Utf8));
        assert!(algorithm.supports_order_key(&DataType::Utf8View));
        assert!(!algorithm.supports_order_key(&DataType::LargeUtf8));
        assert!(!algorithm.supports_order_key(&DataType::BinaryView));
        assert!(algorithm.supports_order_key(&DataType::Decimal128(18, 4)));
        assert!(
            algorithm.supports_order_key(&DataType::FixedSizeBinary(crate::LARGEINT_BYTE_WIDTH))
        );

        for unsupported in [
            DataType::Float64,
            DataType::UInt64,
            DataType::Binary,
            DataType::Date64,
            DataType::List(arrow_schema::Field::new_list_field(DataType::Int64, false).into()),
        ] {
            assert!(!algorithm.supports_order_key(&unsupported));
        }
    }

    #[test]
    fn ordering_does_not_widen_reduction_or_runtime_filter_eligibility() {
        use crate::{
            CharacterKind, CharacterType, FunctionValueType, ValueKind, ValueLayout, ValueTypeRef,
            ValueTypeStorageLifetime,
        };
        let storage = ValueTypeStorageLifetime::pure();
        let char_type = FunctionValueType::try_from_value(
            ValueTypeRef::try_new(
                ValueKind::BoundedCharacter(CharacterType::new(CharacterKind::Char, 3).unwrap()),
                true,
                storage.clone(),
            )
            .unwrap(),
            ValueLayout::try_new(&DataType::Utf8, storage).unwrap(),
        )
        .unwrap();
        let order = OrderedComparisonAlgorithm::ScalarOrderV1;
        for ty in [char_type, FunctionValueType::new(DataType::Float64, true)] {
            assert!(order.supports_value_type(&ty));
            assert!(!order.supports_runtime_filter_key(&ty));
            assert!(!order.supports_grouped_state_key(&ty));
        }
    }

    #[test]
    fn ordered_runtime_filters_admit_the_typed_temporal_key() {
        use crate::{
            FunctionValueType, TemporalPrecision, TemporalType, ValueKind, ValueLayout,
            ValueTypeRef, ValueTypeStorageLifetime,
        };

        let algorithm = OrderedComparisonAlgorithm::ScalarOrderV1;
        let storage = ValueTypeStorageLifetime::pure();
        for declaration in [
            TemporalType::Timestamp(TemporalPrecision::MICROSECONDS),
            TemporalType::Timestamp(TemporalPrecision::PICOSECONDS),
            TemporalType::TimestampWithTimeZone(TemporalPrecision::PICOSECONDS),
        ] {
            let carrier = declaration.carrier();
            let typed = FunctionValueType::try_from_value(
                ValueTypeRef::try_new(ValueKind::Temporal(declaration), false, storage.clone())
                    .unwrap(),
                ValueLayout::try_new(&carrier, storage.clone()).unwrap(),
            )
            .unwrap();
            assert!(algorithm.supports_runtime_filter_key(&typed));
            if matches!(carrier, DataType::FixedSizeBinary(_)) {
                assert!(algorithm.supports_value_type(&typed));
                assert!(!algorithm.supports_grouped_state_key(&typed));
                let untyped = FunctionValueType::new(carrier, false);
                assert!(!algorithm.supports_runtime_filter_key(&untyped));
            }
        }
    }
}
