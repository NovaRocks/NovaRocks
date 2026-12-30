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

//! [`Signature`] / [`TypeSpec`] — the data the registry stores per function.
//!
//! `TypeSpec` is a structural description used at registration time. It
//! resembles `arrow_schema::DataType` but adds a `Any(name)` variant for
//! type variables (the equivalent of StarRocks' `ANY_ELEMENT`, `ANY_ARRAY`
//! etc.), so a single record can stand in for a family of concrete
//! signatures like `array_append(List<T>, T) -> List<T>`.

mod constraints;
mod display;
mod nested;
pub use constraints::{DecimalResult, IntervalPattern};
pub use display::{render_value_type, write_type_name};
pub(crate) use nested::NestedRule;
pub use nested::{NestedOperation, TypePath, TypeStep};
pub use novarocks_scalar_types::ComparisonDomain;
use std::sync::Arc;

use crate::FunctionValueType;
use arrow_schema::{DataType, Field};
use novarocks_scalar_types::{
    CharacterKind, TemporalPrecision, TemporalType, ValueKind, ValueLogicalType,
};

/// Literal parameters of a Trino character declaration. Widths are SQL
/// type facts, independent of the Utf8 carrier and the current value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CharacterWidth {
    Fixed(u32),
    Argument(&'static str),
    Sum(&'static str, &'static str),
    Add(&'static str, u32),
    UrlEncode(&'static str),
    /// Trino ISO timestamp result width, derived from the selected SQL precision.
    Iso8601 {
        precision: &'static str,
        zoned: bool,
    },
    Replace {
        source: &'static str,
        replacement: &'static str,
    },
    RegexpReplace {
        source: &'static str,
        replacement: &'static str,
    },
}

/// Structural type used in registered function signatures.
///
/// Concrete domains match exactly or by directional Trino coercion. Named
/// parameters share a binding across occurrences within a single candidate.
/// Pair and sequence constraints are evaluated on the bound declarations
/// before the result hook and separately from the winner's operation checks.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TypeSpec {
    /// SQL UNKNOWN, distinct from a wildcard or a coerced NULL.
    Unknown,
    /// The nominal NUMBER domain, independent of its byte carrier.
    Number,
    /// A direct JSON text reader preserves CHAR padding and untyped NULL.
    JsonText,
    /// A SQL/JSON binary reader takes the original Binary, BinaryView or UNKNOWN.
    JsonBinary,
    /// A document reader accepts nominal JSON or UNKNOWN without coercion.
    JsonDocument,
    /// A direct SQL DECIMAL(p,s) input. Unlike coefficient-only operations
    /// this requires a nonnegative scale and never promotes another type.
    SqlDecimal,
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Utf8,
    Character(CharacterKind, CharacterWidth),
    /// Explicit JSON semantics carried by the versioned LargeBinary value.
    Json,
    JsonPath,
    HyperLogLog,
    QDigestBigint,
    QDigestReal,
    QDigestDouble,
    TDigest,
    SetDigest,
    Variant,
    Uuid,
    IpAddress,
    Color,
    Binary,
    Date,
    Datetime,
    /// A complete SQL clock or interval, including the exact qualifier.
    FixedTemporal(TemporalType),
    Time(&'static str),
    TimeWithTimeZone(&'static str),
    /// Bind one complete interval qualifier. Distinct names bind independently.
    Interval(IntervalPattern, &'static str),
    /// A DAY TO SECOND result derived from two temporal operands sharing precision.
    IntervalDifference(&'static str),
    Timestamp(&'static str),
    TimestampWithTimeZone(&'static str),
    /// A timestamp result widened to the fractional precision of a bound interval.
    TimestampWithStep {
        precision: &'static str,
        interval: &'static str,
    },
    /// Match input fields by ordinal. A result produced by this template has
    /// anonymous, independently nullable fields.
    Row(Vec<TypeSpec>),
    /// Decimal128 with unspecified precision/scale. Strict match accepts any
    /// `DataType::Decimal128(_, _)` without binding an argument variable.
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    AnyDecimal128,
    /// Decimal128 with unspecified precision/scale, bound to a name. Strict
    /// match accepts any `DataType::Decimal128(_, _)` and records the exact
    /// one. Functions such as ABS and unary negation can then name the
    /// same decimal on both sides of the signature. `AnyDecimal128`
    /// carries no name to refer back to.
    Decimal128Of(&'static str),
    /// A decimal result whose precision and scale come from its result hook.
    DecimalResult(DecimalResult),
    /// The shared Trino type of one or more ordered arguments.
    Extrema(&'static str),
    /// A pair constraint created by Signature::comparison.
    Comparison(ComparisonDomain),
    /// Result of rounding a declared decimal towards an integer.
    DecimalIntegralOf(&'static str),
    /// Decimal128 with exact, declared precision and scale.
    Decimal128(u8, i8),
    /// Analogous named decimal template for the Decimal256 carrier.
    Decimal256Of(&'static str),
    /// Internal LARGEINT requires the original nominal type, not just its width.
    LargeInt,
    /// `List<inner>`. `inner` may itself be `Any(...)` for polymorphic
    /// signatures such as `array_append(List<T>, T) -> List<T>`.
    List(Box<TypeSpec>),
    /// `Map<key, value>`.
    Map(Box<TypeSpec>, Box<TypeSpec>),
    /// Match an existing Map<Null(non-null), V> with its complete value type.
    /// Bind its original complete Map and value independently of a probe.
    /// This adds no execution type and never authors a guessed key type.
    MapWithUninhabitedKey {
        map: &'static str,
        value: &'static str,
    },
    /// Type variable, e.g. `Any("T")`. Binds to the corresponding concrete
    /// argument type during polymorphic resolution.
    Any(&'static str),
    /// Any type at all, binding nothing. This is what a position accepts when
    /// the function genuinely does not constrain it. A repeated `Any(name)`
    /// variable requires a shared type. Like `AnyDecimal128`, this keeps the
    /// argument's own type and cannot be a return type.
    AnyType,
}

/// Parameters and result of a declared function overload. For variadic
/// signatures, the final parameter is repeated for extra arguments.
#[derive(Clone, Debug)]
pub struct Signature {
    pub args: Vec<TypeSpec>,
    pub ret: TypeSpec,
    pub variadic: bool,
    pub(crate) nested_rule: Option<NestedRule>,
    pub(crate) operations: Vec<(TypePath, NestedOperation)>,
    pub(crate) requirement: Option<crate::authoring::OperationRequirement>,
    pub(crate) public_forms: Option<Vec<crate::FunctionPublicSignature>>,
    compact_public_arguments: bool,
    pub(crate) explicit_result_layout: bool,
    pub(crate) exact_inputs: bool,
    pub(crate) json_groups: Option<JsonGroups>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum JsonGroups {
    Array,
    Pairs,
}

impl Signature {
    pub fn new(args: Vec<TypeSpec>, ret: TypeSpec) -> Self {
        Self {
            args,
            ret,
            variadic: false,
            requirement: None,
            nested_rule: None,
            operations: Vec::new(),
            public_forms: None,
            compact_public_arguments: false,
            explicit_result_layout: false,
            exact_inputs: false,
            json_groups: None,
        }
    }

    pub fn variadic(args: Vec<TypeSpec>, ret: TypeSpec) -> Self {
        Self {
            variadic: true,
            ..Self::new(args, ret)
        }
    }

    /// Zero or more already lowered JSON values.
    pub fn json_array() -> Self {
        Self {
            json_groups: Some(JsonGroups::Array),
            ..Self::variadic(vec![TypeSpec::Json], TypeSpec::Json)
        }
    }

    /// All text keys followed by the same number of JSON values.
    pub fn json_pairs() -> Self {
        Self {
            json_groups: Some(JsonGroups::Pairs),
            ..Self::variadic(vec![TypeSpec::JsonText, TypeSpec::Json], TypeSpec::Json)
        }
    }

    /// Accept only the original domains and directly readable layouts.
    /// These ordinary declarations still participate in Exact and Generic.
    pub fn with_exact_inputs(mut self) -> Self {
        self.exact_inputs = true;
        self
    }

    /// Permit a requested 32-bit offset output at an explicit SQL boundary.
    /// An ordinary call still produces a View regardless of the inputs.
    pub fn with_explicit_result_layout(mut self) -> Self {
        self.explicit_result_layout = true;
        self
    }

    /// Check operations only on the selected instantiation, including exact replay.
    /// Operation availability cannot participate in overload ranking.
    pub fn with_requirement(mut self, check: crate::authoring::OperationRequirement) -> Self {
        self.requirement = Some(check);
        self
    }

    pub fn comparison(domain: ComparisonDomain) -> Self {
        Self::new(vec![TypeSpec::Comparison(domain); 2], TypeSpec::Boolean)
    }

    /// Keep this ordinary specialization callable without listing a SQL form.
    /// This is presentation only and does not change the canonical identity.
    pub fn omit_public_signature(&mut self) {
        self.public_forms = Some(Vec::new());
    }

    /// Override the generated display with the author's complete form group.
    pub fn set_public_forms(&mut self, forms: Vec<crate::FunctionPublicSignature>) {
        self.public_forms = Some(forms);
    }

    /// Preserve compact argument lists in existing public metadata. Whitespace
    /// is presentation only and cannot change overload identity or selection.
    pub fn compact_public_arguments(&mut self) {
        self.compact_public_arguments = true;
    }

    pub(crate) fn public_signature(
        &self,
        result_domain: Option<novarocks_scalar_types::ValueLogicalType>,
    ) -> crate::FunctionPublicSignature {
        let mut arguments = String::new();
        for (index, argument) in self.args.iter().enumerate() {
            if index > 0 {
                arguments.push_str(if self.compact_public_arguments {
                    ","
                } else {
                    ", "
                });
            }
            if matches!(self.args.as_slice(), [TypeSpec::Decimal128Of(left), TypeSpec::Decimal128Of(right)] if left != right)
            {
                arguments.push_str(if index == 0 {
                    "decimal(p1,s1)"
                } else {
                    "decimal(p2,s2)"
                });
            } else {
                argument.write_public_sql(&mut arguments);
                if self.json_groups == Some(JsonGroups::Pairs) && index == 0 {
                    arguments.push_str("...");
                }
            }
        }
        if self.variadic {
            arguments.push_str("...");
        }
        let mut result = String::new();
        match result_domain {
            Some(novarocks_scalar_types::ValueLogicalType::Json) => result.push_str("json"),
            Some(novarocks_scalar_types::ValueLogicalType::Percentile) => {
                result.push_str("percentile")
            }
            _ => self.ret.write_public_sql(&mut result),
        }
        crate::FunctionPublicSignature::new(arguments, result, "")
    }

    pub fn canonical(&self) -> String {
        let mut value = String::from(match self.json_groups {
            Some(JsonGroups::Array) => "json-array(",
            Some(JsonGroups::Pairs) => "json-pairs(",
            None => "(",
        });
        for (index, argument) in self.args.iter().enumerate() {
            if index > 0 {
                value.push(',');
            }
            argument.write_canonical(&mut value);
        }
        if self.variadic {
            value.push_str("...");
        }
        value.push_str(")->");
        self.ret.write_canonical(&mut value);
        value
    }
}

impl TypeSpec {
    pub(crate) fn is_generic(&self) -> bool {
        match self {
            Self::Any(_)
            | Self::AnyType
            | Self::Decimal128Of(_)
            | Self::Decimal256Of(_)
            | Self::AnyDecimal128
            | Self::SqlDecimal
            | Self::Character(_, CharacterWidth::Argument(_))
            | Self::Time(_)
            | Self::TimeWithTimeZone(_)
            | Self::Interval(..)
            | Self::IntervalDifference(_)
            | Self::Comparison(_)
            | Self::Extrema(_)
            | Self::Timestamp(_)
            | Self::TimestampWithTimeZone(_)
            | Self::MapWithUninhabitedKey { .. } => true,
            Self::Row(fields) => fields.iter().any(Self::is_generic),
            Self::List(item) => item.is_generic(),
            Self::Map(key, value) => key.is_generic() || value.is_generic(),
            _ => false,
        }
    }

    fn write_public_sql(&self, output: &mut String) {
        match self {
            Self::Unknown => output.push_str("unknown"),
            Self::Number => output.push_str("number"),
            Self::JsonText => output.push_str("varchar(x)"),
            Self::FixedTemporal(ty) => output.push_str(&display::temporal_name(*ty)),
            Self::Boolean => output.push_str("boolean"),
            Self::Int8 => output.push_str("tinyint"),
            Self::Int16 => output.push_str("smallint"),
            Self::Int32 => output.push_str("integer"),
            Self::Int64 => output.push_str("bigint"),
            Self::Float32 => output.push_str("real"),
            Self::Float64 => output.push_str("double"),
            Self::Utf8 => output.push_str("varchar"),
            Self::Character(_, _) => self.write_canonical(output),
            Self::Json | Self::JsonDocument => output.push_str("json"),
            Self::JsonPath => output.push_str("jsonpath"),
            Self::HyperLogLog => output.push_str("HyperLogLog"),
            Self::QDigestBigint => output.push_str("qdigest(bigint)"),
            Self::QDigestReal => output.push_str("qdigest(real)"),
            Self::QDigestDouble => output.push_str("qdigest(double)"),
            Self::TDigest => output.push_str("tdigest"),
            Self::SetDigest => output.push_str("setdigest"),
            Self::Variant => output.push_str("variant"),
            Self::Uuid => output.push_str("uuid"),
            Self::IpAddress => output.push_str("ipaddress"),
            Self::Color => output.push_str("color"),
            Self::Binary | Self::JsonBinary => output.push_str("varbinary"),
            Self::Date => output.push_str("date"),
            Self::Datetime => output.push_str("timestamp(p)"),
            Self::Time(_)
            | Self::TimeWithTimeZone(_)
            | Self::Timestamp(_)
            | Self::TimestampWithTimeZone(_) => self.write_canonical(output),
            Self::TimestampWithStep { precision, .. } => {
                output.push_str("timestamp(max(");
                output.push_str(precision);
                output.push_str(",r))");
            }
            Self::Row(fields) => {
                output.push_str("row(");
                for (i, field) in fields.iter().enumerate() {
                    if i > 0 {
                        output.push(',');
                    }
                    field.write_public_sql(output);
                }
                output.push(')');
            }
            Self::Interval(pattern, _) => output.push_str(pattern.public_sql()),
            Self::IntervalDifference(_) => output.push_str("interval day(9) to second(r)"),
            Self::Comparison(_) => output.push('T'),
            Self::Extrema(variable) => output.push_str(variable),
            Self::DecimalResult(result) => output.push_str(result.public_sql()),
            Self::SqlDecimal
            | Self::AnyDecimal128
            | Self::Decimal128Of(_)
            | Self::Decimal256Of(_) => {
                output.push_str("decimal(p,s)");
            }
            Self::DecimalIntegralOf(_) => output.push_str("decimal(rp,0)"),
            Self::Decimal128(precision, scale) => {
                use std::fmt::Write;
                write!(output, "decimal({precision},{scale})").expect("writing to a String");
            }
            Self::LargeInt => output.push_str("largeint"),
            Self::List(item) => {
                output.push_str("array(");
                item.write_public_sql(output);
                output.push(')');
            }
            Self::Map(key, value) => {
                output.push_str("map(");
                key.write_public_sql(output);
                output.push(',');
                value.write_public_sql(output);
                output.push(')');
            }
            Self::MapWithUninhabitedKey { value, .. } => {
                output.push_str("map(unknown,");
                output.push_str(value);
                output.push(')');
            }
            Self::Any(variable) => output.push_str(variable),
            Self::AnyType => output.push_str("any"),
        }
    }

    fn write_canonical(&self, output: &mut String) {
        match self {
            Self::Unknown => output.push_str("unknown"),
            Self::Number => output.push_str("number"),
            Self::JsonText => output.push_str("json-text"),
            Self::JsonBinary => output.push_str("json-binary"),
            Self::JsonDocument => output.push_str("json-document"),
            Self::FixedTemporal(ty) => {
                output.push_str("fixed<");
                output.push_str(&display::temporal_name(*ty));
                output.push('>');
            }
            Self::Boolean => output.push_str("bool"),
            Self::Int8 => output.push_str("i8"),
            Self::Int16 => output.push_str("i16"),
            Self::Int32 => output.push_str("i32"),
            Self::Int64 => output.push_str("i64"),
            Self::Float32 => output.push_str("f32"),
            Self::Float64 => output.push_str("f64"),
            Self::Utf8 => output.push_str("utf8"),
            Self::Character(kind, width) => {
                use std::fmt::Write;
                output.push_str(match kind {
                    CharacterKind::Char => "char",
                    CharacterKind::Varchar => "varchar",
                });
                match width {
                    CharacterWidth::Iso8601 { .. } => write!(output, "(n)"),
                    CharacterWidth::Fixed(width) => write!(output, "({width})"),
                    CharacterWidth::Argument(name) => write!(output, "({name})"),
                    CharacterWidth::Sum(left, right) => write!(output, "({left}+{right})"),
                    CharacterWidth::Add(name, amount) => write!(output, "({name}+{amount})"),
                    CharacterWidth::UrlEncode(name) => write!(output, "({name}*12)"),
                    CharacterWidth::Replace {
                        source,
                        replacement,
                    } => {
                        write!(output, "({source}+{replacement}*({source}+1))")
                    }
                    CharacterWidth::RegexpReplace {
                        source,
                        replacement,
                    } => {
                        write!(
                            output,
                            "({source}+max({source}*{replacement}/2,{replacement})*({source}+1))"
                        )
                    }
                }
                .expect("writing to a String cannot fail");
            }
            Self::Json => output.push_str("json"),
            Self::JsonPath => output.push_str("jsonpath"),
            Self::HyperLogLog => output.push_str("hyperloglog"),
            Self::QDigestBigint => output.push_str("qdigest(bigint)"),
            Self::QDigestReal => output.push_str("qdigest(real)"),
            Self::QDigestDouble => output.push_str("qdigest(double)"),
            Self::TDigest => output.push_str("tdigest"),
            Self::SetDigest => output.push_str("setdigest"),
            Self::Variant => output.push_str("variant"),
            Self::Uuid => output.push_str("uuid"),
            Self::IpAddress => output.push_str("ipaddress"),
            Self::Color => output.push_str("color"),
            Self::Binary => output.push_str("binary"),
            Self::Date => output.push_str("date"),
            Self::Datetime => output.push_str("datetime"),
            Self::TimestampWithStep {
                precision,
                interval,
            } => {
                output.push_str("timestamp-max<");
                output.push_str(precision);
                output.push(',');
                output.push_str(interval);
                output.push('>');
            }
            Self::Row(fields) => {
                output.push_str("row<");
                for (i, field) in fields.iter().enumerate() {
                    if i > 0 {
                        output.push(',');
                    }
                    field.write_canonical(output);
                }
                output.push('>');
            }
            Self::Interval(pattern, name) => {
                output.push_str(pattern.key());
                output.push('<');
                output.push_str(name);
                output.push('>');
            }
            Self::IntervalDifference(precision) => {
                output.push_str("interval-difference<");
                output.push_str(precision);
                output.push('>');
            }
            Self::Comparison(domain) => output.push_str(domain.parameter()),
            Self::Extrema(name) => {
                output.push_str("extrema<");
                output.push_str(name);
                output.push('>');
            }
            Self::DecimalResult(result) => output.push_str(result.public_sql()),
            Self::Time(name)
            | Self::TimeWithTimeZone(name)
            | Self::Timestamp(name)
            | Self::TimestampWithTimeZone(name) => {
                output.push_str(
                    if matches!(self, Self::Time(_) | Self::TimeWithTimeZone(_)) {
                        "time("
                    } else {
                        "timestamp("
                    },
                );
                output.push_str(name);
                output.push(')');
                if matches!(
                    self,
                    Self::TimestampWithTimeZone(_) | Self::TimeWithTimeZone(_)
                ) {
                    output.push_str(" with time zone");
                }
            }

            Self::SqlDecimal => output.push_str("decimal(p,s)"),
            Self::AnyDecimal128 => output.push_str("decimal128"),
            Self::List(item) => {
                output.push_str("list<");
                item.write_canonical(output);
                output.push('>');
            }
            Self::Map(key, value) => {
                output.push_str("map<");
                key.write_canonical(output);
                output.push(',');
                value.write_canonical(output);
                output.push('>');
            }
            Self::MapWithUninhabitedKey { map, value } => {
                output.push_str("map-with-uninhabited-key<");
                output.push_str(map);
                output.push(',');
                output.push_str(value);
                output.push('>');
            }
            Self::AnyType => output.push_str("any"),
            Self::LargeInt => output.push_str("largeint"),
            Self::Decimal128Of(name) => {
                output.push_str("decimal128<");
                output.push_str(name);
                output.push('>');
            }
            Self::DecimalIntegralOf(name) => {
                output.push_str("decimal128-integral<");
                output.push_str(name);
                output.push('>');
            }
            Self::Decimal128(precision, scale) => {
                use std::fmt::Write;
                write!(output, "decimal128({precision},{scale})").expect("writing to a String");
            }
            Self::Decimal256Of(name) => {
                output.push_str("decimal256<");
                output.push_str(name);
                output.push('>');
            }
            Self::Any(name) => {
                output.push_str("any<");
                output.push_str(name);
                output.push('>');
            }
        }
    }
}

/// Check whether a concrete `DataType` matches a `TypeSpec` *anchor*
/// (everything except `Any`). Returns `false` when called on `Any` —
/// polymorphic matching is handled separately by the resolver because it
/// needs to manage type-variable bindings.
pub(crate) fn anchor_matches(spec: &TypeSpec, dt: &DataType) -> bool {
    match (spec, dt) {
        // A NULL literal has no type of its own and is a value of whatever
        // type it is used as. Refusing it here would refuse `f(NULL)` for
        // every `f`, which is not a type error but a missing rule.
        //
        // Only a spec that names a type can absorb it this way. A spec with a
        // type variable in it has to go through unification, or the variable
        // would be left for the return type to realize with nothing bound.
        (spec, DataType::Null) if names_a_type(spec) => true,
        (TypeSpec::JsonBinary, DataType::Binary | DataType::BinaryView) => true,
        (TypeSpec::JsonDocument, DataType::LargeBinary) => true,
        (TypeSpec::JsonText, DataType::Utf8 | DataType::Utf8View) => true,
        (TypeSpec::FixedTemporal(ty), actual) => ty.carrier() == *actual,
        (TypeSpec::Boolean, DataType::Boolean) => true,
        (TypeSpec::Int8, DataType::Int8) => true,
        (TypeSpec::Int16, DataType::Int16) => true,
        (TypeSpec::Int32 | TypeSpec::Color, DataType::Int32) => true,
        (TypeSpec::Int64, DataType::Int64) => true,
        (TypeSpec::Float32, DataType::Float32) => true,
        (TypeSpec::Float64, DataType::Float64) => true,
        (TypeSpec::Utf8, DataType::Utf8) => true,
        (TypeSpec::Utf8, DataType::LargeUtf8 | DataType::Utf8View) => true,
        (
            TypeSpec::Json | TypeSpec::JsonPath | TypeSpec::Variant | TypeSpec::Number,
            DataType::LargeBinary,
        ) => true,
        (TypeSpec::Uuid | TypeSpec::IpAddress, DataType::FixedSizeBinary(16)) => true,
        (
            TypeSpec::Binary
            | TypeSpec::HyperLogLog
            | TypeSpec::QDigestBigint
            | TypeSpec::QDigestReal
            | TypeSpec::QDigestDouble
            | TypeSpec::TDigest
            | TypeSpec::SetDigest,
            DataType::Binary,
        ) => true,
        (TypeSpec::Binary, DataType::LargeBinary | DataType::BinaryView) => true,
        (TypeSpec::Date, DataType::Date32) => true,
        (TypeSpec::Datetime, DataType::Timestamp(_, _)) => true,
        (TypeSpec::Decimal128(precision, scale), DataType::Decimal128(p, s)) => {
            precision == p && scale == s
        }
        (TypeSpec::SqlDecimal, DataType::Decimal128(p, s)) => sql_decimal(*p, *s),
        (TypeSpec::AnyDecimal128, DataType::Decimal128(_, _)) => true,
        // Named decimals, like Any, fall through to the polymorphic pass
        // so the concrete decimal is bound before its use in the return type.
        (TypeSpec::LargeInt, DataType::FixedSizeBinary(width))
            if *width == novarocks_scalar_types::LARGEINT_BYTE_WIDTH =>
        {
            true
        }
        (TypeSpec::AnyType, _) => true,
        (TypeSpec::Row(specs), DataType::Struct(fields)) => {
            fields.len() == specs.len()
                && specs
                    .iter()
                    .zip(fields)
                    .all(|(spec, field)| anchor_matches(spec, field.data_type()))
        }
        (TypeSpec::List(inner_spec), DataType::List(field)) => {
            anchor_matches(inner_spec, field.data_type())
        }
        (TypeSpec::List(inner_spec), DataType::LargeList(field)) => {
            anchor_matches(inner_spec, field.data_type())
        }
        (TypeSpec::Map(key_spec, value_spec), DataType::Map(entries, _)) => {
            let DataType::Struct(fields) = entries.data_type() else {
                return false;
            };
            if fields.len() != 2 {
                return false;
            }
            anchor_matches(key_spec, fields[0].data_type())
                && anchor_matches(value_spec, fields[1].data_type())
        }
        _ => false,
    }
}

/// Record every type variable reachable from `spec` as "seen but undecided",
/// so a NULL at this position does not leave the variable unbound while still
/// letting a later position decide it.
fn bind_nothing_with_construction<E>(
    spec: &TypeSpec,
    bindings: &mut Bindings<'_>,
    creation: &mut ScalarConstruction<'_, E>,
) -> Result<(), ConstructionFailure<E>> {
    match spec {
        TypeSpec::Any(name) | TypeSpec::Decimal128Of(name) | TypeSpec::Decimal256Of(name) => {
            bindings.bind_null_with_construction(name, creation)?
        }
        TypeSpec::Character(_, CharacterWidth::Argument(name)) => {
            bindings.bind_character_width(name, Some(0), BindMode::TrinoCoercion, creation)?;
        }
        TypeSpec::Row(fields) => {
            for field in fields {
                bind_nothing_with_construction(field, bindings, creation)?;
            }
        }
        TypeSpec::List(inner) => bind_nothing_with_construction(inner, bindings, creation)?,
        TypeSpec::Map(key, value) => {
            bind_nothing_with_construction(key, bindings, creation)?;
            bind_nothing_with_construction(value, bindings, creation)?;
        }
        _ => {}
    }
    Ok(())
}

/// Whether this spec names a concrete type rather than standing for one.
fn names_a_type(spec: &TypeSpec) -> bool {
    match spec {
        TypeSpec::Any(_) | TypeSpec::MapWithUninhabitedKey { .. } | TypeSpec::Character(..) => {
            false
        }
        // A wildcard stands for no type in particular, so a NULL literal at
        // this position decides nothing either.
        TypeSpec::AnyType => false,
        TypeSpec::Row(fields) => fields.iter().all(names_a_type),
        TypeSpec::List(inner) => names_a_type(inner),
        TypeSpec::Map(key, value) => names_a_type(key) && names_a_type(value),
        _ => true,
    }
}

fn sql_decimal(precision: u8, scale: i8) -> bool {
    (1..=38).contains(&precision) && (0..=precision as i8).contains(&scale)
}

pub(crate) fn integral_decimal_precision(precision: u8, scale: i8) -> Option<u8> {
    if sql_decimal(precision, scale) {
        Some(precision - scale as u8 + u8::from(scale > 0))
    } else {
        None
    }
}

/// Realize a `TypeSpec` (the return-type slot of a matched signature) into
/// a concrete `DataType`. `bindings` carries the type-variable assignments
/// produced by the polymorphic match — looking up `Any("T")` returns the
/// concrete type bound to it.
///
/// Returns `Err` if the spec references an unbound type variable, which is
/// a bug in the registry (return type referencing a name that does not
/// appear in `args`).
pub(crate) fn realize(spec: &TypeSpec, bindings: &Bindings<'_>) -> Result<DataType, String> {
    Ok(match spec {
        TypeSpec::Unknown => DataType::Null,
        TypeSpec::Number => DataType::LargeBinary,
        TypeSpec::HyperLogLog
        | TypeSpec::QDigestBigint
        | TypeSpec::QDigestReal
        | TypeSpec::QDigestDouble
        | TypeSpec::TDigest
        | TypeSpec::SetDigest => DataType::Binary,
        TypeSpec::JsonText
        | TypeSpec::JsonBinary
        | TypeSpec::JsonDocument
        | TypeSpec::SqlDecimal => {
            return Err("a direct input pattern requires its original type".into());
        }
        TypeSpec::FixedTemporal(ty) => ty.carrier(),
        TypeSpec::Boolean => DataType::Boolean,
        TypeSpec::Int8 => DataType::Int8,
        TypeSpec::Int16 => DataType::Int16,
        TypeSpec::Int32 | TypeSpec::Color => DataType::Int32,
        TypeSpec::Int64 => DataType::Int64,
        TypeSpec::Float32 => DataType::Float32,
        TypeSpec::Float64 => DataType::Float64,
        TypeSpec::Utf8 => DataType::Utf8View,
        TypeSpec::Json | TypeSpec::JsonPath | TypeSpec::Variant => DataType::LargeBinary,
        TypeSpec::Uuid | TypeSpec::IpAddress => DataType::FixedSizeBinary(16),
        TypeSpec::Character(..) => {
            return Err("character declarations require complete SQL value types".into());
        }
        TypeSpec::Binary => DataType::BinaryView,
        TypeSpec::Date => DataType::Date32,
        TypeSpec::Datetime => DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
        TypeSpec::Time(_)
        | TypeSpec::TimeWithTimeZone(_)
        | TypeSpec::Interval(..)
        | TypeSpec::IntervalDifference(_)
        | TypeSpec::Row(_)
        | TypeSpec::TimestampWithStep { .. }
        | TypeSpec::Comparison(_)
        | TypeSpec::Extrema(_)
        | TypeSpec::DecimalResult(_)
        | TypeSpec::Timestamp(_)
        | TypeSpec::TimestampWithTimeZone(_) => {
            return Err("parameterized declarations require complete SQL value types".into());
        }

        TypeSpec::LargeInt => {
            DataType::FixedSizeBinary(novarocks_scalar_types::LARGEINT_BYTE_WIDTH)
        }
        TypeSpec::Decimal128Of(name) | TypeSpec::Decimal256Of(name) => bindings
            .lookup(name)
            .ok_or_else(|| format!("decimal type variable {name} is unbound in the return type"))?,
        TypeSpec::DecimalIntegralOf(name) => {
            let precision = match bindings.lookup(name) {
                Some(DataType::Decimal128(precision, scale)) => {
                    integral_decimal_precision(precision, scale)
                }
                _ => None,
            }
            .ok_or_else(|| format!("invalid decimal type for integral result {name}"))?;
            DataType::Decimal128(precision, 0)
        }
        TypeSpec::Decimal128(precision, scale) => DataType::Decimal128(*precision, *scale),
        TypeSpec::MapWithUninhabitedKey { map, .. } => bindings
            .lookup(map)
            .ok_or_else(|| format!("uninhabited-key Map variable {map} is unbound"))?,
        TypeSpec::AnyType => {
            return Err(
                "AnyType cannot appear as a return type — it stands for no type at all".to_string(),
            );
        }
        TypeSpec::AnyDecimal128 => {
            return Err("AnyDecimal128 cannot appear as a return type — \
                       precision/scale propagation is not yet handled by \
                       the registry"
                .to_string());
        }
        TypeSpec::List(inner) => {
            let item = realize(inner, bindings)?;
            list_layout(
                Arc::new(Field::new("item", item, true)),
                bindings.is_large_list(spec),
            )
        }
        TypeSpec::Map(key, value) => {
            let k = realize(key, bindings)?;
            let v = realize(value, bindings)?;
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Arc::new(Field::new("key", k, false)),
                            Arc::new(Field::new("value", v, true)),
                        ]
                        .into(),
                    ),
                    false,
                )),
                bindings.is_sorted_map(spec),
            )
        }
        TypeSpec::Any(name) => bindings
            .lookup(name)
            .ok_or_else(|| format!("unbound type variable `{name}` in signature return type"))?,
    })
}

use crate::scalar_construction::{
    Failure as ConstructionFailure, ScalarConstruction, semantic_option,
};

/// Use strict type identity for exact passes and Trino coercion in the final pass.
#[derive(Clone, Copy)]
pub(crate) enum BindMode {
    Strict,
    TrinoCoercion,
}

/// Type-variable bindings produced by polymorphic matching.
#[derive(Default, Debug)]
pub(crate) struct Bindings<'sig> {
    entries: Vec<(&'static str, FunctionValueType)>,
    character_widths: Vec<(&'static str, Option<u32>)>,
    temporal_precisions: Vec<(&'static str, TemporalPrecision)>,
    // Structural specifications use their own offsets/order. An unrelated
    // argument (or an expected result) cannot choose a collection's layout.
    large_lists: Vec<&'sig TypeSpec>,
    map_order: Vec<(&'sig TypeSpec, bool)>,
}

impl Bindings<'_> {
    pub(crate) fn is_large_list(&self, spec: &TypeSpec) -> bool {
        self.large_lists.contains(&spec)
    }

    pub(crate) fn is_sorted_map(&self, spec: &TypeSpec) -> bool {
        self.map_order
            .iter()
            .any(|(key, sorted)| *key == spec && *sorted)
    }

    fn bind_temporal_precision<E>(
        &mut self,
        name: &'static str,
        precision: TemporalPrecision,
        mode: BindMode,
        creation: &mut ScalarConstruction<'_, E>,
    ) -> Result<bool, ConstructionFailure<E>> {
        if let Some((_, bound)) = self
            .temporal_precisions
            .iter_mut()
            .find(|(n, _)| *n == name)
        {
            if matches!(mode, BindMode::TrinoCoercion) {
                // The candidate has already computed its common clock type.
                *bound = precision;
                return Ok(true);
            }
            return Ok(*bound == precision);
        }
        creation.push(&mut self.temporal_precisions)?;
        self.temporal_precisions.push((name, precision));
        Ok(true)
    }

    pub(crate) fn temporal_precision(&self, name: &str) -> Option<TemporalPrecision> {
        self.temporal_precisions
            .iter()
            .find_map(|(bound, precision)| (*bound == name).then_some(*precision))
    }

    fn bind_character_width<E>(
        &mut self,
        name: &'static str,
        width: Option<u32>,
        mode: BindMode,
        creation: &mut ScalarConstruction<'_, E>,
    ) -> Result<bool, ConstructionFailure<E>> {
        if let Some((_, bound)) = self.character_widths.iter_mut().find(|(n, _)| *n == name) {
            if matches!(mode, BindMode::TrinoCoercion) {
                *bound = bound.zip(width).map(|(left, right)| left.max(right));
                return Ok(true);
            }
            return Ok(*bound == width);
        }
        creation.push(&mut self.character_widths)?;
        self.character_widths.push((name, width));
        Ok(true)
    }

    pub(crate) fn character_width(&self, width: CharacterWidth) -> Result<Option<u64>, String> {
        let lookup = |name: &str| {
            self.character_widths
                .iter()
                .find(|(candidate, _)| *candidate == name)
                .map(|(_, width)| width.map(u64::from))
                .ok_or_else(|| format!("character width variable {name} is unbound"))
        };
        Ok(match width {
            CharacterWidth::Fixed(width) => Some(u64::from(width)),
            CharacterWidth::Iso8601 { precision, zoned } => {
                let p = self
                    .temporal_precision(precision)
                    .ok_or_else(|| format!("temporal precision {precision} is unbound"))?;
                let digits = u64::from(p.digits());
                Some(22 + digits.min(1) + digits + if zoned { 6 } else { 0 })
            }
            CharacterWidth::Argument(name) => lookup(name)?,
            CharacterWidth::Sum(left, right) => lookup(left)?
                .zip(lookup(right)?)
                .map(|(left, right)| left + right),
            CharacterWidth::Add(name, amount) => {
                lookup(name)?.map(|width| width + u64::from(amount))
            }
            CharacterWidth::UrlEncode(name) => lookup(name)?.map(|width| width * 12),
            CharacterWidth::Replace {
                source,
                replacement,
            } => lookup(source)?
                .zip(lookup(replacement)?)
                .map(|(x, z)| x + z * (x + 1)),
            CharacterWidth::RegexpReplace {
                source,
                replacement,
            } => lookup(source)?
                .zip(lookup(replacement)?)
                .map(|(x, y)| x.saturating_add((x * y / 2).max(y).saturating_mul(x + 1))),
        })
    }

    pub(crate) fn lookup_value_borrowed(&self, name: &str) -> Option<&FunctionValueType> {
        self.entries
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, ty)| ty)
    }

    pub(crate) fn lookup_value(&self, name: &str) -> Option<FunctionValueType> {
        self.entries
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, ty)| ty.clone())
    }

    fn bind_value_with_construction<E>(
        &mut self,
        name: &'static str,
        ty: &FunctionValueType,
        mode: BindMode,
        creation: &mut ScalarConstruction<'_, E>,
    ) -> Result<bool, ConstructionFailure<E>> {
        if let Some(existing) = self.lookup_value(name) {
            let merged = match mode {
                BindMode::TrinoCoercion => creation.trino_common(&existing, ty)?,
                BindMode::Strict => merge_value_types_with_construction(&existing, ty, creation)?,
            };
            let Some(merged) = merged else {
                return Ok(false);
            };
            if let Some(entry) = self.entries.iter_mut().find(|(n, _)| *n == name) {
                entry.1 = merged;
            }
        } else {
            // A lone occurrence also decides an ordinary SQL type. Wildcard
            // inputs and explicit result hooks retain their exact declarations.
            let value = match ty.data_type() {
                DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::List(_)
                | DataType::LargeList(_)
                | DataType::Struct(_)
                | DataType::Map(_, _) => creation.ordinary_layout(ty)?,
                _ => ty.clone(),
            };
            creation.push(&mut self.entries)?;
            self.entries.push((name, value));
        }
        Ok(true)
    }

    pub(crate) fn lookup(&self, name: &str) -> Option<DataType> {
        self.entries
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, ty)| ty.data_type().clone())
    }

    /// Try to bind `name` to `dt`. If `name` was already bound, the two
    /// bindings must agree everywhere either of them has decided a type (so
    /// `T` is consistent across all occurrences). Returns `false` on a
    /// conflicting bind.
    #[cfg(test)]
    pub(crate) fn bind(&mut self, name: &'static str, dt: &DataType) -> bool {
        self.bind_value_with_construction(
            name,
            &FunctionValueType::new(dt.clone(), true),
            BindMode::Strict,
            &mut ScalarConstruction::<std::convert::Infallible>::new(
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                None,
            ),
        )
        .expect("pure carrier binding")
    }

    fn bind_null_with_construction<E>(
        &mut self,
        name: &'static str,
        creation: &mut ScalarConstruction<'_, E>,
    ) -> Result<(), ConstructionFailure<E>> {
        if self.lookup(name).is_none() {
            // Preserve original evaluation order: the NULL value is built before Vec::push.
            let value = creation.value(DataType::Null, true, ValueLogicalType::Physical)?;
            creation.push(&mut self.entries)?;
            self.entries.push((name, value));
        }
        Ok(())
    }
}

/// Merge two bindings of one type variable, treating NULL as undecided at
/// every depth.
///
/// A NULL is a value of whatever the variable turns out to be, so it never
/// contradicts another occurrence and never decides one. The type of `[]`
/// says exactly that one level in -- `List<NULL>` is a list whose element
/// type nothing has decided yet -- and `[[]]` says it two levels in. Reading
/// the rule only at the outermost type made `array_concat([[]], [[1]])` a
/// type error while `array_concat([], [1])` was not.
///
/// Returns `None` when the two disagree somewhere both of them have decided.
fn merge_undecided_types_with_construction<E>(
    existing: &DataType,
    incoming: &DataType,
    creation: &mut ScalarConstruction<'_, E>,
) -> Result<Option<DataType>, ConstructionFailure<E>> {
    if existing == incoming {
        return Ok(Some(existing.clone()));
    }
    Ok(match (existing, incoming) {
        (DataType::Null, decided) | (decided, DataType::Null) => Some(decided.clone()),
        (DataType::List(a), DataType::List(b)) => {
            merge_undecided_fields_with_construction(a, b, creation)?.map(DataType::List)
        }
        (DataType::LargeList(a), DataType::LargeList(b))
        | (DataType::List(a), DataType::LargeList(b))
        | (DataType::LargeList(a), DataType::List(b)) => {
            merge_undecided_fields_with_construction(a, b, creation)?.map(DataType::LargeList)
        }
        (DataType::Map(a, ao), DataType::Map(b, bo)) if ao == bo => {
            merge_undecided_fields_with_construction(a, b, creation)?
                .map(|fields| DataType::Map(fields, *ao))
        }
        (DataType::Struct(a), DataType::Struct(b)) if a.len() == b.len() => {
            creation.collected_vec::<Arc<Field>>(a.len())?;
            let Some(fields) = a
                .iter()
                .zip(b.iter())
                .map(|(a, b)| merge_undecided_fields_with_construction(a, b, creation))
                .collect::<Result<Option<Vec<_>>, ConstructionFailure<E>>>()?
            else {
                return Ok(None);
            };
            creation.arc_slice::<Arc<Field>>(fields.len())?;
            Some(DataType::Struct(fields.into()))
        }
        _ => None,
    })
}
fn merge_undecided_fields_with_construction<E>(
    existing: &arrow_schema::FieldRef,
    incoming: &arrow_schema::FieldRef,
    creation: &mut ScalarConstruction<'_, E>,
) -> Result<Option<arrow_schema::FieldRef>, ConstructionFailure<E>> {
    if existing.data_type() == &DataType::Null {
        return Ok(Some(incoming.clone()));
    }
    if incoming.data_type() == &DataType::Null {
        return Ok(Some(existing.clone()));
    }
    if existing.name() != incoming.name() {
        return Ok(None);
    }
    let Some(data_type) = merge_undecided_types_with_construction(
        existing.data_type(),
        incoming.data_type(),
        creation,
    )?
    else {
        return Ok(None);
    };
    creation.array::<u8>(existing.name().len())?;
    let field = Field::new(
        existing.name(),
        data_type,
        existing.is_nullable() || incoming.is_nullable(),
    );
    // Metadata::clone shares its immutable Arc and requests no allocation.
    let field = field.with_metadata(existing.metadata().clone());
    creation.exact(|| {
        novarocks_scalar_types::owned_resources::layout::arc_layout(
            std::alloc::Layout::new::<Field>(),
        )
    })?;
    Ok(Some(Arc::new(field)))
}

/// Strict matching leaves NULL undecided and keeps every decided domain.
fn merge_value_types_with_construction<E>(
    left: &FunctionValueType,
    right: &FunctionValueType,
    creation: &mut ScalarConstruction<'_, E>,
) -> Result<Option<FunctionValueType>, ConstructionFailure<E>> {
    if left.validate().is_err() || right.validate().is_err() {
        return Ok(None);
    }
    if left.data_type() == &DataType::Null
        || right.data_type() == &DataType::Null
        || left.same_semantics_ignoring_nullability_observed(right, || {
            if let Some(observe) = creation.observer() {
                observe(novarocks_scalar_types::ValueConstructionRequest::Work(1))
                    .map_err(ConstructionFailure::Observer)?;
            }
            Ok::<_, ConstructionFailure<E>>(())
        })?
    {
        return creation.trino_common(left, right);
    }
    let logical_type = left.logical_type();
    if logical_type != right.logical_type()
        || !semantic_domains_agree(left.value_type(), right.value_type())
    {
        return Ok(None);
    }
    let Some(data_type) =
        merge_undecided_types_with_construction(left.data_type(), right.data_type(), creation)?
    else {
        return Ok(None);
    };
    let Some(result) = semantic_option(creation.common(data_type, left, right))? else {
        return Ok(None);
    };
    if result.logical_type() != logical_type {
        return Ok(None);
    }
    Ok(
        (crate::value_conversion::assignment_domains_authorized_with_construction(
            left, &result, creation,
        )? && crate::value_conversion::assignment_domains_authorized_with_construction(
            right, &result, creation,
        )?)
        .then_some(result),
    )
}

fn semantic_domains_agree(
    left: &novarocks_scalar_types::ValueTypeRef,
    right: &novarocks_scalar_types::ValueTypeRef,
) -> bool {
    use novarocks_scalar_types::ValueKind;
    if matches!(left.kind(), ValueKind::Scalar(DataType::Null))
        || matches!(right.kind(), ValueKind::Scalar(DataType::Null))
    {
        return true;
    }
    if left.domain() != right.domain() || left.child_count() != right.child_count() {
        return false;
    }
    (0..left.child_count()).all(|index| {
        match (left.child_type_at(index), right.child_type_at(index)) {
            (Some(a), Some(b)) => semantic_domains_agree(a, b),
            _ => false,
        }
    })
}

fn declared_collection_with_construction<E>(
    kind: novarocks_scalar_types::ValueKind,
    layout: DataType,
    nullable: bool,
    creation: &mut ScalarConstruction<'_, E>,
) -> Result<FunctionValueType, ConstructionFailure<E>> {
    let storage = creation.storage();
    let semantic = novarocks_scalar_types::ValueTypeRef::try_new_with_construction(
        kind,
        nullable,
        storage.clone(),
        creation.observer(),
    )?;
    let layout = novarocks_scalar_types::ValueLayout::try_new_with_construction(
        &layout,
        storage,
        creation.observer(),
    )?;
    FunctionValueType::try_from_value(semantic, layout).map_err(Into::into)
}
pub fn declared_list(
    item: &FunctionValueType,
    nullable: bool,
) -> Result<FunctionValueType, novarocks_scalar_types::ValueTypeError> {
    declared_list_with_construction(
        item,
        nullable,
        &mut ScalarConstruction::<std::convert::Infallible>::new(
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            None,
        ),
    )
    .map_err(crate::scalar_construction::pure_value)
}
pub(crate) fn declared_list_with_construction<E>(
    item: &FunctionValueType,
    nullable: bool,
    creation: &mut ScalarConstruction<'_, E>,
) -> Result<FunctionValueType, ConstructionFailure<E>> {
    let item = creation.nullable(item, true)?;
    declared_list_exact_with_construction(&item, nullable, creation)
}

pub(crate) fn declared_list_exact_with_construction<E>(
    item: &FunctionValueType,
    nullable: bool,
    creation: &mut ScalarConstruction<'_, E>,
) -> Result<FunctionValueType, ConstructionFailure<E>> {
    declared_list_layout_with_construction(item, nullable, false, creation)
}

fn list_layout(field: Arc<Field>, large: bool) -> DataType {
    if large {
        DataType::LargeList(field)
    } else {
        DataType::List(field)
    }
}

pub(crate) fn declared_list_layout_with_construction<E>(
    item: &FunctionValueType,
    nullable: bool,
    large: bool,
    creation: &mut ScalarConstruction<'_, E>,
) -> Result<FunctionValueType, ConstructionFailure<E>> {
    let kind = novarocks_scalar_types::ValueKind::List(item.value_type().clone());
    let layout = list_layout(
        creation.field("item", item.data_type().clone(), item.nullable())?,
        large,
    );
    declared_collection_with_construction(kind, layout, nullable, creation)
}
#[cfg(test)]
pub(crate) fn declared_map(
    key: &FunctionValueType,
    value: &FunctionValueType,
    nullable: bool,
) -> Result<FunctionValueType, novarocks_scalar_types::ValueTypeError> {
    declared_map_with_construction(
        key,
        value,
        nullable,
        &mut ScalarConstruction::<std::convert::Infallible>::new(
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            None,
        ),
    )
    .map_err(crate::scalar_construction::pure_value)
}
pub(crate) fn declared_map_with_construction<E>(
    key: &FunctionValueType,
    value: &FunctionValueType,
    nullable: bool,
    creation: &mut ScalarConstruction<'_, E>,
) -> Result<FunctionValueType, ConstructionFailure<E>> {
    let value = creation.nullable(value, true)?;
    declared_map_exact_values_with_construction(key, &value, nullable, creation)
}

pub(crate) fn declared_map_exact_values_with_construction<E>(
    key: &FunctionValueType,
    value: &FunctionValueType,
    nullable: bool,
    creation: &mut ScalarConstruction<'_, E>,
) -> Result<FunctionValueType, ConstructionFailure<E>> {
    declared_map_layout_with_construction(key, value, nullable, false, creation)
}

pub(crate) fn declared_map_layout_with_construction<E>(
    key: &FunctionValueType,
    value: &FunctionValueType,
    nullable: bool,
    sorted: bool,
    creation: &mut ScalarConstruction<'_, E>,
) -> Result<FunctionValueType, ConstructionFailure<E>> {
    let key = creation.nullable(key, false)?;
    let kind = novarocks_scalar_types::ValueKind::Map {
        key: key.value_type().clone(),
        value: value.value_type().clone(),
    };
    creation.array::<Field>(2)?;
    creation.array::<u8>("key".len())?;
    let key_field = Field::new("key", key.data_type().clone(), false);
    creation.array::<u8>("value".len())?;
    let value_field = Field::new("value", value.data_type().clone(), value.nullable());
    let fields = vec![key_field, value_field];
    creation.fields_from_values(fields.len())?;
    let fields = DataType::Struct(fields.into());
    let layout = DataType::Map(creation.field("entries", fields, false)?, sorted);
    declared_collection_with_construction(kind, layout, nullable, creation)
}
#[cfg(any(test, novarocks_dev_controls))]
pub fn declared_struct(
    fields: Vec<(String, FunctionValueType)>,
    nullable: bool,
) -> Result<FunctionValueType, novarocks_scalar_types::ValueTypeError> {
    declared_struct_fields_with_construction(
        fields,
        nullable,
        false,
        &mut ScalarConstruction::<std::convert::Infallible>::new(
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            None,
        ),
    )
    .map_err(crate::scalar_construction::pure_value)
}
pub(crate) fn declared_struct_fields_with_construction<E>(
    fields: Vec<(String, FunctionValueType)>,
    nullable: bool,
    exact_children: bool,
    creation: &mut ScalarConstruction<'_, E>,
) -> Result<FunctionValueType, ConstructionFailure<E>> {
    creation.array::<novarocks_scalar_types::ValueField>(fields.len())?;
    let mut semantics = Vec::with_capacity(fields.len());
    creation.array::<Field>(fields.len())?;
    let mut layouts = Vec::with_capacity(fields.len());
    for (name, field) in fields {
        let field = if exact_children {
            field
        } else {
            creation.nullable(&field, true)?
        };
        creation.array::<u8>(name.len())?;
        layouts.push(Field::new(
            &name,
            field.data_type().clone(),
            field.nullable(),
        ));
        let storage = creation.storage();
        semantics.push(
            novarocks_scalar_types::ValueField::from_string_with_construction(
                name,
                field.value_type().clone(),
                storage,
                creation.observer(),
            )?,
        );
    }
    let kind = novarocks_scalar_types::ValueKind::Struct(semantics.into());
    creation.fields_from_values(layouts.len())?;
    let layout = DataType::Struct(layouts.into());
    declared_collection_with_construction(kind, layout, nullable, creation)
}

/// Bind one actual argument against the existing declaration vocabulary.
/// Coercion targets were admitted by the carrier resolver; logical identities
/// are checked independently and never inferred from those target carriers.
pub(crate) fn unify_value_with_construction<'sig, E>(
    spec: &'sig TypeSpec,
    ty: &FunctionValueType,
    bindings: &mut Bindings<'sig>,
    mode: BindMode,
    creation: &mut ScalarConstruction<'_, E>,
) -> Result<bool, ConstructionFailure<E>> {
    if ty.validate().is_err() {
        return Ok(false);
    }
    Ok(match spec {
        TypeSpec::Time(name)
        | TypeSpec::TimeWithTimeZone(name)
        | TypeSpec::Timestamp(name)
        | TypeSpec::TimestampWithTimeZone(name) => {
            let Some(precision) =
                spec.temporal_precision(ty, bindings.temporal_precision(name), mode)
            else {
                return Ok(false);
            };
            bindings.bind_temporal_precision(name, precision, mode, creation)?
        }
        TypeSpec::Interval(pattern, name) => {
            let Some(target) = pattern.target(ty, mode)? else {
                return Ok(false);
            };
            let value = creation.temporal(target, ty.nullable())?;
            bindings.bind_value_with_construction(name, &value, mode, creation)?
        }
        TypeSpec::Comparison(_) => {
            bindings.bind_value_with_construction("T", ty, BindMode::TrinoCoercion, creation)?
        }
        TypeSpec::Extrema(name) => {
            bindings.bind_value_with_construction(name, ty, BindMode::TrinoCoercion, creation)?
        }
        TypeSpec::DecimalResult(_)
        | TypeSpec::IntervalDifference(_)
        | TypeSpec::TimestampWithStep { .. } => {
            return Err(ConstructionFailure::Rule(
                "a derived result cannot be a parameter".into(),
            ));
        }
        TypeSpec::Character(kind, width) => {
            let actual_width = match ty.value_type().kind() {
                ValueKind::BoundedCharacter(actual)
                    if *kind == actual.kind()
                        || *kind == CharacterKind::Varchar
                            && matches!(mode, BindMode::TrinoCoercion) =>
                {
                    Some(actual.length())
                }
                ValueKind::String if *kind == CharacterKind::Varchar => None,
                ValueKind::Scalar(DataType::Null) if matches!(mode, BindMode::TrinoCoercion) => {
                    Some(0)
                }
                _ => return Ok(false),
            };
            match width {
                CharacterWidth::Argument(name) => {
                    bindings.bind_character_width(name, actual_width, mode, creation)?
                }
                CharacterWidth::Fixed(_) => true,
                _ => {
                    return Err(ConstructionFailure::Rule(
                        "derived character widths are only valid for results".into(),
                    ));
                }
            }
        }
        TypeSpec::Any(name) => bindings.bind_value_with_construction(name, ty, mode, creation)?,
        TypeSpec::AnyType => true,
        TypeSpec::MapWithUninhabitedKey { map, value } => {
            if !has_uninhabited_map_key(ty) {
                false
            } else {
                let actual_value = creation.child(ty, 1)?;
                match actual_value {
                    Some(actual_value) => {
                        bindings.bind_value_with_construction(
                            map,
                            ty,
                            BindMode::Strict,
                            creation,
                        )? && bindings.bind_value_with_construction(
                            value,
                            &actual_value,
                            BindMode::Strict,
                            creation,
                        )?
                    }
                    None => false,
                }
            }
        }
        TypeSpec::Decimal128Of(name)
            if matches!(mode, BindMode::TrinoCoercion)
                && matches!(
                    ty.data_type(),
                    DataType::Null
                        | DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                ) =>
        {
            use novarocks_scalar_types::ValueKind::Scalar;
            let base = Scalar(DataType::Decimal128(1, 0));
            let Some(Scalar(decimal)) =
                novarocks_scalar_types::trino_common_scalar_kind(ty.value_type().kind(), &base)
            else {
                return Ok(false);
            };
            let decimal = creation.value(decimal, ty.nullable(), ValueLogicalType::Physical)?;
            bindings.bind_value_with_construction(name, &decimal, mode, creation)?
        }
        TypeSpec::Decimal128Of(name) | TypeSpec::Decimal256Of(name) => {
            ty.logical_type() == ValueLogicalType::Physical
                && matches!(
                    (spec, ty.data_type()),
                    (TypeSpec::Decimal128Of(_), DataType::Decimal128(..))
                        | (TypeSpec::Decimal256Of(_), DataType::Decimal256(..))
                )
                && bindings.bind_value_with_construction(name, ty, mode, creation)?
        }
        TypeSpec::Row(_) if ty.data_type() == &DataType::Null => {
            bind_nothing_with_construction(spec, bindings, creation)?;
            true
        }
        TypeSpec::Row(fields) => {
            let ValueKind::Struct(actual) = ty.value_type().kind() else {
                return Ok(false);
            };
            if fields.len() != actual.len() {
                return Ok(false);
            }
            for (index, field) in fields.iter().enumerate() {
                let Some(child) = creation.child(ty, index)? else {
                    return Ok(false);
                };
                if !unify_value_with_construction(field, &child, bindings, mode, creation)? {
                    return Ok(false);
                }
            }
            true
        }
        TypeSpec::List(inner) if ty.data_type() == &DataType::Null => {
            bind_nothing_with_construction(inner, bindings, creation)?;
            true
        }
        TypeSpec::Map(key, value) if ty.data_type() == &DataType::Null => {
            bind_nothing_with_construction(key, bindings, creation)?;
            bind_nothing_with_construction(value, bindings, creation)?;
            true
        }
        TypeSpec::List(inner) => {
            if ty.logical_type() != ValueLogicalType::Physical {
                return Ok(false);
            }
            match ty.data_type() {
                DataType::List(_) | DataType::LargeList(_) => {
                    if matches!(ty.data_type(), DataType::LargeList(_))
                        && !bindings.is_large_list(spec)
                    {
                        creation.push(&mut bindings.large_lists)?;
                        bindings.large_lists.push(spec);
                    }
                    let Some(item) = creation.child(ty, 0)? else {
                        return Ok(false);
                    };
                    unify_value_with_construction(inner, &item, bindings, mode, creation)?
                }
                _ => false,
            }
        }
        TypeSpec::Map(key, value) => {
            if ty.logical_type() != ValueLogicalType::Physical {
                return Ok(false);
            }
            let DataType::Map(entries, sorted) = ty.data_type() else {
                return Ok(false);
            };
            if let Some((_, previous)) = bindings.map_order.iter().find(|(key, _)| *key == spec) {
                if previous != sorted {
                    return Ok(false);
                }
            } else {
                creation.push(&mut bindings.map_order)?;
                bindings.map_order.push((spec, *sorted));
            }
            let DataType::Struct(fields) = entries.data_type() else {
                return Ok(false);
            };
            if fields.len() != 2 {
                false
            } else {
                let key_matches = match creation.child(ty, 0)? {
                    Some(key_ty) => {
                        unify_value_with_construction(key, &key_ty, bindings, mode, creation)?
                    }
                    None => false,
                };
                key_matches
                    && match creation.child(ty, 1)? {
                        Some(value_ty) => unify_value_with_construction(
                            value, &value_ty, bindings, mode, creation,
                        )?,
                        None => false,
                    }
            }
        }
        TypeSpec::LargeInt => {
            ty.logical_type() == ValueLogicalType::LargeInt && anchor_matches(spec, ty.data_type())
        }
        TypeSpec::SqlDecimal => matches!(ty.value_type().kind(),
            ValueKind::Scalar(DataType::Decimal128(p, s)) if sql_decimal(*p, *s)),
        TypeSpec::Unknown => ty.data_type() == &DataType::Null,
        TypeSpec::JsonPath => {
            ty.logical_type() == ValueLogicalType::JsonPath
                || (matches!(mode, BindMode::TrinoCoercion)
                    && (crate::json_sql::is_text(ty) || ty.data_type() == &DataType::Null))
        }
        TypeSpec::Number => ty.logical_type() == ValueLogicalType::Number,
        TypeSpec::HyperLogLog => {
            ty.logical_type() == ValueLogicalType::HyperLogLog
                && ty.data_type() == &DataType::Binary
        }
        TypeSpec::QDigestBigint
        | TypeSpec::QDigestReal
        | TypeSpec::QDigestDouble
        | TypeSpec::TDigest
        | TypeSpec::SetDigest
            if matches!(mode, BindMode::TrinoCoercion) && ty.data_type() == &DataType::Null =>
        {
            true
        }
        TypeSpec::QDigestBigint => {
            ty.logical_type() == ValueLogicalType::QDigestBigint
                && ty.data_type() == &DataType::Binary
        }
        TypeSpec::QDigestReal => {
            ty.logical_type() == ValueLogicalType::QDigestReal
                && ty.data_type() == &DataType::Binary
        }
        TypeSpec::QDigestDouble => {
            ty.logical_type() == ValueLogicalType::QDigestDouble
                && ty.data_type() == &DataType::Binary
        }
        TypeSpec::SetDigest => {
            ty.logical_type() == ValueLogicalType::SetDigest && ty.data_type() == &DataType::Binary
        }
        TypeSpec::TDigest => {
            ty.logical_type() == ValueLogicalType::TDigest && ty.data_type() == &DataType::Binary
        }
        TypeSpec::JsonBinary => crate::json_sql::is_binary(ty) || ty.data_type() == &DataType::Null,
        TypeSpec::JsonDocument => crate::json_sql::is_json(ty) || ty.data_type() == &DataType::Null,
        TypeSpec::JsonText => crate::json_sql::is_text(ty) || ty.data_type() == &DataType::Null,
        // Final matching below uses the complete declared type including precision.
        TypeSpec::FixedTemporal(_) => true,
        TypeSpec::Json | TypeSpec::Variant => {
            let domain = if matches!(spec, TypeSpec::Json) {
                ValueLogicalType::Json
            } else {
                ValueLogicalType::Variant
            };
            ty.data_type() == &DataType::Null
                || (ty.logical_type() == domain && ty.data_type() == &DataType::LargeBinary)
        }
        TypeSpec::Color => {
            (matches!(mode, BindMode::TrinoCoercion) && ty.data_type() == &DataType::Null)
                || (ty.logical_type() == ValueLogicalType::Color
                    && ty.data_type() == &DataType::Int32)
        }
        TypeSpec::Uuid | TypeSpec::IpAddress => {
            let domain = match spec {
                TypeSpec::Uuid => ValueLogicalType::Uuid,
                _ => ValueLogicalType::IpAddress,
            };
            ty.data_type() == &DataType::Null
                || (ty.logical_type() == domain && ty.data_type() == &DataType::FixedSizeBinary(16))
        }
        _ => ty.logical_type() == ValueLogicalType::Physical,
    })
}
pub(crate) fn realize_value_with_construction<E>(
    spec: &TypeSpec,
    bindings: &Bindings<'_>,
    nullable: bool,
    creation: &mut ScalarConstruction<'_, E>,
) -> Result<FunctionValueType, ConstructionFailure<E>> {
    crate::scalar_type_recipe::ScalarTypeRecipe::new(spec, bindings, nullable)
        .materialize_with_construction(creation)
}

/// This existing frozen Map has an uninhabited key. Its value type remains
/// independent and complete, including nominal domains and nullability. It
/// cannot contain an entry without violating the ordinary non-null key rule.
/// This is a complete-type fact, independent of literal origin or row bytes.
pub fn has_uninhabited_map_key(value: &crate::FunctionValueType) -> bool {
    use novarocks_scalar_types::{ValueKind, ValueLogicalType};
    if value.logical_type() != ValueLogicalType::Physical
        || !has_uninhabited_map_key_carrier(value.data_type())
    {
        return false;
    }
    let ValueKind::Map { key, .. } = value.value_type().kind() else {
        return false;
    };
    !key.nullable() && matches!(key.kind(), ValueKind::Scalar(DataType::Null))
}

/// Signature-carrier constraint only; executable selection also checks the
/// complete semantic declaration through `has_uninhabited_map_key`.
pub(crate) fn has_uninhabited_map_key_carrier(value: &DataType) -> bool {
    let DataType::Map(entries, _) = value else {
        return false;
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return false;
    };
    fields.len() == 2
        && !entries.is_nullable()
        && fields[0].data_type() == &DataType::Null
        && !fields[0].is_nullable()
}

/// Report ambiguity from a dedicated binder without supplying guessed overloads.
pub fn ambiguous_overload<'a>(
    arguments: impl IntoIterator<Item = &'a FunctionValueType>,
) -> crate::FunctionBindingError {
    crate::FunctionBindingError::AmbiguousOverload {
        arguments: arguments.into_iter().map(render_value_type).collect(),
        candidates: Box::new([]),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::TimeUnit;

    fn unify<'sig>(
        spec: &'sig TypeSpec,
        ty: &DataType,
        bindings: &mut Bindings<'sig>,
        mode: BindMode,
    ) -> bool {
        unify_value_with_construction(
            spec,
            &FunctionValueType::new(ty.clone(), true),
            bindings,
            mode,
            &mut ScalarConstruction::<std::convert::Infallible>::new(
                novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
                None,
            ),
        )
        .unwrap()
    }

    fn list_of(item: DataType) -> DataType {
        DataType::List(Arc::new(Field::new("item", item, true)))
    }

    fn map_of(k: DataType, v: DataType) -> DataType {
        DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(
                    vec![
                        Arc::new(Field::new("key", k, false)),
                        Arc::new(Field::new("value", v, true)),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        )
    }

    #[test]
    fn anchor_matches_primitive_types() {
        assert!(anchor_matches(&TypeSpec::Int64, &DataType::Int64));
        assert!(!anchor_matches(&TypeSpec::Int64, &DataType::Int32));
        assert!(anchor_matches(&TypeSpec::Utf8, &DataType::Utf8));
        assert!(anchor_matches(&TypeSpec::Utf8, &DataType::LargeUtf8));
        assert!(anchor_matches(
            &TypeSpec::Datetime,
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        ));
        assert!(anchor_matches(
            &TypeSpec::AnyDecimal128,
            &DataType::Decimal128(38, 9)
        ));
    }

    #[test]
    fn anchor_matches_list_recursively() {
        let spec = TypeSpec::List(Box::new(TypeSpec::Int64));
        assert!(anchor_matches(&spec, &list_of(DataType::Int64)));
        assert!(!anchor_matches(&spec, &list_of(DataType::Int32)));
    }

    #[test]
    fn anchor_matches_map_recursively() {
        let spec = TypeSpec::Map(Box::new(TypeSpec::Utf8), Box::new(TypeSpec::Int64));
        assert!(anchor_matches(
            &spec,
            &map_of(DataType::Utf8, DataType::Int64)
        ));
        assert!(!anchor_matches(
            &spec,
            &map_of(DataType::Utf8, DataType::Int32)
        ));
    }

    #[test]
    fn unify_binds_type_variable() {
        let spec = TypeSpec::Any("T");
        let mut b = Bindings::default();
        assert!(unify(&spec, &DataType::Int64, &mut b, BindMode::Strict));
        assert_eq!(b.lookup("T"), Some(DataType::Int64));
    }

    #[test]
    fn unify_strict_rejects_inconsistent_binding() {
        // `f(T, T)` called with `(Int64, Utf8)` must fail in strict mode.
        let arg_spec = TypeSpec::Any("T");
        let mut b = Bindings::default();
        assert!(unify(&arg_spec, &DataType::Int64, &mut b, BindMode::Strict));
        assert!(!unify(&arg_spec, &DataType::Utf8, &mut b, BindMode::Strict));
    }

    #[test]
    fn unify_trino_coercion_merges_compatible_bindings() {
        // `coalesce(T, T)` called with `(Int8, Int64)` under Trino coercion
        // binds T to the wider type (Int64).
        let arg_spec = TypeSpec::Any("T");
        let mut b = Bindings::default();
        assert!(unify(
            &arg_spec,
            &DataType::Int8,
            &mut b,
            BindMode::TrinoCoercion
        ));
        assert!(unify(
            &arg_spec,
            &DataType::Int64,
            &mut b,
            BindMode::TrinoCoercion
        ));
        assert_eq!(b.lookup("T"), Some(DataType::Int64));
    }

    #[test]
    fn unify_list_with_type_variable() {
        // `array_append(List<T>, T) -> List<T>`: bind T from List<Int64>.
        let arg0 = TypeSpec::List(Box::new(TypeSpec::Any("T")));
        let arg1 = TypeSpec::Any("T");
        let mut b = Bindings::default();
        assert!(unify(
            &arg0,
            &list_of(DataType::Int64),
            &mut b,
            BindMode::Strict
        ));
        assert!(unify(&arg1, &DataType::Int64, &mut b, BindMode::Strict));
        assert_eq!(b.lookup("T"), Some(DataType::Int64));
    }

    #[test]
    fn realize_returns_concrete_type_for_anchor() {
        let b = Bindings::default();
        assert_eq!(realize(&TypeSpec::Int64, &b).unwrap(), DataType::Int64);
        assert_eq!(realize(&TypeSpec::Utf8, &b).unwrap(), DataType::Utf8View);
        assert_eq!(
            realize(&TypeSpec::Datetime, &b).unwrap(),
            DataType::Timestamp(TimeUnit::Microsecond, None)
        );
    }

    #[test]
    fn realize_returns_list_with_bound_type_variable() {
        let mut b = Bindings::default();
        b.bind("T", &DataType::Int64);
        let spec = TypeSpec::List(Box::new(TypeSpec::Any("T")));
        assert_eq!(realize(&spec, &b).unwrap(), list_of(DataType::Int64));
    }

    #[test]
    fn realize_returns_err_for_unbound_type_variable() {
        let b = Bindings::default();
        let spec = TypeSpec::Any("T");
        assert!(realize(&spec, &b).is_err());
    }

    #[test]
    fn uninhabited_map_key_carrier_constraint_refuses_nullable_key_and_entries() {
        for (key_nullable, entries_nullable) in [(true, false), (false, true), (true, true)] {
            let carrier = DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("key", DataType::Null, key_nullable),
                            Field::new("value", DataType::Int32, true),
                        ]
                        .into(),
                    ),
                    entries_nullable,
                )),
                false,
            );
            assert!(!has_uninhabited_map_key_carrier(&carrier));
        }
        assert!(!has_uninhabited_map_key_carrier(&DataType::Null));
    }
}
