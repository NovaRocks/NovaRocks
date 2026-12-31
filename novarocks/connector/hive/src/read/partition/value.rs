// SPDX-License-Identifier: Apache-2.0

//! Trino 484 parses names for pruning and prefilled row values separately.
use super::*;
use arrow_array::{ArrayRef, Date32Array, Int32Array, Int64Array, StringViewArray, new_null_array};
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use novarocks_connector_types::ConnectorValue as Value;

const DEFAULT: &str = "__HIVE_DEFAULT_PARTITION__";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum KeyType {
    Bigint,
    Integer,
    Date,
    String,
}

fn invalid_value() -> Error {
    Error::new(
        Kind::CorruptData,
        "HIVE_INVALID_PARTITION_VALUE: Invalid Hive partition key",
    )
    .with_public_failure_detail()
}

fn date(text: &str) -> Option<i32> {
    // HiveUtil.parseHiveDate also accepts a timestamp at midnight.
    let day = if text.contains(' ') {
        let time = ["%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S%.f"]
            .into_iter()
            .find_map(|pattern| NaiveDateTime::parse_from_str(text, pattern).ok())?;
        if time.time() != NaiveTime::MIN {
            return None;
        }
        time.date()
    } else {
        NaiveDate::parse_from_str(text, "%Y-%m-%d").ok()?
    };
    i32::try_from((day - NaiveDate::from_ymd_opt(1970, 1, 1)?).num_days()).ok()
}

impl KeyType {
    pub(super) fn bind(ty: &str) -> Result<Self, Error> {
        Ok(match ty.trim().to_ascii_lowercase().as_str() {
            "string" => Self::String,
            "int" => Self::Integer,
            "bigint" => Self::Bigint,
            "date" => Self::Date,
            _ => return Err(unavailable("Unsupported Hive partition type")),
        })
    }
    fn arrow(self) -> DataType {
        match self {
            Self::Bigint => DataType::Int64,
            Self::Integer => DataType::Int32,
            Self::String => DataType::Utf8View,
            Self::Date => DataType::Date32,
        }
    }
    pub(in crate::read) fn kind(self) -> ValueKind {
        match self {
            Self::String => ValueKind::String,
            _ => ValueKind::Scalar(self.arrow()),
        }
    }
    fn parse(self, raw: &str) -> Result<Value, Error> {
        Ok(match self {
            Self::Bigint => Value::BigInt(raw.parse().map_err(|_| invalid_value())?),
            Self::Integer => Value::Integer(raw.parse().map_err(|_| invalid_value())?),
            Self::Date => Value::Date(date(raw).ok_or_else(invalid_value)?),
            Self::String => Value::Varchar(raw.into()),
        })
    }
    pub(super) fn candidate(self, raw: &str) -> Result<Option<Value>, Error> {
        if raw == DEFAULT {
            return Ok(None);
        }
        match (self, raw) {
            (Self::Bigint, "") => Ok(Some(Value::BigInt(0))),
            (Self::Integer, "") => Ok(Some(Value::Integer(0))),
            _ => self.parse(raw).map(Some),
        }
    }
    pub(in crate::read) fn prefill(self, raw: &str) -> Result<Constant, Error> {
        if matches!(raw, DEFAULT | r"\N") {
            return Ok(Constant::Null(self.arrow()));
        }
        self.parse(raw).map(Constant::Value)
    }
}

#[derive(Debug)]
pub(crate) enum Constant {
    Null(DataType),
    Value(Value),
}

impl Constant {
    pub(in crate::read) fn repeat(&self, n: usize) -> Result<ArrayRef, Error> {
        Ok(match self {
            Self::Null(ty) => new_null_array(ty, n),
            Self::Value(Value::Date(day)) => Arc::new(Date32Array::from_value(*day, n)),
            Self::Value(Value::BigInt(v)) => Arc::new(Int64Array::from_value(*v, n)),
            Self::Value(Value::Integer(v)) => Arc::new(Int32Array::from_value(*v, n)),
            Self::Value(Value::Varchar(v)) => Arc::new(StringViewArray::from_iter_values(
                std::iter::repeat_n(v.as_ref(), n),
            )),
            Self::Value(_) => return Err(invalid()),
        })
    }
}
