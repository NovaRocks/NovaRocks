// SPDX-License-Identifier: Apache-2.0

//! Hive file ordinals are independent of SQL-visible column positions.
// Design: ADR-0484 (docs/adr/ADR-0484-bind-hive-discovery-to-the-installed-catalog.md)
use arrow_schema::DataType;
use novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation as Creation;
use novarocks_connector_types::{
    ConnectorError as Error, ConnectorErrorKind as Kind, PureConnectorCompileError as Compile,
};
use novarocks_hive_metastore::{Field, Table};
use novarocks_scalar_types::{
    CharacterKind, CharacterType, FunctionValueType, TemporalPrecision, TemporalType, ValueKind,
    ValueLayout, ValueTypeRef,
};
use std::collections::BTreeSet;

pub(crate) fn invalid(reason: &str) -> Error {
    Error::new(
        Kind::CorruptData,
        format!("HIVE_INVALID_METADATA: {reason}"),
    )
    .with_public_failure_detail()
}

#[derive(Debug)]
pub(crate) struct Column {
    pub name: String,
    pub ty: Scalar,
    pub ordinal: usize,
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum Scalar {
    Boolean,
    Tinyint,
    Smallint,
    Integer,
    Bigint,
    Float,
    Double,
    Decimal(u8, u8),
    Date,
    Timestamp(u8),
    Binary,
    String,
    Varchar(u32),
    Char(u32),
}

impl Scalar {
    pub(crate) fn kind(self) -> Result<ValueKind, Error> {
        use Scalar::*;
        let invalid_type = || invalid("Invalid Hive column type");
        Ok(match self {
            Boolean => ValueKind::Scalar(DataType::Boolean),
            Tinyint => ValueKind::Scalar(DataType::Int8),
            Smallint => ValueKind::Scalar(DataType::Int16),
            Integer => ValueKind::Scalar(DataType::Int32),
            Bigint => ValueKind::Scalar(DataType::Int64),
            Float => ValueKind::Scalar(DataType::Float32),
            Double => ValueKind::Scalar(DataType::Float64),
            Decimal(p, s) if (1..=38).contains(&p) && s <= p => {
                ValueKind::Scalar(DataType::Decimal128(p, s as i8))
            }
            Date => ValueKind::Scalar(DataType::Date32),
            Timestamp(digits @ (3 | 6 | 9)) => ValueKind::Temporal(TemporalType::Timestamp(
                TemporalPrecision::new(digits).map_err(|_| invalid_type())?,
            )),
            Binary => ValueKind::Binary,
            String => ValueKind::String,
            Varchar(width) | Char(width) => ValueKind::BoundedCharacter(
                CharacterType::new(
                    if matches!(self, Char(_)) {
                        CharacterKind::Char
                    } else {
                        CharacterKind::Varchar
                    },
                    width,
                )
                .ok_or_else(invalid_type)?,
            ),
            _ => return Err(invalid_type()),
        })
    }

    pub(crate) fn parse(input: &str, precision: &str) -> Result<Option<Self>, Error> {
        let invalid_type = || invalid("Invalid Hive column type");
        let text = input.trim().to_ascii_lowercase();
        let ty = match text.as_str() {
            "boolean" => Self::Boolean,
            "tinyint" => Self::Tinyint,
            "smallint" => Self::Smallint,
            "int" => Self::Integer,
            "bigint" => Self::Bigint,
            "float" => Self::Float,
            "double" => Self::Double,
            "date" => Self::Date,
            "string" => Self::String,
            "binary" => Self::Binary,
            "timestamp" => {
                let digits = match precision {
                    "MILLISECONDS" => 3,
                    "MICROSECONDS" => 6,
                    "NANOSECONDS" => 9,
                    _ => return Err(invalid("Invalid timestamp precision")),
                };
                Self::Timestamp(digits)
            }
            "void" | "interval_year_month" | "interval_day_time" | "variant" => return Ok(None),
            "" => return Err(invalid_type()),
            value => {
                let Some((name, args)) = value.strip_suffix(')').and_then(|v| v.split_once('('))
                else {
                    return Err(
                        Error::new(Kind::Unsupported, "Unsupported Hive column type")
                            .with_public_failure_detail(),
                    );
                };
                match name {
                    "char" | "varchar" => {
                        let width = args.trim().parse::<u32>().map_err(|_| invalid_type())?;
                        let (kind, max) = if name == "char" {
                            (CharacterKind::Char, 255)
                        } else {
                            (CharacterKind::Varchar, 65535)
                        };
                        // HiveChar and HiveVarchar lengths are measured in code points.
                        if !(1..=max).contains(&width) {
                            return Err(invalid_type());
                        }
                        if kind == CharacterKind::Char {
                            Self::Char(width)
                        } else {
                            Self::Varchar(width)
                        }
                    }
                    "decimal" => {
                        let (p, s) = args.split_once(',').ok_or_else(invalid_type)?;
                        let p = p.trim().parse::<u8>().map_err(|_| invalid_type())?;
                        let s = s.trim().parse::<u8>().map_err(|_| invalid_type())?;
                        if !(1..=38).contains(&p) || s > p {
                            return Err(invalid_type());
                        }
                        Self::Decimal(p, s)
                    }
                    _ => {
                        return Err(
                            Error::new(Kind::Unsupported, "Unsupported Hive column type")
                                .with_public_failure_detail(),
                        );
                    }
                }
            }
        };
        Ok(Some(ty))
    }
}

pub(crate) fn columns(table: &Table, precision: &str) -> Result<Vec<Column>, Error> {
    let file = table
        .storage
        .as_ref()
        .and_then(|sd| sd.columns.as_deref())
        .ok_or_else(|| invalid("Missing Hive storage columns"))?;
    let partitions = table.partition_keys.as_deref().unwrap_or_default();
    bind(file, partitions, precision)
}

fn bind(file: &[Field], partitions: &[Field], precision: &str) -> Result<Vec<Column>, Error> {
    let mut names = BTreeSet::new();
    let mut result = Vec::new();
    for (fields, precision, partition) in
        [(file, precision, false), (partitions, "MILLISECONDS", true)]
    {
        for (index, field) in fields.iter().enumerate() {
            let name = field
                .name
                .as_deref()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| invalid("Missing Hive column name"))?
                .to_lowercase();
            if !names.insert(name.clone()) {
                return Err(invalid("Duplicate Hive column"));
            }
            let ty = field
                .hive_type
                .as_deref()
                .ok_or_else(|| invalid("Missing Hive column type"))?;
            let Some(ty) = Scalar::parse(ty, precision)? else {
                if partition {
                    return Err(Error::new(
                        Kind::Unsupported,
                        "Unsupported Hive partition column type",
                    )
                    .with_public_failure_detail());
                }
                continue;
            };
            result.push(Column {
                name,
                ty,
                ordinal: if partition { file.len() + index } else { index },
                comment: field.comment.clone(),
            });
        }
    }
    Ok(result)
}

impl Column {
    pub fn typed(
        &self,
        creation: &mut Creation<'_>,
    ) -> Result<(DataType, FunctionValueType), Compile<Error>> {
        typed(self.ty.kind()?, creation)
    }
}

pub(crate) fn layout(kind: &ValueKind) -> Result<DataType, Error> {
    let invalid_type = || invalid("Invalid Hive value layout");
    let ty = match kind {
        ValueKind::Scalar(t) => t.clone(),
        ValueKind::Temporal(t) => t.carrier(),
        kind => kind
            .ordinary_byte_execution_layout()
            .ok_or_else(invalid_type)?,
    };
    Ok(ty)
}

pub(crate) fn typed(
    kind: ValueKind,
    creation: &mut Creation<'_>,
) -> Result<(DataType, FunctionValueType), Compile<Error>> {
    let invalid_type = || invalid("Invalid Hive value layout");
    let ty = layout(&kind)?;
    creation.request(ValueTypeRef::storage_allocation_layout().map_err(|_| invalid_type())?)?;
    let value =
        ValueTypeRef::try_new(kind, true, creation.storage()).map_err(|_| invalid_type())?;
    let layout = ValueLayout::try_new(&ty, creation.storage()).map_err(|_| invalid_type())?;
    let binding = FunctionValueType::try_from_value(value, layout).map_err(|_| invalid_type())?;
    Ok((ty, binding))
}

#[cfg(test)]
mod tests;
