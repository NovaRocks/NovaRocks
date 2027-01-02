// SPDX-License-Identifier: Apache-2.0

//! SHOW CREATE uses public properties of the authorized HMS observation.
//! In particular, the raw parameters of $properties are not DDL properties.

use crate::{columns::invalid, discovery::Binding};
use novarocks_connector_api::connector::{ConnectorDisplayColumn, ConnectorTableDeclaration};
use novarocks_connector_types::{ConnectorError as Error, DdlPropertyValue as Value};
use novarocks_hive_metastore::{Parameters, Storage};

#[cfg(test)]
mod tests;

type Properties = Vec<(String, Value)>;

pub(super) fn table(binding: &Binding) -> Result<ConnectorTableDeclaration, Error> {
    let original = &binding.original;
    let mut properties = Vec::new();
    let params = original.parameters.as_ref();
    let base = binding.metadata_table.is_none();
    if base {
        let sd = original
            .storage
            .as_ref()
            .ok_or_else(|| invalid("Missing Hive storage descriptor"))?;
        if original.table_type.as_deref() == Some("EXTERNAL_TABLE") {
            let location = sd
                .location
                .clone()
                .ok_or_else(|| invalid("Missing external Hive table location"))?;
            properties.push(("external_location".into(), Value::Varchar(location)));
        }
        if let Some(format) = format_name(sd) {
            properties.push(("format".into(), Value::Varchar(format.into())));
        }
        let keys = original.partition_keys.as_deref().unwrap_or_default();
        if !keys.is_empty() {
            let names = keys
                .iter()
                .map(|key| {
                    key.name
                        .clone()
                        .map(Some)
                        .ok_or_else(|| invalid("Missing partition column name"))
                })
                .collect::<Result<_, _>>()?;
            properties.push(("partitioned_by".into(), Value::ArrayVarchar(names)));
        }
        bucket_properties(&mut properties, sd, params)?;
        table_properties(&mut properties, sd, params)?;
    }
    let columns = binding
        .columns
        .iter()
        .enumerate()
        .map(|(ordinal, column)| {
            Ok(ConnectorDisplayColumn {
                ordinal,
                comment: column.comment.clone(),
                properties: match params {
                    Some(p) if base => projection(p, &column.name)?,
                    _ => vec![],
                },
            })
        })
        .collect::<Result<_, Error>>()?;
    Ok(ConnectorTableDeclaration::ReadSchema {
        columns,
        properties,
        comment: params
            .filter(|_| base)
            .and_then(|p| p.get("comment"))
            .cloned(),
    })
}

// HiveMetadata.extractHiveStorageFormat identifies the writer, not the reader.
// A format outside the public enum has no corresponding format property.
fn format_name(sd: &Storage) -> Option<&'static str> {
    let output = sd
        .output_format
        .as_deref()?
        .strip_prefix("org.apache.hadoop.hive.ql.io.")?;
    let serde = sd.serde.as_ref()?.library.as_deref()?;
    Some(match (output, serde) {
        (
            "parquet.MapredParquetOutputFormat",
            "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
        ) => "PARQUET",
        ("orc.OrcOutputFormat", "org.apache.hadoop.hive.ql.io.orc.OrcSerde") => "ORC",
        ("avro.AvroContainerOutputFormat", "org.apache.hadoop.hive.serde2.avro.AvroSerDe") => {
            "AVRO"
        }
        (
            "RCFileOutputFormat",
            "org.apache.hadoop.hive.serde2.columnar.LazyBinaryColumnarSerDe",
        ) => "RCBINARY",
        ("RCFileOutputFormat", "org.apache.hadoop.hive.serde2.columnar.ColumnarSerDe") => "RCTEXT",
        ("HiveSequenceFileOutputFormat", "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe") => {
            "SEQUENCEFILE"
        }
        (
            "HiveSequenceFileOutputFormat",
            "com.twitter.elephantbird.hive.serde.ProtobufDeserializer",
        ) => "SEQUENCEFILE_PROTOBUF",
        ("HiveIgnoreKeyTextOutputFormat", serde) => match serde {
            "org.apache.hive.hcatalog.data.JsonSerDe" => "JSON",
            "org.openx.data.jsonserde.JsonSerDe" => "OPENX_JSON",
            "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe" => "TEXTFILE",
            "org.apache.hadoop.hive.serde2.OpenCSVSerde" => "CSV",
            "org.apache.hadoop.hive.serde2.RegexSerDe" => "REGEX",
            "com.esri.hadoop.hive.serde.EsriJsonSerDe" => "ESRI",
            "com.esri.hadoop.hive.serde.GeoJsonSerDe" => "ESRI_GEO_JSON",
            _ => return None,
        },
        _ => return None,
    })
}

fn bucket_properties(
    out: &mut Properties,
    sd: &Storage,
    p: Option<&Parameters>,
) -> Result<(), Error> {
    let Some(count) = sd.bucket_count.filter(|count| *count > 0) else {
        return Ok(());
    };
    let version = match p
        .and_then(|p| p.get("bucketing_version"))
        .map(String::as_str)
    {
        None | Some("1") => 1,
        Some("2") => 2,
        _ => return Err(invalid("Invalid Hive bucketing version")),
    };
    let columns = sd
        .bucket_columns
        .as_ref()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("Missing Hive bucket columns"))?;
    let sorted = sd
        .sort_columns
        .iter()
        .flatten()
        .map(|column| {
            let n = column
                .name
                .as_deref()
                .ok_or_else(|| invalid("Missing Hive sort column name"))?;
            match column.order {
                Some(1) => Ok(Some(n.to_owned())),
                Some(0) => Ok(Some(format!("{n} DESC"))),
                _ => Err(invalid("Invalid Hive sort order")),
            }
        })
        .collect::<Result<_, _>>()?;
    out.extend([
        ("bucketing_version".into(), Value::Integer(version)),
        ("bucket_count".into(), Value::Integer(count)),
        (
            "bucketed_by".into(),
            Value::ArrayVarchar(columns.iter().cloned().map(Some).collect()),
        ),
        ("sorted_by".into(), Value::ArrayVarchar(sorted)),
    ]);
    Ok(())
}

fn strings(s: &str) -> Value {
    Value::ArrayVarchar(
        s.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| Some(s.to_owned()))
            .collect(),
    )
}
fn integer(s: &str) -> Result<Value, Error> {
    s.parse()
        .map(Value::Integer)
        .map_err(|_| invalid("Invalid integer in Hive table properties"))
}

fn table_properties(
    out: &mut Properties,
    sd: &Storage,
    p: Option<&Parameters>,
) -> Result<(), Error> {
    let table = |key: &str| p.and_then(|p| p.get(key)).map(String::as_str);
    for (key, name) in [
        (
            "storage.location.template",
            "partition_projection_location_template",
        ),
        ("projection.enabled", "partition_projection_enabled"),
        (
            "trino.partition_projection.ignore",
            "partition_projection_ignore",
        ),
        ("avro.schema.url", "avro_schema_url"),
        ("avro.schema.literal", "avro_schema_literal"),
        ("orc.bloom.filter.columns", "orc_bloom_filter_columns"),
        ("orc.bloom.filter.fpp", "orc_bloom_filter_fpp"),
        ("auto.purge", "auto_purge"),
    ] {
        let Some(s) = table(key) else { continue };
        let value = match key {
            "projection.enabled" | "trino.partition_projection.ignore" => {
                Value::Boolean(s.eq_ignore_ascii_case("true"))
            }
            "auto.purge" if !s.eq_ignore_ascii_case("true") => continue,
            "auto.purge" => Value::Boolean(true),
            "orc.bloom.filter.columns" => strings(s),
            "orc.bloom.filter.fpp" => Value::Double(
                s.parse()
                    .map_err(|_| invalid("Invalid ORC bloom filter probability"))?,
            ),
            _ => Value::Varchar(s.to_owned()),
        };
        out.push((name.into(), value));
    }
    let serde = sd.serde.as_ref().and_then(|s| s.parameters.as_ref());
    for (key, name) in [
        ("skip.header.line.count", "skip_header_line_count"),
        ("skip.footer.line.count", "skip_footer_line_count"),
        ("serialization.null.format", "null_format"),
        (
            "serialization.last.column.takes.rest",
            "last_column_takes_rest",
        ),
        ("field.delim", "textfile_field_separator"),
        ("escape.delim", "textfile_field_separator_escape"),
        ("quoteChar", "csv_quote"),
        ("separatorChar", "csv_separator"),
        ("escapeChar", "csv_escape"),
        ("input.regex", "regex"),
        ("input.regex.case.insensitive", "regex_case_insensitive"),
    ] {
        let s = match (
            serde.and_then(|p| p.get(key)).map(String::as_str),
            table(key),
        ) {
            (Some(a), Some(b)) if a != b => {
                return Err(invalid("Conflicting Hive table and SerDe properties"));
            }
            (Some(s), _) | (_, Some(s)) => s,
            (None, None) => continue,
        };
        let value = match key {
            "skip.header.line.count" | "skip.footer.line.count" => integer(s)?,
            "serialization.last.column.takes.rest" | "input.regex.case.insensitive" => {
                Value::Boolean(s.eq_ignore_ascii_case("true"))
            }
            "quoteChar" | "separatorChar" | "escapeChar" => Value::Varchar(
                s.chars()
                    .next()
                    .ok_or_else(|| invalid("Empty Hive CSV property"))?
                    .to_string(),
            ),
            _ => Value::Varchar(s.to_owned()),
        };
        out.push((name.into(), value));
    }
    Ok(())
}

fn projection(p: &Parameters, column: &str) -> Result<Properties, Error> {
    let mut out = Vec::new();
    for suffix in [
        "type",
        "range",
        "values",
        "digits",
        "interval",
        "interval.unit",
        "format",
    ] {
        let Some(s) = p.get(&format!("projection.{column}.{suffix}")) else {
            continue;
        };
        let value = match suffix {
            "type" => {
                let t = s.to_ascii_uppercase();
                if !matches!(t.as_str(), "ENUM" | "INTEGER" | "DATE" | "INJECTED") {
                    return Err(invalid("Invalid Hive partition projection type"));
                }
                Value::Varchar(t)
            }
            "interval.unit" => Value::Varchar(s.to_ascii_uppercase()),
            "digits" | "interval" => integer(s)?,
            "range" | "values" => strings(s),
            _ => Value::Varchar(s.to_owned()),
        };
        out.push((
            format!("partition_projection_{}", suffix.replace('.', "_")),
            value,
        ));
    }
    Ok(out)
}
