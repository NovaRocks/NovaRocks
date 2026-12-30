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

use super::{Error, invalid};
use crate::{Conversion, Value, columns::BoundColumn};
use std::borrow::Cow;

pub(super) fn utf8(bytes: &[u8]) -> Result<&str, Error> {
    std::str::from_utf8(bytes).map_err(|_| invalid("Invalid UTF-8 in MySQL character value"))
}

pub(super) fn text<'a>(column: &BoundColumn, value: &'a Value) -> Result<Cow<'a, str>, Error> {
    let source = &column.original;
    if column.mapping.read == Conversion::ToVarchar {
        return Ok(match value {
            Value::Int(n) => n.to_string().into(),
            Value::UInt(n) => n.to_string().into(),
            Value::Float(n) => n.to_string().into(),
            Value::Double(n) => n.to_string().into(),
            Value::Bytes(b) if source.kind == "bit" && b.len() <= 8 && !b.is_empty() => {
                let mut bytes = [0; 8];
                bytes[8 - b.len()..].copy_from_slice(b);
                u64::from_be_bytes(bytes).to_string().into()
            }
            Value::Bytes(b) => utf8(b)?.into(),
            Value::Date(y, m, d, h, min, s, us) => {
                let day = format!("{y:04}-{m:02}-{d:02}");
                if source.kind == "date" {
                    day.into()
                } else {
                    format!("{day} {h:02}:{min:02}:{s:02}{}", fraction(*us)).into()
                }
            }
            Value::Time(neg, days, h, m, s, us) => format!(
                "{}{:02}:{m:02}:{s:02}{}",
                if *neg { "-" } else { "" },
                u64::from(*days) * 24 + u64::from(*h),
                fraction(*us)
            )
            .into(),
            _ => return Err(invalid("Cannot convert MySQL value to VARCHAR")),
        });
    }
    let Value::Bytes(b) = value else {
        return Err(invalid("Expected MySQL character value"));
    };
    let text = utf8(b)?;
    let text = if source.kind == "char" {
        text.trim_end_matches(' ')
    } else {
        text
    };
    if source
        .characters
        .is_some_and(|limit| text.chars().count() as u64 > limit)
    {
        return Err(invalid("MySQL character value exceeds the bound length"));
    }
    Ok(text.into())
}

fn fraction(micros: u32) -> String {
    if micros == 0 {
        String::new()
    } else {
        format!(".{micros:06}").trim_end_matches('0').to_owned()
    }
}
