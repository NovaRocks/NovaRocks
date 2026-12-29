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
use crate::{ColumnType, Temporal, Value};

#[test]
fn text_is_never_split_or_rewritten() {
    assert_eq!(check_text("SELECT ':literal;?', `a:b`, ? /* ; */"), Ok(()));
    assert_eq!(check_text("SELECT :named"), Err(Failure::ChangedText));
    assert_eq!(check_text("SELECT :named, ?"), Err(Failure::ChangedText));
    // The server's prepare command is the one-statement boundary.
    assert_eq!(check_text("SELECT 1; SELECT 2"), Ok(()));
}

#[test]
fn no_replay_after_losing_a_write_response() {
    let lost = || {
        mysql_async::Error::Io(mysql_async::IoError::Io(
            std::io::ErrorKind::BrokenPipe.into(),
        ))
    };
    assert_eq!(
        classify(Stage::Prepare)(lost()),
        Failure::NotExecuted(Stage::Prepare)
    );
    assert_eq!(classify(Stage::Read)(lost()), Failure::Interrupted);
    assert_eq!(classify(Stage::Execute)(lost()), Failure::OutcomeUnknown);
    let rejection = mysql_async::Error::Server(mysql_async::ServerError {
        code: 1142,
        state: "42000".into(),
        message: "private statement".into(),
    });
    let error = classify(Stage::Execute)(rejection);
    assert_eq!(
        error,
        Failure::Rejected {
            stage: Stage::Execute,
            code: 1142,
            state: "42000".into()
        }
    );
    assert!(!error.to_string().contains("private"));
}

#[test]
fn use_the_declared_type_and_the_connection_offset() {
    let wall = Value::Date(2024, 2, 29, 23, 59, 59, 123456);
    let next_day = Value::Date(2024, 3, 1, 7, 59, 59, 123456);
    let utc = SessionOffset(0);
    let east = SessionOffset(480);
    assert_eq!(SessionOffset(-30).sql(), "SET SESSION time_zone = '-00:30'");
    let timestamp = ColumnType::MYSQL_TYPE_TIMESTAMP;
    let datetime = ColumnType::MYSQL_TYPE_DATETIME;
    assert_eq!(
        utc.decode(timestamp, &wall),
        east.decode(timestamp, &next_day)
    );
    assert_eq!(utc.decode(datetime, &wall), east.decode(datetime, &wall));
    assert_ne!(utc.decode(timestamp, &wall), east.decode(timestamp, &wall));
    assert_eq!(
        utc.decode(datetime, &Value::Date(0, 0, 0, 0, 0, 0, 0)),
        Ok(Temporal::ZeroDate)
    );
    assert_eq!(
        utc.decode(datetime, &Value::Date(2025, 2, 29, 0, 0, 0, 0)),
        Err(Failure::InvalidTime)
    );
    assert_eq!(
        utc.decode(datetime, &Value::NULL),
        Err(Failure::InvalidTime)
    );
}

#[test]
fn compare_blob_layout_without_losing_type_information() {
    let prepared = Column::new(ColumnType::MYSQL_TYPE_MEDIUM_BLOB)
        .with_column_length(16777216)
        .with_character_set(45)
        .with_name(b"payload")
        .with_decimals(31);
    let actual = Column::new(ColumnType::MYSQL_TYPE_BLOB)
        .with_column_length(16777216)
        .with_character_set(45)
        .with_name(b"payload")
        .with_flags(crate::ColumnFlags::BLOB_FLAG);
    assert!(same_output(&prepared, &actual));
    assert!(!same_output(
        &prepared,
        &actual.clone().with_character_set(63)
    ));
    assert!(!same_output(
        &prepared,
        &actual.clone().with_column_length(12)
    ));
    assert!(!same_output(&prepared, &actual.with_name(b"other")));
    let decimal = Column::new(ColumnType::MYSQL_TYPE_NEWDECIMAL).with_decimals(8);
    assert!(!same_output(&decimal, &decimal.clone().with_decimals(0)));
}

#[test]
fn count_preserves_integer_sign_without_a_string_flag() {
    use crate::ColumnFlags;
    let count = Column::new(ColumnType::MYSQL_TYPE_LONGLONG).with_flags(ColumnFlags::NOT_NULL_FLAG);
    let prepared = count
        .clone()
        .with_flags(count.flags() | ColumnFlags::BINARY_FLAG);
    assert!(same_output(&prepared, &count));
    let unsigned = count
        .clone()
        .with_flags(count.flags() | ColumnFlags::UNSIGNED_FLAG);
    assert!(!same_output(&prepared, &unsigned));
}
