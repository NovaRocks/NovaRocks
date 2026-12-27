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

use novarocks_fs::{FileErrorKind, FileReadRange, FsLocation, FsScheme};

#[test]
fn parses_local_path() {
    let location = FsLocation::parse("/tmp/a.parquet").expect("local path");
    assert_eq!(location.scheme(), FsScheme::Local);
}

#[test]
fn parses_object_store_schemes() {
    for location in [
        "s3://bucket/a.parquet",
        "s3a://bucket/a.parquet",
        "oss://bucket/a.parquet",
    ] {
        assert_eq!(
            FsLocation::parse(location).expect(location).scheme(),
            FsScheme::ObjectStore
        );
    }
}

#[test]
fn parses_hdfs_uri() {
    let location = FsLocation::parse("hdfs://namenode/a.parquet").expect("hdfs URI");
    assert_eq!(location.scheme(), FsScheme::Hdfs);
    assert_eq!(location.authority(), Some("namenode"));
}

#[test]
fn bounded_range_rejects_zero_and_overflow() {
    assert_eq!(
        FileReadRange::bounded(0, 0).expect_err("zero").kind(),
        FileErrorKind::Invalid
    );
    assert_eq!(
        FileReadRange::bounded(u64::MAX, 1)
            .expect_err("overflow")
            .kind(),
        FileErrorKind::Invalid
    );
}
