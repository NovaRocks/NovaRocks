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

#[test]
fn uri_components_and_form_encoding() {
    let url = "https://example.org:8080/p?a=b#x";
    for (name, out) in [
        ("url_extract_protocol", "https"),
        ("url_extract_host", "example.org"),
        ("url_extract_path", "/p"),
        ("url_extract_query", "a=b"),
        ("url_extract_fragment", "x"),
    ] {
        check(name, &[text(url)], text(out));
    }
    check("url_extract_parameter", &[text(url), text("a")], text("b"));
    check("url_extract_port", &[text(url)], big(8080));
    check("url_encode", &[varchar("a +", 3)], varchar("a+%2B", 36));
    check("url_decode", &[text("a+%2B")], text("a +"));
}
