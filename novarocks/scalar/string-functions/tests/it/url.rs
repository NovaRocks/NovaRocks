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

#[test]
fn malformed_escapes_and_utf8_have_distinct_outcomes() {
    invalid(
        "url_decode",
        &[text("prefix%2")],
        text(""),
        "URLDecoder: incomplete trailing escape (%) pattern",
    );
    invalid(
        "url_decode",
        &[text("prefix%AG")],
        text(""),
        "URLDecoder: illegal hexadecimal digit in escape (%) pattern",
    );
    check("url_decode", &[text("%ED%A0%80%41+%C3%A9")], text("�A é"));
    check("url_encode", &[text("~ /é")], text("%7E+%2F%C3%A9"));
}

#[test]
fn long_uri_scans_and_form_conversion_can_stop_inside_one_value() {
    let path = "abc".repeat(8192);
    cancel_long_call(
        "url_extract_path",
        &[text(&format!("https://example.org/{path}"))],
    );
    cancel_long_call("url_decode", &[text(&"%41".repeat(8192))]);
    cancel_long_call("url_encode", &[text(&path)]);
}
