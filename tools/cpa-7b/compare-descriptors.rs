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

use prost_reflect::{
    prost::Message,
    prost_types::{DescriptorProto, EnumDescriptorProto, FileDescriptorSet, descriptor_proto},
};
use std::{collections::BTreeMap, env, fs, path::Path};

#[derive(Default)]
struct Names {
    // Original qualified name -> (owning file, original number, new leaf).
    rows: BTreeMap<String, (String, String, String)>,
    used: usize,
    retired: bool,
}

impl Names {
    fn read(text: &str) -> Self {
        let mut names = Self::default();
        for row in text.lines() {
            let parts: Vec<_> = row.split('\t').collect();
            let [file, key, number, target] = parts.as_slice() else {
                panic!("Invalid row: {row}")
            };
            assert!(
                names
                    .rows
                    .insert(
                        key.to_string(),
                        (file.to_string(), number.to_string(), target.to_string())
                    )
                    .is_none(),
                "Duplicate mapping for {key}"
            );
        }
        names
    }

    fn change(
        &mut self,
        file: &str,
        scope: &str,
        name: &mut Option<String>,
        number: Option<i32>,
    ) -> String {
        let key = format!("{scope}.{}", name.as_ref().unwrap());
        if let Some((owner, tag, target)) = self.rows.get(&key) {
            assert_eq!(file, owner, "{key}");
            assert_eq!(
                *tag,
                number.map_or_else(|| "-".into(), |n| n.to_string()),
                "{key}"
            );
            *name = Some(target.clone());
            self.used += 1;
            println!("{file} {key} #{tag} -> {target}");
        }
        key
    }

    fn reference(&self, name: &mut Option<String>) {
        if let Some(path) = name {
            let mut original = String::new();
            let mut new = String::new();
            for part in path.trim_start_matches('.').split('.') {
                if !original.is_empty() {
                    original.push('.');
                }
                original.push_str(part);
                new.push('.');
                new.push_str(
                    self.rows
                        .get(&original)
                        .map_or(part, |(_, _, target)| target),
                );
            }
            *path = new;
        }
    }

    fn enumeration(&mut self, file: &str, scope: &str, e: &mut EnumDescriptorProto) {
        let key = self.change(file, scope, &mut e.name, None);
        for value in &mut e.value {
            self.change(file, &key, &mut value.name, value.number);
        }
    }

    fn message(&mut self, file: &str, scope: &str, msg: &mut DescriptorProto, retire: bool) {
        let key = self.change(file, scope, &mut msg.name, None);
        if retire && key == "novarocks.physical_package_v2.ProviderBindingDefinition" {
            let index = msg.field.iter().position(|f| f.number() == 3).unwrap();
            assert_eq!(msg.field.remove(index).name(), "instance_id");
            msg.reserved_name.push("instance_id".into());
            msg.reserved_range.push(descriptor_proto::ReservedRange {
                start: Some(3),
                end: Some(4),
            });
            self.retired = true;
            println!("{key}: retire instance_id, reserve name and [3,4)");
        }
        for f in &mut msg.field {
            let old = f.name().to_string();
            self.change(file, &key, &mut f.name, f.number);
            if f.name() != old {
                if f.json_name.as_deref() == Some(camel(&old).as_str()) {
                    f.json_name = Some(camel(f.name()));
                }
                if f.proto3_optional() {
                    let synthetic = &mut msg.oneof_decl[f.oneof_index() as usize];
                    assert_eq!(synthetic.name(), format!("_{old}"));
                    synthetic.name = Some(format!("_{}", f.name()));
                }
                if let Some(nested) = msg.nested_type.iter_mut().find(|m| {
                    m.options.as_ref().is_some_and(|o| o.map_entry())
                        && m.name() == format!("{}Entry", pascal(&old))
                }) {
                    let leaf = format!("{}Entry", pascal(f.name()));
                    let entry = format!("{key}.{}", nested.name());
                    self.rows
                        .insert(entry, (file.to_owned(), "-".to_owned(), leaf));
                }
            }
            self.reference(&mut f.type_name);
        }
        for child in &mut msg.nested_type {
            self.message(file, &key, child, retire);
        }
        for value in &mut msg.enum_type {
            self.enumeration(file, &key, value);
        }
    }

    fn predict(&mut self, set: &mut FileDescriptorSet, retire: bool) {
        for f in &mut set.file {
            let file = f.name().to_owned();
            let scope = f.package().to_owned();
            for msg in &mut f.message_type {
                self.message(&file, &scope, msg, retire);
            }
            for e in &mut f.enum_type {
                self.enumeration(&file, &scope, e);
            }
            for s in &mut f.service {
                let key = self.change(&file, &scope, &mut s.name, None);
                for method in &mut s.method {
                    self.change(&file, &key, &mut method.name, None);
                    self.reference(&mut method.input_type);
                    self.reference(&mut method.output_type);
                }
            }
        }
        assert_eq!(self.retired, retire);
        assert_eq!(self.used, self.rows.len(), "Unused mapping");
    }
}

fn camel(field: &str) -> String {
    let mut parts = field.split('_');
    let mut result = parts.next().unwrap().to_string();
    for part in parts {
        result.push_str(&capitalize(part));
    }
    result
}

fn capitalize(word: &str) -> String {
    let mut result = word.to_owned();
    if !result.is_empty() {
        result[..1].make_ascii_uppercase();
    }
    result
}

fn pascal(field: &str) -> String {
    capitalize(&camel(field))
}

fn read(dir: &str, filename: &str) -> FileDescriptorSet {
    let bytes = fs::read(Path::new(dir).join(filename)).unwrap();
    let mut set = FileDescriptorSet::decode(&*bytes).unwrap();
    for file in &mut set.file {
        file.source_code_info = None;
    }
    set
}

fn compare(expected: &FileDescriptorSet, actual: &FileDescriptorSet) -> bool {
    if expected == actual {
        return true;
    }
    for file in &expected.file {
        if actual.file.contains(file) {
            continue;
        }
        eprintln!("Mismatch in {}", file.name());
        if let Some(other) = actual.file.iter().find(|f| f.name == file.name) {
            for msg in &file.message_type {
                if !other.message_type.contains(msg) {
                    eprintln!("Message {}", msg.name());
                }
            }
            for service in &file.service {
                if !other.service.contains(service) {
                    eprintln!("Service {}", service.name());
                }
            }
            for e in &file.enum_type {
                if !other.enum_type.contains(e) {
                    eprintln!("Enum {}", e.name());
                }
            }
        }
    }
    false
}

fn main() {
    let arg = |name: &str| env::args().skip_while(|s| s != name).nth(1).unwrap();
    let mut names = Names::read(&fs::read_to_string(arg("--names")).unwrap());
    let phase = arg("--phase");
    assert!(matches!(phase.as_str(), "rename" | "final"));
    let mut ok = true;
    for filename in ["novarocks_descriptor.bin", "mv_persistence_descriptor.bin"] {
        let mut expected = read(&arg("--before"), filename);
        let actual = read(&arg("--after"), filename);
        if filename == "novarocks_descriptor.bin" {
            names.predict(&mut expected, phase == "final");
        }
        let matches = compare(&expected, &actual);
        println!("{filename}: {} files, equal={matches}", actual.file.len());
        ok &= matches;
    }
    if !ok {
        std::process::exit(1);
    }
}

#[test]
fn wrong_stream_or_reference_is_detected() {
    use prost_reflect::prost_types::{
        FileDescriptorProto, MethodDescriptorProto, ServiceDescriptorProto,
    };
    let method = MethodDescriptorProto {
        input_type: Some(".x.Input".into()),
        ..Default::default()
    };
    let expected = FileDescriptorSet {
        file: vec![FileDescriptorProto {
            service: vec![ServiceDescriptorProto {
                method: vec![method],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let mut changed = expected.clone();
    changed.file[0].service[0].method[0].server_streaming = Some(true);
    assert!(!compare(&expected, &changed));
    let mut changed = expected.clone();
    changed.file[0].service[0].method[0].input_type = Some(".y.Input".into());
    assert!(!compare(&expected, &changed));
}
