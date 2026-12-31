#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Project released Hive IDLs to the private read client. No network or build.rs."""

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
SOURCES = {
    "4.0.1/hive_metastore.thrift": "b78741a11b4d41f91a42a5af3bcfaaf7a647cba4f1afcd4f39cfea4edc58ead9",
    "4.0.0/hive_metastore.thrift": "124e1c26bb6fe045a5545bfb39db2fd9409e0bab5ac87a88ba5b286c307ef264",
    "3.1.3/hive_metastore.thrift": "0098b763d47ba66b8d7bb96fff3bacd5b351b0afade0435010a21a0fc94d2ead",
    "4.0.1/share/fb303/if/fb303.thrift": "6c4ee5aa9a0b01980e5ce4c00073da8b93dc50fed5f7f2b5743ff0b9468d176e",
}
METHODS = (
    "set_ugi", "get_all_databases", "get_databases", "get_database", "get_table_meta", "get_table_names_by_filter",
    "get_table_req", "get_table", "get_fields", "get_partition_names", "get_partition_names_ps",
    "get_partition", "get_partitions_by_names", "get_table_statistics_req", "get_partitions_statistics_req",
)
# Ignore privileges, write/transaction protocols and embedded file metadata.
# Fields are selected by name. Their IDs and types always come from the compiler.
SELECT = {
    "Database": "name description locationUri parameters ownerName ownerType catalogName managedLocationUri type connector_name remote_dbname",
    "Table": "tableName dbName owner sd partitionKeys parameters viewOriginalText viewExpandedText tableType temporary catName ownerType writeId accessType requiredReadCapabilities",
    "Partition": "values dbName tableName sd parameters catName writeId",
    "GetTableRequest": "dbName tblName capabilities catName",
    "TableStatsRequest": "dbName tblName colNames catName engine",
    "PartitionsStatsRequest": "dbName tblName colNames partNames catName engine",
}


def parse(root, version, out):
    subprocess.run(["thrift", "-I", root / "4.0.1", "--gen", "json", "-out", out,
                    root / version / "hive_metastore.thrift"], check=True)
    return json.loads((out / "hive_metastore.json").read_text())


def methods(doc):
    service, = (s for s in doc["services"] if s["name"] == "ThriftHiveMetastore")
    return {m["name"]: m for m in service["functions"]}


def projection(source, previous, oldest):
    current, prior, old = map(methods, (source, previous, oldest))
    declarations = {d["name"]: d for d in source["structs"] + source["enums"]}
    output = []
    emitted = set()

    def field_type(obj, prefix=""):
        key = prefix + "Type" if prefix else "type"
        kind = obj[key + "Id"]
        descriptor = obj.get(key)
        if kind == "list":
            return f"list<{field_type(descriptor, 'elem')}>"
        if kind == "map":
            return f"map<{field_type(descriptor, 'key')}, {field_type(descriptor, 'value')}>"
        if kind in ("enum", "struct", "union", "exception"):
            name = descriptor["class"]
            emit(name)
            return name
        return kind

    def field(item, mode=""):
        return f"{item['key']}: {mode}{field_type(item)} {item['name']}"

    def emit(name):
        if name in emitted:
            return
        emitted.add(name)
        decl = declarations[name]
        if "members" in decl:
            kind = "enum"
            lines = [f"{m['name']} = {m['value']}" for m in decl["members"]]
        else:
            kind = "exception" if decl["isException"] else "union" if decl["isUnion"] else "struct"
            fields = decl["fields"]
            if name in SELECT:
                by_name = {x["name"]: x for x in fields}
                fields = [by_name[n] for n in SELECT[name].split()]
            # Thrift's default requiredness permits absence on input. Model
            # presence explicitly instead of fabricating empty strings or zeros.
            lines = [field(f, "required " if f["required"] == "required" else "optional ") for f in fields]
        output.append(f"{kind} {name} {{\n  " + ",\n  ".join(lines) + "\n}")

    calls = []
    for name in METHODS:
        # Hive 4.0.1 removed the legacy RPC. It is only used on UNKNOWN_METHOD.
        method = prior[name] if name == "get_table" else current[name]
        for peer in (prior[name], old[name]):
            if method.get("returnType") != peer.get("returnType") or method["arguments"] != peer["arguments"]:
                raise ValueError(f"wire signature changed for {name}")
            # Hive 4 added InvalidObjectException at field 3 for batch partitions.
            if peer["exceptions"] != method["exceptions"][:len(peer["exceptions"])]:
                raise ValueError(f"exception IDs changed for {name}")
        args = ", ".join(field(x) for x in method["arguments"])
        exceptions = ", ".join(field(x) for x in method["exceptions"])
        calls.append(f"{field_type(method, 'return')} {name}({args}) throws ({exceptions})")
    output.append("service Metastore {\n  " + ",\n  ".join(calls) + "\n}")
    return "\n\n".join(output) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sources", type=Path)
    parser.add_argument("--output", type=Path, default=ROOT / "src/wire/generated.rs")
    args = parser.parse_args()
    if subprocess.check_output(["thrift", "--version"], text=True).strip() != "Thrift version 0.19.0":
        raise ValueError("Use the Apache Thrift 0.19.0 compiler")
    for path, digest in SOURCES.items():
        if hashlib.sha256((args.sources / path).read_bytes()).hexdigest() != digest:
            raise ValueError(f"Unexpected input for {path}")
    with tempfile.TemporaryDirectory() as work:
        out = Path(work)
        idl = out / "generated.thrift"
        idl.write_text(projection(*(parse(args.sources, v, out) for v in ("4.0.1", "4.0.0", "3.1.3"))))
        subprocess.run(["thrift", "--gen", "rs", "-out", out, idl], check=True)
        generated = (out / "generated.rs").read_bytes().rstrip()
        args.output.write_bytes(b"// SPDX-License-Identifier: Apache-2.0\n" + generated + b"\n")


if __name__ == "__main__":
    main()
