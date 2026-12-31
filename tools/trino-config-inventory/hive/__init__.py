#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Trino 484 Hive inputs declared independently of the runtime observer."""

from itertools import product

HIVE_ROOT = "plugin/trino-hive/src/main/java/io/trino/plugin/hive/"
HMS = {"hive.metastore.uri": "thrift://127.0.0.1:1"}
NAMED = {"hive.metastore.thrift.catalog-name": "inventory"}
S3 = {"s3.region": "us-east-1"}


def profiles():
    for role in ("coordinator", "worker"):
        yield {
            "id": f"hive-{role}-file",
            "domain": "catalog",
            "role": role,
            "selectors": {
                "connector.name": "hive",
                "fs.s3.enabled": "false",
                "hive.security": "FILE",
            },
            "properties": {**HMS, "security.config-file": "/etc/hosts"},
        }
    for role, s3, named in product(("coordinator", "worker"), (False, True), (False, True)):
        yield {
            "id": f"hive-{role}-{'s3' if s3 else 'plain'}-{'named' if named else 'default'}",
            "domain": "catalog",
            "role": role,
            "selectors": {
                "connector.name": "hive",
                "fs.s3.enabled": str(s3).lower(),
                **(NAMED if named else {}),
            },
            "properties": {**HMS, **(S3 if s3 else {})},
        }


def trino(path, anchor):
    return {"project": "trino", "path": path, "anchor": anchor}


def declarations():
    bindings = []

    def binding(cls, module, *, scope="catalog", prefix="", build=False):
        action = "buildConfigObject" if build else "bindConfig"
        qualifier = f', "{prefix}"' if prefix else ""
        anchor = f"{action}({cls.rsplit('.', 1)[1]}.class{qualifier}"
        bindings.append({
            "domain": "catalog", "scope": scope, "binding_class": cls, "prefix": prefix,
            "binding": trino(module + ".java", anchor),
        })

    hive = "io.trino.plugin.hive."
    for config in ("HiveConfig", "metastore.HiveMetastoreConfig", "orc.OrcReaderConfig",
                   "orc.OrcWriterConfig", "parquet.ParquetReaderConfig", "parquet.ParquetWriterConfig"):
        binding(hive + config, HIVE_ROOT + "HiveModule")
    binding(hive + "SortingFileWriterConfig", HIVE_ROOT + "HiveModule", prefix="hive")
    binding(hive + "crypto.ParquetEncryptionConfig", HIVE_ROOT + "crypto/ParquetEncryptionModule", build=True)
    binding(hive + "security.SecurityConfig", HIVE_ROOT + "security/HiveSecurityModule", build=True)
    binding("io.trino.plugin.base.security.FileBasedAccessControlConfig",
            "lib/trino-plugin-toolkit/src/main/java/io/trino/plugin/base/security/FileBasedAccessControlModule",
            scope="file")
    metastore = HIVE_ROOT + "metastore/"
    binding(hive + "metastore.MetastoreTypeConfig", metastore + "HiveMetastoreModule", build=True)
    for config in ("CachingHiveMetastoreConfig", "ImpersonationCachingConfig"):
        binding("io.trino.metastore.cache." + config, metastore + "CachingHiveMetastoreModule")
    thrift = hive + "metastore.thrift."
    binding(thrift + "StaticMetastoreConfig", metastore + "thrift/ThriftMetastoreModule", build=True)
    binding(thrift + "ThriftMetastoreConfig", metastore + "thrift/ThriftMetastoreModule")
    binding(thrift + "ThriftMetastoreAuthenticationConfig",
            metastore + "thrift/ThriftMetastoreAuthenticationModule", build=True)
    binding("io.trino.plugin.base.jmx.ObjectNameGeneratorConfig",
            "lib/trino-plugin-toolkit/src/main/java/io/trino/plugin/base/jmx/ConnectorObjectNameGeneratorModule")
    binding("io.trino.filesystem.manager.FileSystemConfig",
            "lib/trino-filesystem-manager/src/main/java/io/trino/filesystem/manager/FileSystemModule", build=True)
    s3 = "lib/trino-filesystem-s3/src/main/java/io/trino/filesystem/s3/S3FileSystemModule"
    binding("io.trino.filesystem.s3.S3FileSystemConfig", s3, scope="s3")
    binding("io.trino.filesystem.s3.S3SecurityMappingEnabledConfig", s3, scope="s3", build=True)
    return {
        "registered_bindings": bindings,
        "scopes": {
            "catalog": {"domain": "catalog"},
            "file": {"domain": "catalog", "selectors": {"hive.security": "FILE"}},
            "s3": {"domain": "catalog", "selectors": {"fs.s3.enabled": "true"}},
        },
        "defaults": {
            "hive.dynamic-filtering.wait-timeout": {
                "value": "0m", "binding": trino(HIVE_ROOT + "HiveConfig.java", "dynamicFilteringWaitTimeout = new Duration(0, MINUTES)"),
            },
        },
        "direct_configurations": [], "direct_keys": [],
    }


def launcher_profiles():
    common = HMS | NAMED | {"hive.parquet.use-column-names": "true"} | S3
    for enabled in (True, False):
        override = {"fs.s3.enabled": str(enabled).lower()}
        yield (f"launcher-hive-s3-{'on' if enabled else 'off'}", True, "static",
               common | override, set() if enabled else set(S3))


def checks(sessions, keys):
    by_key = {key["spelling"]: key for key in keys}
    for key in (*HMS, *NAMED, *S3, "hive.parquet.use-column-names"):
        if not by_key.get(key, {}).get("profiles"):
            raise ValueError(f"No Hive registration for {key}")
    file_profiles = {profile["id"] for profile in profiles() if profile["selectors"].get("hive.security") == "FILE"}
    for name in ("security.config-file", "security.json-pointer", "security.refresh-period"):
        if set(by_key[name]["profiles"]) != file_profiles:
            raise ValueError(f"Unexpected Hive file access scope for {name}")
    expected_s3 = {profile["id"] for profile in profiles() if profile["selectors"]["fs.s3.enabled"] == "true"}
    if set(by_key["s3.region"]["profiles"]) != expected_s3:
        raise ValueError("Unexpected S3 region scope")
    if by_key["hive.writer-sort-buffer-size"]["prefix"] != "hive":
        raise ValueError("Expected the Hive-specific sort writer prefix")
    legacy = "hive.dynamic-filtering-probe-blocking-timeout"
    if by_key[legacy]["canonical"] != "hive.dynamic-filtering.wait-timeout":
        raise ValueError("Hive dynamic filtering legacy spelling is missing")
    for name in ("max_split_size", "parquet_max_split_size"):
        if not sessions["hive"][name]["hidden"]:
            raise ValueError(f"Expected a hidden Hive session property: {name}")
    for name, expected in {
        "parquet_use_column_names": {"true": True, "false": True},
        "query_partition_filter_required_schemas": {'["user1"]': True, '[""]': False, "[null]": False},
        "timestamp_precision": {"MILLISECONDS": True, "MICROSECONDS": True, "NANOSECONDS": True, "nonsense": False},
        "max_split_size": {"1MB": True, "nonsense": False},
    }.items():
        for sample, accepted in expected.items():
            if sessions["hive"][name]["samples"].get(sample) != accepted:
                raise ValueError(f"Unexpected Hive session validation for {name} at {sample}")
    for plugin, duration in (("hive", "0.00m"), ("iceberg", "1.00s")):
        row = sessions[plugin]["dynamic_filtering_wait_timeout"]
        if row["default"] != duration:
            raise ValueError(f"Unexpected {plugin} dynamic filtering wait: {row['default']}")
