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


"""Print the exact REST endpoint or name of a public fixture view's storage table."""

import argparse
import json
import re
from urllib.parse import quote
from urllib.request import urlopen


def storage_target(rest, namespace, view):
    namespace_url = f"{rest.rstrip('/')}/v1/namespaces/{quote(namespace, safe='')}"
    with urlopen(f"{namespace_url}/views/{quote(view, safe='')}", timeout=15) as response:
        metadata = json.load(response)["metadata"]
    active = [
        version
        for version in metadata["versions"]
        if version["version-id"] == metadata["current-version-id"]
    ]
    if len(active) != 1:
        raise ValueError(f"{namespace}.{view} has {len(active)} current versions")
    storage = active[0]["storage-table"]
    name = storage["name"]
    if storage.get("catalog") is not None or storage["namespace"] != [namespace]:
        raise ValueError(f"{namespace}.{view} does not use storage in the fixture namespace")
    if not re.fullmatch(r"__novarocks_mv_storage_[0-9a-f]{32}", name):
        raise ValueError(f"{namespace}.{view} does not point to a NovaRocks result table")
    return namespace_url, name


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("rest")
    parser.add_argument("namespace")
    parser.add_argument("view")
    parser.add_argument("--name", action="store_true", help="print the exact table name")
    args = parser.parse_args()
    namespace_url, name = storage_target(args.rest, args.namespace, args.view)
    print(name if args.name else f"{namespace_url}/tables/{quote(name, safe='')}")


if __name__ == "__main__":
    main()
