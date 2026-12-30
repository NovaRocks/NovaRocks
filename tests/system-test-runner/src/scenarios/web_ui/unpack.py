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

"""Take webapp/dist out of a web UI JAR. Usage: unpack.py JAR DIRECTORY"""
from pathlib import Path
import sys
import zipfile

PREFIX = "webapp/dist/"


def main(jar, target):
    root = Path(target)
    root.mkdir(parents=True)
    count = 0
    with zipfile.ZipFile(jar) as package:
        for entry in package.infolist():
            if not entry.filename.startswith(PREFIX) or entry.is_dir():
                continue
            parts = entry.filename[len(PREFIX):].split("/")
            if any(part in ("", ".", "..") or "\\" in part for part in parts):
                raise SystemExit("the package holds an unusable path")
            path = root.joinpath(*parts)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(package.read(entry))
            count += 1
    if not (root / "index.html").is_file() or count < 2:
        raise SystemExit("the package holds no web UI")


main(*sys.argv[1:])
