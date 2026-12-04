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

"""Versioned executable paths from a native preparation."""
import json
import os
from pathlib import Path


def executable_path(value):
    path = Path(value)
    if not path.is_absolute():
        raise ValueError(f"artifact path is not absolute: {path}")
    path = path.resolve(strict=True)
    if not path.is_file() or not os.access(path, os.X_OK):
        raise ValueError(f"artifact is not executable: {path}")
    return path


def read_programs(receipt_path):
    receipt = json.loads(Path(receipt_path).read_text())
    if (not isinstance(receipt, dict) or receipt.get("schema") != 1 or
            not isinstance(receipt.get("programs"), dict)):
        raise ValueError("unsupported program receipt schema")
    return receipt["programs"]


def program_path(receipt_path, name):
    programs = read_programs(receipt_path)
    if name not in programs:
        raise ValueError("preparation did not bind program: " + name)
    return executable_path(programs[name]["path"])
