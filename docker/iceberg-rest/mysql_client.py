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
"""Feed one private SQL input to the batch's supervised MySQL client."""
import os
import sys


def main():
    _, sql_file, container, account, database = sys.argv
    with open(sql_file, "rb") as source:
        os.dup2(source.fileno(), 0)
        os.execvp("docker", [
            "docker", "exec", "-i", container,
            "mysql", f"--defaults-extra-file=/nr-mysql/{account}.cnf",
            "--batch", "--quick", "--column-names", "--skip-reconnect",
            "--default-character-set=utf8mb4", "--binary-mode", database,
        ])


if __name__ == "__main__":
    main()
