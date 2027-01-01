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

"""Render ordinary Compose and Spark settings for the shared MinIO HMS fixture."""

import argparse
import json
import os
import shlex
import tempfile
from pathlib import Path
import xml.etree.ElementTree as ET


HERE = Path(__file__).resolve().parent


def required(name):
    value = os.environ.get(name)
    if not value or "\n" in value or "\r" in value:
        raise ValueError(f"source the generated shared fixture env.sh: invalid {name}")
    return value


def write(path, contents, mode=0o600):
    with tempfile.TemporaryDirectory(prefix=".settings-", dir=path.parent) as temporary:
        staged = Path(temporary) / path.name
        staged.write_text(contents)
        staged.chmod(mode)
        staged.replace(path)


def generate(output, image):
    if required("NOVA_ENV_OBJECT_STORE_KIND") != "minio":
        raise ValueError("the HMS fixture requires the shared MinIO project")
    project = required("NOVA_ENV_COMPOSE_PROJECT")
    if project != "nr-fixture-shared":
        raise ValueError("the HMS fixture requires the nr-fixture-shared project")
    network = required("NOVA_ENV_COMPOSE_NETWORK")
    warehouse = required("NOVA_ENV_REST_SERVER_WAREHOUSE_URI").rstrip("/") + "/hms"
    user, secret = required("AWS_S3_ACCESS_KEY_ID"), required("AWS_S3_SECRET_ACCESS_KEY")
    endpoint = required("NOVAROCKS_SPARK_S3_ENDPOINT")
    output.mkdir(parents=True, exist_ok=True)
    values = {
        "HMS_IMAGE": image,
        "NOVA_ENV_HMS_PORT": 28005,
        "NOVA_HMS_SHARED_NETWORK": network,
        "NOVA_HMS_CONFIG": str(output / "core-site.xml"),
        "NOVA_HMS_WAREHOUSE": warehouse.replace("s3://", "s3a://", 1),
    }
    write(output / "compose.env", "".join(f"{key}={json.dumps(str(value))}\n"
                                         for key, value in values.items()))
    core = ET.parse(HERE / "core-site.xml", parser=ET.XMLParser(target=ET.TreeBuilder(insert_comments=True)))
    settings = {
        "fs.s3a.access.key": user,
        "fs.s3a.secret.key": secret,
        "fs.s3a.endpoint": endpoint,
    }
    for item in core.findall("property"):
        name = item.findtext("name")
        if name in settings:
            item.find("value").text = settings[name]
    # The separate Hive image UID reads this mount through Docker.
    write(output / "core-site.xml", ET.tostring(core.getroot(), encoding="unicode", xml_declaration=True), mode=0o644)
    container_uri = "thrift://hms:9083"
    props = {
        "": "org.apache.iceberg.spark.SparkCatalog", ".type": "hive", ".uri": container_uri,
        ".warehouse": warehouse, ".io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        ".s3.endpoint": endpoint, ".s3.path-style-access": "true", ".s3.access-key-id": user,
        ".s3.secret-access-key": secret, ".s3.region": "us-east-1",
    }
    defaults = output / "spark-hms-defaults.conf"
    write(defaults, "".join(f"spark.sql.catalog.hms_catalog{key} {value}\n" for key, value in props.items()))
    exports = {
        "NOVA_ENV_HIVE_COMPOSE_PROJECT": "nr-fixture-hms",
        "NOVA_ENV_HIVE_COMPOSE_ENV": str(output / "compose.env"),
        "NOVA_ENV_HIVE_COMPOSE_FILE": str(HERE / "compose.yml"),
        "NOVAROCKS_HIVE_CONTAINER_URI": container_uri,
        "NOVAROCKS_ICEBERG_HMS_URI": "thrift://127.0.0.1:28005",
        "NOVAROCKS_ICEBERG_HMS_WAREHOUSE": warehouse,
        "NOVAROCKS_SPARK_HMS_DEFAULTS": str(defaults),
    }
    write(output / "env.sh", "".join(f"export {key}={shlex.quote(value)}\n" for key, value in exports.items()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True, help="locally provisioned Hive image alias")
    parser.add_argument("--output", type=Path, default=HERE / "runtime" / "local")
    args = parser.parse_args()
    try:
        generate(args.output.resolve(), args.image)
    except (OSError, ValueError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
