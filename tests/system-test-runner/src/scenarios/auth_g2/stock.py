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

"""Disposable Trino 484 on the private lake network."""
import json
import re
import subprocess
import time
import uuid

from client import Client, check


def docker(*args):
    result = subprocess.run(["docker", *args], timeout=90, capture_output=True)
    check(result.returncode == 0, "Docker " + args[0])
    return result.stdout.decode().strip()


def cleanup(root):
    for path in root.glob("stock-*.json"):
        record = json.loads(path.read_text())
        if record["released"]:
            continue
        name = record["container"]
        if name in docker("ps", "-a", "--format", "{{.Names}}").splitlines():
            docker("rm", "-f", "-v", name)
        check(name not in docker("ps", "-a", "--format", "{{.Names}}").splitlines(),
              "Trino container retained")
        record["released"] = True
        path.write_text(json.dumps(record))


def install(cid, name, path):
    # Keep replacement and reads on the same filesystem even under Docker Desktop.
    data = path.read_bytes()
    command = f"cd /tmp/rules && cat > pending && mv pending {name}.json && cat {name}.json"
    result = subprocess.run(["docker", "exec", "-i", cid, "sh", "-ec", command],
                            input=data, timeout=15, capture_output=True)
    check(result.returncode == 0 and result.stdout == data, "stock policy publication")


def start(p):
    stage, files, cfg = p.stage, p.files, p.fixture
    ref = json.loads((files / "reference.json").read_text())
    name = "auth-g2-" + uuid.uuid4().hex
    record = dict(container=name, image=ref["image"], network=cfg["network"],
                  mount="/auth", private_root="/tmp/warehouse", released=False)
    registration = p.root / ("stock-" + stage + ".json")
    registration.write_text(json.dumps(record))
    cat = files / "lake.properties"
    cat.write_text(f"""connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://rest-mv:8181
iceberg.rest-catalog.warehouse={cfg['warehouse']}
iceberg.rest-catalog.view-endpoints-enabled=true
fs.s3.enabled=true
s3.endpoint=http://minio:9000
s3.region=us-east-1
s3.path-style-access=true
s3.aws-access-key={cfg['access']}
s3.aws-secret-key={cfg['secret']}
""")
    if stage in ("actions", "connector"):
        with cat.open("a") as target:
            target.write("iceberg.add-files-procedure.enabled=true\n")
    rules = ("iceberg.security=FILE\nsecurity.config-file=/tmp/rules/catalog.json\n"
             "security.json-pointer=/rules\nsecurity.refresh-period=100ms\n")
    if stage in ("protected", "local", "connector", "actions", "metadata", "catalog-only", "changes",
                 "view-catalog", "view-changes", "view-mv-catalog", "g4-read", "g4-errors"):
        with cat.open("a") as target:
            target.write(rules)
    command = """mkdir /tmp/warehouse /tmp/rules
cp /auth/system.json /auth/catalog.json /tmp/rules/
cp -R /etc/trino /tmp/g2
cd /tmp/g2
rm -rf catalog
mkdir catalog
cp /auth/lake.properties catalog/lake.properties
printf 'group-provider.name=file\\nfile.group-file=/auth/groups\\n' > group-provider.properties
"""
    if stage == "protected" or stage.startswith(("view-", "g4-")):
        command += """cp /auth/groups /tmp/rules/groups.json
printf 'group-provider.name=file\\nfile.group-file=/tmp/rules/groups.json\\nfile.refresh-period=100ms\\n' > group-provider.properties
"""
    if stage == "local":
        # With refresh configured the stock catalog defers loading until first access.
        command += "printf '{}' > /tmp/rules/catalog.json\n"
    if stage in ("protected", "metadata", "g4-refresh", "g4-append", "g4-sources") or stage.startswith("view-mv-"):
        # Replacement rewrites the owner only while the storage table is visible.
        command += """cat >catalog/mv.properties <<'EOF'
connector.name=iceberg
iceberg.catalog.type=TESTING_FILE_METASTORE
fs.local.enabled=true
local.location=/tmp/warehouse
hive.metastore.catalog.dir=local:///iceberg-catalog
iceberg.materialized-views.hide-storage-table=false
""" + (rules if stage == "view-mv-catalog" else "") + "EOF\n"
    if stage == "view-mv-ownership":
        # Both catalogs read the same metastore with different security modes.
        command += """cp catalog/mv.properties catalog/mv_system.properties
echo iceberg.security=SYSTEM >>catalog/mv_system.properties
"""
    if stage == "read-only":
        command += "cp /auth/readonly.properties access-control.properties\n"
    elif stage not in ("default", "connector", "catalog-only", "view-catalog",
                       "view-mv-catalog"):
        command += """printf 'access-control.name=file\\nsecurity.config-file=/tmp/rules/system.json\\nsecurity.json-pointer=/rules\\nsecurity.refresh-period=100ms\\n' > access-control.properties
"""
    if stage in ("default", "queries", "actions", "connector"):
        command += """cat >>config.properties <<'EOF'

http-server.authentication.type=PASSWORD,JWT
http-server.authentication.jwt.key-file=/auth/jwt.key
http-server.authentication.allow-insecure-over-http=true
http-server.https.enabled=true
http-server.https.port=8443
http-server.https.keystore.path=/auth/server.pem
internal-communication.shared-secret=$ENV_SECRET
EOF
printf 'password-authenticator.name=file\\nfile.password-file=/auth/passwords\\n' > password-authenticator.properties
export G2_INTERNAL=$(cat /auth/jwt.key)
""".replace("$ENV_SECRET", "$" + "{ENV:G2_INTERNAL}")
    if stage == "protected":
        # Use the same password identities without granting HTTP self-report.
        command += """cat >>config.properties <<'EOF'

http-server.authentication.type=PASSWORD
http-server.authentication.allow-insecure-over-http=false
http-server.https.enabled=true
http-server.https.port=8443
http-server.https.keystore.path=/auth/server.pem
internal-communication.shared-secret=$ENV_SECRET
EOF
printf 'password-authenticator.name=file\\nfile.password-file=/auth/passwords\\n' > password-authenticator.properties
export G5_INTERNAL=$(cat /auth/deployment-secret)
""".replace("$ENV_SECRET", "$" + "{ENV:G5_INTERNAL}")
    if stage == "queries":
        command += "printf '\\nquery.max-history=0\\nquery.min-expire-age=15s\\n' >> config.properties\n"
    if stage == "view-mv-maintenance-read-only":
        # Keep the TESTING_FILE_METASTORE and the data files from the writable
        # setup when restarting this same container under a read-only policy.
        command = """if test -e /tmp/g2/.enable-read-only; then
    cp /auth/readonly.properties /tmp/g2/access-control.properties
else
""" + command + "\nfi\n"
    command += "cd /usr/lib/trino; exec bin/launcher run --etc-dir /tmp/g2"
    cid = docker("run", "--name", name, "--pull=never", "--network", cfg["network"],
                 "-d", "-p", "127.0.0.1::8080", "-p", "127.0.0.1::8443",
                 "--mount", f"type=bind,src={files},dst=/auth,readonly",
                 "--entrypoint", "/bin/bash", ref["image"], "-ec", command)
    record["id"] = cid
    registration.write_text(json.dumps(record))

    return wait_for_server(p, cid)


def restart_read_only(p):
    check(p.stage == "view-mv-maintenance-read-only", "unexpected stock restart")
    docker("exec", p.stock, "touch", "/tmp/g2/.enable-read-only")
    docker("restart", p.stock)
    return wait_for_server(p, p.stock)


def wait_for_server(p, cid):
    def port(number):
        return int(docker("port", cid, str(number) + "/tcp").splitlines()[0].split(":")[-1])

    stock = Client(p, "trino", port(8080), port(8443))
    for _ in range(150):
        try:
            code, info, _ = stock.request("GET", "/v1/info", anonymous=True)
            if code == 200 and info["starting"] is False:
                check(info["nodeVersion"]["version"] == "484", "unexpected stock version")
                p.log(stock="484", ready=True)
                p.stock = cid
                return stock
        except OSError:
            pass
        if docker("inspect", "-f", "{{.State.Running}}", cid) != "true":
            output = subprocess.run(["docker", "logs", cid], timeout=10, capture_output=True)
            for line in (output.stdout + output.stderr).decode(errors="replace").splitlines():
                match = re.search(r"(?:property|parameter) '([a-zA-Z0-9_.-]+)'", line)
                if match:
                    p.log(bootstrap_key=match[1])
            raise RuntimeError("stock startup")
        time.sleep(1)
    raise RuntimeError("stock startup deadline")
