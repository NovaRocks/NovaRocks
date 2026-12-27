<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# 连接 NovaRocks

[Python DB-API](python.md) · [CLI 参数](cli.md) · [JDBC 参数](jdbc.md) · [HTTP 请求头和多页结果](pages.md)

[用户手册](../README.md) · [先启动本地服务](../getting-started/README.md)

以下示例连接 FE 主监听 `127.0.0.1:18040`，使用本机 HTTP 自报用户 `root`。BE 端口不能提交 SQL。远程连接先核对[身份和 TLS 设置](../security/README.md#客户端身份与主监听)。

要在应用中处理[成功终页、异常和取消](http.md)，或[核对 JDBC 预编译与空值](http.md#选择命令行还是应用连接)，请看进阶示例。

先核对[客户端能接收的值和错误](http.md#协商类型和实际值)。迁移报表时，按[应用与 BI 工具](../migration/clients.md)复查驱动、元数据和计划格式。

## Trino CLI 484

沿用入门页的 `CLI`。脚本可指定输出格式，下面只打印一行 `1`。

```bash
"$CLI" --server http://127.0.0.1:18040 --user root --output-format TSV --execute 'SELECT 1'
```

查询已接入的表时，`--catalog` 和 `--schema` 设置默认名称。将 SQL 中的表写成 `catalog.schema.table` 也可以。

## JDBC 484

安装 JDK 21，在空目录下载驱动并保存示例。使用标准 JDBC 查询，无需安装 Trino 服务端。

```bash
curl -fL https://repo.maven.apache.org/maven2/io/trino/trino-jdbc/484/trino-jdbc-484.jar -o trino-jdbc-484.jar
cat > FirstQuery.java <<'EOF'
import java.sql.*;

class FirstQuery {
    public static void main(String[] args) throws SQLException {
        try (Connection c = DriverManager.getConnection(
                 "jdbc:trino://127.0.0.1:18040", "root", null);
             Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT 1")) {
            while (rs.next()) System.out.println(rs.getInt(1));
        }
    }
}
EOF
java --class-path trino-jdbc-484.jar FirstQuery.java
```

输出一行 `1`。若报 `No suitable driver`，确认文件名和类路径，连接串以 `jdbc:trino://` 开头。

## Trino HTTP

以下 Python 3 示例只处理这条只读查询。首先 POST SQL，再对返回的每个 `nextUri` 发送 GET。即使已有数据也要读到没有 `nextUri` 的末页，并逐页检查 SQL 错误。

```python
import json
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

class Direct(HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise ValueError("Unexpected redirect")

opener = build_opener(ProxyHandler({}), Direct())

url = "http://127.0.0.1:18040/v1/statement"
body = b"SELECT 1"
while url:
    target = urlsplit(url)
    if (target.scheme, target.netloc) != ("http", "127.0.0.1:18040"):
        raise ValueError("Unexpected continuation address")
    request = Request(url, data=body, headers={
        "X-Trino-User": "root", "Content-Type": "text/plain"
    })
    with opener.open(request, timeout=30) as response:
        page = json.load(response)
    if page.get("error"):
        raise RuntimeError(page["error"]["errorName"])
    for row in page.get("data", []):
        print(row)
    url = page.get("nextUri")
    body = None
```

预期输出 `[1]`。主动取消未完成的语句可向当前 `nextUri` 发送 DELETE。需要会话属性、身份转发或更新计数时优先使用 CLI 或 JDBC。

| 现象 | 检查 |
|---|---|
| 连接被拒绝 | 检查 FE 日志和 `curl -fsS http://127.0.0.1:18040/v1/info`，确认主机、端口和协议。 |
| 身份被拒绝 | 核对用户名、认证方式及 TLS。自报用户只适合可信的本地试用。 |
| 连接成功但表不可见 | 执行 `SHOW CATALOGS`，核对当前会话和[角色本地配置](../configuration/catalogs.md)。 |
