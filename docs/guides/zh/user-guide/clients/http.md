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

# 提交、翻页和取消 HTTP 查询

[通过多页样本核对三种客户端](pages.md)

[客户端入门](README.md) · [会话属性](../configuration/README.md) · [查询详情](../administration/queries.md)

脚本面向[本机试用](../getting-started/README.md)的回环地址。使用 Python 3，复制为 `pages.py` 后运行 `python3 pages.py`。它只取消自己刚刚提交的第三条语句。远程访问时按部署使用受信任的 FE 地址和[认证方法](../security/README.md)。

## 一次提交有多少次请求

1. 向 FE 的 `/v1/statement` 发送一次 POST。保存 `id`、`infoUri` 和当前 `nextUri`。HTTP 200 只表示本页请求得到响应。
2. 每页先检查 `error`，再处理 `columns`、`data` 和更新信息。数据可能为空，也可能包含多行。`data` 中的值按列序解释，保留 NULL。
3. 只要还有 `nextUri`，就按返回的地址继续 GET。已经拿到数据也要读到终页。需要主动停止时向当前 `nextUri` 发送 DELETE。`infoUri` 用来查详情，不用于翻页。

```python
import json
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

class Direct(HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise ValueError("Unexpected redirect")

opener = build_opener(ProxyHandler({}), Direct())

fe = "http://127.0.0.1:18040"
headers = {"X-Trino-User": "root", "Content-Type": "text/plain"}

def request(method, url, sql=None):
    target = urlsplit(url)
    if (target.scheme, target.netloc) != ("http", "127.0.0.1:18040"):
        raise ValueError("Unexpected continuation address")
    body = sql.encode("utf-8") if sql is not None else None
    req = Request(url, data=body, method=method, headers=headers)
    with opener.open(req, timeout=30) as response:
        if method == "DELETE":
            return response.status
        return json.load(response)

def execute(sql, cancel=False):
    page = request("POST", fe + "/v1/statement", sql)
    print("query", page["id"])
    while True:
        if page.get("error"):
            print("error", page["error"]["errorName"])
            return
        for row in page.get("data") or []:
            print("row", row)
        url = page.get("nextUri")
        if not url:
            print("end", page["stats"]["state"])
            return
        if cancel:
            print("cancel", request("DELETE", url))
            return
        page = request("GET", url)

execute("SELECT 1")
execute("SELECT 7 / 0")
execute("SELECT sleep(3)", cancel=True)
```

第一条输出 `row [1]` 和 `end FINISHED`。第二条走 SQL 错误分支，打印 `DIVISION_BY_ZERO`。第三条在首个续页前请求取消，当前服务返回 204。此时可用查询 ID 核对[历史和终止原因](../administration/troubleshooting.md)，不需要猜测运行了几秒。这里的 30 秒是单次 HTTP 访问超时，整个查询的时间限制另有设置。

## 哪些信息需要跨请求保存

| 需要 | 客户端处理 |
|---|---|
| 身份、来源和名称 | 同一查询沿用相同身份。提交时可设置 `X-Trino-Source`、`X-Trino-Catalog`、`X-Trino-Schema`。使用 USE 后按响应的 `X-Trino-Set-Catalog`、`X-Trino-Set-Schema` 更新后续请求 |
| 时区和精度 | 用 `X-Trino-Time-Zone` 表达时区。支持参数化时间的客户端可在 `X-Trino-Client-Capabilities` 声明 `PARAMETRIC_DATETIME`。核对[时间精度](../sql-language/types.md) |
| 会话属性 | 提交时用 `X-Trino-Session` 传递属性，处理返回的 `X-Trino-Set-Session` 和 `X-Trino-Clear-Session`。只复用 TCP 连接不能保存会话 |
| 预编译 | 保存 `X-Trino-Added-Prepare`，按 `X-Trino-Deallocated-Prepare` 删除，后续提交用 `X-Trino-Prepared-Statement` 传回。需要管理多条语句或编码复杂值时优先使用 [CLI 或 JDBC](README.md) |
| 写入结果 | 逐页检查 `updateType` 和 `updateCount`。没有计数时保留缺失状态。收到行数后继续获取终页和统计 |

示例只演示结果循环。不要把查询文本、带签名的续页 URL 或认证头原样放进公开日志。GET 遇到瞬时断流时，可在原查询有效期内重试同一页，避免将重放数据再计一次。不要用重新 POST 写入语句的方式补取结果。若写入已经发出而终态丢失，先按[提交状态](../connectors/iceberg/lake-publication.md#不确定提交)核对。

## 选择命令行还是应用连接

一次性验证可以直接用 CLI。已有 JVM 应用可以用下例核对预编译和 NULL。使用[客户端入门](README.md#jdbc-484)的 JDK 21 与 `trino-jdbc-484.jar`，保存为 `CheckParameters.java`。

```java
import java.sql.*;

class CheckParameters {
    public static void main(String[] args) throws SQLException {
        try (Connection c = DriverManager.getConnection(
                 "jdbc:trino://127.0.0.1:18040", "root", null);
             PreparedStatement p = c.prepareStatement(
                 "SELECT CAST(? AS INTEGER) + 1, CAST(NULL AS INTEGER)")) {
            p.setInt(1, 41);
            try (ResultSet rs = p.executeQuery()) {
                while (rs.next()) {
                    int value = rs.getInt(1);
                    int missing = rs.getInt(2);
                    System.out.println(value + " " + (rs.wasNull() ? "NULL" : missing));
                }
            }
        }
    }
}
```

```bash
java --class-path trino-jdbc-484.jar CheckParameters.java
```

预期输出 `42 NULL`。`wasNull()` 检查最近一次读取的列，在第二次 `getInt` 后立即判断，避免把 SQL NULL 计为 0。
