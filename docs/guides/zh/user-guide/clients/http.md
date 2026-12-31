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

1. 向 FE 的 `/v1/statement` 发送一次 POST。保存 `id` 和当前 `nextUri`。HTTP 200 只表示本页请求得到响应。
2. 每页先检查 `error`，再处理 `columns`、`data` 和更新信息。数据可能为空，也可能包含多行。`data` 中的值按列序解释，保留 NULL。
3. 只要还有 `nextUri`，就按返回的地址继续 GET。已经拿到数据也要读到终页。需要主动停止时向当前 `nextUri` 发送 DELETE。`infoUri` 供人查看这条查询，不用于翻页。程序读取详情时，用同一 FE 地址加 `/v1/query/<id>`。启用[网页界面](../administration/web-ui.md#启用后客户端链接的变化)后，`infoUri` 指向网页。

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

## 协商类型和实际值

客户端在最初的 POST 用 `X-Trino-Client-Capabilities` 发送逗号分隔的能力名。只声明能解码的能力。保持同一时区，分别省略该头、逐项开启和组合开启。用上文的 `request` 执行下面这段，检查每次新查询的 `columns[].type`、`typeSignature` 和实际的 `data`，不要仅看 SQL 的 `typeof`。

```python
probe = """SELECT TIME '12:00:00.123456 +05:30' AS clock,
  INTERVAL '1 00:00:00.123' DAY TO SECOND AS elapsed,
  NUMBER '1.5' AS n, CAST(7 AS VARIANT) AS v"""
cap = "X-Trino-Client-Capabilities"
for mode in ["", "PARAMETRIC_DATETIME", "PARAMETRIC_INTERVAL", "NUMBER",
             "VARIANT", "VARIANT_BINARY", "VARIANT,VARIANT_BINARY"]:
    if mode:
        headers[cap] = mode
    else:
        headers.pop(cap, None)
    page = request("POST", fe + "/v1/statement", probe)
    while True:
        if page.get("error"):
            raise RuntimeError(page["error"]["errorName"])
        if page.get("data"):
            print(mode, [c["type"] for c in page["columns"]], page["data"][0])
        if not page.get("nextUri"):
            break
        page = request("GET", page["nextUri"])
headers.pop(cap, None)
```

| 能力 | 省略时 | 声明后 |
|---|---|---|
| PARAMETRIC_DATETIME | `time with time zone`，`12:00:00.123+05:30` | `time(6) with time zone`，`12:00:00.123456+05:30`。同样注意 TIMESTAMP 的精度 |
| PARAMETRIC_INTERVAL | `interval day to second`，`1 00:00:00.123` | `INTERVAL DAY(1) TO SECOND(6)`，`1 00:00:00.123000`。时间和间隔分别协商 |
| NUMBER | `varchar`，JSON 字符串 `"1.5"` | `number`，载荷仍为字符串，按所需精度解析 |
| VARIANT | 两种 VARIANT 能力均省略时类型为 `json`，值为 JSON 文本字符串 `"7"` | 只声明这一项时类型为 `variant`，值是数字 `7` |
| VARIANT_BINARY | 未声明时按上一行处理 | 类型为 `variant`，值为含 `metadata` 与 `value` 的对象，两字段都是 Base64 字符串。本例为 `{"metadata":"EQAA","value":"FAcAAAA="}`。两项同时声明时优先二进制 |

类型签名中的参数也会改变，例如上例 clock 的精度参数从空列表变为 6。数组、ROW 等容器还要检查内部元素。若间隔作为 MAP 的键，降为毫秒后不同键可能重合，此时会收到错误，不能直接覆盖其中一项。摘要在 HTTP 上以 Base64 传输，不能用传输形式推断可直接建同名列。参见[摘要、颜色和路径](../sql-language/types.md#摘要颜色和路径)。

## 同一个 204 两种终态

在前面的 `pages.py` 中，保留最初响应的 `id`。只对自己本次创建的查询发送请求。以下两个样本分别观察取消与正常完成。

| 发送 DELETE 的时点 | 可能的回执 | 再用原身份 GET `/v1/query/<id>` |
|---|---|---|
| [Python 长查询](python.md#只取消自己仍在运行的查询)仍在执行，向当前 `nextUri` 请求取消 | 204 | 若取消先发生，状态为 `FAILED`，错误名为 `USER_CANCELED`。继续确认后端活动已退出 |
| 只读查询已经完成，保留的续页地址仍有效 | 204 | 详情仍为 `FINISHED`。收到回执不能改变已经发生的结果 |

在本机做第二个对照时，可以用下面的代码接在 `pages.py` 后。只保存这个只读样本最后使用的续页地址。若地址已失效或历史已清退，就没有取得这个对照，不能按一次 404 或 410 判断写入。

```python
page = request("POST", fe + "/v1/statement", "SELECT 1")
original, last = page["id"], None
info = fe + "/v1/query/" + original
while page.get("nextUri"):
    last = page["nextUri"]
    page = request("GET", last)
    if page.get("error"):
        raise RuntimeError(page["error"]["errorName"])
if last and request("GET", info)["state"] == "FINISHED":
    print(original, request("DELETE", last), request("GET", info)["state"])
```

### 分开看请求错误、语句错误和查询详情

- 请求自身被拒时先查 HTTP 状态。例如只设置 `X-Trino-Schema` 而缺 Catalog 可以在 POST 收到 400。此时未必有查询 ID。
- 对 `SELECT 7 / 0`，HTTP 请求可以返回 200，语句页里的 `error.errorCode` 为数字 8，`error.errorName` 是 `DIVISION_BY_ZERO`。处理完每一页的错误再消费数据。取消对应数字 3。查询详情里的 `errorCode` 则是含 `code`、`name` 和 `type` 的对象。只有记录了失败消息，详情才给出 `failureInfo`。缺少它不能判定成功。
- 有明细时，沿阶段找到同一任务的 `nova.taskCounters` 和 `nova.exitCounters`。前者来自任务状态，后者来自退出时的最终统计，各有版本。两份可能描述同一批处理量，不能相加。未收到退出统计或记录已裁剪时保留未知。
- 按[多页请求状态](pages.md#保存请求状态)保存会话设置、释放和预编译变化。用同一 ID 查[查询详情与历史](../administration/queries.md#查询详情与历史)。取消、丢失响应、取数中断均无法单独证明写入被撤销，先[核对原提交](../connectors/iceberg/lake-publication.md#不确定提交)。

## 按顺序读取登录挑战

当 FE 在 HTTPS 上配置 `http-server.authentication.type=OAUTH2,JWT` 时，缺少凭据会收到两条独立的响应头。

```http
HTTP/1.1 401 Unauthorized
WWW-Authenticate: Bearer x_redirect_server="https://sql.example.com/lake/oauth2/token/initiate/H", x_token_server="https://sql.example.com/lake/oauth2/token/I", x_token_endpoint="https://id.example.com/token", scope="openid email"
WWW-Authenticate: Bearer realm="Trino", token_type="JWT"
```

Trino 484 作业客户端读取第一条 Bearer。需要自动取得令牌端点时把 OAUTH2 放在 JWT 之前。只信任预期的 HTTPS 服务和 IdP，作业向 IdP 取令牌，再向 FE 提交 Bearer。预置令牌失效时由调用者更换。不要记录令牌、客户端秘密或完整请求头。

**HTTP example** · Preserve both challenges and their order. A Trino 484 job client reads the first Bearer challenge. Use the trusted IdP for client credentials and send the resulting access token to the coordinator.

## 在浏览器与驱动之间交接

示例中的 `I` 代表随机 UUID，`H` 是其规范文本 UTF-8 字节的 SHA-256 小写十六进制摘要。浏览器只访问 `x_redirect_server`，收到 303 后到提供方登录。驱动在原 FE 上 GET `x_token_server`，单次最多等待 10 秒。200 JSON 只包含 `nextUri`、`token`、`error` 三者之一。收到 `nextUri` 时继续轮询。收到令牌后可 DELETE 轮询地址，再带 Bearer 重发原请求。DELETE 返回 200 空响应，已完成的结果在保留期内仍可重取。关闭窗口不会通知 FE 取消登录。

**Browser and driver** · Give only the redirect URL to the browser. Poll the token URL on the original coordinator. Follow `nextUri` until the response contains a token or an error. Resubmit the SQL request with the returned Bearer token. A successful browser page alone does not confirm query execution. Suppress both URLs, callback parameters and cookies in access logs.

## 仅轮询挑战

[启用刷新](../security/README.md#交互会话续期)后，在访问令牌失效而 FE 会话仍有效时，OAuth2 可以只返回以下挑战。其他认证方法保留各自的挑战和顺序。

```http
HTTP/1.1 401 Unauthorized
WWW-Authenticate: Bearer x_token_server="https://sql.example.com/lake/oauth2/token/I"
```

驱动直接轮询。取得新令牌后才重发请求，FE 不保存或重放待认证 SQL。收到 `error` 时本次调用结束，例如提供方明确拒绝刷新或返回的令牌校验失败。网络中断、响应不可解析、无法签发新会话时，FE 返回带跳转的完整挑战。

原查询的 `nextUri` 仍按原地址、页序和保留期限处理 GET、HEAD 和 DELETE，无需访问提供方。按查询 ID 查看或终止查询需要当前身份。请像保护凭据一样保护原查询链接。

**Poll-only challenge** · Poll the URL without opening a browser. Resubmit only after receiving a token. A terminal error ends this attempt. Network and parsing failures can require another browser login. Existing query pages, heartbeats and cancellations through the original continuation URL remain independent of renewal.

## 向 Iceberg 目录提供额外凭据

仅在 HTTPS 语句 POST 上提供 `X-Trino-Extra-Credential: token=<已编码的目录令牌>`。只对值做 UTF-8 表单编码，用逗号分隔多项，重复键取最后一项。保留原始键名。下一条语句可更换或省略该头，取页无需再次发送。

SQL 登录与目录取权分别处理。目录拒绝时请核对目录凭据及其权限。默认目录不限制接收方，同一句涉及的多个目录可能使用同名键。接收范围不同请分开连接和查询。详见[选择顺序与角色限制](../connectors/iceberg/catalog.md#向-rest-目录提供额外凭据)。
