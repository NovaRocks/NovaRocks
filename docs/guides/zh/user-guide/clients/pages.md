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

# 按协议核对结果页、会话和写入计数

[CLI](cli.md) · [JDBC](jdbc.md) · [Python 取消与错误](http.md)

## 三种客户端的核对样本

在同一个已就绪的 FE 上，使用同一用户和相同的会话设置。下面的查询不需要数据湖。按 id 排序是为了能识别重复页或漏页。预期列为 id、missing、label，共 8000 行，id 从 1 连续增加到 8000，第二列都为 NULL，第三列均为 160 个字符。

```sql
SELECT x AS id, CAST(NULL AS INTEGER) AS missing, rpad('n',160,'r') AS label FROM (VALUES sequence(1,8000)) AS t(a) CROSS JOIN UNNEST(a) AS u(x) ORDER BY x;
```

CLI 对照 [rows.tsv](cli.md#多页输出)，JDBC 运行 [Rows.java](jdbc.md#按行验证类型与-null)。下面的 Python 3 标准库脚本保存为 `check_pages.py`，用 `python3 check_pages.py` 执行。该例固定为本机 HTTP，禁止自动跳转，仅沿 FE 本身的地址取页。没有远端凭据。

```python
import json
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

class Direct(HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise ValueError("Unexpected redirect")

client = build_opener(ProxyHandler({}), Direct())
origin = "http://127.0.0.1:18040"
headers = {"X-Trino-User": "root", "X-Trino-Time-Zone": "UTC",
           "X-Trino-Source": "handbook", "Content-Type": "text/plain"}

def fetch(url, sql=None):
    u = urlsplit(url)
    if (u.scheme, u.netloc) != ("http", "127.0.0.1:18040"):
        raise ValueError("Unexpected FE")
    req = Request(url, headers=headers, data=None if sql is None else sql.encode())
    with client.open(req, timeout=30) as response:
        return json.load(response)

page = fetch(origin + "/v1/statement", "SELECT x AS id, CAST(NULL AS INTEGER) AS missing, rpad('n',160,'r') AS label FROM (VALUES sequence(1,8000)) AS t(a) CROSS JOIN UNNEST(a) AS u(x) ORDER BY x")
query_id = page["id"]
pages = data_pages = rows = 0
names = None
while True:
    pages += 1
    if page["id"] != query_id:
        raise ValueError("Query changed")
    if page.get("error"):
        raise RuntimeError(query_id, page["error"]["errorName"])
    if page.get("columns"):
        names = [column["name"] for column in page["columns"]]
    if page.get("data"):
        data_pages += 1
        if names != ["id", "missing", "label"]:
            raise ValueError("Unexpected columns")
        for record in page["data"]:
            rows += 1
            if record != [rows, None, "n" + "r" * 159]:
                raise ValueError("Unexpected row")
    if not page.get("nextUri"):
        if page["stats"]["state"] != "FINISHED" or rows != 8000:
            raise RuntimeError("Incomplete query")
        break
    page = fetch(page["nextUri"])
print(query_id, pages, data_pages, rows, "FINISHED")
```

输出依次为查询 ID、响应页数、有数据的页数、总行数和最终状态。页数会随执行速度、结果宽度和分批改变。首个返回页可以只有 ID 与续页地址，中间可以出现多个空页。HTTP 错误和 JSON 中的 SQL 错误要分别处理。URL 需逐次检查来源，不能把认证头自动转发到任意重定向目标。生产客户端还需要总截止时间和[主动取消](http.md#一次提交有多少次请求)。

## 保存请求状态

同一条查询只 POST 一次。逐页处理响应头，即使当前页没有数据也要读。用 `id` 关联服务端记录。`infoUri` 供人查看，程序按 `id` 读取 `/v1/query/<id>`，`nextUri` 只用于继续该查询或取消。完成后再提交下一条语句。

| 发起请求时 | 从响应中更新 | 有效范围 |
|---|---|---|
| `X-Trino-User`、`X-Trino-Source`、`X-Trino-Time-Zone` | 沿用原身份，按客户端时区设置构造后续请求 | SQL 用户、来源和时间解释 |
| `X-Trino-Catalog`、`X-Trino-Schema` | USE 后读 `X-Trino-Set-Catalog`、`X-Trino-Set-Schema` | 后续未限定对象名 |
| `X-Trino-Session` | 用 `X-Trino-Set-Session` 更新指定键，用 `X-Trino-Clear-Session` 移除 | 当前连接，下次提交时重发保留项 |
| `X-Trino-Prepared-Statement` | 用 `X-Trino-Added-Prepare` 保存，以 `X-Trino-Deallocated-Prepare` 指定的名字删除 | 同一客户端会话，释放后重用应失败 |

会话和预编译可能出现多个同名响应头，不能用只留最后值的字典读取。按协议分别处理键和值的表单编码，不能在未解码的 SQL 上替换加号。多属性和复杂预编译建议使用 CLI 或 JDBC 负责编码。重放同一页时只应用一次变更。

## 命令、行数与重试

| 接收到的内容 | 如何处理 |
|---|---|
| `columns`、`data` | 按顺序配对名称、类型和原始值，保留 JSON null。统计行数与业务聚合结果分开 |
| `updateType` 没有 `updateCount` | 可能是没有计数的命令。先检查后续页，最终仍无计数则保持未知或无计数 |
| `updateCount=0` | 已明确报告零行，区别于计数缺失 |
| `updateCount=2` 在数据页和终页各出现一次 | 同一条 INSERT 的结果仍是 2，只记一次。读终页以取得最终统计或错误 |
| `error` | 即使 HTTP 为 200，也按 SQL 失败处理。保存 ID、错误名和脱敏信息，用 [查询管理](../administration/queries.md) 核对 |
| 当前 GET 没有完整响应 | 仅在原查询仍保留这页时按同一地址重取，按页去重。已前进到后续页或过期时不保证可回读 |
| DELETE 当前 nextUri 获得 204 | 已处理取消请求。再按原查询 ID 核实终态，尚不能据此判定写入未发生 |

使用 [INSERT](../sql-statements/insert-into.md) 或 [DELETE](../sql-statements/delete.md) 在专用表对照写入和零行结果。客户端超时或断线时若发布结论未知，先查[快照和提交证据](../connectors/iceberg/lake-publication.md)，重发原 POST 会创建另一条语句。
