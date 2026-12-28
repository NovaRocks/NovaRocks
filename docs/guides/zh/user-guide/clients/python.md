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

# 用 Python 读取订单和取消查询

[连接方式](README.md) · [原始 HTTP 页](http.md) · [迁移现有工具](../migration/clients.md)

本例在 macOS arm64 上用 NovaRocks 的 dev 构建、CPython 3.14.2、Trino Python 客户端 0.340.0 和[本机独立 FE、三个 BE](../deployment/README.md#扩至三个-be)，无需湖表。只在本机回环地址使用明文自报用户。远程环境请先向管理员取得 HTTPS 入口、可信证书及登录方式，不要把密码写入脚本。以下是这组 API 的互操作示例，其他版本、平台、SQLAlchemy 和 BI 工具需另验。

在新的工作目录中创建虚拟环境。将下面两个 Python 代码块按顺序存为同一个 `orders.py`，也可先只运行第一段。

```bash
python3.14 -m venv .venv
.venv/bin/python -m pip install 'trino==0.340.0'
.venv/bin/python orders.py
```

## 先把小结果取尽

```python
from contextlib import closing
from decimal import Decimal
from trino import dbapi
from trino.exceptions import TrinoQueryError

def connect():
    return dbapi.connect(host="127.0.0.1", port=18040, http_scheme="http",
                         user="root", source="orders-python", max_attempts=1,
                         request_timeout=30)

sql = """SELECT id, amount
FROM (VALUES (BIGINT '7', DECIMAL '12.30'), (BIGINT '9', CAST(NULL AS DECIMAL(4,2)))) AS t(id, amount)
ORDER BY id"""
with closing(connect()) as connection, closing(connection.cursor()) as cur:
    try:
        cur.execute(sql)
        print(cur.query_id)
        first, second, end = cur.fetchmany(1), cur.fetchmany(1), cur.fetchmany(1)
        print(first, second, end)
        assert first == [[7, Decimal("12.30")]] and first[0][1].as_tuple().exponent == -2
        assert second == [[9, None]] and end == []
        cur.execute("SELECT CAST(? AS BIGINT) + 1", [41])
        result = cur.fetchall()
        assert result == [[42]]
    except TrinoQueryError as error:
        print(error.query_id, error.error_name)
        raise
```

两笔订单按编号返回。第一笔金额保留两位小数，第二笔金额是 Python 的 `None`，第三次得到空列表。`fetchmany(1)` 每次交给应用一行，一页 HTTP 结果可能已有多行。若需默认命名空间，在连接时指定 `catalog` 与 `schema`。参数列表只绑定值，不能用 `?` 代替表名、列名或排序方向。需要保留已命名的预编译语句时，先核对[会话行为](pages.md#保存请求状态)。

SQL 失败可能发生在提交时，也可能直到取下一批才出现。网络异常不一定带有 SQL 错误名。处理前记录已知的查询 ID 与已消费位置。`request_timeout` 限制一次请求，不能代替整份报表的截止时间。

## 只取消自己仍在运行的查询

以下查询逐行增加文本宽度，用来让应用有时间在结果尚未取尽时取消。仅在空闲的独占测试集群上使用。这里按部署教程的三个 BE 端口检查活动量，需要有权读取本机管理指标。共享环境中其他查询也会计入指标，不能用这段代码证明归属。

```python
import time
import requests

headers = {"X-Trino-User": "root"}

def read(url):
    response = requests.get(url, headers=headers, timeout=5, allow_redirects=False)
    response.raise_for_status()
    return response.json()

def activity(port):
    rows = read(f"http://127.0.0.1:{port}/metrics?type=json")
    def metric(name, resource=None):
        values = [r["value"] for r in rows if r["tags"]["metric"] == name
                  and r["tags"].get("resource") == resource]
        value, = values
        return value
    if metric("novarocks_execution_quiescence_snapshot_available") != 1:
        raise RuntimeError("Worker activity unavailable")
    return tuple(metric("novarocks_execution_quiescence", key)
                 for key in ("active_tasks", "root_data_positions"))

def workers():
    return [activity(p) for p in (18041, 18042, 18043)]

long_sql = """SELECT sequential_number, rpad('', 1024 + sequential_number, 'q') AS payload
FROM TABLE(sequence(1, 8192)) ORDER BY sequential_number"""
with closing(connect()) as connection, closing(connection.cursor()) as cur:
    cur.execute(long_sql)
    first_row = cur.fetchone()
    assert first_row == [1, "q" * 1025]
    query_id = cur.query_id
    url = f"http://127.0.0.1:18040/v1/query/{query_id}"
    before = read(url)
    busy = workers()
    current = read(url)
    print(query_id, current["state"], busy)
    if (before["state"] == current["state"] == "RUNNING"
            and any(tasks > 0 and rows > 0 for tasks, rows in busy)):
        cur.cancel()
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            detail = read(url)
            remaining = workers()
            if detail["state"] in ("FAILED", "FINISHED") and not any(map(any, remaining)):
                print(query_id, detail["state"], detail.get("errorCode"), remaining)
                break
            time.sleep(0.2)
        else:
            raise TimeoutError(f"Check the original query {query_id}")
    else:
        print("No live cancellation sample", query_id)
```

首行编号应为 1，文本宽度 1025。**保留同一个游标和 ID**。在计算结束前成功取消，详情应为 `FAILED`，`errorCode.name` 为 `USER_CANCELED`，三个节点的这两项活动量最终归零。两次读详情之间仍可能发生竞态。若已 `FINISHED`，记录为正常完成，不能算运行中取消成功。未观测到活动、详情已被移除或指标不可用时保留缺口。

`cursor.cancel()` 在没有待取消查询或驱动已无续页时可能不发请求。关闭游标也会尝试取消，不能用关闭来证明显式取消成功。对照[相同回执下的两种终态](http.md#同一个-204-两种终态)。超时后按原 ID 继续检查。对写入，先[核实提交结果](../connectors/iceberg/lake-publication.md#不确定提交)，不能根据游标关闭、客户端异常或 HTTP 状态决定重提。

练习没有新建表。确认查询不再运行后关闭连接，停止专用集群，按需移除本次创建的虚拟环境和脚本。
