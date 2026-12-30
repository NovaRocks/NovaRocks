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

# 一次排队、拒绝和取消的完整过程

[管理与排障](README.md) · [查询限额](resources.md#默认资源组与语句排队) · [协议页](../clients/pages.md)

只在**没有其他用户的回环测试集群**操作。沿用[三台 BE](../deployment/README.md#扩至三个-be)，不需要数据湖。确认 FE 使用默认组，未启用[文件资源组](resources.md#启用文件资源组)。记下 FE 原配置。在 FE 的 `config.properties` 设置下列两项并重启 FE，等原来的三个节点重新合格。这里只为观察等待和拒绝而缩小并发数。

```properties
query.max-concurrent-queries=1
query.max-queued-queries=1
```

## 复现两条等待时间不同的语句

把下面的 Python 3 标准库示例保存为 `queue.py`。从同一台机器执行 `python3 queue.py`，过程中不要暂停调试。示例只取消自己刚提交的请求，禁止重定向。若首条查询已执行完，后两条可能不排队，应以实际打印的状态为准。

```python
import json
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

class Direct(HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise ValueError("Unexpected redirect")

client = build_opener(ProxyHandler({}), Direct())
origin = "http://127.0.0.1:18040"
headers = {"X-Trino-User": "root", "Content-Type": "text/plain"}
pending = {}

def call(url, sql=None, method=None):
    target = urlsplit(url)
    if (target.scheme, target.netloc) != ("http", "127.0.0.1:18040"):
        raise ValueError("Unexpected FE")
    req = Request(url, data=sql.encode() if sql else None,
                  headers=headers, method=method)
    with client.open(req, timeout=15) as r:
        return r.status if r.status == 204 else json.load(r)

def advance(page):
    key = page["id"]
    while True:
        if page.get("nextUri"):
            pending[key] = page["nextUri"]
        else:
            pending.pop(key, None)
        print(key, page["stats"]["state"], page.get("data"),
              (page.get("error") or {}).get("errorName"))
        if not page.get("nextUri"):
            return
        yield page
        page = call(pending[key])
        if page["id"] != key:
            raise ValueError("Query changed")

def submit(sql):
    return advance(call(origin + "/v1/statement", sql))

def show(page):
    detail = call(origin + "/v1/query/" + page["id"])
    print(detail["queryId"], detail["state"], detail["queryStats"]["queuedTime"],
          (detail.get("errorCode") or {}).get("name"))

try:
    first = submit("SELECT sleep(8)")
    next(first)
    a = next(first)
    second = submit("SELECT 42")
    next(second)
    b = next(second)
    show(a)
    show(b)
    group = call(origin + "/novarocks/v1/cluster")["workload"]["governance"]
    print("admitted and queued", group["admitted_queries"], group["queued_queries"])
    for page in submit("SELECT 43"):
        pass
    print("cancel", call(pending[a["id"]], method="DELETE"))
    pending.pop(a["id"])
    for page in second:
        pass
    show(a)
    show(b)
finally:
    for url in pending.values():
        try:
            call(url, method="DELETE")
        except OSError:
            print("Check unfinished query")
```

## 按时间顺序解释

| 时刻 | 第一条 | 第二条 | 需要对照的事实 |
|---|---|---|---|
| 只收到 POST 响应 | 可以显示 QUEUED | 同样可以显示 QUEUED | 首次取页前还没有持有运行或排队名额 |
| 两条都做过首次 GET | RUNNING。刚领取名额时可能还显示 WAITING_FOR_RESOURCES、PLANNING 或 STARTING | QUEUED | 集群读数应为 `admitted and queued 1 1`。第一条主动等待，第二条尚未取得许可 |
| 第三条首次取页 | 仍占运行位置 | 仍在队列 | `SELECT 43` 以 `QUERY_QUEUE_FULL` 结束。按 SQL 错误读取，即使 HTTP 为 200 |
| 对第一条当前 nextUri 发 DELETE | 请求返回 204，随后详情为 FAILED 和 USER_CANCELED | 获准后返回 42，终页 FINISHED | 再查 `queued_queries` 回到 0。物理资源的释放要看对应进程 |

各状态的含义见[查询状态](../sql-statements/system-tables.md#systemruntimequeries)。示例用两次 `next` 分别查看初始响应和首次取页。若机器负载改变了时序导致语句提前结束，迭代可能提前停止。按打印的 ID 核对详情，不要取消其他人的查询。完整取页见[客户端示例](../clients/http.md)。

## 找到这次取消的证据

从输出取第一条 ID，等第二条完结后再按 [SQL 查询列表](troubleshooting.md#从-sql-找到查询-id)核对 `system.runtime.queries`。查询列表本身也占名额。需要独立观察时，按原语句的 ID 读取 `/v1/query/{id}`。

```bash
FE=http://127.0.0.1:18040
QID='replace_with_first_query_id'
curl -fsS -H 'X-Trino-User: root' "$FE/v1/query/$QID" |
  jq '{queryId, state, error: .errorCode.name,
       queued: .queryStats.queuedTime, elapsed: .queryStats.elapsedTime,
       peak: .queryStats.peakTotalMemoryReservation,
       executions: [.nova.executions[]?.executionId]}'
```

在 FE 的服务日志中按 `client_query_id=` 加上该 ID 查找 `Trino statement logical query identity`。例如使用部署中实际的日志文件运行 `grep -F "client_query_id=$QID" "$FE_LOG"`。把同一行的 `query_id` 和详情的 `executionId` 对照。运行中被取消时可能只有这条对应关系，没有后续 `execution identity` 行。不能因缺少后者就认定没有进入执行。失败原因查详情和系统表，其他工作是否已退出查[各进程指标](observations.md)。

结束后将 FE 两项恢复原值，原先省略的项直接移除，重启 FE 并重新核对成员和读表。切勿把本例的两个 1 留在共享环境。
