# NovaRocks system scenarios

`novarocks-system-tests` is the imperative, process-boundary test frontend.
It owns scenario discovery, actors, bounded deadlines, oracle composition and
failure reporting. `novarocks-cluster-harness` remains the only application owner of
1FE+NBE configuration, launch, readiness, topology, faults, restart and cleanup.
Shared test-support owns the exact OS Child/process-group/wait mechanics through
its independent payload monitor.

Follow [test governance](../../docs/guides/zh/developer-guide/testing/test-governance.md) for
asset admission, approval snapshots, new exclusive attempt roots, retention and
report interpretation. Pass a fresh root through the existing `--artifact-root`;
the runner's `create_dir_all` does not enforce exclusive ownership. Existing
ignored report directories and the commands below remain supported. Preserve
unresolved failure materials and record the actual output location; a local
path is not a shared evidence handoff.

结果交付和外部列表的固定输入及自检命令见[有界结果交付测试资产](fixtures/mem-1-m07/README.md)。
[Root 结果协议样例](fixtures/trc-3/)由结果交付场景在编译时加载。

先准备主图并绑定真实程序：

```bash
tools/ci/dev-test.sh prepare logs/system-attempt/artifacts.json
source tools/ci/lib/build_capabilities.sh
export NOVA_CI_ARTIFACT_RECEIPT="$PWD/logs/system-attempt/artifacts.json"
server="$(ci_bound_binary novarocks)"
runner="$(ci_bound_binary novarocks-system-tests)"
"$runner" --list
"$runner" --list-default
"$runner" --binary "$server" \
  --role-template-dir tools/ci/fixtures/system-scenarios-base \
  --artifact-root "$(mktemp -d)" --cluster-size 3 --timeout-secs 300 \
  --only task-lifecycle/distributed-baseline
```

每个场景使用 `--timeout-secs` 的原期限。活跃场景把该期限传给实际私有 fixture 和角色启动，
执行中沿用原控制授权，收尾保留实际子进程退出、资源拆除和失败响应。
默认场景可以在独立的 REST 目录中使用任务共享的 OSS，或直接使用本地文件仓库。
需要私有 Compose 的显式 vended 场景在该项目中创建并核对
真实双 STS identity。使用共享服务的参照场景从所选 `runtime/local/env.sh` 和明确提供的
角色目录或参照回执读取输入。

CLI package 为 `novarocks-system-test-cli`，原 package `novarocks-system-test-runner` 为库，保留原 `CARGO_MANIFEST_DIR`。完整 `--list` 包括显式与暂停场景；默认 `--list-default` 与无 selector 使用同一集合，排除显式专项与暂停场景。Paimon 和跨目录专项可显式选择，默认集合不包含它们。`performance` launch profile 选择 clean harness 配置，不表示测量实验。

## 声明与收束材料

[功能目录](../functional-catalog/README.md)列出每个功能的 SQL 用例与 System 场景。
用 `"$runner" --list-declarations --feature limit` 查看匹配场景与主次命中理由。
重复的 `--feature <id>` 和 `--member system-scenario:<name>` 取并集，按注册顺序去重。纯精确选择可重复使用 `--member` 或 `--only <name>`，按首次出现顺序去重。离线发现显示暂停原因。预检和执行拒绝直接点名的暂停成员，按功能命中的暂停成员留在选择报告中。

成员声明的固定 profile 优先。`--launch-profile` 为其余成员提供回退值。有效 profile 按首次出现的顺序分批，每批保持成员相对顺序。列举、预检、执行和调用记录使用相同批次。

开发角色模板为 FE 设置 `catalog.management=dynamic` 与 `catalog.store=memory`，BE 设置 `catalog.management=dynamic`。harness 复制 FE 和 BE 模板，再为每个进程绑定端口、数据目录和内部通信。需要静态 catalog 的场景按角色安装预置文件，并在文件中使用环境变量引用。角色目录和环境在同一集群重启时复用。

借用 Iceberg 表驱动 SQL、执行或故障的场景按需启动运行独占的 REST 服务和仓库。需要静态目录的场景先启动 REST，再生成角色目录和启动角色。采用本地仓库的场景要求可用的 Docker 和准备好的 `image:iceberg-rest` fixture 输入。静态凭据和缓存隔离场景为两个有独立请求审计的 S3 域各启动一个 REST 服务。迁移后的 writer 场景查询 REST loadTable 返回的 `metadata-location`，从实际文件核对提交和统计。

`coordinator-lifecycle/static-file-disposable-carrier` 验证预置绑定、FE 重启和数据读回。`catalog-state/dev-memory-restart` 验证普通 FE 重启后开发目录消失，同名重建使用新 reader version 且读回原数据。`membership/catalog-manifest-pages` 检查实际控制端点的清单分页、旧 BE 身份请求的拒绝及 FE 重启后的清单重建。`connector/static-catalog-placement` 检查按角色目录放置、分区写入及无匹配时零派发。`connector/role-local-rest-identity` 记录公开的角色请求计数，覆盖 1FE+3BE 中不同本机身份和真实 STS 写入与读回。

`catalog/real-rest-listing` 支持原生 `linux/arm64` 和 `linux/amd64` REST 容器。前台分页、计数和 CASCADE 完成后，原 FE 仍在等待首轮扫描，独立读取余下的 31,744 个对象。功能证据写出后再排空 FE、确认真实退出和观察器静默，最后回收私有环境。两平台各自核验，详见[列举协议](fixtures/mem-1-m07/README.md)。

认证专项在同一开发构建上用 `--cluster-size 3 --timeout-secs 900`，先执行 `--check-run-inputs`。通过 `docker/fixture-inputs/provision.sh --consumer image:ldap --result "$NOVA_AUTH_LDAP_RESULT"` 准备独立镜像回执，另为 JDBC 提供 Trino 484 镜像和 `NOVA_REFERENCE_TRINO_JDBC_RESULT`。每次运行创建独占临时角色目录、证书与凭据，用开发会话控制提前唤醒真实刷新任务。正式构建的 15 分钟周期另行验收。

| 显式成员 | 需要的外部输入 | 验证对象 |
|---|---|---|
| `auth-2/ldap-bind` | OpenLDAP、Trino JDBC | 两种绑定、组撤销、缓存到期、转介、超时、多地址与地址路径、按 ID 重新认证和原分页权限 |
| `auth-2/ldap-concurrency` | OpenLDAP | FE 与一台 BE 各自的跨插件 200 个许可、撤回和同凭据共享 |
| `auth-2/jwt-keys` | Trino JDBC | 两类本地密钥、HTTP 与 HTTPS 签发方、连续失败及成功撤钥 |
| `auth-2/mixed-identity` | OpenLDAP | 挑战顺序、协议与用户映射、双监听共用刷新、登录期间的公告和分页进展 |
| `auth-10/ldap-groups` | OpenLDAP、Trino 484 镜像 | 与 Trino 读取同一目录和配置，比较两种取组方式、PEM 与 Java 证书文件、错误过滤器、查询账号被拒绝和目录断开 |
| `auth-10/ldap-group-access` | OpenLDAP、`image:iceberg-rest` | 按组授权和选资源组、视图所有者的当前组、排队语句保留提交时的组、BE 用自己的配置取组 |

网页界面的三个显式场景也用 `--cluster-size 3 --timeout-secs 900`，只经 HTTP 核对，不启动浏览器。它们把所选 Server 复制到本次私有安装根，在那里增删网页文件，原程序和共用目录不变。

| 显式成员 | 需要的外部输入 | 验证对象 |
|---|---|---|
| `web-ui/installation` | `NOVA_WEB_UI_JAR` 指向未修改的 `trino-web-ui-484.jar` | 逐个文件的字节、类型和缓存头，安装、换包、关闭与撤回，预检和启动一致 |
| `web-ui/authentication` | OpenLDAP | 四种登录方式、映射名、会话到期与重启、目录故障和撤权 |
| `web-ui/query-management` | Docker、Trino 484 镜像和 Trino JDBC | 列表、详情、引用、终止、停止回执延迟、节点接口和带前缀的代理 |
| `web-ui/execution-diagnostics` | Docker | 不同宽度的流水线编号、计划与阶段的对应、运行中 Task 的读取和权限、策略隐藏、OPTIMIZE 的当前组 |

Iceberg 大读载荷使用独立的 1FE+3BE 和私有 REST、Spark。变更读取、投递、队列或生产夹具时，以及每周的领域验证中，显式选择下列三组和 `scan/multi-split-dop`。先按下面的 `--check-run-inputs` 核对本轮程序和权限，执行时使用 `--cluster-size 3 --timeout-secs 900`。每次使用独占材料目录。

- `connector/iceberg-large-schema-statements` 用 Spark 建立带大字段说明的表，核对默认配置下的 SQL 写入、独立读回与窄投影。宽投影触及默认请求上限后，在调大上限的另一组角色中读取同一表。结果见 `large-schema-statements.json`。
- `connector/iceberg-large-read-default` 依次核对静态大包的消息边界拒绝、单个约 49 MiB split 的读回，以及超过 1,024 个删除文件时暂停、出队与续发。按每步的 `large-read-steps.json` 和清理结果判读。
- `connector/iceberg-static-read-expanded` 使用相同的字段说明、列序和内容，按本次真实表版本核对 `static-read.json` 中的摘要、完整请求、角色配置和行袋。
- `connector/iceberg-split-replay` 在 40 MiB 上限下核对同一目标的两项首段和非空末段。比对丢 ACK 前后的操作、指纹和序号，并核对只入队一次、只封口一次。
- `scan/multi-split-dop` 分别核对 DOP 1 和 4 的结果、BE 真实出队和 FE 最后采纳的水位。读取请求次数与等值索引的实际打开次数分开统计。

UEA-5F 的六个 `exchange/` 场景在真实 1FE+3BE 上覆盖 gather/broadcast/shuffle 的有序背压、多查询 probe/build 进展、接纳后丢 Unit 应答与准确重放、grant 订阅新 generation、超传输期限的真实 Source 停泊、以及压力下短查询和 KILL QUERY。它们使用本次运行独占的 REST Iceberg warehouse 和普通 SQL 写入种子数据，不调用共享 fixture 维护或 benchmark producer。

这六场景显式使用 floor1/max2/floating1/window2、单次传输 1000ms、256 KiB 共享发送预算和 8 KiB 的分区构建预算。分区构建预算通过 BE 的 `driver.max-page-partitioning-buffer-size` 设置，按有效目的组均分得到字节软目标。种子保留六个各 4,608 行的独立 Parquet 文件，并检查原文件大小的最小 split weight 前提；实际等权放置和单文件 page 边界共同保证 shuffle 流有第二个 Data Unit。`connector/distributed-writer-row-level-small-slots` 单独保留原 row-level 数据、oracle、DOP 和期限，仅使用 floor1/max2/floating0/window1 与原 authenticated writer append hold；原 `connector/distributed-writer-row-level` 继续使用默认配置。发现与影响声明是原 Scenario 集合的事实，注册存在不代表运行通过。

故障走原受认证的 BE→BE H2 actor：预转发 hold 与接纳后丢应答分开记录，场景用真实 statement nomination、BE process roster、stream/sequence/请求摘要精化候选。长等要求同 receiver node、fragment instance、driver 和 block epoch 的实际 `InputEmpty` park/wake；缺失 build Unit 与 probe 输入背压分别观察，不冒称 probe driver 的 dependency 事件。重放必须到原接收作者的 Idempotent 计数；订阅重建必须保留原需求 stream 并取得完整新代 snapshot。

Slot 指标中的 `in_use` 含已授予未送达的位置，不等于 payload 占用。只有原 owner `available=1` 才可用于界限和归零判断；不可观测不是零，也不跨时间拼装容量界。SQL 结果逐行核对独立唯一整数域。QueryOwner 的 deadline/cancel、原 RPC/解码/发送 guard 的退出、SQL actor join、query resource 收敛及角色 shutdown 各自保留，不能互相替代。本轮受影响场景验证不覆盖用户延后的 benchmark、完整默认或兼容集合。

`--list-declarations` 无需启动 fixture 或集群。schema 1 的注册集合保留 default、explicit、paused/paused_reason、环境输入、重项依据及主次功能，并在各成员下列出 `owned_inputs`。专有场景定义文件是 `member`，含多场景、公共逻辑或注册的定义模块是 `container`。用途由定义处声明。纯注册表与纯 helper 不授予成员归属。

`--check-run-inputs` 在启动前按所选活动实例核对程序、已供应的业务输入和参照，输出一个含 selection 与 bindings 或 issue 的 JSON。空侧和只读检查均不写调用记录。预检不拉取镜像、不创建环境。缺项时查看 unit 和 input，按[准备说明](../../docker/fixture-inputs/README.md)补齐相应回执。健康场景在 Linux 和 macOS 上使用同一套步骤，结束时核对四份角色目录的文件集合和内容均未改变。显式提供 `NOVA_CFG3D_NOVAROCKS_ROLE_MOUNT` 时还要求该挂载只读，由准备方维护和回收。

手动默认或全量先检查整组选集。全量按注册顺序包含全部未暂停实例，逐项使用 `functional-side` 监督。调用前写入 `native_argv`、外层命令和三个验证 ID。子进程只读取本次 `NOVA_SYSTEM_INPUT_BINDINGS` 指明的成员引用，若现场已变化则停止。开发验证仍按 profile 在一次原生调用内分批。各入口保留原 timeout。检查 `system-invocation.json` 的成员状态、输入及失败来源，再分别核对进程监督目录中的 `executor.json`、`cleanup-summary.json` 和场景收尾。退出 1 无法区分断言、驱动、服务和清理问题。首次清理失败即使随后回收成功仍保留。

每个场景在 cluster shutdown 和 fixture teardown 后另写 schema 1 `scenario-teardown.json`，无论断言通过还是失败；`scenario-evidence.json` schema 6 记录角色模板路径和摘要。`scenario-effective-launch-config.json` 保留完整有效配置附件，每个角色在启动前由 Server 的 `--print-config --format json` 生成脱敏的准备结果。收束材料分别给出 fixture launch_config、teardown 状态/错误、外部 resources，cluster launch、shutdown、error 和 partial_cleanup。部分 cluster 启动失败会注明由 monitor 补证，不能由一次总退出码推断清理。缺记录或缺必需 monitor/资源终态一律未知。`tools/ci` 调用 owner 在执行前后写 invocation 和范围身份，关联这两份材料；直接 CLI 的本地输出仍需完整材料才能组合。

仅绑定现成外部端点的场景仍保留其外部资源 owner。开发组合保存实际断言、前置、退出与收束事实，完整通过要求当轮同一侧调用覆盖所选成员。

新增不随进程退出消失的资源 owner 时，必须在产生首个外部副作用前调用 cluster-harness 的 `resource_registration::register(root, owner, id, label)`，并在所有成功、失败和 shutdown 路径用 `Registration::settle` 写出实际清理结果。`list/collect` 递归观察本次 PID 新登记的资源；损坏/未知 owner 和未 settlement 保持 unsettled，cleanup_failed 不得被幂等 shutdown 覆盖。句柄 Drop 不代表释放。现有隔离 REST/MinIO 的登记覆盖 Compose 项目和私有 runtime；hook 镜像构建纳入登记范围，但释放记录不证明构建镜像已回收，也不新增镜像删除权。

登记记录 owner 事实。人工或工具后续确认只观察准确资源并保存独立确认，原清理违约继续保留。`dev-verify.sh confirm-cleanup` 是只读入口。 [测试治理](../../docs/guides/zh/developer-guide/testing/test-governance.md#功能声明发现与开发入口)

## 产物与有限授权

普通与受控步骤使用唯一显式 `--binary` 主 Server，原生 owner 按实际选中动作冻结角色需求、会话和 statement。dev 编入能力但不授予动作，标准 release 排除能力；缺能力/授权在 spawn 前失败。无授权角色也可运行同一 dev Server。各角色启动及重启都从主 Server 读取实际 build-info，并继续按准确角色与 grants 绑定。路径、identity、runner profile 不代替实际 FE/BE 自报，unknown 保留；原始 stdout/stderr、退出、清理失败和重跑材料分开保留。详见 [构建与授权](../../docs/guides/zh/developer-guide/testing/test-governance.md#构建选择与控制授权)。

## 受管角色、诊断与材料

角色从 `ManagedCommand` 构造受管启动，monitor 持真实 Child 并独立于 runner/test 进程完成组信号与实际 wait；harness 继续决定配置、marker、授权、原期限和 restart。收到客户端取消、角色 terminal、monitor 清理、场景断言通过是不同事实。成功路径检查退出和所需日志后释放普通诊断；失败路径保留 primary、cleanup 和原始输出，monitor 的失联回收成功不掩盖失联事实。

角色输出定位信息关联原始 stdout/stderr 和监护记录，不能按路径猜测 combined log。实时完整行观察仅接收完整 UTF-8，并有 1 MiB 诊断缓冲界限；原始双流与完整 capture 不受该界限截断。source clone 在 stop/restart 后继续 pin 原始材料，日志替换或截短显式失败。正常 stop 本身不证明后续场景断言成功，断言所需日志必须在释放前消费。

普通 nextest 首次受管调用懒建 run 级材料租约；外层测试启动嵌套 System CLI 前先 `ensure_run_retention(deadline)`，并继承原生上下文/状态根。直接调用 CLI 按调用进程归属，不自动获得 nextest 的逐测试隔离或正式汇总。普通失败/未释放材料进入默认三次已收束调用窗口，活动 pin 和缺终态的材料不被淘汰；正式 wrapper 材料继续按证据保留合同处理。

本库只接管明确受管的 payload，不宣称 Docker、外部数据库实例、逃离组的后代或所有 raw spawn 已被 containment。容器中的锁/运行材料目录需显式挂载支持的本地 APFS/ext/XFS/Btrfs/tmpfs，overlay 拒绝受管登记。API、raw 调用范围及 native Linux x86_64 未验证状态见 [test-support README](../test-support/README.md)，正式结果的 `execution-index.json` schema 1 和原生报告位置见 [CI README](../../tools/ci/README.md)。

## 集群成员与就绪

`membership/self-registration` 核对三个独立 BE 的进程身份、FE 与 SQL 节点版本和主 Server 自报。
`membership/drain-and-replacement` 观察可调度 BE 从三个降到零，用同一程序在原地址重启一台
BE，再核对新进程、集群就绪与分布式 SQL。版本不符的放置判断由 FE 拓扑测试覆盖。
`membership/remote-shutdown` 用 Trino chart 的请求让一台 BE 平滑下线，核对它离开放置、在途查询逐行完整、
退出晚于查询结束。`membership/remote-shutdown-identity` 核对三种认证方式下谁能触发下线，
`membership/remote-shutdown-signal` 核对下线途中的 SIGTERM 立即停机，以及默认策略拒绝请求。
`exchange/unit-replay` 继续检查原生 BE 数据面的未知路由拒绝和有序重放。

Most scenarios build their Iceberg warehouse on the local filesystem under
the harness runtime directory. On an OSS development host,
`table-maintenance/target-replacement` uses the installed stock REST image
with its own warehouse prefix on the shared store.
Target replacement uses REST because it deliberately overlaps a held
OPTIMIZE statement with another writer. OPTIMIZE and ANALYZE finish inside
ordinary statements on all supported writable catalogs; no job polling is needed.
The base runner config supplies inputs for its own FE/BE role directories. The fixture's generated
`$NOVAROCKS_COORDINATOR_ETC_DIR` / `$NOVAROCKS_WORKER_ETC_DIR` pair also works
when started through the exact `all-in-one --coordinator-etc-dir ... --worker-etc-dir
...` command; it adds object-store settings that local-filesystem scenarios
do not read.

凭据消费者场景为 `connector/vended-credential-refresh`、
`connector/vended-credential-targeted-deadline`、`connector/vended-credential-late-close`
与 `connector/vended-credential-unreachable`。逐个用准确 `--only` 和
`--cluster-size 3 --timeout-secs 180` 运行。fixture 识别真实 BE principal，
仅在对应刷新请求到达后 hold；late-close 在 BE[0] 使用开发能力下
显式授权的 exact-authority trigger。

Scenarios run sequentially. On failure the runner prints action history,
process diagnostics, the retained runtime/log directory and an exact rerun
command. Successful scenarios explicitly stop their own process group and
remove the generated runtime directory.

## 行过滤与列掩码的显式对照

`auth-g4/` 的成员均需 1FE+3BE 和私有 REST 湖。使用 `--list-declarations` 查看各自的输入和选择名。共享读写、权限错误和刷新结果以已供应的 Trino 484 为对照。物化视图在对照端使用独立的 `mv` Catalog。变更区间由两次 INSERT 生成，无需 Spark。

`policy-rewrite`、`policy-nested` 和 `policy-state` 仅检查 NovaRocks。最后一项在状态表提交后中断原 FE，再用新 FE 核对原发布和状态快照，并反向切换刷新身份。只有这个成员申请对应的停点和后继启动。执行记录保留在各场景的私有目录中，沿用授权场景的角色退出、容器和湖数据清理。

## Web UI 的 JWT 对照

### OAuth2 迁移验收

以下成员都在 `oauth/` 下，按需显式执行。每轮指定同一包的服务程序、三台 Worker、独立证据目录和相同的角色模板。逐项先带 `--check-run-inputs` 预检，再移除此参数执行。用已供应的 484 镜像、JDBC、私有 REST 和隔离数据，缺输入时保留缺测。参考端与候选端分开回调、临时身份、浏览器和可写副本。

| 验收 | 成员 | 预期与取证 |
|---|---|---|
| A1、A2 | `access-tokens`、`external-authentication`、`refresh` | 无网页的安装根。核对端点、回调、仅轮询、实际登记与原查询链接 |
| A3 | `session-authorization` | 连续切换和撤权。拒绝后仍用原连接检查用户与组 |
| A4、A5 | `rest-user-sessions`、`explicit-catalog-credentials`、`table-storage-credentials` | 比较目录主体、原表提交、各角色实际取权与文件结果。REST 物化视图仅验本项目 |
| A3～A5 | `migration-sql-catalog` | 相同订单，Alice 只读东区，reporter 读两行且金额均为空。被拒后保持 reporter，RESET 恢复 Alice。按 NONE 与 USER 的目录事件区分可见范围 |
| A6 | `gateway-cutover` | 双活两套集群，分别切换首次重发与原查询。记录数据库关联和实际后端 |
| A7 | `web-ui-jwt`、`web-ui-oauth2` | 使用原版 JAR，分开核对本人身份、查询权限、回调、重发和退出。JWT 另有长流程 |
| A7 | `migration-edge-ui` | 复用上述浏览器、网关和数据库输入。固定一个后端，同一主机区分两类回调，按实际请求记录授权、刷新及重发顺序 |

网页成员从 `NOVA_WEB_UI_JAR` 在各自私有安装根解包。保留服务程序与网页的摘要，和已核实的原版逐项比较。单独检查每项的 `scenario-evidence.json`、`scenario-teardown.json`、运行节点与清理。显式场景缺测时，不从默认检查推断迁移结论。严禁记录授权头、令牌、登录地址、Cookie、凭据或页面内容。

`--only oauth/web-ui-oauth2` 复用下列 JWT 浏览器环境，另需已供应的 484 CLI、JDBC 和 JDK。先用相同参数执行 `--check-run-inputs`。显式场景验证单开与双开、分片、真实菜单和终止按钮、双向续期与退出。单次轮换以提供方实际接收顺序为准。只保留脱敏状态和计数，不采集浏览器配置、回调、头和 Cookie。

`--only oauth/web-ui-jwt` 需要三台 Worker、私有 REST、已供应的 Trino 484 镜像、`NOVA_WEB_UI_JAR` 原版包、Python 3、OpenSSL、Chromium、匹配的 chromedriver 和 certutil。先以同一组输入执行 `--check-run-inputs`。默认 `NOVA_AUTH_G5_JWKS_SEQUENCE=initial`，核对页眉、用户切换、查询授权、明文入口、表单与密钥选择。再设置 `NOVA_AUTH_G5_JWKS_SEQUENCE=loss-and-removal` 和 `--timeout-secs 3600`，等待两次真实密钥刷新。仅保留阶段、样例用户、响应状态和版本，禁止收集原始请求与浏览器记录。两轮均属显式场景。

## OAuth2 作业登录的显式对照

`--only oauth/access-tokens` 需要三台 Worker、私有 REST、Python 3、OpenSSL 和已供应的 Trino 484 镜像与 JDBC 驱动。先用同样的参数执行 `--check-run-inputs`。场景用独立的 IdP 和测试身份对照静态与发现配置、预置与作业令牌、挑战顺序及身份拒绝。检查终页、真实写入次数、进程退出和资源回收。该场景不在默认批次中。

`--only oauth/external-authentication` 复用上述输入，另需 Chromium、匹配的 chromedriver 和 certutil。设置三台 Worker 和 `--timeout-secs 900`，先执行 `--check-run-inputs`。该显式场景隔离浏览器目录与证书，核对 CLI 和 JDBC 默认打开与 PRINT、回调前缀、Cookie、轮询、取消和 SQL 表效果。不要收集浏览器历史、截图、原始请求或驱动输出。

`--only oauth/refresh` 复用上述浏览器、参考服务和三台 Worker 输入。先用 `--check-run-inputs` 预检。独立 IdP 控制访问期限、令牌轮换、拒绝与端点中断。CLI 与 JDBC 探针分别核对轮询、业务重发、查询登记及写入结果。JDBC 在隔离目录中使用共享缓存，随参考镜像内的 Java 运行 `RefreshProbe.java`。此显式场景不进入默认批次。

`--only oauth/gateway-cutover` 是显式场景。先使用 `--check-run-inputs` 核对上述浏览器、Trino 484、JDBC、Gateway 23 和 PostgreSQL 输入。每套集群用三台 Worker 和独立的私有 REST。Linux 上的作业客户端容器通过宿主网络访问本轮 HTTPS 令牌端点。登录与查询使用不同的路由依据，分别检查握手关联、首次重发、原链接、排空采样和进程退出。参见[切流步骤](../../docs/guides/zh/user-guide/administration/disposable-frontend.md#oauth2-登录期间切流)。场景只使用已供应的镜像，报告不保存动态路径或凭据。

`--only oauth/session-authorization` 使用 JWT、文件组与策略、独立的 REST 目录和三台 Worker。预检需 Python、OpenSSL、Docker、已绑定的 Trino 484 镜像和 JDBC 驱动。设置 `--timeout-secs 900` 并先执行 `--check-run-inputs`。场景在两端分别核对同一连接上的切换、拒绝、RESET、连续 SET、角色头、行列策略、视图和查询归属。客户端凭据只保留在私有目录。协议、授权或驱动变化时复跑。

## 受保护部署的显式验收

`auth-g5/` 下的 `remote-auth`、`proxy`、`objects`、`views-mv`、`policies`、`nodes`、`gateway` 和 `errors` 都使用[四机指南](../../docs/guides/zh/user-guide/deployment/linux-cluster.md#四台主机启用密码与加密)的角色目录。每组独立创建临时凭据和私有 REST 湖。通过 `--list-declarations` 确认输入，先逐组加 `--check-run-inputs` 预检，再以相同选择和独立的空目录运行。例如在仓库根目录执行下面的代理检查，`runner` 指向开发构建的 System runner，`server` 指向解包后的正式程序。

```bash
args=(--binary "$server" --cluster-size 3 --timeout-secs 900
      --role-template-dir docs/guides/zh/user-guide/security/security-example
      --only auth-g5/proxy)
"$runner" "${args[@]}" --check-run-inputs
"$runner" "${args[@]}" --artifact-root "$attempt/proxy"
```

- `remote-auth` 需要已供应的 LDAP 镜像回执 `NOVA_AUTH_LDAP_RESULT`、Trino 484 和 JDBC 驱动。缺省 `NOVA_AUTH_G5_JWKS_SEQUENCE=initial` 只检查首次加载和短流程。正式运行设为 `loss-and-removal`，并为两次真实刷新留足时间，建议使用 `--timeout-secs 3600`。
- `objects`、`views-mv` 和 `policies` 使用独立的 Trino 484，只有 `objects` 的变更区间需要 Spark。
- `gateway` 使用两套集群和[单独供应的 Gateway 与数据库](../../docker/fixture-inputs/README.md)。`auth-8/gateway-startup` 只在支持启动停点的开发程序上运行，单列两次启动状态观察。
- 核对本次程序身份、每组角色记录、保密检查 `confidentiality.json`、场景结论和清理记录。单独的预检、开发对照或短流程都不能证明正式验收通过。

## In CI

默认场景 `query-cancel/client-abandonment` 在无数据 fixture 的真实 1FE+3BE
上为本次 FE 配置 `query.client.timeout=3500ms`。它分别验证 POST 后未取页的
continuation 过期，以及同一执行中查询持续取页超过短时限、撤走后返回原
`ABANDONED_QUERY` 错误和原 FE/三台 BE 的资源回到各自基线。场景按查询和 BE
进程身份核对远端 Task 参与，时序和脱敏的 continuation 证据写入
`abandonment-clock.json`。生产默认 300 秒由 Trino HTTP 的配置测试单独核对。

`result-delivery/small-window-ack-progress` 独立启动 1 FE 和 3 BE，只把各 BE 的
`sink.max-buffer-size` 设为 32768B。按同一个 Root 对齐 FE 交付回执、BE 读取请求、
接纳的累计确认、队列容量与实际退队。首次交付时尚无 End，继续读取至成功终页并核对
全部内容和退出。保留 `small-window.json`。提前返回未就绪必须有该次请求到达水位的证据。
慢读和不读场景沿用各自的正文读取量，按未确认段的实际容量验证生产暂停与取消清理。

两个按需期限场景为 `result-delivery/producer-wait-query-deadline-separation`
与 `result-delivery/original-query-deadline-cancels-producer-wait`。分别用正常
Trino 语句会话的 `query_timeout=120` 和 `2` 执行 `SLEEP(35)`，验证独立预期
Boolean true / `131075 / EXCEEDED_TIME_LIMIT / INSUFFICIENT_RESOURCES`，再由同一客户端
执行独立 `SELECT 1`。每例独占
1FE+3BE，使用 `--launch-profile performance --timeout-secs 300` 和独立
artifact root；不构建数据 fixture，不参与默认基线。公开 root census、BE
query owner 计数与双零 FE/BE barrier 分别证明实际排空；typed 错误、客户端关闭和
进程 shutdown 保留为不同事实。35 秒是旧期限错误的复现输入，不是性能门。

`result-delivery/many-small-rows-cross-segment` 验证 200000 小行跨
1 MiB 段时的准确顺序与字节；`result-delivery/large-row-cross-segment` 验证一个
含三个 1 MiB 字符串字段的合法 Trino 行跨结果段。独立 SQL、精确列声明、行数、
固定宽度整数与长度前缀字符串的值摘要在 `result_delivery_trino_rows.rs` 声明；逐页检查
原查询 ID、续页、值及摘要，计数命令不能冒充结果集。旧 U24 packet 输入保留为历史材料。
每项还要求真实 BE Task 创建，并保留前后两次连续零值的 FE window/governance
和 BE Root/ingress 快照。这里只证明结果正确性与公开资源收敛；精确 alias 退出、
全部 W=2 容量矩阵和 transport 测量仍是独立验收。

`result-delivery/producer-exit-node-execution-retention` 在真实 Trino 查询下按独立 Installed
身份持有原根结果 RPC 响应。一个合法 1 MiB 字符串形成 1 MiB 加 8 字节的行，要求
连续两次观测同一个仍由 context 持有的 root：两个 Data position、End 已发布、
producer guard 已退出且 task 已为退休记录、最终 End 尚未 ACK。准确释放后核对
原 Trino 列声明、独立字符串长度/内容与根结果 ACK，并等待原 actor/proxy 实际 Join
及公开 owner 收敛。输入由 `result_delivery_inputs.rs` 声明。BE ownership 指标只在
1024 个 context/root 扫描位置内作非阻塞 census；锁忙或覆盖不完整时明确
不可用并省略 ownership family。它不包含移出 context 的原段存储 或其它
Arc 尾部，归零不证明 allocator dealloc。显式 `result-delivery/held-response-late-ack`
单独保护原 tonic 编码响应。seal 后原 Worker segment 归零，受原 H2 actor 流控的响应
仍持有交付。场景核对生产者已退出、原段和排队字节归零，并分别
核对原响应、FE proxy 副本与实际 Join 后的资源收束。

`tools/ci/local-full-ci.sh` runs this registry as its own stable stage,
between the server binary smoke and the SQL suites. The stage discovers
default scenarios through `--list-default` and runs each one with a single `--only`
invocation, so every scenario gets an independent summary row, log and
artifact directory. It selects and reports only — `tools/ci/lib/system_scenarios.sh`
holds no cluster lifecycle of its own.

The `rpc-ingress/*` scenarios require 1FE+3BE. Authenticated raw gRPC
requests check header-stage refusal, pre-prost resource checks and message
boundaries. The current-gate case reads the BE management
`/metrics?type=json` surface before, during and after an asynchronous
ordinary request. Node resources come from the original Node snapshot.

`blocking-saturation-control` holds 8 and 16 requests and checks that the
same BE can independently accept another creation. A separate round checks
cancellation, release with a subscriber, and abandonment without one.
`concurrent-short-statements` runs the same short query with one client
and then 17 clients. Each client starts its first GET at the barrier. A
first Apply must overlap another query's Apply or live Task status stream
on the same Worker. Each query returns one BIGINT value and a final page.
`concurrent-frame-receive` withholds a final DATA byte from each stream,
checks the Worker receipt times against two fresh allocator epochs, then
verifies completion, reset and deadline outcomes in separate rounds.
`execution-failure/pool-drain` 在同一条真实增长等待期间核对远端首个 Unit 的授信与接收、已接收 Root 输入的受限续写、发布和客户端确认。另在接收端同时持有九个未收全的首批请求时重复排空。校正阶段在另一 Worker 触碰独立的真实分配页。

`async-scheduling-pressure` runs four distributed SQL queries, waits for real
Exchange shuffle bytes while one remains active, and checks a small control
receipt; it is a liveness check under ordinary async work, not proof that all
async worker threads can be saturated safely.
`partial-body-deadline` leaves a gRPC request body half open and checks bounded
termination, the `entry_deadline` counter, holder release, and a later
control receipt. HTTP/2 may end that half-open stream with a reset, leaving no
readable gRPC status; a fully received unary request has separate status checks.
`registry-contention-control` 暂停同一 BE 上一个已接管 Task 的准备，核对重放仍是
Planned，安装尚未发生。另一参与仍能接受创建与关闭。放行后验证原安装、停止与实际退出。
Each selected case records its individual probes in `scenario-evidence.json`;
the scenario must execute at least one probe to count as passed. These are
correctness and coarse regression checks, not throughput benchmarks.

The `task-creation/*` scenarios also require the real 1FE+3BE launch and
check frozen task creation across the process boundary. An Accepted receipt
proves Worker ownership; Installed is a separate runtime-installation fact.
The `accepted-preparation-control-races` case checks preparation/control races
and authenticated covered-observation refusals. RPC subscriptions require
nonzero generations; cursor-only requests cannot enter the production stream.
已接管的输入保留到实际准备工作退出。准备线程决定本地进度，FE 不预领 BE 准备位置。
首批普通 Apply 可以同时携带创建头和多个 Task，逐项核对接管、拒绝和重放。
默认场景 `task-creation/normal-close-retention` 在两个独立接收端核对实际
wire bytes、帧序号、EOS 与 typed normal-close。释放原 Context 后，在同集群
观察另一个 Context 的新 Task 达到 Accepted 和 Installed，再读回两条旧事实。
真实 Worker Node 的手动时钟测试推进原退休横距，核对路由与请求账本回收。
接收能力测试分别按原 sender、kernel、node 和序号核对两组流的选择性遗忘。

显式场景 `execution-failure/node-execution-owner-panic-retained-isolation` 继续在
真实集群中检查同一失败 NodeExecution 与同 BE 上 sibling 的隔离以及原角色退出。
原 NodeExecution 在 owner 失败后的到期由真实 Worker Node 测试推进至原截止时刻，
在 Node 关闭前读取可用目录并见证遗忘。

`frozen-replay-and-membership` sends authenticated raw creates to one BE: a
legal create, the identical request, and the same task identity with every
body fact changed. Both replays must retain the winner's exact entity and
return its current monotonic status, with no second apply marker. Creates under another
frontend process, another attempt or another backend's identity must read no
receipt. A replay after the context is released must apply nothing.
`accepted-preparation-control-races` submits a deployment whose DOP is outside
the compiled package's domain. The Worker accepts the Task before preparation
fails. A later legal body for that identity returns the retained failure.
`creation-payload-lifetime` reads the FE task-creation gauges, which fall only
when a payload's last holder drops it. An answered create must release its FE
replay payload while its statement still runs, and the static plans must stay until
the statement ends. With `create-task-ack-drop` armed, the lost
acknowledgement must be resent as the same frozen create and answered by
identity; every task must be priced, frozen and applied exactly once. A
cancelled statement must release everything it froze. BE preparation input remains owned until the actual preparation job exits.
These FE gauges do not prove BE resource release.
A worker exit after admission ends the original computation. The
`query-recovery/no-effect-read-after-worker-exit` and
`query-recovery/write-after-worker-exit` scenarios check the participating
process, the original failure, cleanup and a separate submission on surviving
workers before restarting the lost worker. The write case also checks that no
commit was invoked, the table stayed empty and the new insert produced each
row once. The startup controls are `membership/pre-ready-read-worker-replaced`
and `membership/pre-ready-dml-no-recovery`. A new worker at the same address
has a new process identity and can serve future placements.

`query-concurrency/subscription-liveness` 分开检查同一目标满流扩连接、同连接单流重置及
双向暂停 Data 代理。保活超时、当前流退出和 BE 放弃各有独立观测。
`query-concurrency/success-before-release-ack` 在正常关闭确认受阻时检查成功页、
许可归还与原进程替换。`runtime-filter/late-filter` 停住两个 Join Task 的构建，让探测扫描先放过几批，
再核对过滤晚到后只作用于余下的批。`runtime-filter/final-node-execution-diagnostics` 核对每个参与的
关闭确认、最终计数、RF 封存及同一份按需短读，保留无需求、超时和失败分支。

### 内存归属观测

默认场景 `memory-attribution/observation-families` 启动 1FE+3BE，验证分布式结果、真实取消、客户端和 Worker 资源结清。证据写入 `memory-attribution.json`，绑定独立 BE 进程身份并保存各 BE 原始 Prometheus 采样。生产接线须为具名 RPC 服务取得观察分片，场景检查其覆盖并记录实际有符号 tagged 字节。进程尺寸段、归属分类、记录状态、故障和独立采样口径由原指标测试覆盖。此场景的主动查询与取消证据不充当 G2 的数值判据。

## 迁入的显式功能保护与维护频率

下列场景独占 1FE+3BE，以有限输入和独立行袋/协议预期检验性质；timeout只停止挂死，不是性能门。选择时用准确selector，每次独占artifact root；`--launch-profile performance`是clean配置，原有需要fault的场景继续使用自己的fault-scenario要求。

| 性质 | 原生selector | 输入/实际退出 |
|---|---|---|
| 慢读与完全不读客户端 | `result-delivery/slow-client-progress`、`result-delivery/unread-client-progress` | 真实 Trino body 慢读/不读与暂停 GET 分开，独立行/字节预期，进展/取消与 owner 收敛分开 |
| 小窗口确认与预取 | `result-delivery/small-window-ack-progress` | 真实交付、捎带确认、成功终页和物理退出 |
| 独立并发结果 | `result-delivery/concurrent-results-drain` | 有限actors，失败取消其他live peers、实际join，保留primary及cleanup错误 |
| ORC 范围读取 | `iceberg/orc-range-reads` | 独立 Spark 快照，按已完成 GET 的对象和 Range 取消下一次冷读。区分尾部截断与第二压缩块损坏，复查完整文件及资源回收。仅显式运行。 |
| range/短查询 | `iceberg/multi-file-range-reads`、`iceberg/short-range-concurrent` | 私有 REST/MinIO/Spark 在运行内生成 24 文件和 4096 行单文件；核对准确行序、算术、LIMIT、并发、持有 GET 与退出 |
| 同connector排队进展 | `catalog/connector-read-queued-progress` | held真实Parquet读、同connector waiting，释放后两个查询正确并退出 |
| planning责任与取消 | `catalog-planning/independent-progress-during-held-read`、`catalog-planning/worker-memory-refusal-and-recovery`、`query-cancel/held-iceberg-read`、`catalog-planning/direct-and-proxied-connector-rows` | Iceberg/Paimon真实READY；FE/BE责任、held请求精确终态及公开收敛 |
| Iceberg 边发现边读取 | `connector/iceberg-progressive-discovery` | 私有 REST/MinIO 与 S3 代理按住一份清单，核对 BE 已读完另一份清单的数据文件；另核对动态过滤不读被排除的清单、清单丢失后不提交、取消后被按住的读取退出 |
| warm异质delete | `connector/iceberg-delete-warm-concurrent` | 私有 Spark 现场生成 typed Java corpus；核对固定旧/latest snapshot、私有 DELETE、有限并发及真实退出 |
| cold delete | `connector/iceberg-delete-applicability` | 私有 Spark 现场生成 corpus/anomaly，核对独立 Java 行袋、适用性、原始 manifest 与实际退出。旧手工规模矩阵退役 |
| manifest 裁剪 | `connector/iceberg-manifest-pruning` | 私有 REST/MinIO/Spark 与 `fault-scenario` 的 FE 阶段授权。按路径核对 current、历史、PROFILE、删摘要必读和取消退出。配置 JDK 21+ 与 Maven，使用声明的 Trino 484 镜像和 Iceberg 1.12.0 作者复查八张表的边界行袋 |

range/planning输入准备与校验见保留的 [range fixture](../benchmarks/uea4a2/README.md) 和 [planning fixture](../benchmarks/uea4a4/README.md)。原目录名不赋予测量责任。正常held转发仍要求真正forward完成；取消路径按同request精确connection的上游终态观察，不能把其他连接关闭或ERR当退出。

结果owner相关writer/buffer/ACK/取消/helper改动必跑对应场景；range/delete/planning/DOP由Connector/scan领域按connector/cache/range/admission/fixture改动必跑。高成本显式组每周由维护者手工相关领域轮次，记录缺输入与raw FAIL，不扩默认registry选择。周期调度与共享存储尚未交付；G7a/G7b已取消，不作为未来服务承诺。FE statement observation/auth保留，运行级计时collector退出；实际能力/profile见每次产物自报，未运行范围不能据接口存在宣称通过。

常规 Rust 使用 workspace/tests/bins 的 dev 构建和 nextest 逐测试进程。开发 cfg 决定能力是否编入，实际授权按角色和动作分别检查。默认或 explicit 选择以原生声明为准，`held-response-late-ack` 等具名专项显式选择。依赖 HMS fixture 的功能测试只维护在 `iceberg-hms` suite，除非明确要求，否则不运行。另有显式场景 `connector/aws-hms-read`，只验证独立的环境身份。将 `NOVA_AWS_HMS_RECEIPT` 指向 `tests/sql/fixtures/iceberg-hms/fixture.py prepare` 生成的独占回执，保留同一套 HMS 和 S3 变量。场景只读，命名空间及其同名 _new 兄弟仍由原 Spark 夹具调用 cleanup 回收。默认主图结果不代替专用输入的完整矩阵。维护命令及独立 doctest 见 [测试治理](../../docs/guides/zh/developer-guide/testing/test-governance.md#原生-rust-执行进程回收与原始结果)。

### MV 改写候选对账

使用 `--cluster-size 3` 和下列 `--member`，需要私有 Java REST 和 MinIO。每个读端与同湖对端独立启动，保留代理请求、同一启动代的发布记录和关闭证据。命中与未命中都核对 EXPLAIN 及关闭改写后的独立查询结果。

- `system-scenario:mv/rewrite-index-restart-and-shutdown` 核对重启后首轮在途与发布后查询，以及休眠和响应未完时的 SIGTERM。
- `system-scenario:mv/rewrite-index-external-changes` 核对外部增删、两种 DROP 顺序、Java REST 原名与 UUID，以及聚合状态表的归属保护。
- `system-scenario:mv/rewrite-index-partial-discovery` 使用两个私有目录核对单目录重试、晚准入和 namespace 或对象读取被拒后的恢复。

### 默认 System 场景的共享对象存储

默认场景不依赖私有 MinIO。表维护的 `table-maintenance/target-replacement` 与 MV 恢复和改写场景一样，
只隔离 REST 目录与仓库前缀。并发的 DROP 和 CREATE 仍与原 OPTIMIZE 访问同一个目录。

在已配置 OSS 的 ECS 上加载 [共享项目的 env.sh](../../docker/iceberg-rest/README.md#阿里云-oss)。
`private-aggregate-rest`、`private-mv-rest` 和 `private-warehouse-rest` 场景按 `NOVA_ENV_OBJECT_STORE_KIND=aliyun-oss` 选择已安装的 MV REST 镜像和 OSS SDK。
`private-stock-rest` 使用普通 REST 镜像。双目录的索引场景分别绑定独立的仓库前缀和访问范围。
每个场景独占 REST 容器、SQLite 目录和任务前缀下的 `system/<运行标识>/warehouse/`。
同一场景重启前后的 FE 和对端共享该目录。角色使用 ECS RAM 身份，测试代理记录对象请求，
独立 SDK 复核文件。场景收尾关闭私有 REST，清理本场景前缀下的对象和未完成分片上传。
不需要启动独占 SQL 项目。

使用共享 MinIO 时也加载共享项目的 `env.sh`。角色和 REST 使用该环境提供的端点和凭证，
每个 REST 目录分配工作树 MV 仓库下的 `system/<运行标识>/`。收尾先关闭本场景的 REST，
再列举和删除本目录中的对象并复查。不启动场景专用的 MinIO 或 mc，也不停止共享服务。
同一部署中的两个目录分别绑定各自的仓库前缀。

### MV 刷新与条件发布

`mv/lake-restart` 从湖上读回 MV，重启 FE 后再次刷新并创建第二个 MV。
显式重项 `catalog-state/drop-with-mv-reference` 在同一仓库核对目录移除前后的湖上对象和重建后的数据。

使用私有 Iceberg REST、对象存储与 1FE+3BE。并发用例还会启动对端 FE。先取得精确请求或原语句授权命中，再触发后续操作。按表 UUID、父头、实际转发和提交、文件与独立查询核实效果，保留终页、Worker 和原 Action 退出证据。

- `mv/refresh-source-roundtrip` 核对同表多处选择、分支回退、空主分支与跨目录嵌套。按实际发布快照保存原始 refresh-state、对应元数据与 `refresh-source-index.json`，便于独立格式核对。
- `mv/external-refresh-and-cold-recovery` 覆盖嵌套刷新、聚合 T 与 S 的独立接续、缺失汇总、实际撤回和物理整理。按表记录新增提交数，完整覆盖的内部阶段只算一次表提交。
- `mv/concurrent-external-refresh` 在同 FE 和两个 FE 上检验冲突、后继发布和清理。需要原成功响应的暂停与丢弃响应分别选择。
- `mv/content-unknown-publication` 区分已落地与未转发，检查原请求核实受阻后同 FE 的下一次刷新。`mv/content-late-landing` 保留原请求迟到、冷启动与完整性检查。
- `mv/content-deployment-budget` 用低规划阈值验证候选选择和 EXPLAIN 零提交。`mv/name-grace-restart` 按目录实际请求和对象身份判断按名变更、未知结果及重用风险。

### MV documents (explicit)

The explicit MV document stages are `mv/document-expiry-channel`,
`mv/document-consistent-read`, and `mv/document-keyed-writes`. They require private
REST/S3/Spark fixtures and 1FE+3BE. The expiry and consistent-read stages
also require the matching test-controls FE artifact, with finite target/token
authorizations created by the scenario. They are excluded from `--list-default`.
Choose the original deadline before launch; the consistent-read stage performs
300 source commits plus 300 ordinary refreshes and can use `--timeout-secs 1800`.

These stages independently parse the frozen inline wire protocol; they do not
call product document codecs. Every external mutation retains before/request/
HTTP-status/response/after files in a new `document-evidence` subdirectory. Spark
retains its exact SQL, command locators, stdout/stderr and process exit. The
private recording REST proxy retains method/path/query only, forwards request
and response bodies unchanged, and distinguishes ordinary `snapshots=refs`
loads from the Full expiry load. Scenario evidence records inline property and
snapshot-record byte counts and historical interpretation diagnostics. A unit
or registry pass does not replace running these stages on the integrated
candidate.

### Catalog publication (explicit)

The `catalog-publication/*` scenarios require the local publication Java image
inputs, the normal fixture BOM, and 1FE+3BE. They are excluded from the
default suite. Select each exact name with a fresh `--artifact-root`:

- `catalog-publication/late-commit-observation` holds an ordinary ALTER after
  server-side requirements validation. SQL must report Unknown while metadata
  remains old and exactly one mutation was forwarded. Releasing the original
  request must yield a real service success and actual exit. A second phase
  holds an already committed request before handler reload, commits successor
  metadata externally, then requires the original SQL success to preserve its
  applied schema and the successor's property.
- `catalog-publication/stream-deadline` streams real responses for table commit,
  create table, namespace and view operations under an explicit 500 ms catalog
  evidence budget. SQL must return Unknown while the slow body still makes
  progress; bodyless drop responses must preserve Applied. Each body owner
  must exit. The outer query/scenario deadline must leave at least 15 seconds
  of margin; the normal production policy remains unchanged.
- `catalog-publication/expiry-concurrency` freezes expiry at the real JDBC
  boundary, adds a tag pointing to an exact candidate snapshot externally,
  observes the original CAS conflict, and requires reprepare to retain that
  ref, snapshot, and manifest-list object. Exact source rows remain readable.
  Manual expiration also checks all four data files from `$files` and six
  manifest lists from REST metadata against MinIO. The tag keeps rows 1 and 2,
  main keeps row 4, and the unreferenced file for row 3 disappears.
  A second 1FE+3BE cluster then shares the same REST proxy and warehouse for
  an untagged table. Its commit waits until the first FE finishes expiration
  and the scenario verifies the objects. After release, both clusters must
  read row 4 without a cleanup warning from either expiration. The scenario
  records the held request's actual REST status and whether it committed or
  encountered a conflict and reloaded the table in `expiry-peer-branch.json`.
  Separate FE logs and object inventories are kept with the scenario evidence.
- `catalog-publication/atomic-replacement` holds real REST commits while a
  second catalog reads or writes the same table. It checks self-read CTAS,
  historical snapshots, tags, and append retries across compatible and
  incompatible replacements.
- `catalog-publication/manifest-reprepare` freezes rewrite manifests, appends
  through a separate logical catalog, observes a real CAS conflict, then
  requires successful reprepare to preserve the append snapshot, its exact
  manifest-list object and the independently specified row set.

Each scenario owns a private catalog/warehouse/proxy and retains its original
SQL actor through actual join. Service NDJSON and before/after metadata are
written inside its normal scenario artifacts. Expected row/snapshot/ref facts
come from the scenario inputs and the competitor's real REST result, not the
maintenance candidate planner. Object checks sign independent HEAD requests
against the owned MinIO bucket. These cases do not claim coverage for every
expiry interleaving, all protection roots, or cross-generation coordination;
those have additional connector/application tests and separate acceptance rows.
A before-forward proxy hold cannot substitute for the late-request scene.


### JSON membership lifecycle

The explicit `json/membership-full-eos`, `json-membership-cancel`
and `json-membership-capacity` scenarios protect the null-aware mark join's real
build/probe lifecycle. Run them on the main dev artifact with 1FE+3BE when
changing SQL mark planning, signed JSON IN equality, join build/probe or the
JSON normalization or Variant rendering. Each invocation creates private REST Iceberg tables in its own
local warehouse; it needs no shared external fixture.

The first two scenarios nominate an actual mark Task with an actual remote output
destination from the frozen graph. An authenticated exact statement/Task action
holds its sole build publication after normal build-input sealing, and the bounded
existing observation channel records the mark probe's real scheduler Dependency
wait. Ending that action releases the original publication. Cancellation uses
public KILL and checks original-connection reentry. The capacity scenario builds many distinct small JSON keys, consumes
all JSON producer values in an independent control and checks a small mark build
under the same target query budget. The target preserves the original QueryRoot
tracker's typed Resource failure and actual Task execution site; the original
runtime ancestry identifies that unique limit owner. A read-only sample witnesses
actual live mark build key pages on the same BE. It imposes no budget-percentage
threshold and does not infer physical memory from conservative reservations.
The producer may be the first allocation caller refused by the shared query
budget. Samples from different events, slots, Tasks or BEs are not added to
manufacture a memory peak. No sleep or backend-count
formula supplies a stage-completion oracle; observation polling only waits for
original facts. The shared SQL actor owns kill, socket close, actual join and
statement-observation drain on success, public error, deadline and failure.

Expected row values follow the fixed integer-key three-valued oracle in
`json_membership.rs`; the SQL suite additionally distinguishes JSON `null` from
SQL NULL and checks supported/rejected clauses. These are functional lifecycle
assets, not performance evidence. Scenario evidence and independent teardown must
both be inspected; a successful SQL prefix cannot discharge unfinished cleanup.

### 集群查询内存

`execution-failure/cluster-memory-pressure` 和 `execution-failure/cluster-memory-limits` 为显式 1FE+3BE 场景。每次独占三个本地 REST 仓库，需要 Docker 和启动前的语句观察授权。前者要求只有 A 满池，Q1 在 A 上占用较多，Q2 的集群占用更大。后者要求单节点占用低于会话限额，跨节点合计超过限额，撤销覆盖后读完全部结果。

场景用独立 Control 读取核对实际放置和余额，再按同一 FE 版本重算集群合计及满池合计。材料目录的 `effective-memory.json` 记录节点池容量、上限和进程身份，`memory-*.json` 保存客户端结果、原查询详情、独立取样、仲裁轮及退出观察。单独运行时使用 `--cluster-size 3` 和相应的 `--only`。

#### 内存压力的受控运行

使用开发构建、独立产物目录和一次明确的 `--only` 选择。保持原来的成员注册与依赖。下表中的短名均位于 `execution-failure/`，另有 `memory-attribution/observation-families`。先用相同参数执行 `--check-run-inputs`。运行时使用 `--launch-profile fault-scenario --cluster-size 3`。不要用多次重试替代一次失败的证据。

| 成员 | 核对内容 |
|---|---|
| `pool-drain` | 同一等待区间内的真实排空，撤出持有者后原查询获准继续 |
| `pool-arbitration` | 两条原查询同时等待，按同一 FE 报告重算选择，保留另一条的最终结果 |
| `cluster-memory-pressure`、`cluster-memory-limits` | 跨节点排名、单机与集群上限和会话恢复 |
| `process-memory` | 真实进程保护、慢退出期间重选和自然竞争 |
| `resource-recovery-policy`、`heterogeneous-query-memory-limits-per-node` | JOIN 接管、失败归属、不同 Worker 上限与恢复 |

- `--memory-trial warm` 在同一集群先完成一次读取和资源收束。`--memory-trial pair` 在两个独立集群运行同一成员，保留 `left/`、`right/` 和父级 `memory-pair.json`。父级要求两侧原工作均在运行并再次确认，任一侧失败都保留双方结果。CTE 查询限额成员尚未提供这两个模式。
- `--memory-high second` 只用于单独的 `pool-arbitration`，交换两条语句的增长量。不能与预热或成对运行合用。
- `--measure-pool-reclaim` 只用于 `pool-arbitration`，核对同一 Worker 双等待期间的真实回收。`--measure-process-rise` 只用于 `process-memory`，核对首次提交后第三条原工作的实占净增、第二次取样及进程驻留量上升。两项均依赖真实分配器。启动前检查本机和容器余量。触页前按尚未分配的物理页和描述符重新核算。双集群须双方到达同一阶段，父进程按两份用量核算后才允许启动。检查不预留内存，其他进程仍可能消耗余量。
- `memory-inputs.json` 的 `budget_scope=declared_inputs` 只计声明的输入。排空报告的 `drain_budget.scope=observed_window` 限于同一次原等待。首个 Unit 在选中时的实际占用必须在竞争预算内，提交时还要核对原接收容量。单次结果不能证明所有分批方式或全机常驻开销，专项须另核静态上界。
- 在 `memory-*.json` 中分别检查 `failure`、原观察与 `physical_coverage`。只有 `covered` 且执行、结果、退出和清理均成功才能计为专项通过。`not-covered` 表示联合条件未出现，空值不能证明覆盖。日常仲裁通过不能推出物理联合条件成立。

设计与开销见 [ADR-0409](../../docs/adr/ADR-0409-control-memory-tests-at-original-work-boundaries.md)。

### AWS 存储身份

默认场景 `connector/aws-storage-identity` 使用预置的 Iceberg REST 镜像与回环 S3，核对 FE 和三台 BE 的本机授权及单台拒绝。
提供 `NOVA_AWS_EMULATOR_RESULT` 时，场景先按[镜像回执](../../docker/fixture-inputs/README.md#aws-emulator-独立输入)启动独占模拟器，独立签名探测 STS、Glue 和 S3，保存脱敏的能力记录并回收容器。任一探测失败都会使场景失败。未提供回执的结果只覆盖回环服务。

默认场景 `connector/glue-native-lifecycle` 通过 1 FE 和 3 BE 上的 Trino HTTP 核对 Glue 目录与 S3 身份、首次快照、混合目录保护、文件删除和失答后同名重建。使用进程独占的回环服务。`NOVA_AWS_EMULATOR_RESULT` 指定的镜像仅供独立 STS、Glue 与 S3 探测，不能据此推断 AWS 上的 IAM 权限或并发效果。

默认场景 `connector/glue-native-publication` 复用上述回环服务，沿 Trino HTTP 检查条件更新失答后的请求重放、ALTER 历史清理、版本冲突残留以及有行和零行 CTAS 的首次发布。可通过同一环境变量启用独立模拟器探测。

默认场景 `connector/glue-native-maintenance` 比对 Native Glue 写入、整理、优化、统计和维护故障中的表版本与物理文件。`connector/glue-native-handoff` 在同一服务安装两个原生目录，核对注册开关、跨库改名、终页重放、取消、失答、同名重建及补偿。它按请求方法和文件内容检查移交期间没有写删。两个场景都沿用上述 AWS Emulator 回执。

### 独立引擎交接验收

使用单独的库名、表根和元数据前缀，记录 Spark、Iceberg、Trino 484、NovaRocks 的实际版本以及各自的目录和表格式。每次只有一个写入者。让三端通过各自的目录客户端读取同一份元数据。开始前确认所有旧维护任务和物理清理已结束。独立引擎验收需要相应服务和显式测试输入，默认回环场景只证明 NovaRocks 一侧的行为。

| 轮次 | 写入与目录动作 | 其他引擎需要核对的事实 |
|---|---|---|
| Spark 建表 | 以 Parquet V2 建表，写入 `(1,'a'),(2,'b')` | NovaRocks 和 Trino 读取两行，记录表 UUID、字段 ID 和父快照 |
| NovaRocks 修改 | 追加 `(3,'c')`，将字符串列改名，更新第 2 行为 `'bb'`，删除第 1 行，执行 `optimize` | Trino 484 分别按初始和最新快照读取，核对列 ID、删除文件及清单引用。最新结果为 `(2,'bb'),(3,'c')` |
| Trino 续写 | 追加 `(4,'d')` | Spark 读取第 2、3、4 行，再从 Glue 核对父快照链 |
| NovaRocks 建表 | 在另一表根重复建表，按 Spark、Trino 顺序分别追加第 3、4 行 | 三端核对初始快照和最新四行，记录实际物理文件集合 |
| 转交另一目录 | 先暂停旧版本删除和维护删除，确认交接仍在等待。解除暂停并等两项退出，停止旧目录清理，再[改名、注销并显式登记](../../docs/guides/zh/user-guide/connectors/iceberg/lifecycle.md#交接-glue-基表) | 逐一核对旧名、目标名、最后确认的指针、表 UUID、历史和所有被引用文件。任一移除或创建失答时保持停写，独立查明两侧状态 |
| 新目录续写 | 确认所有权后由 NovaRocks 追加 `(5,'e')` | Spark 和 Trino 读取五行，并按原快照读回原始两行 |

每轮保存脱敏的目录请求、对象读写清单与查询结果。只有已归属的测试文件且不再被任一目录引用时才回收。真实 AWS 的 IAM、跨账号、配额和故障条件仍需单独验收。

### `connector/rest-sigv4`

默认的 1 FE 和 3 BE 场景使用进程内独立验签服务和隔离对象存储。它检查发现、分页、用户与表授权、限流重试、暂存与立即创建、失答重放、服务端 purge 与注销。`signed-requests.json` 仅保存请求观察。AWS Emulator 的 REST 发现结果单独记录，不能代替真实 AWS 验收。

### `connector/rest-sigv4-vended`

默认场景以 1 FE 和 3 BE 运行。独立验签服务区分 FE 和 BE，隔离的对象服务检查文件身份。场景从 USER 目录聚合数据写入通过 Glue 集成的表桶，对照普通目录的暂存创建、授权拒绝、统计和删除。核对 `vended-requests.json` 的签名观察和 `vended-effects.json` 的提交与对象操作。该场景不访问真实 AWS。

## Paimon 读取专项

在同一候选上用 `--list-declarations` 核对 18 个显式场景。按场景设置环境变量，用 `--only <name> --cluster-size 3` 加上对应的启动配置先执行 `--check-run-inputs`。预检通过后去掉预检参数再执行。保留声明、READY 哈希、快照、查询标识、各节点的输入与清理记录。预检和注册表测试不能证明读取结果。

- 11 个名称含 paimon 的 connector 场景使用 [独立发布](../../docker/paimon-read/README.md)。按声明区分共享只读、私有阶段变更、HMS 和跨目录输入。系统表场景验证明确拒绝。压实前后须对照各自的快照和独立答案。
- [五个目录规划场景](../benchmarks/uea4a4/README.md) 使用 `--launch-profile performance` 和两份 `NOVAROCKS_UEA4A4_*` 清单。普通 schema 发布不能替代多文件规划输入。
- `scan/producer-readiness` 与 `query-cancel/held-scan-producer` 使用 `--launch-profile fault-scenario`、Iceberg REST 和 `NOVAROCKS_PAIMON_FIXTURE_MANIFEST` 对应的 schema 发布。以实际任务接收记录确认 append_snappy 的单一分片，核对被阻塞时的进展、取消终态及资源归还。

默认 CI 只核对选择、离线合同与相关回归。外部数据读取、故障注入、配额与缓存命中、吞吐和容量须单独验证。每次升级后核对 Server 的锁定依赖和特性，复跑宿主 HTTP、存储与线上协议回归，再使用同版输入复验以上三组场景。
