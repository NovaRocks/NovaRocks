---
id: ADR-0282
title: "Trino Properties are prepared by role before deployment"
domain: [configuration]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - {id: ADR-0333, link: "ADR-0333-authenticate-http-requests-and-freeze-statement-identities.md", scope: "Listener separation and local client properties"}
partially-supersedes:
  - id: ADR-0107
    scope: "Environment-reference grammar for the Trino Properties platform"
date: 2026-11-28
provenance:
  - "discussion: 2026-11-28 Trino 484 deployment configuration"
  - "discussion: 2026-12-02 CFG-3d accepted role directories and HTTP listeners"
  - "discussion: 2026-12-07 CFG-3h accepted launcher, data directory and background logging"
code-anchors:
  - "novarocks-server/library/src/launch.rs (resolve_server_launch)"
  - "novarocks-server/library/src/deployment_config/role_directory.rs (RoleDirectory)"
  - "novarocks-server/library/src/app_config/role_settings.rs (apply_runtime_and_state)"
  - "novarocks/http-access/src/lib.rs (HttpAccess)"
  - "novarocks-server/library/src/deployment_config/declarations.rs (DeclarationRegistry::compose)"
  - "novarocks-server/library/src/deployment_config/plugins.rs (inspect)"
  - "novarocks/config/declaration/src/lib.rs (ProtectionRequest, ProtectionOffer, judge)"
  - "novarocks/connector/iceberg/src/catalog_config.rs (prepare_rest_deployment_configuration)"
---

## 问题

NovaRocks 怎样解释 Trino 部署目录里的属性与插件设置，使角色部署结果保留配置明确提出的安全、数据语义和资源保护要求？

## 背景与执行事实

Trino 484 launcher 321 读取节点属性后把值传给 JVM，配置、catalog 和日志文件采用 Java Properties。
前者保留普通 UTF-8 字节和尾空白，后者把输入字节按 ISO-8859-1 解码，并按 Airlift 规则修剪值。
两个入口都以最后一条解码后同键记录为准。Server 固定本次文件发布，从胜出的 `coordinator` 值选择角色，沿同一次观察完成准备和预览。

Trino 根据角色、配置选择器和插件 classloader 注册配置类。还有若干键由 launcher、静态 catalog loader 和插件
loader 直接消费。配置平台使用版本固定的键和文件清单，按原 Bootstrap 的实际注册集合和直接消费点核对覆盖。
开放域沿各自的语法解释，例如日志键作为 logger 名。

## 考虑过的选项

1. **按字段注解收集全量键名。设计否决。** 生成简单，实际角色激活、直接消费与类前缀会被抹去，无法判断特定部署会使用的键。
2. **在现有 TOML 解析前翻译 Properties。设计否决。** 两种读取器、胜出行、按角色求值和插件激活均要求独立的
   源合同。翻译进旧结构会在核对之前丢掉这些事实。
3. **按角色准备独立配置。采纳。** Server 识别输入来源、上游上下文与公开诊断。能力 owner 校验并投影类型值，
   资源 owner 判断能兑现的保护。

## 裁决

- **先定文件用途与绑定。** 节点属性走 launcher 语法。配置、catalog、日志及 `novarocks.properties` 走 Java 语法，
  sidecar 自有声明域。记录生效键和物理行。只有当前 profile 的封闭域覆盖已核实，陌生键才能报未知；
  覆盖无法确认时拒绝依赖该判定的快照。
- **按加载条件解释文件。** Server 按原 loader 的角色、模块选择、路径优先级区分生效、被替换和未启用。
  Server 先固定实际发布目录，再观察选中的文件。文件观察区分缺失、读取失败和未观察。生效的安全、结果或
  资源要求由有能力的 owner 兑现，否则配置准备失败。
- **由能力 owner 定义生效值。** 别名冲突在解析其值前发现。独立旧 setter 需要准确的转换声明。
  性能与观测类可按已审定影响报告接受但未生效。资源 owner 比较保护的计量、范围、模式及方向。
  显式保护须能兑现，省略时的保护缺口带 owner、依据与恢复条件。百分比由逐键声明的基数换算，
  保护的参考缺省与实际额度各自记录。
- **仅在实际消费时展开一次。** Properties 可在值内引用环境。配置层保留私有引用和文本，
  查询当前角色的环境一次并把替换结果作为字面文本。派生的领域对象保留敏感性。
  诊断与报告只消费公开投影；经支持的 owner 校验全部成功后才产出角色快照。
- **同一目录决定角色。** `launcher run` 使用 `--etc-dir` 或安装根下的 `etc`。胜出的
  `coordinator` 解析为布尔值，缺省为 true。节点层覆盖公共文件中的同名键。发布目录、参考值、文件及行号和
  一次环境观察交给同一组角色作者。测试用 `all-in-one` 独立准备 `--coordinator-etc-dir` 与
  `--worker-etc-dir`，核对两个目录与槽位相符，实际日志、内存及运行池参数可在进程内共用。
- **实例与应用共享数据根。** 按 `--data-dir`、节点文件中非空的字面 `node.data-dir`、安装根选择。
  显式 CLI 路径和相对节点数据根以调用目录为基准。PID、普通应用相对路径、SQLite 默认和相对路径及
  后台缺省日志使用同一数据根。支持 `etc/…` 的原配置加载器仍定位到已选定的发布目录。
  `--pid-file` 可以直接定位原运行实例。原版 Trino 的 JVM 文件仍由其 launcher 消费。
- **按前后台动作应用日志设置。** 前台 `run` 沿用目录中的合法 `log.path`、`log.enable-console`。
  后台 `start` 或 `restart` 先按原规则校验文件，再把标准流交给 `--launcher-log-file` 或
  `<数据根>/var/log/launcher.log`。应用日志关闭 console，使用 `--server-log-file` 或
  `<数据根>/var/log/server.log`，继续遵循原滚动和脱敏约定。有效设置的来源区分文件、
  命令行和后台缺省。前台预览只输出报告，准备拒绝时也保持无启动副作用。
- **公开投影逐字段授权。** 仅闭合集合中的公开值可通过 sidecar 的 `novarocks.public-source.<字段>` 获得整值引用权限。
  授权比较 namespace 与区分大小写的变量名，同一个环境值用作私有配置时仍按私有来源处理。配置优先级在查值前决定。
- **资源声明保留作用域。** FE SQLite 的数据路径、物理事务限制及应用重试预算分别交给原 owner。
  进程余量缺省为上界的四分之一，治理容量缺省扣除余量，BE 每 Work 多占用上限由治理容量的四分之一得出。
  显式查询级内存要求须等待等价的 QueryId 保护。日志写入实际选中的控制台或 rolling file，按字节轮转。
- **先分类再挂路由。** 角色主 HTTP 的访问声明随 socket 固定。FE 回环入口拥有 SQL 提交和分页，
  主入口只允许公共探针和许可的管理读取。HEAD 沿资源的访问级别。主入口的通告引用与实际端口
  共同组成 FE 的节点 HTTP 地址，SQL READY 记录回环实际端口。两个角色在主入口公开同一七字段
  `/v1/info`，FE 本机入口读取同一角色事实。首次停止决定冻结主入口写出的绝对期限，角色排空期间
  仍可新建主连接读取探针和授权管理路由。最终关闭停收连接并由原监督等待连接、已开始的采集和监听实际退出。
  此规则更新 ADR-0112 的管理监听与 ADR-0203 的本机路由适用范围。

## 接受的妥协（诚实记录）

固定上游版本和实际 profile 对账需要维护实证。覆盖未知的替代部署需要增加参考 profile 或明确拒绝。
当前交付 env provider、角色本地准备和少量已有领域值的实际转换。未接入的能力以显式拒绝或
缺省保护缺口呈现。受控的引用替换保护公开出口，内存中的明文仍由实际消费方保管。

## 何时重新评估

- 升级 Trino 时重新核对实际注册组、直读键、文件 loader 和双读取器字节语义。
- 有新认证、存储或资源 owner 能兑现对应要求时，在所属声明中补全适用 profile 与保护证据。
- 主 HTTPS、代理授权或跨 Work 的查询级保护落地时，复核对应配置的组合、来源和作用域。
