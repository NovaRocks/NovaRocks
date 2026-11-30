---
id: ADR-0282
title: "Trino Properties are prepared by role before deployment"
domain: [configuration]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0107
    scope: "Environment-reference grammar for the Trino Properties platform"
date: 2026-11-28
provenance:
  - "discussion: 2026-11-28 Trino 484 deployment configuration"
code-anchors:
  - "novarocks-server/library/src/deployment_config/prepare.rs (DeclarationRegistry::prepare_with_env)"
  - "novarocks-server/library/src/deployment_config/plugins.rs (inspect)"
  - "novarocks-server/library/src/deployment_config/resource.rs (ResourceProtectionOwner)"
  - "novarocks/connector/iceberg/src/catalog_config.rs (prepare_rest_deployment_configuration)"
---

## 问题

NovaRocks 怎样解释 Trino 部署目录里的属性与插件设置，使角色部署结果保留配置明确提出的安全、数据语义和资源保护要求？

## 背景与执行事实

Trino 484 launcher 321 读取节点属性后把值传给 JVM，配置、catalog 和日志文件采用 Java Properties。
前者保留普通 UTF-8 字节和尾空白，后者把输入字节按 ISO-8859-1 解码，并按 Airlift 规则修剪值。
两个入口都以最后一条解码后同键记录为准。Server 的准备入口让调用者提供文件用途、准确角色和已观察到的文件事实。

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
  调用者提供路径及观察结果。选中的路径保持缺失、读取失败和未观察三种原始结果。生效的安全、结果或
  资源要求由有能力的 owner 兑现，否则配置准备失败。
- **由能力 owner 定义生效值。** 别名冲突在解析其值前发现。独立旧 setter 需要准确的转换声明。
  性能与观测类可按已审定影响报告接受但未生效。资源 owner 比较保护的计量、范围、模式及方向。
  显式保护须能兑现，省略时的保护缺口带 owner、依据与恢复条件。百分比由逐键声明的基数换算，
  保护的参考缺省与实际额度各自记录。
- **仅在实际消费时展开一次。** Properties 可在值内引用环境。配置层保留私有引用和文本，
  查询当前角色的环境一次并把替换结果作为字面文本。派生的领域对象保留敏感性。
  诊断与报告只消费公开投影；经支持的 owner 校验全部成功后才产出角色快照。
- **TOML 与 Properties 各有入口。** 生产 TOML 启动及其整值 secret 解析沿用 ADR-0107。
  目录发现、跨文件覆盖及角色启动接线是后续工作。

## 接受的妥协（诚实记录）

固定上游版本和实际 profile 对账需要维护实证。覆盖未知的替代部署需要增加参考 profile 或明确拒绝。
当前交付 env provider、角色本地准备和少量已有领域值的实际转换。未接入的能力以显式拒绝或
缺省保护缺口呈现。受控的引用替换保护公开出口，内存中的明文仍由实际消费方保管。

## 何时重新评估

- 升级 Trino 时重新核对实际注册组、直读键、文件 loader 和双读取器字节语义。
- 有新认证、存储或资源 owner 能兑现对应要求时，在所属声明中补全适用 profile 与保护证据。
- 当生产角色接入部署目录时，重新核对文件发现、跨文件来源和 TOML 退役边界。
