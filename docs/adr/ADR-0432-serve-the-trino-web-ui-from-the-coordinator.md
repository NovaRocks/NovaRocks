---
id: ADR-0432
title: "Serve the Trino web UI from the coordinator"
domain: [runtime-role, configuration]
status: active
supersedes: []
superseded-by: null
related: [ADR-0282, ADR-0334, ADR-0357, ADR-0362, ADR-0406]
date: 2026-12-28
provenance:
  - "discussion: 2026-12-28, hosting the Trino web UI and authenticating browsers"
  - "Trino 484, e2d50bb733e193607c44be84ad80ce2430ba1d01, io.trino.server.ui"
code-anchors:
  - "novarocks/server/web-ui/src/routes.rs (ui_routes)"
  - "novarocks/server/web-ui/src/assets.rs (AssetTable)"
  - "novarocks/server/web-ui/src/login.rs (WebUi::verify)"
  - "novarocks/server/web-ui/src/access.rs (QueryAccess)"
  - "novarocks/server/http-security/src/jwt/ui_session.rs (UiSessionKey)"
  - "novarocks/http-access/src/security.rs (WebUiViewers)"
  - "novarocks/server/process/src/deployment_config/web_ui.rs (prepare)"
  - "novarocks/server/coordinator/src/server.rs (start_management_with_web_ui_business)"
---

## 问题

浏览器界面由谁提供，浏览器登录与 SQL 客户端认证能共用什么，已登录的人查看或终止查询时以谁的权限判断？

## 背景与执行事实

Trino 484 的界面是一组静态文件，页面用同源地址读取 `/ui/auth` 与 `/ui/api`。它的界面登录方式和 SQL 认证方式分别配置，登录后浏览器只带会话 Cookie。

FE 的 HTTP 与 HTTPS 是两个监听线程，共用一份认证服务，见 [ADR-0357](ADR-0357-own-directory-logins-and-verification-keys-per-role.md)。监听先于 SQL 服务可用，停机时 SQL 路由先撤下。查询授权由系统策略按请求决定，见 [ADR-0362](ADR-0362-authorize-original-operations-with-role-local-policies.md)。

例如 alice 经 HTTPS 用密码登录，用户映射把登录名改成 `alice_prod`。会话要记住的是 `alice_prod`。之后她请求查询列表，服务要用这一刻的组和策略判断，而不是登录时的结果。

## 考虑过的选项

- **独立的界面进程或网关（设计否决）**。静态文件可以单独发布，但浏览器要跨源访问 FE，还需要另一套登录、转发信任和部署单元。Trino 由 coordinator 同源提供。
- **把页面编进二进制（成本否决）**。部署只有一个文件，但每次构建都要前端产物，更换页面要重新编译。
- **每次请求从磁盘读文件（设计否决）**。实现简单，但升级中的目录可能让同一页面混用两版文件，还要在请求路径上处理路径穿越。
- **登录后把密码或 SQL 令牌存进 Cookie（设计否决）**。界面可以直接复用 SQL 认证，但浏览器会长期持有可执行 SQL 的凭据。
- **会话保存登录时的组和权限（设计否决）**。可以省去每次查询，但撤权要等会话过期才生效。
- **安装目录预载，独立会话，逐请求授权（采用）**。与 Trino 484 的职责划分一致。

## 裁决

1. **FE 同源托管，启动时整体载入**。`AssetTable` 在监听前读完安装目录的 `web-ui/`，之后请求只查内存表。两个监听共用一个 `PreparedWebUi`。Worker 没有这些路由。
2. **界面有自己的登录方式**。界面类型与 SQL 认证方式分别选择。密码表单复用角色已有的密码文件、目录登录、映射与计算池，只有表单需要时才准备它们。界面表单不会让 SQL 多接受一种凭据，会话 Cookie 也不能提交 SQL。
3. **表单会话只记映射后的用户名**。登录时映射一次，写入签名的会话。会话用独立的受众声明，与 SQL 使用的外部 JWT 互不通用。有效来源是 HTTPS 时 Cookie 带 Secure。配置共享密钥后，持有同一密钥的 FE 可互认会话。未配置时每次启动生成随机密钥，重启即需重新登录。
4. **身份与查询授权分开**。`WebUi` 级别只证明查看者是谁。读取或改变查询的处理器用 `QueryAccess` 取得当前组，并检查原主体能否代表映射用户（`SetUser`）。表单与固定用户保留同名检查。单个查询能否查看或终止仍由查询服务按原策略决定。拒绝返回 403，组或策略来源不可用返回 503。
5. **界面路由独立于 SQL 路由的挂卸**。业务处理器持有后装的读取器，服务未就绪时返回 503。撤下 SQL 不影响页面。未注册的界面路径由界面自己返回 404，不进入 SQL 兜底。
6. **目录故障不改变 SQL 的裁决**。SQL 请求仍按 ADR-0357 返回带挑战的 401。登录表单返回 403，与 Trino 页面能识别的失败一致，原因写入日志。

7. **JWT 逐请求认证**。有效 HTTPS 上的入口、登录信息、退出与业务请求共用角色验证器。浏览器身份与 SQL 的用户头隔离。界面可以单独选择 JWT。认证通过也不在 HTTPS 签发表单 Cookie。有效 HTTP 保留原自报策略。详见[配置与迁移](../guides/zh/user-guide/security/web-ui-jwt.md)。
8. **OAuth2 共享角色服务**。签名状态区分网页和客户端。仅网页启用时只安装回调和网页入口。双开时先交付客户端，再签发独立的网页会话和可选 ID Cookie，后者失败不撤销轮询结果。按请求取得原主体与映射用户，续期成功先返回 307，重发后才进入业务。网页负责分片和清理，认证服务负责校验、刷新和生成退出地址。见[网页 OAuth2](../guides/zh/user-guide/security/web-ui-oauth2.md)。

## 接受的妥协（诚实记录）

全部文件常驻内存，更换页面要重启 FE。会话在到期前无法单独撤销，删除账户后旧会话仍能证明用户名，查询权限依靠当前策略收回。随机密钥下多个 FE 不能互认会话。允许自报用户名的 HTTP 上，密码表单只收用户名，与 Trino 484 相同，部署者需要自行保证该网络可信。用户在表单上无法区分密码错误与目录故障。

界面配置键目前仍被拒绝。安装目录里放置文件也不会打开入口，产品启用由后续变更完成。

## 何时重新评估

若需要立即撤销单个会话，评估服务端会话表与其跨 FE 共享方式。若常驻静态文件带来可测的内存压力，评估按需映射文件。若部署形态要求单文件发布，重新比较编入二进制的成本。
