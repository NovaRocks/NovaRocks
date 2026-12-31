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

# 网页使用 OAuth2 登录

在 FE [安装 Trino 484 网页](../administration/web-ui.md)，配置 HTTPS，并保留原来的 SQL 认证设置。以支持 OIDC 发现的提供方为例，在 `config.properties` 中加入以下配置。已配置 SQL OAuth2 时复用同一套提供方和客户端参数，每个键只写一次。

```properties
web-ui.enabled=true
web-ui.authentication.type=OAUTH2
http-server.authentication.oauth2.issuer=https://id.example.com
http-server.authentication.oauth2.client-id=analytics
http-server.authentication.oauth2.client-secret=${ENV:SQL_OAUTH_CLIENT_SECRET}
```

只让网页走企业登录时，SQL 可以继续用 PASSWORD。两个入口都用 OAuth2 时，把 OAUTH2 加入 `http-server.authentication.type`。省略网页类型时，列表有 PASSWORD 就选 FORM，否则取首项。移除表单专用的 `web-ui.session-timeout` 和 `web-ui.shared-secret` 以及固定用户 `web-ui.user`。无需设置会话属性。明文入口不提供 OAuth2 登录。

## 登记地址与授权

在提供方允许授权码和 Client Secret Basic，登记 `https://sql.example.com/oauth2/callback` 和退出返回地址 `https://sql.example.com/ui/logout/logout.html`。网页使用根路径 `/ui/`。若 SQL 客户端经 `/lake` 登录，另登记 `https://sql.example.com/lake/oauth2/callback`，只对客户端握手使用该前缀。可信代理需清理外部转发头，保留公开 HTTPS 地址、请求方法和正文。让握手、轮询、界面和对应查询回到原 FE。协议冲突会返回 400。

按[主体字段与映射](README.md)检查登录名。查询列表、详情和终止按原主体、映射用户、最新组和权限检查。SQL 用户头不能改变查看者。网页 Cookie 不能提交 SQL。

## 登录、续期与退出

双开时 CLI 或 JDBC 的浏览器授权成功也会登录网页。在共用浏览器上用独立配置文件，离开前退出。客户端结果可能已交付，随后网页签发才失败。**即使回调返回 400，也要先核对驱动结果、查询登记和写入效果，再决定是否重试。**

`http-server.authentication.oauth2.refresh-tokens` 默认关闭。开启后，若两端拿到同一个一次性刷新令牌，先续期的一端会使另一端的旧令牌失效。首页轮询也能触发刷新。客户端先续期时，网页 API 可能返回 401，重新打开首页登录。网页先续期时，客户端轮询可能返回错误，需重新认证。提供方允许重复使用时两端可分别续期。

浏览器续期成功后按 307 向原地址重发，保留 PUT、查询串与正文。只有重发才执行终止。代理须完整传递每条 Set-Cookie，包括长会话的分片。切勿记录令牌、Cookie、授权地址或回调参数。

菜单访问 `/ui/logout`，`/ui/auth/logout` 还清理表单会话。两者需要有效会话，清除网页 Cookie 后通过 303 前往发现的退出端点或静态模式的 `end-session-url`，有完整 ID token 时携带提示。未配置端点时直接显示本地退出页。退出不会取消 SQL。提供方仍有会话或拒绝退出时，再次打开页面可能自动登录。
