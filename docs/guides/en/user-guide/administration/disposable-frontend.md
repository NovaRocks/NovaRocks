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

# Route OAuth2 logins through a blue-green cutover

[Guides](../../../README.md) · [Deployment and drain procedure in Chinese](../../../zh/user-guide/administration/disposable-frontend.md)

A login and a query have different owners. The coordinator that issued a challenge holds the login result. After the driver receives a credential, its next submission can reach a different coordinator. Once a coordinator accepts the statement, keep that cluster reachable until its queries finish or are cancelled.

## Prepare the public endpoint

Use distinct HTTPS authorities for the two `proxyTo` values. Changing only the path does not distinguish the two destinations. Restrict direct FE and gateway access to trusted peers. At the TLS edge, remove inbound `Forwarded` and `X-Forwarded-*` headers, then set the actual public scheme, host, port and client address. Keep all `WWW-Authenticate` fields in order, redirects, cookies and callback parameters. Disable request logging of dynamic paths and query strings throughout the chain.

Register `https://sql.example.com/lake/oauth2/callback` at the provider. Forward the initial `/v1/statement` request with `X-Forwarded-Prefix: /lake`. Strip `/lake` before Gateway handles subsequent requests and supply the prefix exactly once. Gateway 23 matches paths starting at `/oauth2/token/` or `/oauth2/callback`. Verify the public challenge, poll continuation, redirect URI and nonce cookie path. When using stock Trino 484, check the root callback cookie separately and adjust only the client login path at the edge as necessary. Keep `x_token_endpoint` pointed at the provider. With no prefix, register `https://sql.example.com/oauth2/callback` and omit the prefix header.

Set `http-server.process-forwarded=ACCEPT` on the trusted FE listeners. On [Trino Gateway 23](https://github.com/trinodb/trino-gateway/blob/23/docs/installation.md#configure-oauth2-token-exchange-routing), enable exchange routing explicitly.

```yaml
serverConfig:
  http-server.process-forwarded: true
  http-server.log.enabled: false
routing:
  forwardedHeadersEnabled: true
  oauth2RoutingEnabled: true
dataStore:
  oauth2RoutingRetention: 20m
```

Exchange routing defaults to off. Verify the V5 migration and observe a real `oauth2_routing` write for both a browser login and a poll-only renewal. Check `OAuth2RoutingStats.PinWriteRateLimited`. A missing table or a skipped write can leave the request on ordinary routing. The default 20-minute retention should exceed the FE challenge timeout (15 minutes by default). The client's default two-minute wait and token expiry are independent.

## Move new submissions

1. Verify both deployments with a real read. Use JDBC monitoring with `monitor.checkInactiveBackends=true`. Grant the monitor `execute` and `view` plus read access to the needed `system.runtime.queries` columns. Confirm a known active query from another user contributes to the count.
2. Keep the original backend active through login, polling and cleanup. If it is deactivated or removed, the first request matching its pin drops the record. Initiation and callback return 401. Polling returns HTTP 200 with an `error`. Start a new login. An active but unreachable backend can still receive pinned traffic and cause 502 responses.
3. Activate green before deactivating blue. Test an authenticated JDBC validation HEAD separately from the first POST. An external token may work on green. A session issued with a private FE key can require another login. A preset token cannot complete an interactive challenge.
4. Check admission on each FE and the actual table contents before retrying any write whose outcome is uncertain. Keep original page, heartbeat and cancellation links routed by query ID. Management operations require current authorization.
5. Stop blue only after original queries settle and a fresh, authorized sample confirms drain. Verify role exits independently. To roll back, restore blue for new submissions and drain green in the same order. Disabling exchange routing also stops its cleanup task. Account for retained records before re-enabling it.

Browser UI login has no SQL challenge pin. Keep `/ui/` and the UI callback at the public root on one stable backend when using independent keys. Either backend may reject a callback or request a new login if UI requests move between them.
