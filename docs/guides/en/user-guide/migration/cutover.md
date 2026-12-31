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

# Route OAuth2 through a cutover

[Migration](README.md) · [中文](../../../zh/user-guide/migration/cutover.md)

## A6 Test both cutover points

Check [A1 through A3](governance.md) directly before adding a trusted proxy and [Trino Gateway 23](../administration/disposable-frontend.md). Give blue and green independent keys and distinct `proxyTo` hosts or ports. Permit the monitor to execute queries, view other users' queries and read the required `system.runtime.queries` columns. Use JDBC monitoring with `monitor.checkInactiveBackends=true`.

Restrict direct access. Strip inbound forwarding headers and reconstruct the public HTTPS origin at the edge. Use `http-server.process-forwarded=ACCEPT` on the coordinator. Preserve challenge order, cookies, methods, bodies and redirects. Apply this fragment to the gateway. Exchange routing defaults to off. Check the PostgreSQL V5 migration and actual `oauth2_routing` records for both browser login and poll-only renewal. Ensure the 20-minute default retention covers the coordinator challenge timeout (15 minutes by default). The driver waits two minutes by default.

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

1. **Before the first SQL retry.** Keep both backends active. Send initiation, callback, polling and cleanup to blue. After the driver receives a result, move ordinary submissions to green. A private session may require a new login. Check both registrations and [actual writes](lake.md). An authorized write must take effect only once.
2. **After a query ID is issued.** First observe a known active query from another user in monitoring. Route new connections to green. Preserve original links for paging, heartbeat and cancellation on blue. Confirm drain with a fresh authorized sample before checking process exits. Stop decommissioning on lost contact or missing privileges. Missing observations cannot establish zero activity.
3. **Rollback.** Restore blue for new requests first. Keep accepted work on green and drain it in the same order. Keep backends active through pending logins. Sign in again on lost routing associations. Reconcile uncertain writes before retrying.

## A7 Share one public host between UI and driver

[UI login](governance.md) has no client polling association. Keep the UI, driver and target query on one stable coordinator. Have the edge redirect `/` to `/ui/` with 303. Register all of these public URLs at the provider.

| Use | Public URL |
|---|---|
| UI callback | `https://sql.example.com/oauth2/callback` |
| Prefixed client callback | `https://sql.example.com/lake/oauth2/callback` |
| Post-logout return | `https://sql.example.com/ui/logout/logout.html` |

The driver starts at `/v1/statement`. Send `X-Forwarded-Prefix: /lake` only for client traffic. Strip the prefix once on subsequent prefixed handshake requests before Gateway. Check nonce delivery and deletion paths. Trino 484 uses the root callback path. NovaRocks uses the public callback path for that login. Change the deployment if it cannot distinguish the two routes. Keep UI cookie scope unchanged.

Expect UI callback success to redirect to `/ui/` with 303 and a client login to show a 200 result page. Trigger UI renewal when cancelling an authorized test query. After 307 replay PUT with the original URL, query string and body. The query should still run before replay and terminate once after success. Test menu logout and revisit. For login loops or misrouting, restore the prior edge rules and backend and recheck both paths.
