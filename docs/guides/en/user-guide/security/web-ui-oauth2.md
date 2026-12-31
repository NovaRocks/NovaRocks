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

# Sign in to the Web UI with OAuth2

Install the Trino 484 UI on the coordinator and enable HTTPS. Keep the SQL authentication settings. For an issuer with OIDC discovery, add these entries to `config.properties`. If SQL already uses OAuth2, reuse the same provider and client settings. Define each key once.

```properties
web-ui.enabled=true
web-ui.authentication.type=OAUTH2
http-server.authentication.oauth2.issuer=https://id.example.com
http-server.authentication.oauth2.client-id=analytics
http-server.authentication.oauth2.client-secret=${ENV:SQL_OAUTH_CLIENT_SECRET}
```

SQL can keep PASSWORD for UI-only OAuth2. For both, include OAUTH2 in `http-server.authentication.type`. Omitting the UI type selects FORM if PASSWORD occurs anywhere, otherwise the first method. Remove `web-ui.user`, `web-ui.session-timeout` and `web-ui.shared-secret`. No session property is required. Plain HTTP cannot start UI OAuth2.

## Register the public URLs

Allow authorization code flow with Client Secret Basic. Register `https://sql.example.com/oauth2/callback` and the post-logout URI `https://sql.example.com/ui/logout/logout.html`. Keep the UI under `/ui/`. For SQL handshakes under `/lake`, also register `https://sql.example.com/lake/oauth2/callback`. Apply that prefix only to the client handshake. Strip untrusted forwarding headers, preserve the public HTTPS origin and route callbacks, polls, the UI and its queries to the same coordinator. Conflicting schemes return 400.

Query lists, details and cancellation use the original principal, mapped user, current groups and permissions. SQL user headers cannot change the viewer. UI cookies cannot submit SQL.

## Shared browsers and renewal

When both use OAuth2, CLI or JDBC login also signs the browser into the UI. Use separate browser profiles and sign out. Client delivery may succeed before UI issuance fails. **Even after a 400 callback, check the driver result, query registration and writes before retrying.**

`http-server.authentication.oauth2.refresh-tokens` defaults to false. With renewal enabled, both sessions can start with the same refresh token. If single-use, the first renewal wins. Background page polling counts. If the driver renews first, a UI API may return 401. Open the home page to sign in again. If the UI renews first, the driver poll can return an error requiring fresh login. A reusable token allows separate renewal.

After a UI renewal the browser follows a 307 to the same URL. Preserve the PUT method, query string, body and every Set-Cookie header, including chunks. Only the replay performs cancellation. Exclude cookies, tokens, authorization URLs and callback parameters from logs.

The menu uses `/ui/logout`. `/ui/auth/logout` also clears the form session. Both require authentication, clear UI cookies and return a 303 to the discovered logout endpoint or static `end-session-url` with an ID token hint when available. Without an endpoint the browser goes directly to the local logout page. SQL continues. If provider logout fails or the provider session remains active, reopening the UI may sign you in automatically.
