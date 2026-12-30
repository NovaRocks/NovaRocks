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

# Use JWT for the Web UI

Install the unmodified Trino 484 web assets under `web-ui/` in the coordinator installation and configure HTTPS. Add the following to the coordinator's `config.properties` alongside your SQL settings. Replace the issuer, keys URL, audience and email domain.

```properties
web-ui.authentication.type=JWT
http-server.authentication.jwt.key-file=https://id.example.com/keys
http-server.authentication.jwt.required-issuer=https://id.example.com
http-server.authentication.jwt.required-audience=analytics
http-server.authentication.jwt.principal-field=email
http-server.authentication.jwt.user-mapping.pattern=^([^@]+)@example[.]com$
http-server.authentication.allow-insecure-over-http=false
```

SQL can still accept PASSWORD alone. When both use JWT they share verification keys, refresh and mapping. If the UI type is omitted, PASSWORD anywhere in the SQL list selects FORM. Otherwise the first method determines the default.

## Check the viewer

Have a trusted proxy supply the current user's Bearer credential on every HTTPS page, auth and API request. Replace incoming identity headers and restrict direct access. When terminating TLS at the proxy, configure trusted forwarding so the coordinator sees HTTPS. Plain HTTP ignores JWT. The example disables plaintext username login.

For `alice@example.com`, `GET /ui/auth/info` reports `alice`. Query access checks the original principal acting as Alice and reads her current groups. SQL user and original-user headers cannot change the viewer. When switching accounts, the next request uses the new identity. Reload to update the name in the menu.

## Sign out and migrate

The menu calls `GET /ui/auth/logout` and gets 204 with a valid JWT. End the proxy session too. If the proxy keeps sending the credential, access continues. Missing or rejected tokens get 401 with a JWT challenge. Unavailable verification gets 503. A failed key refresh retains previously loaded keys.

Compared with Trino 484, the HTTPS page reports the current mapped name directly. With a valid token, `POST /ui/auth/login` returns 403 and creates no form session. When plaintext login is disabled, unauthenticated HTTP visitors are redirected to the disabled page. Update proxies that rely on form cookies or SQL user headers to select the viewer.
