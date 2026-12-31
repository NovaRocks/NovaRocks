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

# Client credentials for Iceberg REST

Use HTTPS. The extra credentials belong to a statement independently of
the SQL login. A change of SQL user does not replace connection properties.

| Client | Example using placeholders | Changing accounts |
|---|---|---|
| CLI | Set `extra-credential=token=<catalog-token>` in a private CLI configuration file. The corresponding option is `--extra-credential`. | Restart the CLI with the new settings. |
| JDBC | Set `extraCredentials` to `credential:<client-id>:<secret>` in connection properties. Separate entries with semicolons. | Open a new connection. SET and RESET SESSION AUTHORIZATION retain the properties. |
| HTTP | Add `X-Trino-Extra-Credential: token=<encoded-catalog-token>` to the initial POST. Form-encode only the value. | Replace or omit the header on the next statement. Omit it when fetching pages. |

Keep actual values out of command lines, URLs and logs. A catalog denial
requires checking that catalog's authorization. Multiple catalogs can
consume the same key in one statement. Use separate connections and
queries for different recipients. See [precedence and worker restrictions](connectors/iceberg/catalog.md#supplying-extra-credentials-to-rest-catalogs).
