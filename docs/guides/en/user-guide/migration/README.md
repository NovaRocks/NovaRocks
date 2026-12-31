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

# Migrate OAuth2 from Trino 484

[Guides](../../../README.md) · [中文](../../../zh/user-guide/migration/README.md)

| Responsibility | Isolated rehearsal | Evidence needed to proceed |
|---|---|---|
| SQL users and connection pools | [Login and renewal](clients.md) → [switch users on one connection](governance.md) | A denied switch preserves the prior user. RESET restores the rows, types and groups |
| Scheduled jobs | [Service account](clients.md) → [catalog and file access](lake.md) | Equivalent grants remain available past expiry. An independent read confirms the write |
| Platform and Web UI administrators | [Coordinator settings and viewer identity](governance.md) → [gateway cutover and rollback](cutover.md) | Both callbacks reach the right coordinator, old queries settle and new requests use the current identity |

Use Trino 484 server, CLI, JDBC and unmodified web assets. Rehearse on one NovaRocks coordinator (FE) and three workers (BEs) per deployment. Use two independent deployments for cutover. Record the server archive and digest, effective nonsecret role settings, client versions, and provider and catalog policy versions. Isolate callbacks, browser profiles and writable copies on each side. Exclude credentials, cookies, authorization URLs and callback parameters from diagnostic records.

Classify each combination. Migrate unchanged only if operations, authorization and recovery agree. List any host, certificate and account substitutions. Adjust deployment first if you need new routes or role grants. Keep unsupported operations on the original service. A1–A7 describe checks to perform. **Leave combinations without results on both sides unassessed.**
