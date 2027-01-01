# Paimon read suite

This suite is explicit. Use a three-worker cluster and an independently verified schema-stage publication from `docker/paimon-read`. Export `NOVAROCKS_PAIMON_FIXTURE_MANIFEST` with the path to its `manifest.json`, together with `AWS_S3_ENDPOINT`, `AWS_S3_ACCESS_KEY_ID` and `AWS_S3_SECRET_ACCESS_KEY` for that storage domain. The runner checks READY, version, stage, credential identities and endpoint before it launches the roles. Only the mixed join needs `ice_rest`.

The suite never modifies the shared Paimon warehouse. The supplied reference Trino environment lacks this catalog. Keep the independent answers under `docker/paimon-read/expected` as the oracle. The disabled `paimon_extended` suite retains the previous key and type probes for capability review. Default CI does not prepare these fixtures.
