# Instruction API

Accepts signed control instructions and returns their status and command results.
See the [API contract](../../contracts/openapi/instruction-api.yaml) for request
signing, three-decimal kilowatt strings, and response schemas.

Set `SITE_ID`, `DATABASE_URL` or `DATABASE_URL_FILE`, and `HMAC_KEYS_FILE`.
The key file is a JSON object mapping key IDs to their secrets. The default
`HMAC_MAX_SKEW_SECONDS` is 300 and the default `INSTRUCTION_MAX_BODY_BYTES` is
65536. Start the service after applying the database migrations. See
[environment variables](../../contracts/ENV.md) for shared settings. The API
listens on 8080 by default and the admin endpoints `/livez`, `/readyz`, and
`/metrics` listen on 9090. `GET /` on the API port returns `{"status":"ok"}`
without authentication.

With `CONTROL_EVENTS_ENABLED=true`, each new instruction also writes an
`instruction.received` [control event](../../contracts/CONTROL_EVENTS.md) for the
dispatcher to publish. A repeated or conflicting request writes no event. With
`WRITE_FENCE=true`, writes run only while the site holds a fresh lease
(`LEASE_FENCE_SECONDS`, `LEASE_TTL_SECONDS`); the lease is checked when the
transaction starts and again before it commits, and a fenced request returns
503 so the AWS command router keeps the message in SQS.

These settings adapt the request shape for the AWS command router:

| Variable | Default | Meaning |
| --- | --- | --- |
| `HMAC_KEY_ID_HEADER` | `X-Jammy-Key-Id` | Header with the signing key ID |
| `HMAC_TIMESTAMP_HEADER` | `X-Jammy-Timestamp` | Header with the signing timestamp |
| `HMAC_SIGNATURE_HEADER` | `X-Jammy-Signature` | Header with the signature |
| `LEASE_EPOCH_HEADER` | `X-Jammy-Lease-Epoch,X-Lease-Epoch` | Lease epoch headers; the first present one is used |
| `INSTRUCTION_ID_FIELD` | `instruction_id,command_id` | Body fields with the instruction ID; the first present one is used. Without `instruction_id` in the list, a body `instruction_id` is ignored |
| `INSTRUCTION_POST_PATHS` | `/v1/instructions,/commands` | Paths that accept new instructions; each must start with `/` |

On SIGTERM the service turns `/readyz` to 503, stops accepting connections, and
finishes in-flight requests before `SHUTDOWN_TIMEOUT_SECONDS` runs out.

From the repository root, run `go test -race ./apps/instruction-api/...` with
Docker running. The PostgreSQL tests start `postgres:17.12-trixie` on a temporary
loopback port and apply `contracts/db/migrations`. To use an existing empty
database instead, set `INSTRUCTION_API_TEST_DATABASE_URL`; the tests drop and
recreate the `jammy` schema in it.

Build the image from the repository root with
`docker buildx build --platform linux/amd64,linux/arm64 -f apps/instruction-api/Dockerfile .`.

## Python test to Go test

| Python test | Go test |
| --- | --- |
| `test_sign_matches_cases` | `hmacauth.TestSignMatchesCases` |
| `test_rejects_zero_hmac_skew_limit` | `TestLoadRejectsZeroSkew` |
| `test_instruction_api_rejects_empty_instance_id` | `TestLoadErrors/empty_instance` |
| `test_instruction_api_validates_body_limit_before_opening_pool` | `TestLoadErrors/zero_body` (`load()` opens no pool) |
| `test_instruction_api_uses_full_pool_in_its_single_worker` | N/A: single process |
| `test_public_server_configures_header_timeout_and_disables_lifespan` | `TestHeaderTimeout` (lifespan is N/A) |
| `test_incomplete_http_headers_close_at_deadline` | `TestHeaderTimeout` |
| `test_invalid_request_transport_returns_client_problem` | `api.TestTransportErrorReturnsClientProblem` |
| `test_post_uses_optional_lease_epoch_without_changing_signature` | `api.TestLeaseEpochHeader`, `api.TestStaleEpochMapsTo409` |
| `test_lease_epoch_is_persisted_and_stale_replays_are_rejected` | `api.TestLeaseEpochPersistedAndStaleRejected` |
| `test_repo_uses_two_second_pool_connection_timeout` | `repo.TestRepoAcquireTimeout2s`, `api.TestStoreFailures` |
| `test_oversized_body_stops_at_first_chunk_over_limit` | `api.TestOversizedBody413` |
| `test_rejected_hmac_headers_do_not_read_body` | `api.TestRejectedHeadersDoNotReadBody` |
| `test_new_instruction_202` | `api.TestNew202` |
| `test_same_id_same_body_200` | `api.TestSameIDSameBody200` |
| `test_same_id_diff_body_409` | `api.TestSameIDDiffBody409` |
| `test_hmac_rejection_401` | `api.TestHMACRejection401` |
| `test_invalid_body_422` | `api.TestInvalidBody422`, `instruction.TestParseRejectsInvalidFields` |
| `test_nul_instruction_id_is_rejected_without_contacting_postgres` | `api.TestNULRejectedWithoutContactingStore` |
| `test_get_supports_ids_that_escape_a_url_segment` | `api.TestGetSupportsEscapedIDs` |
| `test_method_not_allowed_keeps_allow_header` | `api.TestMethodNotAllowed` |
| `test_get_status_returns_commands` | `api.TestGetStatusReturnsCommands`, `api.TestResponseJSONShape` |
| `test_accept_p99_under_1s_local` | `api.TestAcceptP99` |
| `test_metrics_use_closed_results_and_route_templates` | `api.TestMetricsClosedResults` |
| `test_instruction_request_creates_server_span` | `api.TestServerSpan` |
| `test_write_fence_rejects_posts_without_a_fresh_local_lease` | `api.TestWriteFence503/no_fresh_lease` |
| `test_fence_lost_before_commit_rolls_back_the_insert` | `api.TestWriteFence503/lease_lost_before_commit` |
| `test_new_instruction_writes_one_control_event` | `api.TestControlEventRecordedOnInsertOnly` |
| `test_nul_routing_key_is_invalid_body` | `api.TestRoutingKeyNULRejected` |
| `test_aws_command_router_defaults_epoch_command_id_and_commands_route` | `api.TestAWSRouterDefaults`, `api.TestLeaseEpochHeaderPriority`, `api.TestInstructionIDFieldMapping`, `api.TestPostPathsRouting` |
| `test_custom_header_and_route_env_configuration` | `api.TestCustomHMACHeaders`, `TestLoadCustomHMACHeaders` |
| `test_invalid_env_header_or_route_config_raises` | `TestPostPathsValidation`, `TestLoadRequestShapeSettings` |
| `test_root_health_returns_200_without_hmac_or_business_metric` | `api.TestHealthRootUnauthenticated` |
| (new) SIGTERM drain | `TestDrainingReadyz503` |
