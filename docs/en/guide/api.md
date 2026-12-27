# API overview

[Generated API reference](../api/index.md) · [Provision accounts and weekly allowances](weekly-provisioning.md)

MTC provides model request interfaces and self-service queries scoped to the current client credential. See the repository's [OpenAPI specification](https://github.com/memeloop-online/memeloop-token-center/blob/master/openapi/openapi.yaml) for the complete public field and protocol definitions.

## Client interfaces

| Path family | Purpose |
| --- | --- |
| `/v1/*` | Model listing, text, image, audio, video, and other generation requests |
| `/self/v1/*` | Requests, statistics, sessions, and conversations for the current client credential |
| `/portal` | A deployment-provided self-service entry point, when enabled |

The public model interfaces follow common OpenAI and Anthropic protocols. Exact capabilities depend on the upstream services connected to the deployment and the routes granted to the credential.

## Versioning and errors

- Responses carry `X-MTC-API-Version: v1` to identify the API version.
- Gateway-generated errors use JSON and do not include provider credentials. Text proxies preserve the final upstream HTTP rejection status and body. If no later candidate sends a request, the last rejection still reaches the client. The body can be empty, non-JSON, or outside the gateway error format. This rule excludes gateway errors and errors after an SSE stream has begun.
- `POST /v1/audio/transcriptions` preserves the original upstream HTTP rejection status (including 429) and body, and may forward `Retry-After`, `Retry-After-Ms` and `X-Should-Retry`. Connection failures and other gateway errors still use the gateway's JSON format.
- New fields and endpoints can be added incrementally within v1; removing existing fields or behavior requires a public deprecation window.

## Retries and pagination

Write requests should follow the idempotency requirements in their endpoint documentation and reuse the same `Idempotency-Key` when retrying. List interfaces use the cursor returned by the service; clients should not infer the next page with an offset.

## Images and asynchronous jobs

Without `input`, `POST /v1/images/generations` returns synchronous JSON. Omit `stream` or set it to boolean `false`; other values return 400 before dispatch. Both synchronous and asynchronous generation accept an optional `Idempotency-Key` scoped to the stable `key_id`. Replays still require authentication and traffic policy evaluation. Reusing a key for a different effective request returns 400.

A synchronous image request relays the upstream HTTP rejection status and original body, which may be non-JSON. For the same key and request:

- Definitive rejection (4xx except 408, 425 and 429): the original response may pass through `Retry-After`, `Retry-After-Ms` and `X-Should-Retry`. The request record and same-key replay preserve the upstream status. Replay returns the original `X-MTC-Request-Id` and recorded error code (e.g. `upstream_http_400` for 400). The gateway does not retain the upstream body, resubmit the request or charge again.
- Uncertain execution (including upstream 408, 425, 429 and 5xx): the original response omits those retry headers. Replay while unresolved returns 409 `image_submission_uncertain`. Check the original request ID instead of resubmitting automatically.
- An active request returns 409. A completed request with no retained image body returns 409 `image_result_not_retained` without regenerating the image.

Image requests with `input`, `POST /v1/generations` and `POST /v1/videos/generations` are asynchronous. New jobs return 202 on acceptance. A match on the effective `model` and `input` normalized for the original job returns that job with 200, without a new route or price lookup or a second quota reservation. Taking over an expired preparation still requires normal authorization and pricing.

Check `GET /self/v1/generations/{job_id}` and request cancellation only when the snapshot shows `can_cancel: true`. `DELETE` rechecks the current state in the transaction. If cancellation after submission is unsupported, `DELETE` returns 400 and the gateway keeps polling with the reservation held. While `cancelling`, check status instead of requesting cancellation again. Settlement follows the actual upstream outcome.

## Responses transport

`/v1/responses` supports HTTP and WebSocket transport. Clients should handle incremental events, normal terminal events, and error terminal events. Whether a disconnected request can be resumed depends on the client's idempotency strategy and upstream capabilities.

## Anthropic Messages and Claude Code gateways

MTC serves `POST /v1/messages` and `POST /v1/messages/count_tokens` through the same credential, route authorization, audit, billing, and upstream network policy used by the other model protocols. A Claude Code gateway can set `ANTHROPIC_BASE_URL` to the MTC endpoint and use an MTC client credential.

- `anthropic-version`, `anthropic-beta`, other `anthropic-*` headers, and `x-claude-code-*` session and agent identifiers remain available to an Anthropic-format upstream. Request fields stay open so newer tool, thinking, cache, and context-management fields can travel with their matching beta capabilities.
- Streamed Messages responses are relayed as `text/event-stream`, including Anthropic `event: ping` frames with `{"type":"ping"}` data. Ping frames are transport control events. `retry-after`, `retry-after-ms`, `x-should-retry`, and the `anthropic-ratelimit-*` response-header family remain available for retry and plan-limit handling.
- `GET /v1/models` supports Anthropic gateway discovery with `limit` from 1 through 1000 and an optional `before_id` or `after_id` cursor. Its response follows the Anthropic list shape and contains models with an active authorized Anthropic route for the current MTC credential.

`/v1/messages/count_tokens` is available when the selected route's upstream supports the endpoint. Provider-specific request translation is supplied by the selected provider adapter; the core gateway keeps the Anthropic Messages envelope intact.
