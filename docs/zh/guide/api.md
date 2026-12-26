# API 总览

[查看自动生成的 API 参考](../api/index.md) · [后端开户与每周额度](weekly-provisioning.md)

MTC 为客户端提供模型请求接口和凭证范围内的自助查询接口。完整的公开字段与协议定义见仓库中的 [OpenAPI](https://github.com/memeloop-online/memeloop-token-center/blob/master/openapi/openapi.yaml)。

## 客户端接口

| 路径族 | 用途 |
| --- | --- |
| `/v1/*` | 模型列表、文本、图片、音频、视频和其他生成请求 |
| `/self/v1/*` | 当前客户端凭证自己的请求、统计、会话与对话 |
| `/portal` | 部署提供的自助入口（如已启用） |

公开模型接口兼容 OpenAI 与 Anthropic 的常见协议；具体能力由部署连接的上游和路由授权决定。

## 版本与错误

- 响应携带 `X-MTC-API-Version: v1`，用于识别 API 版本。
- 网关生成的错误使用 JSON，不包含供应商凭证。文本代理保留上游最终 HTTP 拒绝的状态码和原始正文。若后续候选均未实际发出请求，仍返回上一次上游拒绝。正文可能为空、不是 JSON 或不符合网关错误格式。此规则不适用于网关错误或 SSE 开始后的流内错误。
- `POST /v1/audio/transcriptions` 保留上游 HTTP 拒绝（含 429）的状态码和原始正文，可能透传 `Retry-After`、`Retry-After-Ms` 和 `X-Should-Retry`。连接失败等网关错误仍返回本地 JSON。
- 新字段和新接口可以在 v1 内增量加入；移除已有字段或行为需要公开的废弃窗口。

## 重试与分页

支持写入的请求应遵循接口文档中的幂等要求，并在重试时复用同一个 `Idempotency-Key`。列表接口使用服务返回的游标继续读取，客户端不要用偏移量推断下一页。

## 图片生成与异步任务

`POST /v1/images/generations` 不带 `input` 时同步返回 JSON。请省略 `stream` 或传布尔值 `false`，其他值会在向上游发送前返回 400。同步和异步生成均可使用 `Idempotency-Key`，按稳定的 `key_id` 隔离。重放仍需认证并应用流量策略；同键对应的有效请求不同则返回 400。

同步图片首次转发上游 HTTP 拒绝时保留状态码和原始正文，正文可能不是 JSON。同键、同请求重放时：

- 明确拒绝（除 408、425、429 外的 4xx）：首次可透传 `Retry-After`、`Retry-After-Ms`、`X-Should-Retry`。请求记录和同键重读都保留上游状态码。重读时返回原 `X-MTC-Request-Id` 和记录的错误码（如 400 对应 `upstream_http_400`），不保留上游原文，也不重新提交或计费。
- 执行结果不确定（如上游 408、425、429 或 5xx）：首次不透传上述重试头。重放未决记录返回 409 `image_submission_uncertain`。请按原请求 ID 核对状态，不要自动重提。
- 请求进行中返回 409；成功后未保留图片正文时返回 409 `image_result_not_retained`，不会重新生成。

带 `input` 的图片请求与 `POST /v1/generations`、`POST /v1/videos/generations` 均为异步任务。新任务受理返回 202。已有任务按原任务的规则规范化 `model` 和 `input` 后匹配，命中返回 200 和原任务，无需重新选路、查价或预扣额度。接管准备阶段已过期的任务仍须通过正常授权和计价。

用 `GET /self/v1/generations/{job_id}` 查询任务。仅当快照中 `can_cancel` 为 `true` 时才发起取消；`DELETE` 会在事务内按当前状态重新判断。若上游不支持提交后取消，`DELETE` 返回 400，网关继续轮询并保留预扣额度。`cancelling` 表示取消尚未确认，请继续查询，不要重复发起。最终按上游实际结果结算。

## Responses 传输

`/v1/responses` 支持 HTTP 与 WebSocket 传输。客户端应处理增量事件、正常终态和错误终态；网络中断后是否可以继续请求取决于客户端的幂等策略和上游能力。

## Anthropic Messages 与 Claude Code 网关

MTC 通过 `POST /v1/messages` 和 `POST /v1/messages/count_tokens` 提供 Anthropic Messages 接口，并复用客户端凭据认证、路由授权、审计、计费和上游网络策略。Claude Code 可将 `ANTHROPIC_BASE_URL` 指向 MTC，并使用 MTC 客户端凭据。

- `anthropic-version`、`anthropic-beta`、其他 `anthropic-*` 请求头，以及 `x-claude-code-*` 会话和代理标识会传递给 Anthropic 格式上游。请求字段保持开放，工具、思考、缓存和上下文管理等新能力可与对应 beta 能力一起传递。
- 流式 Messages 响应以 `text/event-stream` 持续转发，心跳使用 Anthropic 的 `event: ping` 与 `{"type":"ping"}` 数据格式。Ping 是传输控制事件。`retry-after`、`retry-after-ms`、`x-should-retry` 和 `anthropic-ratelimit-*` 响应头会返回给客户端，用于重试和额度展示。
- `GET /v1/models` 支持 Anthropic 网关模型发现：`limit` 可取 1 至 1000，并可携带一个 `before_id` 或 `after_id` 游标。响应使用 Anthropic 列表结构，仅列出当前 MTC 客户端凭据拥有有效 Anthropic 路由的模型。

当选中的上游支持该端点时，可使用 `/v1/messages/count_tokens`。各服务商的协议转换由对应 provider adapter 提供，核心网关保持 Anthropic Messages 信封结构。
