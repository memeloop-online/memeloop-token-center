# 插件开发

[插件仓库](https://github.com/memeloop-online/memeloop-token-center-example-plugins)负责示例插件的源码、构建、打包和签章。宿主 CI 按 `.github/workflows/ci.yml` 固定的 OCI 摘要拉取预制插件并运行兼容性测试，并按 `.github/actions/checkout-plugin-examples/action.yml` 中记录的提交和路径读取其他夹具。宿主使用本仓 `tests/fixtures/host-policy-abi.wat` 生成合成 ABI 夹具；实际组件由插件 CI 验证和发布。

本文覆盖开发一个 MTC 插件的最小闭环：实现 WIT 导出 → 编写 `plugin.json` → OCI 打包与签名 → 提交到部署的发布流程。接口的权威定义是 [token-center.wit](https://github.com/memeloop-online/memeloop-token-center/blob/master/wit/token-center.wit)（当前包版本 `memeloop:token-center@0.2.0`）与[清单 Schema](https://github.com/memeloop-online/memeloop-token-center/blob/master/schemas/plugin-manifest.schema.json)。

## WIT ABI

`plugin` world 中，组件 import 宿主能力、export 扩展点：

```wit
interface host {
  log: func(level: string, message: string);
  kv-get: func(key: string) -> result<option<list<u8>>, string>;
  kv-put: func(key: string, value: list<u8>) -> result<_, string>;
  http-request: func(method: string, url: string, headers-json: string, body: list<u8>) -> result<list<u8>, string>;
}
```

组件可导出两个接口（按清单声明启用）：

- `traffic-policy.post-auth(context, request-json) -> decision`：认证后的有界流量策略/请求改写钩子。
- `upstream-provider`：`list-models`、`quote`、`prepare`、`normalize`——缓冲式上游 Provider 适配。

关键记录：

```wit
record request-context {
  tenant-id: string, principal-id: string, key-id: string,
  protocol: string, model: string, config-json: string,
}
record decision {
  allow: bool, reason: option<string>, model: option<string>,
  upstream-account-id: option<string>, request-json: option<string>,
}
record metering {
  currency: string, amount: string,
  input-tokens: u64, output-tokens: u64, estimated: bool,
}
```

## 流量策略示例

`post-auth` 返回的 `decision` 示例：

```json
{
  "allow": true,
  "reason": "matched allowlist",
  "model": null,
  "upstream_account_id": null,
  "request_json": null
}
```

- `model` 非空表示请求改写；改写后的模型仍会重新经过路由授权校验。
- `upstream_account_id` 只是已授权集合内的**偏好排序**，不能新增或覆盖授权。
- `reason` 与 `log` 消息是非受信元数据：不会原样进入日志或错误响应，不要用来向用户传递信息，更不要放入提示词或凭证。

## Provider 组件（buffered-v1）

可执行 Provider 在清单中声明 `component_adapter.api_version = "buffered-v1"` 与 `max_response_bytes`（≤ 4 MiB）。交互顺序：

1. 宿主把规范化、无凭证的请求 JSON 交给组件 `prepare`，组件返回缓冲信封：安全 method、同源相对 path、非敏感 header 与 base64 body，并断言 `streaming=false`。
2. 宿主校验信封、固定目标 URL、执行 SSRF/DNS 防护、**在调用返回后才注入**该稳定账户的 API/OAuth 凭证，设置超时并读取有界响应。
3. 宿主把无凭证的响应信封交给 `normalize`，组件返回公开协议响应与 token 用量；用量只用于核心价格表结算。

组件始终看不到凭证。声明 `stream=true`、跨 origin 路径、敏感 header、超限或组件 trap 都会 fail-closed，不会回退到内置驱动。

## OAuth 声明

提供商可声明 `oauth_adapter`（`api_version: "oauth-adapter-v1"`，`flow_kind: "polling_pkce"`），提供 `login_url`、`poll_url`、`refresh_url`，并通过 `polling` 声明 PKCE 参数、等待状态码、令牌字段、身份选择顺序、刷新方式及不透明令牌的有效期。宿主不提供默认端点或报文格式。经验证的 Connect 读取包还可通过 `source_import` 声明来源绑定导入。客户端使用 `provider-adapter` 路由和宿主公布的导入契约。通用授权码流程使用 `authorization_code_pkce`。组件与插件 KV 均不接触令牌。

OpenAI 兼容 Provider 可以声明带版本的 `openai_chat_v1` Responses 桥接。仅提供 Chat 的 Provider 设置 `responses_via_chat_v1`；账号可能提供两种传输时，再设置 `responses_transport_configurable`，并在配置 Schema 中声明只允许 `native_responses`、`chat_completions` 的 `responses_transport` 字段。账号选择是唯一协议信号，与主机名、模型名相互独立。

## 后台服务数据（`component-v1`）

Operator 页签和卡片可读取 `contributions.service_data` 的类型化快照。URL 端点使用内置 HTTPS JSON 采集器；可执行端点声明签名组件中的 collector 与 normalizer：

```json
{
  "id": "health",
  "component_adapter": {
    "api_version": "component-v1",
    "collector": "source-health",
    "normalizer": "health-v1",
    "config": { "region": "global" }
  },
  "required_scope": "metrics:read",
  "response_schema": { "type": "object" },
  "fallback": {},
  "cache_ttl_seconds": 600,
  "timeout_millis": 5000,
  "max_body_bytes": 262144
}
```

组件在 `service-data-plugin` world 实现 `service-data-v1`。`collect(collector-id, config-json)` 通过已声明的宿主能力返回有界 JSON；`normalize(normalizer-id, config-json, collected-json)` 返回符合 Schema 的对象。同时提供流量或 Provider 钩子的包使用 `combined-plugin` authoring world。

Worker 负责调度、租约隔离、超时、持久退避和 last-good 存储。Operator 只读取当前已发布插件 revision 的持久快照，并获得 freshness 与宿主固定状态码。采集过程与推理、UI 请求执行相互独立。

## 最小清单

```json
{
  "id": "example-policy",
  "version": "1.0.0",
  "wit_version": "0.2.0",
  "capabilities": [
    { "kind": "log" },
    { "kind": "kv" },
    { "kind": "http", "allowed_origins": ["https://plugin-api.example.com"] }
  ],
  "contributions": {
    "traffic_policy": true,
    "request_rewrite": true,
    "configuration": {
      "schema": {
        "type": "object",
        "additionalProperties": false,
        "properties": {
          "mode": { "type": "string", "enum": ["safe", "fast"] }
        }
      },
      "default": { "mode": "safe" }
    },
    "providers": []
  }
}
```

规则要点：

- `id` / provider id 为 1–64 位小写字母、数字或连字符；`version` 为 SemVer；`wit_version` 必须与 `0.2.x` 兼容；未知清单字段会被拒绝。
- 纯声明式 Provider/OAuth 包可设 `"wasm": null`；声明了 `traffic_policy` 必须包含组件。
- 配置 Schema 使用 Draft 2020-12 的受限声明子集：允许有界本地 `#/*` 引用，禁止远程/文件引用与 `writeOnly`，大小、深度与节点数有上限。
- `http` host 调用只允许 `GET`、`HEAD`、`POST`、`PUT`、`PATCH`、`DELETE`，仅访问声明的 origin，请求与响应各有界。

## OCI 打包与签名

插件以「一层一个文件」的 OCI 制品分发（不使用 tar 层）：

| 内容 | 媒体类型 |
| --- | --- |
| config | `application/vnd.memeloop.token-center.plugin.config.v1+json`（`{"format_version":1}`） |
| `plugin.json` | `application/vnd.memeloop.token-center.plugin.manifest.v1+json` |
| Wasm（至多一个） | `application/vnd.wasm.content.layer.v1+wasm` |
| README、图标等 | `application/vnd.memeloop.token-center.plugin.asset.v1` |

artifact type 为 `application/vnd.memeloop.token-center.plugin.v1`。使用标准工具发布并签名（仓库地址为虚构示例）：

```bash
printf '{"format_version":1}' > artifact-config.json
oras push --artifact-type application/vnd.memeloop.token-center.plugin.v1 \
  --config artifact-config.json:application/vnd.memeloop.token-center.plugin.config.v1+json \
  ghcr.io/example/token-center-plugins/example-policy:1.0.0 \
  plugin.json:application/vnd.memeloop.token-center.plugin.manifest.v1+json \
  plugin.wasm:application/vnd.wasm.content.layer.v1+wasm \
  README.md:application/vnd.memeloop.token-center.plugin.asset.v1
digest="$(oras resolve ghcr.io/example/token-center-plugins/example-policy:1.0.0)"
cosign sign --key cosign.key "ghcr.io/example/token-center-plugins/example-policy@${digest}"
```

安装引用必须固定到 digest（不使用 tag）。部署的发布策略应配置可信仓库 allowlist 与 Cosign 公钥，验签失败或来源不在 allowlist 的制品不会进入发布流程。

## 边界说明

- 经过签名的[管理界面扩展](operator-ui.md)可以使用当前用户有权调用的 API。流式请求钩子不属于当前 ABI。
- 组路由使用独立的 `group-routing-plugin` world，见[组路由](routing.md)。
