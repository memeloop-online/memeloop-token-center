# Memeloop Token Center

**[English](README.md)** · **[产品文档](https://memeloop-online.github.io/memeloop-token-center/zh/)**

Memeloop Token Center（MTC）是面向团队的开源 AI 网关。应用和编程助手通过同一个地址接入，管理员在控制台配置上游账号、模型路由和各客户端可用的模型。团队成员无需持有上游密钥，就能在自助门户查看自己的请求、词元用量和费用。

![自助门户中的每日用量趋势、模型分布和最近请求](docs/screenshots/portal-zh-CN.png)

*截图来自 MTC 实际界面，使用示例数据。*

## 主要功能

- **统一模型入口：** 提供 OpenAI 兼容、Anthropic、语音转写、图片、视频与生成任务接口。
- **路由与访问权限：** 用可复用路由连接公开模型名、已授权上游账号和客户端凭据。
- **请求记录：** 跟踪实时请求、排查失败原因，按会话回看相关请求。
- **用量分析：** 按模型、客户端凭据或上游账号比较词元用量、延迟和费用。
- **租户边界：** 按租户组织凭据、账号、路由与用量。
- **Wasm 扩展：** 通过版本化插件添加路由策略、OAuth 适配、协议支持与管理视图。

![暗色主题下的客户端凭据列表，展示筛选条件、凭据状态和可用额度](docs/screenshots/credentials-zh-CN.png)

## 快速上手

拿到网关地址和客户端凭据后，调用 `GET /v1/models` 查看可用模型。[接入客户端并发送第一个请求](https://memeloop-online.github.io/memeloop-token-center/zh/guide/getting-started)。

### 示例：汇总测试结果

在受控的 Bash 环境中，将 `MTC_URL` 设为测试网关的根地址，不带 `/v1` 或末尾斜杠。通过密钥管理工具提供 `MTC_CLIENT_KEY`，使用 MTC 签发的客户端凭据，不要填入上游密钥。

```bash
curl -fsS "${MTC_URL:?}/v1/models" \
  -H "Authorization: Bearer ${MTC_CLIENT_KEY:?}"
```

从返回的 `data` 中选择支持 Chat Completions 的模型 ID，替换下方的 `example-chat`。若列表为空，先请管理员核对路由授权。第二次请求可能产生费用。

```bash
curl -fsS "${MTC_URL:?}/v1/chat/completions" \
  -H "Authorization: Bearer ${MTC_CLIENT_KEY:?}" \
  -H 'Content-Type: application/json' \
  -d '{
    "model": "example-chat",
    "messages": [{"role": "user", "content": "请用一句话概括：8 项演示测试中 7 项通过，1 项超时。"}]
  }'
```

在 `choices[0].message.content` 查看摘要。要核对本次请求的模型和用量，可查看[请求记录](https://memeloop-online.github.io/memeloop-token-center/zh/guide/requests/)，或用同一凭据调用 `GET /self/v1/requests?limit=5`。完整接口定义见 [OpenAPI](openapi/openapi.yaml)。

## 产品文档

- [上游账号](https://memeloop-online.github.io/memeloop-token-center/zh/guide/upstreams) · [模型路由](https://memeloop-online.github.io/memeloop-token-center/zh/guide/routing) · [客户端凭据](https://memeloop-online.github.io/memeloop-token-center/zh/guide/credentials)
- [请求与会话](https://memeloop-online.github.io/memeloop-token-center/zh/guide/requests) · [API 指南](https://memeloop-online.github.io/memeloop-token-center/zh/guide/api) · [插件开发](https://memeloop-online.github.io/memeloop-token-center/zh/plugins/)

## 许可证

Memeloop Token Center 0.1.0 及后续版本采用 [Apache License 2.0](LICENSE)。各组件的许可信息见[第三方声明](THIRD_PARTY_NOTICES.md)。
