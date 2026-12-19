# Memeloop Token Center

**[简体中文](README.zh-CN.md)** · **[Documentation](https://memeloop-online.github.io/memeloop-token-center/en/)**

Memeloop Token Center (MTC) is an open-source AI gateway for teams. Connect
your apps and coding agents to one endpoint, then choose which models each
client can use. Administrators manage provider accounts and routes in the
console. Team members can check their own requests, token usage, and costs
without access to provider credentials.

![Self-service portal showing daily usage, model distribution, and recent requests](docs/screenshots/portal-en.png)

*Screenshots show the MTC interface with sample data.*

## Capabilities

- **Client APIs** — send OpenAI-compatible and Anthropic-compatible requests,
  transcribe audio, or submit image and video generation jobs.
- **Model routing** — map a public model name to authorized upstream accounts
  and grant client credentials access to specific routes.
- **Request history** — follow live requests, inspect failures, and review
  related requests in a session.
- **Usage analysis** — compare token usage, latency, and costs by model,
  client credential, or upstream account.
- **Tenant isolation** — organize accounts, credentials, routes, and usage by tenant.
- **WebAssembly plugins** — extend routing policies, provider integrations,
  and the management console.

![Client credentials in dark mode showing search filters, access status, and available credit](docs/screenshots/credentials-en.png)

## Quick start

With a gateway URL and a client credential, call `GET /v1/models` to see
which models you can use. [Connect a client and send your first request](https://memeloop-online.github.io/memeloop-token-center/en/guide/getting-started).

### Example: summarize a test run

Use a test gateway. In a private Bash session, set `MTC_URL` to its base URL
without `/v1` or a trailing slash, and supply `MTC_CLIENT_KEY` through your
secret manager. Use an MTC client credential, not a provider key.

```bash
curl -fsS "${MTC_URL:?}/v1/models" \
  -H "Authorization: Bearer ${MTC_CLIENT_KEY:?}"
```

Pick a model ID from `data` that supports Chat Completions. If the list is
empty, check route access with the administrator. Replace `example-chat`
below with that ID. This second request can incur usage charges.

```bash
curl -fsS "${MTC_URL:?}/v1/chat/completions" \
  -H "Authorization: Bearer ${MTC_CLIENT_KEY:?}" \
  -H 'Content-Type: application/json' \
  -d '{
    "model": "example-chat",
    "messages": [{"role": "user", "content": "In one sentence: 7 of 8 demo tests passed. One timed out."}]
  }'
```

Look for the summary in `choices[0].message.content`. To check which model
handled the request and how much it used, [review your requests](https://memeloop-online.github.io/memeloop-token-center/en/guide/requests/)
or call `GET /self/v1/requests?limit=5` with the same credential.

## Documentation

- [Upstream accounts](https://memeloop-online.github.io/memeloop-token-center/en/guide/upstreams) · [Model routing](https://memeloop-online.github.io/memeloop-token-center/en/guide/routing) · [Client credentials](https://memeloop-online.github.io/memeloop-token-center/en/guide/credentials)
- [Requests and sessions](https://memeloop-online.github.io/memeloop-token-center/en/guide/requests) · [API guide](https://memeloop-online.github.io/memeloop-token-center/en/guide/api) · [Plugins](https://memeloop-online.github.io/memeloop-token-center/en/plugins/)

## License

Memeloop Token Center 0.1.0 and later are licensed under the [Apache License 2.0](LICENSE).
See [third-party notices](THIRD_PARTY_NOTICES.md) for component licenses.
