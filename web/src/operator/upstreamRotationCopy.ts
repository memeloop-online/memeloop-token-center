import type { Locale } from '../i18n';

const zh = {
  firstKey: '保存 API 密钥后，账号仍为停用状态。准备好后，请在账号详情中启用。',
  firstSaved: 'API 密钥已保存。账号仍处于停用状态，可在“危险操作”中启用。',
  oldCredential: '旧密钥或令牌仍在提供商处有效。如已泄露，请到提供商处撤销。',
  denied: '当前没有此账号的管理权限。请切换到账号所属租户，并使用具有提供商管理权限的服务凭据。',
  fields: '新凭据',
  submit: '保存',
  saving: '保存中…',
  back: '取消',
  close: '关闭',
  failed: '未能确认替换结果。请检查网络和账号状态后再重试。',
  invalid: '请检查新凭据的内容、有效期及认证方式。',
  forbidden: '没有替换此账号凭据的权限。请联系管理员确认租户范围和提供商管理权限。',
  conflict: '账号已被其他操作更新。请返回上一级，重新打开表单后再试。',
  saved: '新凭据已保存。系统后续将使用新凭据连接此账号。',
  reloadFailed: '新凭据已保存，但账号列表暂时未能刷新。请稍后刷新页面，不要重复提交。',
  required: '请填写所有必填项，并检查标记出的字段。',
  select: '请选择',
  types: { none: '无认证', api_key: 'API 密钥', api_key_proxy: 'API 密钥（通过账号代理）', oauth: 'OAuth 授权令牌', private: '私有网络' },
};

const en: typeof zh = {
  firstKey: 'Saving the API key leaves this account disabled. Enable it from the account details when ready.',
  firstSaved: 'API key saved. The account is still disabled. Enable it under Danger zone when ready.',
  oldCredential: 'The old key or token stays valid at the provider. If it was exposed, revoke it there.',
  denied: 'You cannot manage this account in the current scope. Select its tenant and use a service credential with provider management permission.',
  fields: 'New credential',
  submit: 'Save',
  saving: 'Saving…',
  back: 'Cancel',
  close: 'Close',
  failed: 'Could not confirm the replacement. Check the connection and account status before retrying.',
  invalid: 'Check the new credential, its expiry, and the authentication method.',
  forbidden: 'You do not have permission to replace this account’s credential. Ask an administrator to check the tenant scope and provider management permission.',
  conflict: 'Another operation updated this account. Go back and reopen this form before trying again.',
  saved: 'The new credential is saved. The system will use it for subsequent connections to this account.',
  reloadFailed: 'The new credential is saved, but the account list could not refresh. Refresh the page later; do not submit again.',
  required: 'Complete all required fields and check the highlighted fields.',
  select: 'Choose an option',
  types: { none: 'No authentication', api_key: 'API key', api_key_proxy: 'API key through an account proxy', oauth: 'OAuth token', private: 'Private network' },
};

export function upstreamRotationCopy(locale: Locale) { return locale === 'zh-CN' ? zh : en; }

export const rotationFieldCopy: Record<string, [string, string, string, string]> = {
  type: ['凭据类型', 'Credential type', '应与提供商要求的认证方式一致。', 'Match the authentication method required by the provider.'],
  value: ['新 API 密钥', 'New API key', '粘贴提供商签发的新密钥，不要填写账号密码。', 'Paste a new key issued by the provider, not your account password.'],
  access_token: ['访问令牌', 'Access token', '粘贴授权流程取得的有效访问令牌。', 'Paste a valid access token from the authorization flow.'],
  refresh_token: ['刷新令牌', 'Refresh token', '用于访问令牌到期后续期。请填写与新访问令牌配套的刷新令牌。留空会清除旧刷新令牌。', 'Used to renew an expired access token. Supply the matching refresh token. Leaving this blank clears the old refresh token.'],
  expires_at: ['到期时间（Unix 毫秒）', 'Expiry (Unix milliseconds)', '填写提供商给出的到期时间戳，单位为毫秒，不是秒；可选时留空表示未知。', 'Use the provider’s expiry timestamp in milliseconds, not seconds. If optional, leave blank when unknown.'],
  header: ['认证请求头', 'Authentication header', '通常使用 authorization；仅在提供商要求时修改。', 'Usually authorization; change only if the provider requires it.'],
  prefix: ['认证前缀', 'Authentication prefix', '通常为 Bearer 加一个空格。尾部空格会原样保留。', 'Usually Bearer followed by a space. Trailing spaces are preserved.'],
  proxy_url: ['账号代理地址', 'Account proxy URL', '仅在提供商支持时填写。留空沿用当前代理；Codex 的代理需在账号连接设置中修改。', 'Use only when supported by the provider. Omission retains the current proxy; change Codex proxies in account connection settings.'],
  proxy_network_scope: ['代理网络范围', 'Proxy network scope', '私有网络代理需要相应的代理管理权限；不能使用此选项绕过网络访问限制。', 'Private proxies require the applicable proxy management permission; this option cannot bypass network restrictions.'],
  adapter_state: ['授权附加数据', 'Authorization metadata', '这是提供商授权流程生成的敏感数据。若没有完整数据，请返回并使用账号重新授权。', 'Sensitive data produced by the provider authorization flow. If unavailable, go back and reauthorize the account.'],
  scopes: ['提供商权限范围', 'Provider scopes', '填写提供商已经授予的权限名称。额外权限要在提供商处开通。', 'Enter the scope names the provider already granted. Extra access is opened at the provider.'],
};
