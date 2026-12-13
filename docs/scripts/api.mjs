import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { parse } from 'yaml';

const source = new URL('../../openapi/openapi.yaml', import.meta.url);
const methods = new Set(['get', 'post', 'put', 'patch', 'delete', 'head', 'options', 'trace']);
const json = value => `\`\`\`json\n${JSON.stringify(value, null, 2)}\n\`\`\``;

// Collect each local definition once, even for recursive schemas.
function definitions(spec, value, found = new Map()) {
  if (!value || typeof value !== 'object') return found;
  const ref = value.$ref;
  if (ref && !found.has(ref)) {
    if (!ref.startsWith('#/')) throw new Error(`Unsupported external reference: ${ref}`);
    const target = ref.slice(2).split('/').reduce((obj, part) =>
      obj?.[part.replaceAll('~1', '/').replaceAll('~0', '~')], spec);
    if (!target) throw new Error(`Unknown OpenAPI reference: ${ref}`);
    found.set(ref, target);
    definitions(spec, target, found);
  }
  for (const child of Object.values(value)) definitions(spec, child, found);
  return found;
}

function exampleCode(method, path, example, parameters) {
  const idempotent = parameters.some(p => p.name?.toLowerCase() === 'idempotency-key');
  const code = `function env(name) {
  if (!process.env[name]) throw new Error('Missing ' + name);
  return process.env[name];
}
const url = new URL(${JSON.stringify(path)}, env('MTC_CONTROL_ORIGIN'));
if (url.protocol !== 'https:') throw new Error('HTTPS required');
const body = ${JSON.stringify(example, null, 2)};
const response = await fetch(url, {
  method: '${method.toUpperCase()}',
  redirect: 'error',
  headers: {
    Authorization: 'Bearer ' + env('MTC_SERVICE_SECRET'),
    'Content-Type': 'application/json',${idempotent ? "\n    'Idempotency-Key': env('MTC_IDEMPOTENCY_KEY')," : ''}
  },
  body: JSON.stringify(body),
});
if (!response.ok) throw new Error('HTTP ' + response.status);
const result = await response.json();`;
  return `\`\`\`js\n${code}\n\`\`\``;
}

export function generateApi(locale, outputDirectory) {
  const spec = parse(readFileSync(source, 'utf8'), { uniqueKeys: true });
  const t = (zh, en) => locale === 'zh' ? zh : en;
  const groups = new Map();
  const ids = new Set(['index']);
  mkdirSync(outputDirectory, { recursive: true });
  for (const [path, item] of Object.entries(spec.paths)) {
    for (const [method, op] of Object.entries(item)) {
      if (!methods.has(method)) continue;
      const id = op.operationId;
      if (!id || !/^[\w.-]+$/.test(id) || ids.has(id)) throw new Error(`Invalid operationId: ${id}`);
      ids.add(id);
      const tag = op.tags?.[0] ?? 'API';
      if (!groups.has(tag)) groups.set(tag, []);
      const endpoint = `${method.toUpperCase()} ${path}`;
      groups.get(tag).push(`- [\`${endpoint}\`](./${id}.md) — ${op.summary ?? id}`);
      const rawParams = [...(item.parameters ?? []), ...(op.parameters ?? [])];
      const security = op.security ?? spec.security ?? [];
      const schemes = [...new Set(security.flatMap(rule => Object.keys(rule)))];
      const params = rawParams.map(p => p.$ref ? definitions(spec, p).get(p.$ref) : p);
      const scope = op['x-required-scope'];
      const blocks = [
        `# ${op.summary ?? id}`, `\`${endpoint}\``, `\`${id}\``,
        op.description?.trim(),
        `## ${t('鉴权', 'Authentication')}`,
        scope && `${t('所需权限', 'Required scope')}: \`${scope}\``,
        json({ security, schemes: Object.fromEntries(schemes.map(name =>
          [name, spec.components.securitySchemes[name]])) }),
      ];
      if (params.length) blocks.push(`## ${t('参数', 'Parameters')}`, json(params));
      const example = op.requestBody?.content?.['application/json']?.example;
      if (example && security.some(s => 'serviceBearer' in s) && !path.includes('{')) {
        blocks.push(`## ${t('后端示例', 'Backend example')} · Node.js`,
          t('替换示例数据，在可信后端以 ES 模块运行。使用密钥管理器注入环境变量。执行会写入数据；先接入安全存储，禁止记录 `result`。',
            'Replace the sample data and run as an ES module on a trusted backend. Inject environment variables through a secret manager. This writes data. Add secure storage before running and never log `result`.'),
          exampleCode(method, path, example, params));
      }
      if (op.requestBody) blocks.push(`## ${t('请求体', 'Request body')}`, json(op.requestBody));
      blocks.push(`## ${t('响应', 'Responses')}`, json(op.responses));
      const refs = definitions(spec, { parameters: params, body: op.requestBody, responses: op.responses });
      if (refs.size) blocks.push(`## ${t('引用定义', 'Referenced definitions')}`);
      for (const [name, definition] of refs) blocks.push(`### \`${name}\``, json(definition));
      writeFileSync(join(outputDirectory, `${id}.md`), blocks.filter(Boolean).join('\n\n') + '\n');
    }
  }
  const index = ['---\nslug: /api/\n---', `# ${t('API 参考', 'API reference')}`,
    t('以下接口由 OpenAPI 契约生成。控制面接口仅供已授权的后端使用。',
      'Generated from OpenAPI. Control-plane operations are for authorized backends only.')];
  for (const [tag, links] of groups) index.push(`## ${tag}`, links.join('\n'));
  writeFileSync(join(outputDirectory, 'index.md'), index.join('\n\n') + '\n');
}
