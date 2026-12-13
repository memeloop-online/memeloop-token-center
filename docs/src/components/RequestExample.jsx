import React, { useState } from 'react';
import CodeBlock from '@theme/CodeBlock';

export default function RequestExample({ locale }) {
  const [model, setModel] = useState('example-chat');
  const [stream, setStream] = useState(false);
  const zh = locale === 'zh';
  const body = JSON.stringify({ model, messages: [{ role: 'user', content: zh ? '你好' : 'Hello' }], stream }, null, 2);
  const command = `curl${stream ? ' -N' : ''} -X POST https://mtc.example.com/v1/chat/completions \\
  -H "Authorization: Bearer mtc_example_client_key" \\
  -H "Content-Type: application/json" \\
  -d '${body}'`;
  return <section>
    <p>{zh ? '预览仅在浏览器中生成文本，不发送请求。运行前请替换示例地址、模型和凭证。实际请求可能产生费用。'
      : 'This preview sends no requests. Replace the example address, model and credential before running. Requests may incur charges.'}</p>
    <div className="request-options">
      <label>{zh ? '示例模型' : 'Example model'} <select value={model} onChange={event => setModel(event.target.value)}>
        <option>example-chat</option><option>example-reasoning</option>
      </select></label>
      <label><input type="checkbox" checked={stream} onChange={event => setStream(event.target.checked)} /> {zh ? '使用流式响应' : 'Stream response'}</label>
    </div>
    <CodeBlock language="bash">{command}</CodeBlock>
  </section>;
}
