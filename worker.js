// Cloudflare Worker: unlimited.surf → OpenAI-compatible API proxy
// 部署到 Cloudflare Pages/Workers，绑定 chenlen1990.ccwu.cc 或其他域名

const UPSTREAM = 'https://unlimited.surf';
const API_KEY = 'ua_IUKx8lfLGRaSLX8mJqnXP0OhQQaNvZUI';

// 将 messages 数组转成 prompt 字符串
function messagesToPrompt(messages) {
  let prompt = '';
  for (const m of messages) {
    if (m.role === 'system') {
      prompt += `[System] ${m.content}\n\n`;
    } else if (m.role === 'user') {
      prompt += `User: ${m.content}\n`;
    } else if (m.role === 'assistant') {
      prompt += `Assistant: ${m.content || ''}\n`;
    } else if (m.role === 'tool') {
      prompt += `Tool result: ${m.content}\n`;
    }
  }
  return prompt.trim();
}

// 非流式：收集完整响应后返回 OpenAI 格式
async function handleNonStream(req) {
  const body = await req.json();
  const model = body.model || 'gateway-deepseek-v4-flash';
  const prompt = body.messages ? messagesToPrompt(body.messages) : (body.prompt || '');

  const upstreamRes = await fetch(`${UPSTREAM}/api/chat`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Authorization': `Bearer ***    },
    body: JSON.stringify({ model, prompt, stream: false }),
  });

  // unlimited.surf 非流式也返回 SSE 格式
  const text = await upstreamRes.text();
  let content = '';
  const lines = text.split('\n');
  for (const line of lines) {
    if (line.startsWith('data: ')) {
      try {
        const d = JSON.parse(line.slice(6));
        if (d.delta) content += d.delta;
      } catch {}
    }
  }

  return new Response(JSON.stringify({
    id: `chatcmpl-${Date.now()}`,
    object: 'chat.completion',
    created: Math.floor(Date.now() / 1000),
    model,
    choices: [{
      index: 0,
      message: { role: 'assistant', content },
      finish_reason: 'stop',
    }],
    usage: { prompt_tokens: 0, completion_tokens: 0, total_tokens: 0 },
  }), {
    headers: { 'Content-Type': 'application/json' },
  });
}

// 流式：逐 chunk 转成 OpenAI SSE 格式
async function handleStream(req) {
  const body = await req.json();
  const model = body.model || 'gateway-deepseek-v4-flash';
  const prompt = body.messages ? messagesToPrompt(body.messages) : (body.prompt || '');

  const upstreamRes = await fetch(`${UPSTREAM}/api/chat`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Authorization': `Bearer ***    },
    body: JSON.stringify({ model, prompt, stream: true }),
  });

  const reader = upstreamRes.body.getReader();
  const decoder = new TextDecoder();
  const encoder = new TextEncoder();

  const stream = new ReadableStream({
    async start(controller) {
      let buffer = '';
      let chatId = `chatcmpl-${Date.now()}`;

      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;

          buffer += decoder.decode(value, { stream: true });
          const lines = buffer.split('\n');
          buffer = lines.pop(); // 保留未完成的行

          for (const line of lines) {
            if (!line.startsWith('data: ')) continue;
            const raw = line.slice(6).trim();
            if (!raw) continue;

            try {
              const d = JSON.parse(raw);

              if (d.status === 'streaming' && d.chatId) {
                chatId = `chatcmpl-${d.chatId}`;
              }

              if (d.delta) {
                const chunk = {
                  id: chatId,
                  object: 'chat.completion.chunk',
                  created: Math.floor(Date.now() / 1000),
                  model,
                  choices: [{
                    index: 0,
                    delta: { content: d.delta },
                    finish_reason: null,
                  }],
                };
                controller.enqueue(encoder.encode(`data: ${JSON.stringify(chunk)}\n\n`));
              }

              if (d.finish) {
                const chunk = {
                  id: chatId,
                  object: 'chat.completion.chunk',
                  created: Math.floor(Date.now() / 1000),
                  model,
                  choices: [{
                    index: 0,
                    delta: {},
                    finish_reason: 'stop',
                  }],
                };
                controller.enqueue(encoder.encode(`data: ${JSON.stringify(chunk)}\n\n`));
                controller.enqueue(encoder.encode('data: [DONE]\n\n'));
              }
            } catch {}
          }
        }
      } catch (e) {
        controller.enqueue(encoder.encode(`data: ${JSON.stringify({ error: e.message })}\n\n`));
      }

      controller.close();
    },
  });

  return new Response(stream, {
    headers: {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
      'Connection': 'keep-alive',
    },
  });
}

// 模型列表
function handleModels() {
  const models = [
    'gateway-gpt-5', 'gateway-gpt-5-1', 'gateway-gpt-5-3', 'gateway-gpt-5-4', 'gateway-gpt-5-5',
    'gateway-gpt-o3', 'gateway-gpt-o3-mini', 'gateway-gpt-o4-mini',
    'gateway-gpt-4o', 'gateway-gpt-5-mini', 'gateway-gpt-5-nano',
    'gateway-gpt-4-1-mini', 'gateway-gpt-4-1-nano', 'gateway-gpt-5-online',
    'gateway-claude-opus-4-8', 'gateway-claude-opus-4-7', 'gateway-claude-opus-4-6',
    'gateway-claude-opus-4-5', 'gateway-claude-opus-4-1',
    'gateway-claude-sonnet-4-6', 'gateway-claude-sonnet-4',
    'gateway-google-2.5-pro', 'gateway-gemini-3-pro', 'gateway-gemini-3-1-pro',
    'gateway-gemini-2.5-flash',
    'gateway-deepseek-v4-pro', 'gateway-deepseek-v4-flash', 'gateway-deepseek-r1', 'gateway-deepseek-v3',
    'gateway-grok-4',
    'gateway-qwen-3-max', 'gateway-qwen-qwq-32b',
    'gateway-deepinfra-kimi-k2',
    'gateway-llama-3-3-70b-versatile',
  ];

  return new Response(JSON.stringify({
    object: 'list',
    data: models.map(id => ({
      id,
      object: 'model',
      created: Math.floor(Date.now() / 1000),
      owned_by: 'unlimited-surf',
    })),
  }), {
    headers: { 'Content-Type': 'application/json' },
  });
}

export default {
  async fetch(request) {
    const url = new URL(request.url);
    const path = url.pathname;

    // CORS
    if (request.method === 'OPTIONS') {
      return new Response(null, {
        headers: {
          'Access-Control-Allow-Origin': '*',
          'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
          'Access-Control-Allow-Headers': 'Content-Type, Authorization',
        },
      });
    }

    const corsHeaders = { 'Access-Control-Allow-Origin': '*' };

    // Health
    if (path === '/' || path === '/health') {
      return new Response(JSON.stringify({ status: 'ok', upstream: 'unlimited.surf', models: 34 }), {
        headers: { ...corsHeaders, 'Content-Type': 'application/json' },
      });
    }

    // Models
    if (path === '/v1/models' && request.method === 'GET') {
      return handleModels();
    }

    // Chat completions
    if ((path === '/v1/chat/completions' || path === '/chat/completions') && request.method === 'POST') {
      try {
        const body = await request.clone().json();
        if (body.stream) {
          return handleStream(request);
        } else {
          return handleNonStream(request);
        }
      } catch (e) {
        return new Response(JSON.stringify({ error: e.message }), {
          status: 400,
          headers: { ...corsHeaders, 'Content-Type': 'application/json' },
        });
      }
    }

    return new Response('Not Found', { status: 404 });
  },
};
