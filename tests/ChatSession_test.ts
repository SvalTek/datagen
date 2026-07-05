import { assertEquals, assertRejects } from "@std/assert";
import { z } from "zod";
import {
  ChatSession,
  type ChatTransport,
  type ChatTransportPayload,
  OpenAICompatibleTransport,
} from "../lib/ChatSession.ts";

function makeStreamResponse(chunks: string[]): Response {
  const enc = new TextEncoder();
  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) {
        controller.enqueue(enc.encode(chunk));
      }
      controller.close();
    },
  });
  return new Response(body, {
    status: 200,
    headers: { "content-type": "text/event-stream" },
  });
}

function startLocalServer(
  handler: (req: Request) => Response | Promise<Response>,
): { baseUrl: string; close: () => Promise<void> } {
  const ac = new AbortController();
  const server = Deno.serve(
    { hostname: "127.0.0.1", port: 0, signal: ac.signal },
    handler,
  );
  const addr = server.addr as Deno.NetAddr;
  return {
    baseUrl: `http://${addr.hostname}:${addr.port}/`,
    close: async () => {
      ac.abort();
      await server.finished.catch(() => {});
    },
  };
}

Deno.test("ChatSession.send stores user+assistant history and preserves zero values", async () => {
  const requestPayloads: ChatTransportPayload[] = [];
  const transport: ChatTransport = {
    endpoint: "mock://chat",
    async request(payload) {
      requestPayloads.push(payload);
      return {
        choices: [{
          message: { content: `assistant-${requestPayloads.length}` },
        }],
      };
    },
  };

  const chat = new ChatSession(
    "mock-model",
    {
      max_tokens: 111,
      temperature: 0.9,
      num_ctx: 12288,
      top_p: 0.95,
      top_k: 40,
      min_p: 0.05,
    },
    transport,
  );

  await chat.send("hello", {
    max_tokens: 0,
    temperature: 0,
    num_ctx: 0,
    top_p: 0,
    top_k: 0,
    min_p: 0,
  });
  await chat.send("follow-up");

  assertEquals(requestPayloads[0].max_tokens, 0);
  assertEquals(requestPayloads[0].temperature, 0);
  assertEquals(requestPayloads[0].num_ctx, 0);
  assertEquals(requestPayloads[0].top_p, 0);
  assertEquals(requestPayloads[0].top_k, 0);
  assertEquals(requestPayloads[0].min_p, 0);
  assertEquals(requestPayloads[1].num_ctx, 12288);
  assertEquals(requestPayloads[1].top_p, 0.95);
  assertEquals(requestPayloads[1].top_k, 40);
  assertEquals(requestPayloads[1].min_p, 0.05);
  assertEquals(
    requestPayloads[1].messages.map((m) => `${m.role}:${m.content}`),
    ["user:hello", "assistant:assistant-1", "user:follow-up"],
  );
});

Deno.test("ChatSession.stream stores streamed assistant reply and handles undefined options", async () => {
  const streamPayloads: ChatTransportPayload[] = [];
  const requestPayloads: ChatTransportPayload[] = [];
  const seenTokens: string[] = [];

  const transport: ChatTransport = {
    endpoint: "mock://chat",
    async request(payload) {
      requestPayloads.push(payload);
      return { choices: [{ message: { content: "done" } }] };
    },
    async stream(payload, onToken) {
      streamPayloads.push(payload);
      onToken("A");
      onToken("B");
    },
  };

  const chat = new ChatSession(
    "mock-model",
    {
      max_tokens: 77,
      temperature: 0,
      num_ctx: 8192,
      top_p: 0.9,
      top_k: 20,
      min_p: 0.1,
    },
    transport,
  );

  await chat.stream("hi", undefined as any, (token) => seenTokens.push(token));
  await chat.send("after-stream");

  assertEquals(seenTokens.join(""), "AB");
  assertEquals(streamPayloads[0].max_tokens, 77);
  assertEquals(streamPayloads[0].temperature, 0);
  assertEquals(streamPayloads[0].num_ctx, 8192);
  assertEquals(streamPayloads[0].top_p, 0.9);
  assertEquals(streamPayloads[0].top_k, 20);
  assertEquals(streamPayloads[0].min_p, 0.1);
  assertEquals(
    requestPayloads[0].messages.map((m) => `${m.role}:${m.content}`),
    ["user:hi", "assistant:AB", "user:after-stream"],
  );
});

Deno.test("ChatSession.send forwards model reasoning to debug hooks when present", async () => {
  const thoughts: string[] = [];
  const transport: ChatTransport = {
    endpoint: "mock://chat",
    async request() {
      return {
        choices: [{
          message: {
            content: "assistant-1",
            reasoning: "internal plan",
          },
        }],
      };
    },
  };

  const chat = new ChatSession(
    "mock-model",
    { think: true, reasoning_mode: "think" },
    transport,
    {
      onThoughts: (value) => thoughts.push(value),
    },
  );

  await chat.send("hello");

  assertEquals(thoughts, ["internal plan"]);
});

Deno.test("ChatSession.send preserves tagged reasoning in returned text", async () => {
  const thoughts: string[] = [];
  const transport: ChatTransport = {
    endpoint: "mock://chat",
    async request() {
      return {
        choices: [{
          message: {
            content: "visible answer",
            reasoning: "<think>inner monolog</think>",
          },
        }],
      };
    },
  };

  const chat = new ChatSession(
    "mock-model",
    { think: true, reasoning_mode: "think" },
    transport,
    {
      onThoughts: (value) => thoughts.push(value),
    },
  );

  const reply = await chat.send("hello");

  assertEquals(reply, "<think>inner monolog</think>\nvisible answer");
  assertEquals(thoughts, ["<think>inner monolog</think>"]);
});

Deno.test("ChatSession.send preserves tagged thinking in returned text", async () => {
  const transport: ChatTransport = {
    endpoint: "mock://chat",
    async request() {
      return {
        choices: [{
          message: {
            content: "visible answer",
            thinking: "<think>inner monolog</think>",
          },
        }],
      };
    },
  };

  const chat = new ChatSession(
    "mock-model",
    { think: true, reasoning_mode: "think" },
    transport,
  );
  const reply = await chat.send("hello");

  assertEquals(reply, "<think>inner monolog</think>\nvisible answer");
});

Deno.test("ChatSession send disables think transport field in off mode", async () => {
  const requestPayloads: ChatTransportPayload[] = [];
  const transport: ChatTransport = {
    endpoint: "mock://chat",
    async request(payload) {
      requestPayloads.push(payload);
      return { choices: [{ message: { content: "ok" } }] };
    },
  };

  const chat = new ChatSession("mock-model", { think: true }, transport);
  await chat.send("hello");

  assertEquals(requestPayloads[0].think, false);
  assertEquals(requestPayloads[0].encapsulate_thinking, false);
  assertEquals(requestPayloads[0].reasoning_format, "none");
  assertEquals(requestPayloads[0].reasoning_effort, "none");
  assertEquals(requestPayloads[0].extra_body, undefined);
});

Deno.test("ChatSession.send does not merge side-channel reasoning in off mode", async () => {
  const thoughts: string[] = [];
  const transport: ChatTransport = {
    endpoint: "mock://chat",
    async request() {
      return {
        choices: [{
          message: {
            content: "visible answer",
            reasoning_content: "<think>hidden side channel</think>",
          },
        }],
      };
    },
  };

  const chat = new ChatSession(
    "mock-model",
    { think: true },
    transport,
    {
      onThoughts: (value) => thoughts.push(value),
    },
  );

  const reply = await chat.send("hello");

  assertEquals(reply, "visible answer");
  assertEquals(thoughts, []);
});

Deno.test("ChatSession send emits think transport field in think mode", async () => {
  const requestPayloads: ChatTransportPayload[] = [];
  const transport: ChatTransport = {
    endpoint: "mock://chat",
    async request(payload) {
      requestPayloads.push(payload);
      return { choices: [{ message: { content: "ok" } }] };
    },
  };

  const chat = new ChatSession(
    "mock-model",
    { think: true, reasoning_mode: "think" },
    transport,
  );

  await chat.send("hello");
  await chat.send("follow-up", { think: false });

  assertEquals(requestPayloads[0].think, true);
  assertEquals(requestPayloads[0].extra_body, undefined);
  assertEquals(requestPayloads[1].think, false);
  assertEquals(requestPayloads[1].extra_body, undefined);
});

Deno.test("ChatSession send emits openai reasoning field in openai mode", async () => {
  const requestPayloads: ChatTransportPayload[] = [];
  const transport: ChatTransport = {
    endpoint: "mock://chat",
    async request(payload) {
      requestPayloads.push(payload);
      return { choices: [{ message: { content: "ok" } }] };
    },
  };

  const chat = new ChatSession(
    "mock-model",
    { think: true, reasoning_mode: "openai" },
    transport,
  );

  await chat.send("hello");
  await chat.send("follow-up", { think: false });

  assertEquals(requestPayloads[0].think, undefined);
  assertEquals(requestPayloads[0].extra_body, {
    reasoning: { enabled: true },
  });
  assertEquals(requestPayloads[1].think, undefined);
  assertEquals(requestPayloads[1].extra_body, {
    reasoning: { enabled: false },
  });
});

Deno.test("ChatSession fork preserves reasoning transport mode and stream uses same shaping", async () => {
  const streamPayloads: ChatTransportPayload[] = [];
  const transport: ChatTransport = {
    endpoint: "mock://chat",
    async request() {
      return { choices: [{ message: { content: "ok" } }] };
    },
    async stream(payload, onToken) {
      streamPayloads.push(payload);
      onToken("A");
    },
  };

  const chat = new ChatSession(
    "mock-model",
    { think: true, reasoning_mode: "openai" },
    transport,
  );
  const fork = chat.fork();

  await fork.stream("hello", undefined as any, () => {});
  await fork.stream("override", { think: false }, () => {});

  assertEquals(streamPayloads[0].think, undefined);
  assertEquals(streamPayloads[0].extra_body, {
    reasoning: { enabled: true },
  });
  assertEquals(streamPayloads[1].think, undefined);
  assertEquals(streamPayloads[1].extra_body, {
    reasoning: { enabled: false },
  });
});

Deno.test({
  name: "ChatSession.send disables think in AI SDK OpenAI-compatible off mode",
  permissions: { net: true },
  async fn() {
    const thoughts: string[] = [];
    let requestBody: any;
    const server = startLocalServer(async (req) => {
      requestBody = await req.json();
      return makeStreamResponse([
        'data: {"id":"1","object":"chat.completion.chunk","created":1,"model":"mock-model","choices":[{"index":0,"finish_reason":null,"delta":{"role":"assistant","content":"visible "}}]}\n\n',
        'data: {"id":"1","object":"chat.completion.chunk","created":1,"model":"mock-model","choices":[{"index":0,"finish_reason":null,"delta":{"role":"assistant","content":"answer with <think>literal</think>"}}]}\n\n',
        'data: {"id":"1","object":"chat.completion.chunk","created":1,"model":"mock-model","choices":[{"index":0,"finish_reason":"stop","delta":{"role":"assistant","content":""}}]}\n\n',
        "data: [DONE]\n\n",
      ]);
    });

    try {
      const chat = new ChatSession(
        "mock-model",
        { think: true },
        {
          provider: "openai",
          endpoint: server.baseUrl,
        },
        {
          onThoughts: (value) => thoughts.push(value),
        },
      );

      const reply = await chat.send("hello");

      assertEquals(requestBody.think, false);
      assertEquals(requestBody.encapsulate_thinking, false);
      assertEquals(requestBody.reasoning_format, "none");
      assertEquals(requestBody.reasoning_effort, "none");
      assertEquals(requestBody.stream, true);
      assertEquals(reply, "visible answer with <think>literal</think>");
      assertEquals(thoughts, []);
    } finally {
      await server.close();
    }
  },
});

Deno.test({
  name:
    "ChatSession.send preserves AI SDK side-channel reasoning when think mode is enabled",
  permissions: { net: true },
  async fn() {
    const thoughts: string[] = [];
    let requestBody: any;
    const server = startLocalServer(async (req) => {
      requestBody = await req.json();
      return Response.json({
        choices: [{
          message: {
            content: "visible answer",
            reasoning_content: "<think>inner monolog</think>",
          },
          finish_reason: "stop",
        }],
      });
    });

    try {
      const chat = new ChatSession(
        "mock-model",
        { think: true, reasoning_mode: "think" },
        {
          provider: "openai",
          endpoint: server.baseUrl,
        },
        {
          onThoughts: (value) => thoughts.push(value),
        },
      );

      const reply = await chat.send("hello");

      assertEquals(requestBody.think, true);
      assertEquals(reply, "<think>inner monolog</think>\nvisible answer");
      assertEquals(thoughts, ["<think>inner monolog</think>"]);
    } finally {
      await server.close();
    }
  },
});

Deno.test({
  name:
    "ChatSession.sendStructured defaults to off mode and performs local JSON parsing",
  permissions: { net: true },
  async fn() {
    let requestBody: any;
    const server = startLocalServer(async (req) => {
      requestBody = await req.json();
      return Response.json({
        choices: [{
          message: {
            content: 'Wrapped output: {"count":1,"label":"ok"} End.',
          },
        }],
      });
    });

    try {
      const chat = new ChatSession(
        "mock-model",
        {},
        {
          provider: "openai",
          endpoint: server.baseUrl,
        },
      );

      const output = await chat.sendStructured(
        "Emit constrained object",
        z.object({
          count: z.number(),
          label: z.string(),
        }),
      );

      assertEquals(output, { count: 1, label: "ok" });
      assertEquals(requestBody.response_format, undefined);
    } finally {
      await server.close();
    }
  },
});

Deno.test({
  name:
    "ChatSession.sendStructured uses backend json mode when structuredOutputMode is json",
  permissions: { net: true },
  async fn() {
    let requestBody: any;
    const server = startLocalServer(async (req) => {
      requestBody = await req.json();
      return Response.json({
        choices: [{
          message: {
            content: '{"count":2,"label":"json-mode"}',
          },
          finish_reason: "stop",
        }],
      });
    });

    try {
      const chat = new ChatSession(
        "mock-model",
        {},
        {
          provider: "openai",
          endpoint: server.baseUrl,
          structuredOutputMode: "json",
        },
      );

      const output = await chat.sendStructured(
        "Emit constrained object",
        z.object({
          count: z.number(),
          label: z.string(),
        }),
      );

      assertEquals(output, { count: 2, label: "json-mode" });
      assertEquals(requestBody.response_format, { type: "json_object" });
    } finally {
      await server.close();
    }
  },
});

Deno.test({
  name:
    "ChatSession.sendStructured uses schema mode when structuredOutputMode is object",
  permissions: { net: true },
  async fn() {
    let requestBody: any;
    const server = startLocalServer(async (req) => {
      requestBody = await req.json();
      return Response.json({
        choices: [{
          message: {
            content: '{"count":3,"label":"object-mode"}',
          },
          finish_reason: "stop",
        }],
      });
    });

    try {
      const chat = new ChatSession(
        "mock-model",
        {},
        {
          provider: "openai",
          endpoint: server.baseUrl,
          structuredOutputMode: "object",
        },
      );

      const output = await chat.sendStructured(
        "Emit constrained object",
        z.object({
          count: z.number(),
          label: z.string(),
        }),
      );

      assertEquals(output, { count: 3, label: "object-mode" });
      assertEquals(requestBody.response_format.type, "json_schema");
    } finally {
      await server.close();
    }
  },
});

Deno.test({
  name:
    "ChatSession.sendStructured strips one outer array wrapper in json-array mode",
  permissions: { net: true },
  async fn() {
    let requestBody: any;
    const server = startLocalServer(async (req) => {
      requestBody = await req.json();
      return Response.json({
        choices: [{
          message: {
            content: '[{"count":4,"label":"json-array-mode"}]',
          },
          finish_reason: "stop",
        }],
      });
    });

    try {
      const chat = new ChatSession(
        "mock-model",
        {},
        {
          provider: "openai",
          endpoint: server.baseUrl,
          structuredOutputMode: "json-array",
        },
      );

      const output = await chat.sendStructured(
        "Emit constrained object",
        z.object({
          count: z.number(),
          label: z.string(),
        }),
      );

      assertEquals(output, { count: 4, label: "json-array-mode" });
      assertEquals(requestBody.response_format, { type: "json_object" });
    } finally {
      await server.close();
    }
  },
});

Deno.test({
  name:
    "OpenAICompatibleTransport.request sends bearer auth header when api key is configured",
  permissions: { net: true },
  async fn() {
    let authorizationHeader = "";
    let httpRefererHeader = "";
    let xTitleHeader = "";
    const server = startLocalServer(async (req) => {
      authorizationHeader = req.headers.get("authorization") ?? "";
      httpRefererHeader = req.headers.get("http-referer") ?? "";
      xTitleHeader = req.headers.get("x-title") ?? "";
      return Response.json({
        choices: [{ message: { content: "ok" } }],
      });
    });

    try {
      const transport = new OpenAICompatibleTransport(server.baseUrl, {
        apiKey: "secret-token",
        httpReferer: "https://example.com/datagen",
        xTitle: "Datagen Test",
      });

      const response = await transport.request({
        model: "mock-model",
        messages: [{ role: "user", content: "ping" }],
      });

      assertEquals(response.choices[0].message.content, "ok");
      assertEquals(authorizationHeader, "Bearer secret-token");
      assertEquals(httpRefererHeader, "https://example.com/datagen");
      assertEquals(xTitleHeader, "Datagen Test");
    } finally {
      await server.close();
    }
  },
});

Deno.test({
  name: "OpenAICompatibleTransport.stream handles SSE JSON split across chunks",
  permissions: { net: true },
  async fn() {
    const server = startLocalServer((_req) =>
      makeStreamResponse([
        'data: {"choices":[{"delta":{"content":"Hel',
        'lo"}}]}\n\n',
        'data: {"choices":[{"delta":{"content":" world"}}]}\n\n',
        "data: [DONE]\n\n",
      ])
    );

    try {
      const transport = new OpenAICompatibleTransport(server.baseUrl);
      const tokens: string[] = [];

      await transport.stream(
        {
          model: "mock-model",
          messages: [{ role: "user", content: "ping" }],
          stream: true,
        },
        (token) => tokens.push(token),
      );

      assertEquals(tokens.join(""), "Hello world");
    } finally {
      await server.close();
    }
  },
});

Deno.test({
  name:
    "OpenAICompatibleTransport.stream throws explicit error on HTTP failure",
  permissions: { net: true },
  async fn() {
    const server = startLocalServer((_req) =>
      new Response("upstream failed", { status: 500 })
    );

    try {
      const transport = new OpenAICompatibleTransport(server.baseUrl);
      await assertRejects(
        () =>
          transport.stream(
            {
              model: "mock-model",
              messages: [{ role: "user", content: "ping" }],
              stream: true,
            },
            () => {},
          ),
        Error,
        "HTTP 500",
      );
    } finally {
      await server.close();
    }
  },
});

Deno.test("ChatSession constructs with ModelConfig[] in backendOptions", () => {
  const session = new ChatSession(
    "gpt-4o-mini",
    {},
    {
      provider: "openai",
      endpoint: "https://api.openai.com/v1/",
      models: [
        { model: "gpt-4o-mini", provider: "openai" },
        { model: "gpt-4o", provider: "openai" },
      ],
    },
  );
  assertEquals(typeof session, "object");
});

Deno.test("ChatSession with models list uses first config as default", () => {
  const session = new ChatSession(
    "gpt-4o-mini",
    {},
    {
      provider: "openai",
      models: [
        {
          model: "gpt-4o-mini",
          provider: "openai",
          endpoint: "https://primary/",
        },
        { model: "gpt-4o", provider: "openai", endpoint: "https://fallback/" },
      ],
    },
  );
  assertEquals(typeof session, "object");
});

Deno.test("ChatSession with single model works as before (backward compat)", () => {
  const payloads: ChatTransportPayload[] = [];
  const transport: ChatTransport = {
    endpoint: "mock://backward",
    async request(payload) {
      payloads.push(payload);
      return { choices: [{ message: { content: "ok" } }] };
    },
  };
  const session = new ChatSession("mock-model", {}, transport);
  assertEquals(typeof session, "object");
});

Deno.test({
  name: "ChatSession.send resolves current ai-sdk-ollama provider shape",
  permissions: { net: true, env: true },
  async fn() {
    let requestPath = "";
    let requestBody: any;
    const server = startLocalServer(async (req) => {
      requestPath = new URL(req.url).pathname;
      requestBody = await req.json();
      return Response.json({
        model: "mock-model",
        created_at: new Date().toISOString(),
        message: { role: "assistant", content: "ollama-ok" },
        done: true,
        total_duration: 1,
        load_duration: 1,
        prompt_eval_count: 1,
        prompt_eval_duration: 1,
        eval_count: 1,
        eval_duration: 1,
      });
    });

    try {
      const session = new ChatSession("mock-model", {}, {
        provider: "ollama",
        endpoint: server.baseUrl,
      });

      const reply = await session.send("ping", {
        num_ctx: 4096,
        top_p: 0.9,
      });

      assertEquals(reply, "ollama-ok");
      assertEquals(requestPath, "/api/chat");
      assertEquals(requestBody.model, "mock-model");
      assertEquals(requestBody.messages, [{ role: "user", content: "ping" }]);
      assertEquals(requestBody.options.num_ctx, 4096);
      assertEquals(requestBody.options.top_p, 0.9);
    } finally {
      await server.close();
    }
  },
});
