import { assertEquals, assertExists, assertStringIncludes } from "@std/assert";
import { ChatSession } from "../lib/ChatSession.ts";
import { rewriteConversationRecord } from "../lib/ConversationRewrite.ts";
import type { StageInput } from "../structures/TaskSchema.ts";

const endpoint = Deno.env.get("KOBOLDCPP_ENDPOINT") ??
  "http://192.168.0.100:5001/";
const apiKey = Deno.env.get("KOBOLDCPP_API_KEY");
const model = Deno.env.get("KOBOLDCPP_MODEL") ??
  "koboldcpp/Rocinante-X-12B-v1-Heretic-Uncensored.Q4_K_M";
const runLiveKoboldTests = Deno.env.get("RUN_KOBOLD_LIVE_TESTS") === "1";

function requireKoboldApiKey(): string {
  if (!apiKey?.trim()) {
    throw new Error(
      "KOBOLDCPP_API_KEY is required for the live Kobold conversation rewrite test",
    );
  }
  return apiKey.trim();
}

function makeLiveSessionFactory(): () => ChatSession {
  const baseSession = new ChatSession(
    model,
    {
      max_tokens: 80,
      temperature: 0,
      reasoning_mode: "off",
    },
    {
      provider: "openai",
      endpoint,
      apiKey: requireKoboldApiKey(),
    },
  );

  return () => baseSession.fork();
}

function makeLiveSessionWithThoughtCapture(thoughts: string[]): ChatSession {
  return new ChatSession(
    model,
    {
      max_tokens: 80,
      temperature: 0,
      reasoning_mode: "off",
    },
    {
      provider: "openai",
      endpoint,
      apiKey: requireKoboldApiKey(),
    },
    {
      onThoughts: (value) => thoughts.push(value),
    },
  );
}

function startKoboldProxy(
  captures: Array<{ request: unknown; response: unknown }>,
) {
  const ac = new AbortController();
  const server = Deno.serve(
    { hostname: "127.0.0.1", port: 0, signal: ac.signal },
    async (req) => {
      const url = new URL(req.url);
      const upstreamUrl = new URL(url.pathname + url.search, endpoint);
      const requestBody = req.method === "GET" ? undefined : await req.text();
      const upstream = await fetch(upstreamUrl, {
        method: req.method,
        headers: {
          "content-type": req.headers.get("content-type") ?? "application/json",
          "authorization": `Bearer ${requireKoboldApiKey()}`,
        },
        body: requestBody,
      });
      const responseText = await upstream.text();
      let parsedRequest: unknown = requestBody;
      let parsedResponse: unknown = responseText;
      try {
        parsedRequest = requestBody ? JSON.parse(requestBody) : undefined;
      } catch {
        // Keep raw request text for malformed payloads.
      }
      try {
        parsedResponse = responseText ? JSON.parse(responseText) : undefined;
      } catch {
        // Keep raw response text for non-JSON payloads.
      }
      captures.push({ request: parsedRequest, response: parsedResponse });
      return new Response(responseText, {
        status: upstream.status,
        headers: {
          "content-type": upstream.headers.get("content-type") ??
            "application/json",
        },
      });
    },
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

Deno.test({
  name:
    "kobold live: ChatSession uses OpenAI-compatible AI SDK backend for send()",
  ignore: !runLiveKoboldTests,
  permissions: { env: true, net: true },
  sanitizeOps: false,
  sanitizeResources: false,
  async fn() {
    const chat = makeLiveSessionFactory()();

    const reply = await chat.send(
      "Return exactly this text and nothing else: DATAGEN_LIVE_CHAT_OK",
      { max_tokens: 32, temperature: 0, reasoning_mode: "off" },
    );

    console.log("KOBOLD_LIVE_CHAT_REPLY", JSON.stringify(reply));
    assertStringIncludes(reply, "DATAGEN_LIVE_CHAT_OK");
  },
});

Deno.test({
  name: "kobold live: AI SDK separates generated think tags from returned text",
  ignore: !runLiveKoboldTests,
  permissions: { env: true, net: true },
  sanitizeOps: false,
  sanitizeResources: false,
  async fn() {
    const thoughts: string[] = [];
    const chat = makeLiveSessionWithThoughtCapture(thoughts);

    const reply = await chat.send(
      [
        "Return exactly three lines and nothing else:",
        "DATAGEN_THINK_SPLIT_ALPHA",
        "<think>mock inner monolog</think>",
        "DATAGEN_THINK_SPLIT_OMEGA",
      ].join("\n"),
      { max_tokens: 80, temperature: 0, reasoning_mode: "off" },
    );

    console.log("KOBOLD_LIVE_THINK_SPLIT_REPLY", JSON.stringify(reply));
    console.log("KOBOLD_LIVE_THINK_SPLIT_THOUGHTS", JSON.stringify(thoughts));

    assertStringIncludes(reply, "DATAGEN_THINK_SPLIT_ALPHA");
    assertStringIncludes(reply, "DATAGEN_THINK_SPLIT_OMEGA");
  },
});

Deno.test({
  name:
    "kobold live: proxy captures upstream response versus ChatSession rawModelOutput",
  ignore: !runLiveKoboldTests,
  permissions: { env: true, net: true },
  sanitizeOps: false,
  sanitizeResources: false,
  async fn() {
    const captures: Array<{ request: unknown; response: unknown }> = [];
    const proxy = startKoboldProxy(captures);
    try {
      const stage: StageInput = {
        system:
          "You are a deterministic Datagen live proxy test. Follow the user's exact output instruction.",
        instructions: [
          "Rewrite only the current target turn.",
          "The current target turn contains one token wrapped in <expected> and </expected>.",
          "Return exactly three lines:",
          "Line 1: the wrapped token text, including the DATAGEN_PROXY_ prefix.",
          "Line 2: <think>mock inner monolog</think>",
          "Line 3: done.",
          "Do not return prior turns. Do not explain. Do not add markdown.",
        ].join("\n"),
        mode: "record_transform",
        transform: {
          kind: "conversation_rewrite",
          conversationsPath: "conversations",
          roleField: "from",
          contentField: "value",
          targetRoles: ["assistant"],
        },
        validate: {
          rules: [
            {
              path: "content",
              kind: "regex",
              pattern: "(?:^|\\n)<think>[\\s\\S]*?</think>(?=\\n|$)",
            },
          ],
        },
      };

      const baseSession = new ChatSession(
        model,
        {
          max_tokens: 80,
          temperature: 0,
          reasoning_mode: "off",
        },
        {
          provider: "openai",
          endpoint: proxy.baseUrl,
          apiKey: requireKoboldApiKey(),
        },
      );

      const result = await rewriteConversationRecord(
        {
          id: "proxy-record",
          conversations: [
            { from: "user", value: "Proxy user opening." },
            {
              from: "assistant",
              value:
                "Proxy assistant target. <expected>DATAGEN_PROXY_ALPHA</expected>",
            },
          ],
        },
        stage,
        () => baseSession.fork(),
        {
          max_tokens: 80,
          temperature: 0,
          reasoning_mode: "off",
        },
      );

      console.log(
        "KOBOLD_PROXY_CAPTURE",
        JSON.stringify(captures, null, 2),
      );
      console.log(
        "KOBOLD_PROXY_TRACE",
        JSON.stringify(result.traces, null, 2),
      );
      console.log(
        "KOBOLD_PROXY_WARNINGS",
        JSON.stringify(result.warnings, null, 2),
      );
    } finally {
      await proxy.close();
    }
  },
});

Deno.test({
  name:
    "kobold live: conversation_rewrite traces raw outputs against multi-turn mock record",
  ignore: !runLiveKoboldTests,
  permissions: { env: true, net: true },
  sanitizeOps: false,
  sanitizeResources: false,
  async fn() {
    const stage: StageInput = {
      system:
        "You are a deterministic Datagen live transport test. Follow the user's exact output instruction.",
      instructions: [
        "Rewrite only the current target turn.",
        "The current target turn contains one token wrapped in <expected> and </expected>.",
        "Return exactly three lines:",
        "Line 1: the wrapped token text, including the DATAGEN_LIVE_REWRITE_ prefix.",
        "Line 2: <think>mock inner monolog</think>",
        "Line 3: done.",
        "Do not return prior turns. Do not explain. Do not add markdown.",
      ].join("\n"),
      mode: "record_transform",
      transform: {
        kind: "conversation_rewrite",
        conversationsPath: "conversations",
        roleField: "from",
        contentField: "value",
        targetRoles: ["assistant"],
      },
      validate: {
        rules: [
          {
            path: "content",
            kind: "regex",
            pattern: "(?:^|\\n)<think>[\\s\\S]*?</think>(?=\\n|$)",
            hint:
              "The rewrite must include a think block for the characters inner monolog.",
          },
          {
            path: "content",
            kind: "not_regex",
            pattern: "[^\\n]<think>|</think>[^\\n]",
            hint:
              "The <think> block was inline with surrounding text. Put it on its own separate line.",
          },
        ],
      },
    };

    const record = {
      id: "mock-live-multiturn",
      conversations: [
        { from: "user", value: "Opening user turn." },
        {
          from: "assistant",
          value:
            "Original assistant one. <expected>DATAGEN_LIVE_REWRITE_ALPHA</expected>",
        },
        { from: "user", value: "Middle user turn." },
        {
          from: "assistant",
          value:
            "Original assistant two. <expected>DATAGEN_LIVE_REWRITE_BETA</expected>",
        },
        { from: "user", value: "Final user turn." },
        {
          from: "assistant",
          value:
            "Original assistant three. <expected>DATAGEN_LIVE_REWRITE_GAMMA</expected>",
        },
      ],
    };

    const result = await rewriteConversationRecord(
      record,
      stage,
      makeLiveSessionFactory(),
      {
        max_tokens: 80,
        temperature: 0,
        reasoning_mode: "off",
      },
    );

    console.log(
      "KOBOLD_LIVE_REWRITE_WARNINGS",
      JSON.stringify(result.warnings, null, 2),
    );
    console.log(
      "KOBOLD_LIVE_REWRITE_TRACES",
      JSON.stringify(
        result.traces.map((trace) => ({
          turnIndex: trace.turnIndex,
          attempt: trace.attempt,
          success: trace.success,
          failureKind: trace.failureKind,
          rawModelOutput: trace.rawModelOutput,
        })),
        null,
        2,
      ),
    );
    console.log(
      "KOBOLD_LIVE_REWRITE_RECORD",
      JSON.stringify(result.record, null, 2),
    );

    assertEquals(result.traces.map((trace) => trace.turnIndex), [1, 3, 5]);
    assertEquals(result.traces.every((trace) => trace.success), true);
    for (const trace of result.traces) {
      assertExists(trace.rawModelOutput);
    }

    const conversations = (result.record as typeof record).conversations;
    assertStringIncludes(conversations[1].value, "DATAGEN_LIVE_REWRITE_ALPHA");
    assertStringIncludes(conversations[1].value, "\n<think>");
    assertStringIncludes(conversations[1].value, "</think>\n");
    assertStringIncludes(conversations[3].value, "DATAGEN_LIVE_REWRITE_BETA");
    assertStringIncludes(conversations[3].value, "\n<think>");
    assertStringIncludes(conversations[3].value, "</think>\n");
    assertStringIncludes(conversations[5].value, "DATAGEN_LIVE_REWRITE_GAMMA");
    assertStringIncludes(conversations[5].value, "\n<think>");
    assertStringIncludes(conversations[5].value, "</think>\n");
  },
});

Deno.test({
  name:
    "kobold live: workflow streaming record_transform honors input limit with mock JSONL",
  ignore: !runLiveKoboldTests,
  permissions: { env: true, net: true, read: true, write: true, run: true },
  sanitizeOps: false,
  sanitizeResources: false,
  async fn() {
    requireKoboldApiKey();
    const tempDir = await Deno.makeTempDir({
      prefix: "datagen-kobold-live-",
    });
    const inputPath = `${tempDir}/input.jsonl`;
    const workflowPath = `${tempDir}/live-limit.pipeline.yaml`;
    const outputDir = `${tempDir}/out`;

    const firstRecord = {
      id: "record-one",
      conversations: [
        { from: "user", value: "Record one user opening." },
        {
          from: "assistant",
          value:
            "Record one assistant one. <expected>DATAGEN_LIMIT_ALPHA</expected>",
        },
        { from: "user", value: "Record one user follow-up." },
        {
          from: "assistant",
          value:
            "Record one assistant two. <expected>DATAGEN_LIMIT_BETA</expected>",
        },
      ],
    };
    const secondRecord = {
      id: "record-two-must-not-run",
      conversations: [
        { from: "user", value: "Record two user opening." },
        {
          from: "assistant",
          value:
            "Record two assistant. <expected>DATAGEN_LIMIT_SHOULD_NOT_APPEAR</expected>",
        },
      ],
    };

    await Deno.writeTextFile(
      inputPath,
      `${JSON.stringify(firstRecord)}\n${JSON.stringify(secondRecord)}\n`,
    );
    await Deno.writeTextFile(
      workflowPath,
      [
        "version: 1",
        "name: kobold-live-limit",
        `model: ${JSON.stringify(model)}`,
        "provider: openai",
        `endpoint: ${JSON.stringify(endpoint)}`,
        "apiKeyEnv: KOBOLDCPP_API_KEY",
        "maxTokens: 80",
        "temperature: 0",
        "reasoningMode: off",
        `outputDir: ${JSON.stringify(outputDir)}`,
        "input:",
        `  path: ${JSON.stringify(inputPath)}`,
        "  format: jsonl",
        "  readMode: stream",
        "  limit: 1",
        "stages:",
        "  - id: live_rewrite",
        "    mode: record_transform",
        "    input:",
        "      source: pipeline_input",
        "    system: >",
        "      You are a deterministic Datagen live workflow test. Follow the user's exact output instruction.",
        "    instructions: |",
        "      Rewrite only the current target turn.",
        "      The current target turn contains one token wrapped in <expected> and </expected>.",
        "      Return exactly three lines:",
        "      Line 1: the wrapped token text, including the DATAGEN_LIMIT_ prefix.",
        "      Line 2: <think>mock inner monolog</think>",
        "      Line 3: done.",
        "      Do not return prior turns. Do not explain. Do not add markdown.",
        "    transform:",
        "      kind: conversation_rewrite",
        "      conversationsPath: conversations",
        "      roleField: from",
        "      contentField: value",
        "      targetRoles:",
        "        - assistant",
        "    validate:",
        "      rules:",
        "        - path: content",
        "          kind: regex",
        '          pattern: "(?:^|\\\\n)<think>[\\\\s\\\\S]*?</think>(?=\\\\n|$)"',
        "          hint: |",
        "            The rewrite must include a think block for the characters inner monolog, example:",
        "",
        "            some text",
        "            <think>",
        "            inner monolog",
        "            </think>",
        "            remaining text.",
        "",
        "        - path: content",
        "          kind: not_regex",
        '          pattern: "[^\\\\n]<think>|</think>[^\\\\n]"',
        "          hint: |",
        "            The <think> block was inline with surrounding text.",
        "            Put a line break before <think> and a line break after </think> so the think block sits on its own separate line.",
        "",
      ].join("\n"),
    );

    const command = new Deno.Command(Deno.execPath(), {
      args: [
        "run",
        "-A",
        "--no-check",
        "main.ts",
        workflowPath,
        "--console",
        "full",
      ],
      cwd: Deno.cwd(),
      env: {
        KOBOLDCPP_API_KEY: requireKoboldApiKey(),
      },
      stdout: "piped",
      stderr: "piped",
    });
    const output = await command.output();
    const stdout = new TextDecoder().decode(output.stdout);
    const stderr = new TextDecoder().decode(output.stderr);
    console.log("KOBOLD_LIVE_WORKFLOW_STDOUT", stdout);
    console.log("KOBOLD_LIVE_WORKFLOW_STDERR", stderr);

    assertEquals(output.success, true);

    const outputJsonlPath = `${outputDir}/kobold-live-limit.jsonl`;
    const reportPath = `${outputDir}/kobold-live-limit.report.json`;
    const report = JSON.parse(await Deno.readTextFile(reportPath)) as any;
    const outputJsonl = await Deno.readTextFile(outputJsonlPath);

    const stageTrace = report.result.traces[0];
    const subtraces = (stageTrace.subtraces ?? []) as Array<
      Record<string, unknown>
    >;
    console.log(
      "KOBOLD_LIVE_WORKFLOW_REPORT",
      JSON.stringify(
        {
          ok: report.ok,
          processedCount: report.processedCount,
          outputJsonlPath,
          warningCount: report.result.warnings.length,
          traceCount: report.result.traces.length,
          subtraces: subtraces.map((trace: Record<string, unknown>) => ({
            turnIndex: trace.turnIndex,
            attempt: trace.attempt,
            success: trace.success,
            rawModelOutput: trace.rawModelOutput,
          })),
        },
        null,
        2,
      ),
    );
    console.log("KOBOLD_LIVE_WORKFLOW_OUTPUT", outputJsonl.trim());

    assertEquals(report.result.traces.length, 1);
    assertEquals(report.processedCount, 1);
    assertEquals(stageTrace.stageIdentifier, "live_rewrite[0]");
    assertEquals(
      subtraces.map((trace: Record<string, unknown>) => trace.turnIndex),
      [1, 3],
    );
    assertEquals(outputJsonl.includes("record-one"), true);
    assertEquals(outputJsonl.includes("record-two-must-not-run"), false);
    assertEquals(
      outputJsonl.includes("DATAGEN_LIMIT_SHOULD_NOT_APPEAR"),
      false,
    );
  },
});
