import { assertEquals, assertRejects, assertStringIncludes } from "@std/assert";
import { relative } from "@std/path";
import { executeWorkflowFile } from "../lib/WorkflowRuntime.ts";

function collectObjectKeys(
  value: unknown,
  keys = new Set<string>(),
): Set<string> {
  if (!value || typeof value !== "object") return keys;
  if (Array.isArray(value)) {
    for (const item of value) collectObjectKeys(item, keys);
    return keys;
  }
  for (const [key, child] of Object.entries(value)) {
    keys.add(key);
    collectObjectKeys(child, keys);
  }
  return keys;
}

function startLocalServer(
  handler: (req: Request) => Response | Promise<Response>,
): { baseUrl: string; close: () => Promise<void> } {
  const controller = new AbortController();
  const server = Deno.serve(
    { hostname: "127.0.0.1", port: 0, signal: controller.signal },
    async (req) => {
      const requestClone = req.clone();
      const response = await handler(req);
      return await maybeConvertJsonChatCompletionToSse(requestClone, response);
    },
  );
  const addr = server.addr as Deno.NetAddr;

  return {
    baseUrl: `http://${addr.hostname}:${addr.port}/`,
    close: async () => {
      controller.abort();
      await server.finished.catch(() => {});
    },
  };
}

async function maybeConvertJsonChatCompletionToSse(
  req: Request,
  response: Response,
): Promise<Response> {
  if (!response.ok) return response;

  let payload: unknown;
  try {
    payload = await req.json();
  } catch {
    return response;
  }

  if (
    !payload || typeof payload !== "object" ||
    (payload as { stream?: unknown }).stream !== true
  ) {
    return response;
  }

  let body: unknown;
  try {
    body = await response.clone().json();
  } catch {
    return response;
  }

  const message = (body as {
    choices?: Array<{ message?: Record<string, unknown> }>;
  })?.choices?.[0]?.message;
  const content = typeof message?.content === "string" ? message.content : "";
  const encoder = new TextEncoder();
  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      if (content.length > 0) {
        controller.enqueue(
          encoder.encode(
            `data: ${
              JSON.stringify({
                choices: [{ delta: { content } }],
              })
            }\n\n`,
          ),
        );
      }
      controller.enqueue(encoder.encode("data: [DONE]\n\n"));
      controller.close();
    },
  });

  return new Response(stream, {
    headers: {
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache",
    },
  });
}

Deno.test({
  name: "main.ts runs a pipeline end-to-end and writes output report",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    let lastPrompt = "";
    let authHeader = "";
    let httpRefererHeader = "";
    let xTitleHeader = "";
    const server = startLocalServer(async (req) => {
      if (!req.url.endsWith("/v1/chat/completions")) {
        return new Response("not found", { status: 404 });
      }

      authHeader = req.headers.get("authorization") ?? "";
      httpRefererHeader = req.headers.get("http-referer") ?? "";
      xTitleHeader = req.headers.get("x-title") ?? "";
      const payload = await req.json();
      const messages = payload.messages ?? [];
      const userMessage = messages[messages.length - 1];
      lastPrompt = userMessage?.content ?? "";

      return Response.json({
        choices: [
          {
            message: {
              content: JSON.stringify({ records: [{ id: 1 }] }),
            },
            finish_reason: "stop",
          },
        ],
      });
    });

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const reportPath = await Deno.makeTempFile({ suffix: ".run.json" });
    const outputDir = await Deno.makeTempDir({ prefix: "datagen-output-" });

    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: integration-run
model: yaml-model
endpoint: ${server.baseUrl}
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: seed
    instructions: Generate one record
    constrain:
      type: object
      shape:
        records:
          type: array
          items:
            type: object
            shape:
              id:
                type: number
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
          "--context",
          '{"tenant":"acme"}',
          "--out",
          reportPath,
        ],
        env: {
          DATAGEN_MODEL: "",
        },
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout).trim();
      const report = JSON.parse(stdout);
      const writtenReport = JSON.parse(await Deno.readTextFile(reportPath));

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(report.model, "yaml-model");
      assertEquals(report.pipeline.name, "integration-run");
      assertEquals(report.result.outputsByStage.seed, { records: [{ id: 1 }] });
      assertEquals(writtenReport.ok, true);
      assertStringIncludes(report.outputJsonlPath, "integration-run.jsonl");
      const jsonlText = await Deno.readTextFile(
        `${outputDir}/integration-run.jsonl`,
      );
      assertEquals(jsonlText.trim(), JSON.stringify({ records: [{ id: 1 }] }));
      assertEquals(authHeader, "");
      assertEquals(httpRefererHeader, "");
      assertEquals(xTitleHeader, "");
      assertStringIncludes(lastPrompt, "Initial Context (JSON):");
      assertStringIncludes(lastPrompt, '"tenant": "acme"');
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(reportPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts applies pipeline-level completion settings when CLI does not override them",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    let lastPayload: Record<string, unknown> | undefined;
    const server = startLocalServer(async (req) => {
      lastPayload = await req.json();
      return Response.json({
        choices: [
          {
            message: {
              content: JSON.stringify([{ id: 1 }]),
            },
          },
        ],
      });
    });

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-pipeline-completion-",
    });

    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: pipeline-completion-run
model: yaml-model
endpoint: ${server.baseUrl}
maxTokens: 2048
temperature: 1.5
numCtx: 12288
topP: 0.91
topK: 42
minP: 0.07
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: seed
    instructions: Generate one record
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout).trim();
      const report = JSON.parse(stdout);

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(lastPayload?.max_tokens, 2048);
      assertEquals(lastPayload?.temperature, 1.5);
      assertEquals(lastPayload?.num_ctx, 12288);
      assertEquals(lastPayload?.top_p, 0.91);
      assertEquals(lastPayload?.top_k, 42);
      assertEquals(lastPayload?.min_p, 0.07);
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts rejects negative --top-k values",
  permissions: { read: true, run: true, env: true },
  async fn() {
    const output = await new Deno.Command(Deno.execPath(), {
      args: [
        "run",
        "--allow-read",
        "--allow-env",
        "--allow-sys=hostname",
        "main.ts",
        "--top-k",
        "-1",
      ],
      stdout: "piped",
      stderr: "piped",
    }).output();

    const stderr = new TextDecoder().decode(output.stderr);
    assertEquals(output.code, 2);
    assertStringIncludes(
      stderr,
      "Invalid value for --top-k. Expected integer >= 0",
    );
  },
});

Deno.test({
  name:
    "main.ts rejects generated history when CLI parallelism is greater than one",
  permissions: { read: true, write: true, run: true, env: true },
  async fn() {
    const pipelinePath = await Deno.makeTempFile({
      suffix: ".pipeline.yaml",
    });
    const reportPath = await Deno.makeTempFile({ suffix: ".report.json" });
    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: invalid-history-parallelism
model: test-model
stages:
  - name: generate
    mode: iter
    instructions: Generate sequentially
    includeHistory: true
    parallelism: 2
`,
      );
      const output = await new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "-A",
          "main.ts",
          pipelinePath,
          "--parallelism",
          "2",
          "--out",
          reportPath,
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();

      assertEquals(output.code, 2);
      const report = JSON.parse(await Deno.readTextFile(reportPath));
      assertEquals(report.errorType, "PipelineValidationError");
      assertStringIncludes(
        report.error.message,
        "includeHistory requires sequential execution",
      );
    } finally {
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(reportPath).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts allows a high CLI parallelism cap for sequential generated history",
  permissions: { read: true, write: true, run: true, env: true },
  async fn() {
    const pipelinePath = await Deno.makeTempFile({
      suffix: ".pipeline.yaml",
    });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-history-cap-",
    });
    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: valid-history-parallelism-cap
model: test-model
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: sequential_lua
    mode: lua
    instructions: Run sequentially
    includeHistory: true
    lua:
      source: inline
      code: return { ok = true }
`,
      );
      const output = await new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "-A",
          "main.ts",
          pipelinePath,
          "--parallelism",
          "8",
          "--console",
          "quiet",
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();

      assertEquals(output.code, 0);
    } finally {
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts rejects synthetic stage history for conversation_rewrite",
  permissions: { read: true, write: true, run: true, env: true },
  async fn() {
    const pipelinePath = await Deno.makeTempFile({
      suffix: ".pipeline.yaml",
    });
    const reportPath = await Deno.makeTempFile({ suffix: ".report.json" });
    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: invalid-rewrite-history
model: test-model
input:
  path: unused.jsonl
  format: jsonl
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite the target
    history:
      - role: system
        content: Synthetic rewrite context
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles: [gpt]
`,
      );
      const output = await new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "-A",
          "main.ts",
          pipelinePath,
          "--out",
          reportPath,
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();

      assertEquals(output.code, 2);
      const report = JSON.parse(await Deno.readTextFile(reportPath));
      assertEquals(report.errorType, "PipelineValidationError");
      assertStringIncludes(
        report.error.message,
        "history is not supported for conversation_rewrite",
      );
    } finally {
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(reportPath).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts repeats non-streaming workflows and appends each final output to JSONL",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    let callCount = 0;
    const server = startLocalServer(async (_req) => {
      callCount++;
      return Response.json({
        choices: [
          {
            message: {
              content: JSON.stringify({ run: callCount }),
            },
            finish_reason: "stop",
          },
        ],
      });
    });

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-repeat-run-",
    });

    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: repeat-run
model: yaml-model
endpoint: ${server.baseUrl}
repeat: 3
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: seed
    instructions: Generate one record
    constrain:
      type: object
      shape:
        run:
          type: number
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout).trim();
      const report = JSON.parse(stdout);
      const jsonlText = await Deno.readTextFile(
        `${outputDir}/repeat-run.jsonl`,
      );

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(report.repeatCount, 3);
      assertEquals(report.completedRepeats, 3);
      assertEquals(report.result.outputsByStage.seed, [
        { run: 1 },
        { run: 2 },
        { run: 3 },
      ]);
      assertEquals(report.result.stageMeta.seed.sampleCount, 3);
      assertEquals(report.result.stageMeta.seed.successCount, 3);
      assertEquals(report.result.stageMeta.seed.failureCount, 0);
      assertEquals(report.result.stageMeta.seed.warningCount, 0);
      assertEquals(report.result.stageMeta.seed.successRatePct, 100);
      assertEquals(report.result.stageMeta.seed.failureRatePct, 0);
      assertEquals(report.result.stageMeta.seed.warningRatePct, 0);
      assertEquals(jsonlText.trim().split("\n"), [
        JSON.stringify({ run: 1 }),
        JSON.stringify({ run: 2 }),
        JSON.stringify({ run: 3 }),
      ]);
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts resets generated Lua history for every workflow repeat",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const seenMessageCounts: number[] = [];
    let callCount = 0;
    const server = startLocalServer(async (req) => {
      callCount++;
      const payload = await req.json();
      const messages = Array.isArray(payload.messages) ? payload.messages : [];
      seenMessageCounts.push(messages.length);
      return Response.json({
        choices: [
          {
            message: {
              content: `repeat-${callCount}`,
            },
          },
        ],
      });
    });

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-repeat-lua-history-",
    });

    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: repeat-lua-history-run
model: yaml-model
endpoint: ${server.baseUrl}
repeat: 2
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - id: lua_stage
    mode: lua
    instructions: Run lua
    includeHistory: true
    lua:
      source: inline
      code: |
        local first = LLM.generate("Emit the first short token"):await()
        local second = LLM.generate("Emit the second short token"):await()
        return { first = first, second = second }
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const report = JSON.parse(new TextDecoder().decode(output.stdout).trim());

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(seenMessageCounts, [2, 4, 2, 4]);
      const persistedKeys = collectObjectKeys(report);
      assertEquals(persistedKeys.has("messages"), false);
      assertEquals(persistedKeys.has("messageHistory"), false);
      assertEquals(persistedKeys.has("newMessages"), false);
      const datasetRecords = (await Deno.readTextFile(report.outputJsonlPath))
        .trim().split("\n").map((line: string) => JSON.parse(line));
      const datasetKeys = collectObjectKeys(datasetRecords);
      assertEquals(datasetKeys.has("messages"), false);
      assertEquals(datasetKeys.has("messageHistory"), false);
      assertEquals(datasetKeys.has("newMessages"), false);
      assertEquals(report.result.outputsByStage.lua_stage, [
        { first: "repeat-1", second: "repeat-2" },
        { first: "repeat-3", second: "repeat-4" },
      ]);
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts repeats workflows with array final outputs and preserves flat JSONL shape",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    let seedCallCount = 0;
    const server = startLocalServer(async (req) => {
      const payload = await req.json();
      const messages = payload.messages ?? [];
      const userMessage = messages[messages.length - 1];
      const prompt = userMessage?.content ?? "";
      const fullPrompt = messages.map((message: { content?: string }) =>
        message.content ?? ""
      ).join("\n");

      if (fullPrompt.includes("Emit array")) {
        seedCallCount++;
        return Response.json({
          choices: [
            {
              message: {
                // Non-object constrain schemas are enveloped as `{ value }` by
                // the structured-output path.
                content: JSON.stringify({ value: [{ id: seedCallCount }] }),
              },
              finish_reason: "stop",
            },
          ],
        });
      }

      const match = /"id":\s*(\d+)/.exec(prompt);
      const id = Number(match?.[1] ?? "0");
      return Response.json({
        choices: [
          {
            message: {
              content: JSON.stringify({ id, normalized: true }),
            },
            finish_reason: "stop",
          },
        ],
      });
    });

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-repeat-array-",
    });

    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: repeat-array-run
model: yaml-model
endpoint: ${server.baseUrl}
repeat: 2
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: seed
    instructions: Emit array
    constrain:
      type: array
      items:
        type: object
        shape:
          id:
            type: number
  - name: normalize
    mode: iter
    instructions: Normalize one record
    constrain:
      type: object
      shape:
        id:
          type: number
        normalized:
          type: boolean
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout).trim();
      const stderr = new TextDecoder().decode(output.stderr).trim();
      assertEquals(
        output.code,
        0,
        `subprocess failed\nstdout:\n${stdout}\nstderr:\n${stderr}`,
      );
      const report = JSON.parse(stdout);
      assertEquals(report.ok, true);
      const jsonlText = await Deno.readTextFile(report.outputJsonlPath);
      assertEquals(report.result.outputsByStage.normalize, [
        [{ id: 1, normalized: true }],
        [{ id: 2, normalized: true }],
      ]);
      assertEquals(jsonlText.trim().split("\n"), [
        JSON.stringify({ id: 1, normalized: true }),
        JSON.stringify({ id: 2, normalized: true }),
      ]);
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts includes per-stage warning and success percentages in stageMeta",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const server = startLocalServer(async (_req) =>
      Response.json({
        choices: [
          {
            message: {
              content: JSON.stringify({ content: "hello" }),
            },
          },
        ],
      })
    );

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-stage-meta-",
    });

    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: stage-meta-run
model: yaml-model
endpoint: ${server.baseUrl}
repeat: 2
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: validate
    instructions: Emit object
    validate:
      onFailure: warn
      rules:
        - path: content
          kind: contains
          value: "<reasoning>"
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const report = JSON.parse(new TextDecoder().decode(output.stdout).trim());

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(report.result.stageMeta.validate.sampleCount, 2);
      assertEquals(report.result.stageMeta.validate.successCount, 2);
      assertEquals(report.result.stageMeta.validate.failureCount, 0);
      assertEquals(report.result.stageMeta.validate.warningCount, 2);
      assertEquals(report.result.stageMeta.validate.successRatePct, 100);
      assertEquals(report.result.stageMeta.validate.failureRatePct, 0);
      assertEquals(report.result.stageMeta.validate.warningRatePct, 100);
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts keeps reasoningMode config compatible without transport-specific payload shaping",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const seenPayloads: Array<Record<string, unknown>> = [];
    const server = startLocalServer(async (req) => {
      seenPayloads.push(await req.json());
      return Response.json({
        choices: [
          {
            message: {
              content: JSON.stringify({ ok: true }),
            },
          },
        ],
      });
    });

    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-reasoning-mode-",
    });
    const pipelinePaths = await Promise.all([
      Deno.makeTempFile({ suffix: ".pipeline.yaml" }),
      Deno.makeTempFile({ suffix: ".pipeline.yaml" }),
      Deno.makeTempFile({ suffix: ".pipeline.yaml" }),
      Deno.makeTempFile({ suffix: ".pipeline.yaml" }),
    ]);

    try {
      await Deno.writeTextFile(
        pipelinePaths[0],
        `
name: reasoning-think
model: yaml-model
endpoint: ${server.baseUrl}
reasoningMode: think
reasoningEffort: high
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: seed
    instructions: Generate one record
    reasoning: true
`,
      );
      await Deno.writeTextFile(
        pipelinePaths[1],
        `
name: reasoning-openai
model: yaml-model
endpoint: ${server.baseUrl}
reasoningMode: openai
reasoningEffort: low
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: seed
    instructions: Generate one record
    reasoning: true
`,
      );
      await Deno.writeTextFile(
        pipelinePaths[2],
        `
name: reasoning-implicit-off
model: yaml-model
endpoint: ${server.baseUrl}
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: seed
    instructions: Generate one record
    reasoning: true
`,
      );
      await Deno.writeTextFile(
        pipelinePaths[3],
        `
name: reasoning-explicit-off
model: yaml-model
endpoint: ${server.baseUrl}
reasoningMode: off
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: seed
    instructions: Generate one record
    reasoning: true
`,
      );

      for (const pipelinePath of pipelinePaths) {
        const command = new Deno.Command(Deno.execPath(), {
          args: [
            "run",
            "--allow-read",
            "--allow-write",
            "--allow-net",
            "--allow-env",
            "--allow-sys=hostname",
            "main.ts",
            "--console",
            "full",
            pipelinePath,
          ],
          stdout: "piped",
          stderr: "piped",
        });
        const output = await command.output();
        assertEquals(output.code, 0);
      }

      assertEquals(seenPayloads[0].think, true);
      assertEquals(seenPayloads[0].reasoning_effort, "high");
      assertEquals(seenPayloads[0].extra_body, undefined);
      assertEquals(seenPayloads[1].think, undefined);
      assertEquals(seenPayloads[1].reasoning_effort, "low");
      assertEquals(seenPayloads[1].extra_body, undefined);
      assertEquals(seenPayloads[1].reasoning, { enabled: true });
      assertEquals(seenPayloads[2].think, undefined);
      assertEquals(seenPayloads[2].encapsulate_thinking, undefined);
      assertEquals(seenPayloads[2].reasoning_format, undefined);
      assertEquals(seenPayloads[2].reasoning_effort, undefined);
      assertEquals(seenPayloads[2].extra_body, undefined);
      assertEquals(seenPayloads[2].reasoning, undefined);
      assertEquals(seenPayloads[3].think, undefined);
      assertEquals(seenPayloads[3].encapsulate_thinking, undefined);
      assertEquals(seenPayloads[3].reasoning_format, undefined);
      assertEquals(seenPayloads[3].reasoning_effort, undefined);
      assertEquals(seenPayloads[3].extra_body, undefined);
      assertEquals(seenPayloads[3].reasoning, undefined);
    } finally {
      await server.close();
      for (const pipelinePath of pipelinePaths) {
        await Deno.remove(pipelinePath).catch(() => {});
      }
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts applies pipeline-level structuredOutputMode for constrained stages",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    let lastPayload: Record<string, unknown> | undefined;
    const server = startLocalServer(async (req) => {
      lastPayload = await req.json();
      return Response.json({
        choices: [
          {
            message: {
              content: JSON.stringify({ count: 7, label: "json-mode" }),
            },
            finish_reason: "stop",
          },
        ],
      });
    });

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-structured-mode-",
    });

    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: structured-mode-run
model: yaml-model
provider: openai
endpoint: ${server.baseUrl}
structuredOutputMode: native
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: typed
    instructions: Emit typed object
    constrain:
      type: object
      shape:
        count:
          type: number
        label:
          type: string
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout).trim();
      const report = JSON.parse(stdout);

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(report.result.outputsByStage.typed, {
        count: 7,
        label: "json-mode",
      });
      const responseFormat = lastPayload?.response_format as
        | { type?: string }
        | undefined;
      assertEquals(responseFormat?.type, "json_schema");
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts resolves provider precedence as CLI > pipeline > DATAGEN_PROVIDER > default",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const server = startLocalServer(async () =>
      Response.json({
        choices: [{ message: { content: JSON.stringify({ ok: true }) } }],
      })
    );

    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-provider-",
    });
    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });

    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: provider-precedence
model: yaml-model
provider: ollama
endpoint: ${server.baseUrl}
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: seed
    instructions: Generate one record
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
          "--provider",
          "openai",
        ],
        env: {
          DATAGEN_PROVIDER: "ollama",
        },
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const report = JSON.parse(new TextDecoder().decode(output.stdout).trim());

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(report.provider, "openai");
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts resolves api key from pipeline apiKeyEnv and sends bearer auth header",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    let authHeader = "";
    let httpRefererHeader = "";
    let xTitleHeader = "";
    const server = startLocalServer(async (req) => {
      authHeader = req.headers.get("authorization") ?? "";
      httpRefererHeader = req.headers.get("http-referer") ?? "";
      xTitleHeader = req.headers.get("x-title") ?? "";
      return Response.json({
        choices: [
          {
            message: {
              content: JSON.stringify([{ id: 1 }]),
            },
          },
        ],
      });
    });

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-auth-",
    });

    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: auth-run
model: yaml-model
endpoint: ${server.baseUrl}
apiKeyEnv: OPENROUTER_API_KEY
httpReferer: https://example.com/datagen
xTitle: Datagen Auth Test
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: seed
    instructions: Generate one record
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        env: {
          OPENROUTER_API_KEY: "pipeline-secret",
        },
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout).trim();
      const report = JSON.parse(stdout);

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(authHeader, "Bearer pipeline-secret");
      assertEquals(httpRefererHeader, "https://example.com/datagen");
      assertEquals(xTitleHeader, "Datagen Auth Test");
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts fails fast when pipeline apiKeyEnv is declared but missing",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-missing-auth-",
    });

    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: missing-auth-run
model: yaml-model
endpoint: http://127.0.0.1:9/
apiKeyEnv: OPENROUTER_API_KEY
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: seed
    instructions: Generate one record
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        env: {
          OPENROUTER_API_KEY: "",
        },
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stderr = new TextDecoder().decode(output.stderr).trim();
      const reportPath = `${outputDir}/missing-auth-run.report.json`;
      const report = JSON.parse(await Deno.readTextFile(reportPath));

      assertEquals(output.code, 2);
      assertStringIncludes(stderr, "AuthenticationError");
      assertEquals(report.ok, false);
      assertEquals(report.errorType, "AuthenticationError");
      assertStringIncludes(report.errorHint, "token");
      assertStringIncludes(report.error.message, "OPENROUTER_API_KEY");
    } finally {
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts accepts provider attribution headers from CLI flags",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    let httpRefererHeader = "";
    let xTitleHeader = "";
    const server = startLocalServer(async (req) => {
      httpRefererHeader = req.headers.get("http-referer") ?? "";
      xTitleHeader = req.headers.get("x-title") ?? "";
      return Response.json({
        choices: [
          {
            message: {
              content: JSON.stringify([{ id: 1 }]),
            },
          },
        ],
      });
    });

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-headers-",
    });

    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: headers-run
model: yaml-model
endpoint: ${server.baseUrl}
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: seed
    instructions: Generate one record
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
          "--http-referer",
          "https://example.com/cli",
          "--x-title",
          "Datagen CLI Test",
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout).trim();
      const report = JSON.parse(stdout);

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(httpRefererHeader, "https://example.com/cli");
      assertEquals(xTitleHeader, "Datagen CLI Test");
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts exits with config error when model is missing",
  permissions: { run: true, read: true, write: true },
  async fn() {
    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-missing-model-",
    });

    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
stages:
  - instructions: Generate one record
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          "--output-dir",
          outputDir,
          "--out",
          `${outputDir}/report.json`,
          pipelinePath,
        ],
        env: {
          DATAGEN_MODEL: "",
          OLLAMA_MODEL: "",
        },
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stderr = new TextDecoder().decode(output.stderr);

      assertEquals(output.code, 2);
      assertStringIncludes(stderr, "Model is required");
    } finally {
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts transforms JSONL input datasets and reports warnings",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    let callIndex = 0;
    const server = startLocalServer(async () => {
      callIndex++;
      return Response.json({
        choices: [
          {
            message: {
              content: callIndex === 1
                ? "<reasoning>One</reasoning>\nHello"
                : "   ",
            },
          },
        ],
      });
    });

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const inputPath = await Deno.makeTempFile({ suffix: ".jsonl" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-transform-",
    });

    try {
      await Deno.writeTextFile(
        inputPath,
        [
          JSON.stringify({
            id: 1,
            conversations: [
              { from: "human", value: "Hi" },
              { from: "gpt", value: "Hello" },
            ],
          }),
          JSON.stringify({
            id: 2,
            conversations: [
              { from: "human", value: "Hi again" },
              { from: "gpt", value: "Original" },
            ],
          }),
        ].join("\n"),
      );

      await Deno.writeTextFile(
        pipelinePath,
        `
name: transform-run
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles:
        - gpt
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout).trim();
      const report = JSON.parse(stdout);
      const outputText = await Deno.readTextFile(
        `${outputDir}/transform-run.jsonl`,
      );
      const outputLines = outputText.trim().split(/\r?\n/).map((line) =>
        JSON.parse(line)
      );

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(report.inputFormat, "jsonl");
      assertEquals(report.inputRecordCount, 2);
      assertEquals(report.result.warnings.length, 1);
      assertEquals(
        outputLines[0].conversations[1].value,
        "<reasoning>One</reasoning>\nHello",
      );
      assertEquals(outputLines[1].conversations[1].value, "Original");
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(inputPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "executeWorkflowFile handles abort during streaming record_transform and writes partial report",
  permissions: { read: true, write: true, net: true, env: true },
  async fn() {
    const abortController = new AbortController();
    let callIndex = 0;
    const server = startLocalServer(async () => {
      callIndex++;
      if (callIndex === 2) {
        queueMicrotask(() => abortController.abort());
      }
      return Response.json({
        choices: [
          {
            message: {
              content:
                `<reasoning>${callIndex}</reasoning>\nRewritten ${callIndex}`,
            },
          },
        ],
      });
    });

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const inputPath = await Deno.makeTempFile({ suffix: ".jsonl" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-sigint-",
    });

    try {
      await Deno.writeTextFile(
        inputPath,
        [
          JSON.stringify({
            conversations: [
              { from: "human", value: "Hi" },
              { from: "gpt", value: "Hello" },
            ],
          }),
          JSON.stringify({
            conversations: [
              { from: "human", value: "Hi again" },
              { from: "gpt", value: "Original" },
            ],
          }),
        ].join("\n"),
      );

      await Deno.writeTextFile(
        pipelinePath,
        `
name: sigint-stream-run
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
  readMode: stream
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles:
        - gpt
`,
      );

      const run = await executeWorkflowFile({
        pipelinePath,
        overrides: {
          checkpointEvery: 1,
        },
        abortSignal: abortController.signal,
      });
      const report = JSON.parse(
        await Deno.readTextFile(`${outputDir}/sigint-stream-run.report.json`),
      );
      const checkpoint = JSON.parse(
        await Deno.readTextFile(
          `${outputDir}/sigint-stream-run.checkpoint.json`,
        ),
      );
      const outputText = await Deno.readTextFile(
        `${outputDir}/sigint-stream-run.jsonl`,
      );
      const outputLines = outputText.trim().split(/\r?\n/);

      assertEquals(run.result.failedStage?.error.kind, "interrupted");
      assertEquals(report.ok, false);
      assertEquals(report.processedCount, 1);
      assertEquals(report.result.failedStage.error.kind, "interrupted");
      assertEquals(report.result.outputsByStage.rewrite.processedCount, 1);
      assertEquals(report.result.outputsByStage.rewrite.interrupted, true);
      assertEquals(checkpoint.nextRecordOffset, 1);
      assertEquals(outputLines.length, 1);
      assertStringIncludes(outputLines[0], "Rewritten 1");
      assertEquals(callIndex, 2);
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(inputPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts record_transform fails instead of warning-spamming on authorization errors",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const server = startLocalServer(async () =>
      new Response("Unauthorized", { status: 401 })
    );

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const inputPath = await Deno.makeTempFile({ suffix: ".jsonl" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-authfail-",
    });

    try {
      await Deno.writeTextFile(
        inputPath,
        [
          JSON.stringify({
            conversations: [
              { from: "human", value: "Hi" },
              { from: "gpt", value: "Hello" },
            ],
          }),
          JSON.stringify({
            conversations: [
              { from: "human", value: "Hi again" },
              { from: "gpt", value: "Original" },
            ],
          }),
        ].join("\n"),
      );

      await Deno.writeTextFile(
        pipelinePath,
        `
name: authfail-transform-run
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles:
        - gpt
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout).trim();
      const stderr = new TextDecoder().decode(output.stderr).trim();
      const report = JSON.parse(stderr);

      assertEquals(output.code, 3);
      assertEquals(stdout, "");
      assertEquals(report.ok, false);
      assertEquals(report.result.failedStage.error.kind, "model_call_failed");
      assertEquals(report.result.failedStage.error.retryable, false);
      assertStringIncludes(
        report.result.failedStage.error.message.toLowerCase(),
        "unauthorized",
      );
      assertEquals(report.result.warnings.length, 1);
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(inputPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts reports validator warnings for record_transform turn validation failures",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const server = startLocalServer(async () =>
      Response.json({
        choices: [
          {
            message: {
              content: "Hello",
            },
          },
        ],
      })
    );

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const inputPath = await Deno.makeTempFile({ suffix: ".jsonl" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-validator-",
    });

    try {
      await Deno.writeTextFile(
        inputPath,
        JSON.stringify({
          id: 1,
          conversations: [
            { from: "human", value: "Hi" },
            { from: "gpt", value: "Hello" },
          ],
        }),
      );

      await Deno.writeTextFile(
        pipelinePath,
        `
name: validator-transform-run
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    validate:
      rules:
        - path: content
          kind: contains
          value: "<reasoning>"
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles:
        - gpt
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout).trim();
      const report = JSON.parse(stdout);

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(report.result.warnings.length, 1);
      assertEquals(
        report.result.warnings[0].kind,
        "validator_mismatch.contains",
      );
      assertEquals(report.result.traces[0].subtraces.length, 1);
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(inputPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts retries record_transform turn rewrites and reports attempt metadata",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    let callIndex = 0;
    const server = startLocalServer(async () => {
      callIndex++;
      return Response.json({
        choices: [
          {
            message: {
              content: callIndex === 1
                ? "Hello"
                : "<reasoning>ok</reasoning>\nHello",
            },
          },
        ],
      });
    });

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const inputPath = await Deno.makeTempFile({ suffix: ".jsonl" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-retry-",
    });

    try {
      await Deno.writeTextFile(
        inputPath,
        JSON.stringify({
          id: 1,
          conversations: [
            { from: "human", value: "Hi" },
            { from: "gpt", value: "Hello" },
          ],
        }),
      );

      await Deno.writeTextFile(
        pipelinePath,
        `
name: retry-transform-run
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    retry:
      enabled: true
      maxAttempts: 2
    validate:
      rules:
        - path: content
          kind: contains
          value: "<reasoning>"
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles:
        - gpt
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout).trim();
      const report = JSON.parse(stdout);

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(report.result.traces[0].subtraces.length, 2);
      assertEquals(report.result.traces[0].subtraces[0].attempt, 1);
      assertEquals(report.result.traces[0].subtraces[1].attempt, 2);
      assertEquals(report.result.stageMeta.rewrite.sampleCount, 1);
      assertEquals(report.result.stageMeta.rewrite.successCount, 1);
      assertEquals(report.result.stageMeta.rewrite.failureCount, 0);
      assertEquals(report.result.warnings.length, 0);
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(inputPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts similarity validators can retry repeated assistant rewrites and preserve warning semantics",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    let callIndex = 0;
    const server = startLocalServer(async () => {
      callIndex++;
      const content = callIndex === 1
        ? "A hash map stores values by key for fast lookup."
        : callIndex === 2
        ? "A hash map stores values by key for fast lookup."
        : "Use one when you need quick lookups, inserts, or updates by key, such as storing users by ID.";

      return Response.json({
        choices: [{ message: { content } }],
      });
    });

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const inputPath = await Deno.makeTempFile({ suffix: ".jsonl" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-similarity-",
    });

    try {
      await Deno.writeTextFile(
        inputPath,
        JSON.stringify({
          id: 1,
          conversations: [
            { from: "human", value: "Explain a hash map simply." },
            {
              from: "gpt",
              value: "A hash map stores values by key for fast lookup.",
            },
            { from: "human", value: "When would I use one?" },
            {
              from: "gpt",
              value: "Use one when you need fast lookups by key.",
            },
          ],
        }),
      );

      await Deno.writeTextFile(
        pipelinePath,
        `
name: similarity-transform-run
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    retry:
      enabled: true
      maxAttempts: 2
    validate:
      rules:
        - path: content
          kind: max_similarity_to_ref
          ref: previous_same_role_turn.value
          threshold: 0.82
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles:
        - gpt
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout).trim();
      const report = JSON.parse(stdout);
      const outputText = await Deno.readTextFile(
        `${outputDir}/similarity-transform-run.jsonl`,
      );
      const outputRecord = JSON.parse(outputText.trim());

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(report.result.warnings.length, 0);
      assertEquals(report.result.traces[0].subtraces.length, 3);
      assertEquals(
        report.result.traces[0].subtraces[1].failureKind,
        "validator_mismatch",
      );
      assertStringIncludes(
        report.result.traces[0].subtraces[1].validationIssues[0].message,
        "previous_same_role_turn.value",
      );
      assertEquals(
        outputRecord.conversations[3].value,
        "Use one when you need quick lookups, inserts, or updates by key, such as storing users by ID.",
      );
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(inputPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts scoped similarity validators ignore reasoning boilerplate while still enforcing answer diversity",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    let callIndex = 0;
    const server = startLocalServer(async () => {
      callIndex++;
      const content = callIndex === 1
        ? "<reasoning>Same chain</reasoning> A hash map stores values by key for fast lookup."
        : callIndex === 2
        ? "<reasoning>Same chain</reasoning> A hash map stores values by key for fast lookup."
        : "<reasoning>Same chain</reasoning> Use one when you need quick lookups, inserts, or updates by key, such as storing users by ID.";

      return Response.json({
        choices: [{ message: { content } }],
      });
    });

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const inputPath = await Deno.makeTempFile({ suffix: ".jsonl" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-scope-",
    });

    try {
      await Deno.writeTextFile(
        inputPath,
        JSON.stringify({
          id: 1,
          conversations: [
            { from: "human", value: "Explain a hash map simply." },
            {
              from: "gpt",
              value: "A hash map stores values by key for fast lookup.",
            },
            { from: "human", value: "When would I use one?" },
            {
              from: "gpt",
              value: "Use one when you need fast lookups by key.",
            },
          ],
        }),
      );

      await Deno.writeTextFile(
        pipelinePath,
        `
name: scoped-similarity-transform-run
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    retry:
      enabled: true
      maxAttempts: 2
    validate:
      rules:
        - path: content
          kind: max_similarity_to_ref
          ref: previous_same_role_turn.value
          threshold: 0.82
          scope:
            excludePatterns:
              - pattern: "<reasoning>[\\\\s\\\\S]*?</reasoning>"
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles:
        - gpt
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout).trim();
      const report = JSON.parse(stdout);
      const outputText = await Deno.readTextFile(
        `${outputDir}/scoped-similarity-transform-run.jsonl`,
      );
      const outputRecord = JSON.parse(outputText.trim());

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(report.result.warnings.length, 0);
      assertEquals(report.result.traces[0].subtraces.length, 3);
      assertStringIncludes(
        report.result.traces[0].subtraces[1].validationIssues[0].message,
        "previous_same_role_turn.value",
      );
      assertEquals(
        outputRecord.conversations[3].value,
        "<reasoning>Same chain</reasoning> Use one when you need quick lookups, inserts, or updates by key, such as storing users by ID.",
      );
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(inputPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts detailed similarity mode can accept paraphrases that fast mode rejects",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const paraphrase = "You have fifteen minutes before the link expires.";
    const server = startLocalServer(async () =>
      Response.json({
        choices: [{ message: { content: paraphrase } }],
      })
    );

    const fastPipelinePath = await Deno.makeTempFile({
      suffix: ".pipeline.yaml",
    });
    const detailedPipelinePath = await Deno.makeTempFile({
      suffix: ".pipeline.yaml",
    });
    const inputPath = await Deno.makeTempFile({ suffix: ".jsonl" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-detailed-sim-",
    });

    try {
      await Deno.writeTextFile(
        inputPath,
        JSON.stringify({
          id: 1,
          conversations: [
            { from: "human", value: "How long is the link valid?" },
            { from: "gpt", value: "The link expires after fifteen minutes." },
          ],
        }),
      );

      await Deno.writeTextFile(
        fastPipelinePath,
        `
name: fast-sim-transform-run
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    validate:
      rules:
        - path: content
          kind: min_similarity_to_ref
          ref: original_target_content
          threshold: 0.75
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles:
        - gpt
`,
      );

      await Deno.writeTextFile(
        detailedPipelinePath,
        `
name: detailed-sim-transform-run
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    validate:
      rules:
        - path: content
          kind: min_similarity_to_ref
          ref: original_target_content
          threshold: 0.55
          similarity:
            mode: detailed
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles:
        - gpt
`,
      );

      const fastCommand = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          fastPipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });
      const detailedCommand = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          detailedPipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const fastOutput = await fastCommand.output();
      const detailedOutput = await detailedCommand.output();
      const fastReport = JSON.parse(
        new TextDecoder().decode(fastOutput.stdout).trim(),
      );
      const detailedReport = JSON.parse(
        new TextDecoder().decode(detailedOutput.stdout).trim(),
      );

      assertEquals(fastOutput.code, 0);
      assertEquals(detailedOutput.code, 0);
      assertEquals(fastReport.result.warnings.length, 1);
      assertEquals(
        fastReport.result.warnings[0].kind,
        "validator_mismatch.min_similarity_to_ref",
      );
      assertEquals(detailedReport.result.warnings.length, 0);
    } finally {
      await server.close();
      await Deno.remove(fastPipelinePath).catch(() => {});
      await Deno.remove(detailedPipelinePath).catch(() => {});
      await Deno.remove(inputPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts must_change_from_ref accepts reasoning-prefix rewrites and retries copy-through outputs",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    let callIndex = 0;
    const server = startLocalServer(async () => {
      callIndex++;
      const content = callIndex === 1
        ? "Hello there"
        : "<reasoning>Plan</reasoning> Hello there";

      return Response.json({
        choices: [{ message: { content } }],
      });
    });

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const inputPath = await Deno.makeTempFile({ suffix: ".jsonl" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-must-change-",
    });

    try {
      await Deno.writeTextFile(
        inputPath,
        JSON.stringify({
          id: 1,
          conversations: [
            { from: "human", value: "Hi" },
            { from: "gpt", value: "Hello there" },
          ],
        }),
      );

      await Deno.writeTextFile(
        pipelinePath,
        `
name: must-change-transform-run
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    retry:
      enabled: true
      maxAttempts: 2
    validate:
      rules:
        - path: content
          kind: must_change_from_ref
          ref: original_target_content
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles:
        - gpt
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout).trim();
      const report = JSON.parse(stdout);
      const outputText = await Deno.readTextFile(
        `${outputDir}/must-change-transform-run.jsonl`,
      );
      const outputRecord = JSON.parse(outputText.trim());

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(report.result.warnings.length, 0);
      assertEquals(report.result.traces[0].subtraces.length, 2);
      assertStringIncludes(
        report.result.traces[0].subtraces[0].validationIssues[0].message,
        "Value must differ from ref 'original_target_content'",
      );
      assertEquals(
        outputRecord.conversations[1].value,
        "<reasoning>Plan</reasoning> Hello there",
      );
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(inputPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts remaps prefixed string conversation input before record_transform",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const server = startLocalServer(async () =>
      Response.json({
        choices: [{
          message: {
            content: "<reasoning>Plan</reasoning> Hi there",
          },
        }],
      })
    );

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const inputPath = await Deno.makeTempFile({ suffix: ".json" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-remap-prefixed-",
    });

    try {
      await Deno.writeTextFile(
        inputPath,
        JSON.stringify([{
          id: 1,
          conversation: [
            "user: Hello",
            "assistant: Original",
          ],
        }]),
      );

      await Deno.writeTextFile(
        pipelinePath,
        `
name: remap-prefixed-transform-run
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: json
  remap:
    kind: prefixed_string_array
    sourcePath: conversation
    prefixes:
      user: "user:"
      assistant: "assistant:"
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles:
        - assistant
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout).trim();
      const report = JSON.parse(stdout);
      const outputText = await Deno.readTextFile(
        `${outputDir}/remap-prefixed-transform-run.jsonl`,
      );
      const outputRecord = JSON.parse(outputText.trim());

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(report.inputFormat, "json");
      assertEquals(report.inputRecordCount, 1);
      assertEquals(outputRecord.conversation[0], "user: Hello");
      assertEquals(outputRecord.conversations[0], {
        from: "user",
        value: "Hello",
      });
      assertEquals(
        outputRecord.conversations[1].value,
        "<reasoning>Plan</reasoning> Hi there",
      );
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(inputPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts remaps Alpaca input before record_transform",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const server = startLocalServer(async () =>
      Response.json({
        choices: [{
          message: {
            content: "Pirate answer upgraded",
          },
        }],
      })
    );

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const inputPath = await Deno.makeTempFile({ suffix: ".jsonl" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-remap-alpaca-",
    });

    try {
      await Deno.writeTextFile(
        inputPath,
        JSON.stringify({
          instruction: "Answer as a pirate.",
          input: "Explain recursion.",
          output: "Original answer",
        }),
      );

      await Deno.writeTextFile(
        pipelinePath,
        `
name: remap-alpaca-transform-run
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
  remap:
    kind: alpaca
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles:
        - assistant
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout).trim();
      const report = JSON.parse(stdout);
      const outputText = await Deno.readTextFile(
        `${outputDir}/remap-alpaca-transform-run.jsonl`,
      );
      const outputRecord = JSON.parse(outputText.trim());

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(report.inputFormat, "jsonl");
      assertEquals(report.inputRecordCount, 1);
      assertEquals(outputRecord.instruction, "Answer as a pirate.");
      assertEquals(outputRecord.conversations[0], {
        from: "system",
        value: "Answer as a pirate.",
      });
      assertEquals(outputRecord.conversations[1], {
        from: "user",
        value: "Explain recursion.",
      });
      assertEquals(outputRecord.conversations[2], {
        from: "assistant",
        value: "Pirate answer upgraded",
      });
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(inputPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts writes a default report file and prints summary output by default",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const server = startLocalServer(async () =>
      Response.json({
        choices: [{ message: { content: JSON.stringify({ ok: true }) } }],
      })
    );

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-summary-",
    });

    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: summary-run
model: yaml-model
endpoint: ${server.baseUrl}
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: seed
    instructions: Generate one object
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--no-progress",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout);
      const reportPath = `${outputDir}/summary-run.report.json`;
      const report = JSON.parse(await Deno.readTextFile(reportPath));

      assertEquals(output.code, 0);
      assertStringIncludes(stdout, "Running summary-run");
      assertStringIncludes(stdout, "Done");
      assertEquals(report.ok, true);
      assertStringIncludes(
        report.outputJsonlPath.replace(/\\/g, "/"),
        `${outputDir.replace(/\\/g, "/")}/summary-run.jsonl`,
      );
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts warnings console mode prints compact warnings instead of full report",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const server = startLocalServer(async () =>
      Response.json({
        choices: [{ message: { content: "Hello" } }],
      })
    );

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const inputPath = await Deno.makeTempFile({ suffix: ".jsonl" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-warnings-",
    });

    try {
      await Deno.writeTextFile(
        inputPath,
        JSON.stringify({
          conversations: [
            { from: "human", value: "Hi" },
            { from: "gpt", value: "Hello" },
          ],
        }),
      );

      await Deno.writeTextFile(
        pipelinePath,
        `
name: warnings-run
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    validate:
      rules:
        - path: content
          kind: contains
          value: "<think>"
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles:
        - gpt
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "warnings",
          "--no-progress",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const stdout = new TextDecoder().decode(output.stdout);
      const warningCount = (stdout.match(/^WARN /gm) ?? []).length;

      assertEquals(output.code, 0);
      assertStringIncludes(stdout, "WARN stage=rewrite");
      assertStringIncludes(stdout, "validator_mismatch");
      assertStringIncludes(stdout, "Value does not contain required substring");
      assertEquals(warningCount, 1);
      assertEquals(stdout.includes('"traces"'), false);
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(inputPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts only prints model thoughts when --show-thoughts is enabled",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const server = startLocalServer(async () =>
      Response.json({
        choices: [{
          message: {
            content: JSON.stringify({ ok: true }),
            reasoning: "private chain",
          },
        }],
      })
    );

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-thoughts-",
    });

    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: thoughts-run
model: yaml-model
endpoint: ${server.baseUrl}
reasoningMode: think
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: seed
    instructions: Generate one object
    reasoning: true
`,
      );

      const baseArgs = [
        "run",
        "--allow-read",
        "--allow-write",
        "--allow-net",
        "--allow-env",
        "--allow-sys=hostname",
        "main.ts",
        "--no-progress",
        pipelinePath,
      ];

      const withoutThoughts = await new Deno.Command(Deno.execPath(), {
        args: baseArgs,
        stdout: "piped",
        stderr: "piped",
      }).output();
      const withThoughts = await new Deno.Command(Deno.execPath(), {
        args: [
          ...baseArgs.slice(0, 7),
          "--show-thoughts",
          ...baseArgs.slice(7),
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();

      assertEquals(
        new TextDecoder().decode(withoutThoughts.stdout).includes(
          "Model thoughts:",
        ),
        false,
      );
      assertStringIncludes(
        new TextDecoder().decode(withThoughts.stdout),
        "Model thoughts:",
      );
      assertStringIncludes(
        new TextDecoder().decode(withThoughts.stdout),
        "private chain",
      );
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts workflow_delegate uses child workflow runtime config and propagates delegated output",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    let parentCallCount = 0;
    const parentServer = startLocalServer(async () => {
      parentCallCount++;
      if (parentCallCount === 1) {
        return Response.json({
          choices: [{
            message: {
              content: JSON.stringify({ candidate: { text: "hello" } }),
            },
            finish_reason: "stop",
          }],
        });
      }
      return Response.json({
        choices: [{
          message: { content: JSON.stringify({ finalized: true }) },
          finish_reason: "stop",
        }],
      });
    });

    let childCallCount = 0;
    let childLastPrompt = "";
    const childServer = startLocalServer(async (req) => {
      childCallCount++;
      const payload = await req.json();
      const messages = payload.messages ?? [];
      childLastPrompt = messages[messages.length - 1]?.content ?? "";
      return Response.json({
        choices: [{
          message: {
            content: JSON.stringify({ decision: { route: "accept" } }),
          },
          finish_reason: "stop",
        }],
      });
    });

    const parentPath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const childPath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-delegate-",
    });

    try {
      await Deno.writeTextFile(
        childPath,
        `
name: child-decision
model: child-model
endpoint: ${childServer.baseUrl}
stages:
  - id: judge
    instructions: Return decision JSON
    constrain:
      type: object
      shape:
        decision:
          type: object
          shape:
            route:
              type: string
`,
      );

      await Deno.writeTextFile(
        parentPath,
        `
name: delegated-parent
model: parent-model
endpoint: ${parentServer.baseUrl}
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - id: seed
    instructions: Return seed candidate
    constrain:
      type: object
      shape:
        candidate:
          type: object
          shape:
            text:
              type: string
  - id: delegated
    mode: workflow_delegate
    dependsOn: [seed]
    instructions: Delegate to child
    delegate:
      workflowPath: ${childPath.replace(/\\/g, "/")}
      inputFromPath: outputsByStage.seed.candidate
      inputAs: initial_context
  - id: finalize
    dependsOn: [delegated]
    when:
      path: outputsByStage.delegated.decision.route
      equals: accept
    instructions: Return final output
    constrain:
      type: object
      shape:
        finalized:
          type: boolean
`,
      );

      const command = new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          parentPath,
        ],
        stdout: "piped",
        stderr: "piped",
      });

      const output = await command.output();
      const report = JSON.parse(new TextDecoder().decode(output.stdout).trim());

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(parentCallCount, 2);
      assertEquals(childCallCount, 1);
      assertEquals(report.result.stageStatuses.finalize, "executed");
      assertStringIncludes(childLastPrompt, "Initial Context (JSON):");
      assertStringIncludes(childLastPrompt, '"text": "hello"');
      assertEquals(report.result.outputsByStage.delegated, {
        decision: { route: "accept" },
      });
    } finally {
      await parentServer.close();
      await childServer.close();
      await Deno.remove(parentPath).catch(() => {});
      await Deno.remove(childPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts resets generated Agent history at delegated workflow boundaries",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const calls: Array<{
      model: string;
      messages: Array<{ role: string; content: string }>;
    }> = [];
    const server = startLocalServer(async (req) => {
      const payload = await req.json();
      calls.push({
        model: payload.model,
        messages: payload.messages ?? [],
      });
      return Response.json({
        choices: [{
          message: { content: `reply-${calls.length}` },
        }],
      });
    });
    const parentPath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const childPath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-delegate-history-",
    });

    try {
      await Deno.writeTextFile(
        childPath,
        `
name: child-history
model: child-model
endpoint: ${server.baseUrl}
stages:
  - id: child_lua
    mode: lua
    instructions: Exercise child history
    includeHistory: true
    lua:
      source: inline
      code: |
        local first = LLM.generate("child first"):await()
        local second = LLM.generate("child second"):await()
        return { first = first, second = second }
`,
      );
      await Deno.writeTextFile(
        parentPath,
        `
name: parent-history
model: parent-model
endpoint: ${server.baseUrl}
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - id: parent_lua
    mode: lua
    instructions: Exercise parent history
    includeHistory: true
    lua:
      source: inline
      code: |
        local first = LLM.generate("parent first"):await()
        local second = LLM.generate("parent second"):await()
        return { first = first, second = second }
  - id: delegated
    mode: workflow_delegate
    dependsOn: [parent_lua]
    instructions: Run child workflow
    delegate:
      workflowPath: ${childPath.replace(/\\/g, "/")}
      inputFromPath: outputsByStage.parent_lua
      inputAs: initial_context
`,
      );

      const output = await new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "-A",
          "main.ts",
          "--console",
          "quiet",
          parentPath,
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();

      assertEquals(output.code, 0);
      assertEquals(calls.length, 4);
      const parentCalls = calls.filter((call) => call.model === "parent-model");
      const childCalls = calls.filter((call) => call.model === "child-model");
      assertEquals(parentCalls.map((call) => call.messages.length), [2, 4]);
      assertEquals(childCalls.map((call) => call.messages.length), [2, 4]);
      assertEquals(
        childCalls[0].messages.some((message) =>
          message.content.includes("parent")
        ),
        false,
      );
      // LLM.generate now renders the full block-structured user turn, so the
      // generated text is the trailing input block rather than the whole prompt.
      assertStringIncludes(
        childCalls[0].messages.at(-1)?.content ?? "",
        "child first",
      );
      assertStringIncludes(
        childCalls[1].messages.at(-1)?.content ?? "",
        "child second",
      );
    } finally {
      await server.close();
      await Deno.remove(parentPath).catch(() => {});
      await Deno.remove(childPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts supports streaming record_transform with canonical checkpoint resume paths",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    let callIndex = 0;
    const server = startLocalServer(async () => {
      callIndex++;
      return Response.json({
        choices: [{
          message: {
            content:
              `<reasoning>${callIndex}</reasoning>\nrewritten-${callIndex}`,
          },
        }],
      });
    });

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const inputPath = await Deno.makeTempFile({ suffix: ".jsonl" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-stream-resume-",
    });

    try {
      await Deno.writeTextFile(
        inputPath,
        [
          JSON.stringify({
            id: 1,
            conversations: [
              { from: "human", value: "Hi 1" },
              { from: "gpt", value: "Original 1" },
            ],
          }),
          JSON.stringify({
            id: 2,
            conversations: [
              { from: "human", value: "Hi 2" },
              { from: "gpt", value: "Original 2" },
            ],
          }),
        ].join("\n"),
      );

      await Deno.writeTextFile(
        pipelinePath,
        `
name: stream-resume-run
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
  readMode: stream
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles:
        - gpt
`,
      );

      const relativePipelinePath = relative(Deno.cwd(), pipelinePath).replace(
        /\\/g,
        "/",
      );
      const canonicalPipelinePath = await Deno.realPath(pipelinePath);

      const firstRun = await new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          "--checkpoint-every",
          "1",
          relativePipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();
      const firstReport = JSON.parse(
        new TextDecoder().decode(firstRun.stdout).trim(),
      );

      const checkpointPath = `${outputDir}/stream-resume-run.checkpoint.json`;
      const checkpoint = JSON.parse(await Deno.readTextFile(checkpointPath));
      const outputPath = `${outputDir}/stream-resume-run.jsonl`;
      const firstOutputLines = (await Deno.readTextFile(outputPath)).trim()
        .split("\n");

      assertEquals(firstRun.code, 0);
      assertEquals(firstReport.ok, true);
      assertEquals(firstReport.inputRecordCount, 2);
      assertEquals(firstReport.processedCount, 2);
      assertEquals(checkpoint.nextRecordOffset, 2);
      assertEquals(checkpoint.pipelinePath, canonicalPipelinePath);
      assertEquals(firstOutputLines.length, 2);

      const secondRun = await new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          "--resume",
          checkpointPath,
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();
      const secondReport = JSON.parse(
        await Deno.readTextFile(`${outputDir}/stream-resume-run.report.json`),
      );
      const secondOutputLines = (await Deno.readTextFile(outputPath)).trim()
        .split("\n");

      assertEquals(secondRun.code, 0);
      assertEquals(secondReport.ok, true);
      assertEquals(secondReport.resumeFrom, 2);
      assertEquals(secondReport.processedCount, 0);
      assertEquals(secondOutputLines.length, 2);
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(inputPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "main.ts fails clearly when resume checkpoint references a missing workflow file",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const server = startLocalServer(async () =>
      Response.json({
        choices: [{
          message: {
            content: "rewritten",
          },
        }],
      })
    );

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const inputPath = await Deno.makeTempFile({ suffix: ".jsonl" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-missing-checkpoint-workflow-",
    });

    try {
      await Deno.writeTextFile(
        inputPath,
        JSON.stringify({
          conversations: [
            { from: "human", value: "Hi" },
            { from: "gpt", value: "Original" },
          ],
        }),
      );

      await Deno.writeTextFile(
        pipelinePath,
        `
name: missing-checkpoint-workflow
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
  readMode: stream
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles:
        - gpt
`,
      );

      const checkpointPath =
        `${outputDir}/missing-checkpoint-workflow.checkpoint.json`;
      await Deno.writeTextFile(
        checkpointPath,
        JSON.stringify({
          pipelinePath: `${
            outputDir.replace(/\\/g, "/")
          }/deleted.pipeline.yaml`,
          stageIdentifier: "rewrite",
          nextRecordOffset: 0,
          updatedAt: new Date().toISOString(),
        }),
      );

      const output = await new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          "--resume",
          checkpointPath,
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();
      const reportPath = `${outputDir}/missing-checkpoint-workflow.report.json`;
      const report = JSON.parse(await Deno.readTextFile(reportPath));

      assertEquals(output.code, 2);
      assertEquals(report.ok, false);
      assertEquals(report.errorType, "RuntimeError");
      assertStringIncludes(
        report.error.message,
        "Checkpoint references a missing workflow file",
      );
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(inputPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts rejects resume when checkpoint output path differs",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    let callIndex = 0;
    const server = startLocalServer(async () => {
      callIndex++;
      return Response.json({
        choices: [{
          message: {
            content: `rewritten-${callIndex}`,
          },
        }],
      });
    });

    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const inputPath = await Deno.makeTempFile({ suffix: ".jsonl" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-resume-output-",
    });
    const otherOutputDir = await Deno.makeTempDir({
      prefix: "datagen-output-resume-other-",
    });

    try {
      await Deno.writeTextFile(
        inputPath,
        JSON.stringify({
          conversations: [
            { from: "human", value: "Hi" },
            { from: "gpt", value: "Original" },
          ],
        }),
      );

      await Deno.writeTextFile(
        pipelinePath,
        `
name: resume-output-path
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
  readMode: stream
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles:
        - gpt
`,
      );

      const firstRun = await new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--checkpoint-every",
          "1",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();
      assertEquals(firstRun.code, 0);

      const checkpointPath = `${outputDir}/resume-output-path.checkpoint.json`;
      const output = await new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--output-dir",
          otherOutputDir,
          "--resume",
          checkpointPath,
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();

      const reportPath = `${otherOutputDir}/resume-output-path.report.json`;
      const report = JSON.parse(await Deno.readTextFile(reportPath));

      assertEquals(output.code, 2);
      assertEquals(report.ok, false);
      assertStringIncludes(
        report.error.message,
        "Checkpoint outputJsonlPath",
      );
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(inputPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
      await Deno.remove(otherOutputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts resume trims duplicate JSONL rows and honors remaining limit",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    let callCount = 0;
    const server = startLocalServer(async () => {
      callCount++;
      return Response.json({
        choices: [{ message: { content: `resumed-${callCount}` } }],
      });
    });
    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const inputPath = await Deno.makeTempFile({ suffix: ".jsonl" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-resume-limit-",
    });

    try {
      await Deno.writeTextFile(
        inputPath,
        [1, 2, 3].map((id) =>
          JSON.stringify({
            id,
            conversations: [
              { from: "human", value: `Hi ${id}` },
              { from: "gpt", value: `Original ${id}` },
            ],
          })
        ).join("\n"),
      );
      await Deno.writeTextFile(
        pipelinePath,
        `
name: resume-limit-run
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
  readMode: stream
  limit: 2
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles:
        - gpt
`,
      );

      const canonicalPipelinePath = await Deno.realPath(pipelinePath);
      const outputPath = `${outputDir}/resume-limit-run.jsonl`;
      const checkpointPath = `${outputDir}/resume-limit-run.checkpoint.json`;
      await Deno.writeTextFile(
        outputPath,
        [
          JSON.stringify({ id: 1, already: true }),
          JSON.stringify({ id: 2, duplicate: true }),
        ].join("\n") + "\n",
      );
      await Deno.writeTextFile(
        checkpointPath,
        JSON.stringify({
          pipelinePath: canonicalPipelinePath,
          inputPath,
          stageIdentifier: "rewrite",
          nextRecordOffset: 1,
          outputJsonlPath: outputPath,
          updatedAt: new Date().toISOString(),
        }),
      );

      const output = await new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          "--resume",
          checkpointPath,
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();
      const report = JSON.parse(
        await Deno.readTextFile(`${outputDir}/resume-limit-run.report.json`),
      );
      const lines = (await Deno.readTextFile(outputPath)).trim().split("\n");

      assertEquals(output.code, 0);
      assertEquals(report.processedCount, 1);
      assertEquals(report.remainingCount, 0);
      assertEquals(callCount, 1);
      assertEquals(lines.length, 2);
      assertEquals(JSON.parse(lines[0]), { id: 1, already: true });
      assertEquals(JSON.parse(lines[1]).id, 2);
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(inputPath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts rejects pipeline names that escape output artifacts",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-name-escape-",
    });
    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: ../victim
model: yaml-model
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: seed
    instructions: Generate JSON
`,
      );

      const output = await new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          "--output-dir",
          outputDir,
          "--out",
          `${outputDir}/task.report.json`,
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();
      const report = JSON.parse(
        await Deno.readTextFile(`${outputDir}/task.report.json`),
      );

      assertEquals(output.code, 2);
      assertEquals(report.ok, false);
      assertStringIncludes(
        report.error.message,
        "Pipeline name must not contain path separators",
      );
    } finally {
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts uses pipeline default and raw per-stage model overrides",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const seenModels: string[] = [];
    const server = startLocalServer(async (req) => {
      const payload = await req.json();
      seenModels.push(payload.model);
      return Response.json({
        choices: [{ message: { content: JSON.stringify({ ok: true }) } }],
      });
    });
    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-models-",
    });
    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: models-runtime-run
provider: openai
endpoint: ${server.baseUrl}
model: pipeline-default-model
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: seed
    instructions: Generate seed
  - name: refine
    model: stage-override-model
    instructions: Refine seed
`,
      );

      const output = await new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();

      assertEquals(output.code, 0);
      assertEquals(seenModels, [
        "pipeline-default-model",
        "stage-override-model",
      ]);
    } finally {
      await server.close();
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts rejects removed completionMode and chatTemplate fields",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const workflowDir = await Deno.makeTempDir({
      prefix: "datagen-workflow-template-",
    });
    const pipelinePath = `${workflowDir}/template-escape.pipeline.yaml`;
    const outputDir = `${workflowDir}/output`;
    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: template-escape
model: yaml-model
models:
  - model: removed-fallback
provider: openai
endpoint: http://127.0.0.1:9/
completionMode: text
chatTemplate: default
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: seed
    instructions: Generate seed
`,
      );

      const output = await new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          "--output-dir",
          outputDir,
          "--out",
          `${outputDir}/report.json`,
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();
      assertEquals(output.code, 2);
      assertStringIncludes(
        new TextDecoder().decode(output.stderr),
        "completionMode",
      );
      assertStringIncludes(
        new TextDecoder().decode(output.stderr),
        "chatTemplate",
      );
      assertStringIncludes(
        new TextDecoder().decode(output.stderr),
        "models",
      );
    } finally {
      await Deno.remove(workflowDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts rejects lua files outside workflow directory",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const workflowDir = await Deno.makeTempDir({
      prefix: "datagen-workflow-lua-",
    });
    const pipelinePath = `${workflowDir}/lua-escape.pipeline.yaml`;
    const outputDir = `${workflowDir}/output`;
    const outsideLua = await Deno.makeTempFile({ suffix: ".lua" });
    try {
      await Deno.writeTextFile(outsideLua, "return { ok = true }");
      await Deno.writeTextFile(
        pipelinePath,
        `
name: lua-escape
model: yaml-model
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - name: script
    mode: lua
    instructions: Run script
    lua:
      source: file
      filePath: ${outsideLua.replace(/\\/g, "/")}
`,
      );

      const output = await new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();
      const report = JSON.parse(
        await Deno.readTextFile(`${outputDir}/lua-escape.report.json`),
      );

      assertEquals(output.code, 3);
      assertStringIncludes(
        report.result.failedStage.error.message,
        "must stay within workflow directory",
      );
    } finally {
      await Deno.remove(workflowDir, { recursive: true }).catch(() => {});
      await Deno.remove(outsideLua).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts executes lua stages end-to-end and writes output artifacts",
  permissions: { read: true, write: true, run: true, env: true, net: true },
  async fn() {
    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-lua-success-",
    });

    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: lua-success-run
model: yaml-model
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - id: lua_stage
    mode: lua
    instructions: Run lua
    lua:
      source: inline
      code: |
        local ctx = ...
        return { ok = true, stage = ctx.stageIdentifier }
`,
      );

      const output = await new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();

      const report = JSON.parse(new TextDecoder().decode(output.stdout).trim());
      const outputJsonl = await Deno.readTextFile(
        `${outputDir}/lua-success-run.jsonl`,
      );
      const outputRecord = JSON.parse(outputJsonl.trim());

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(report.result.ok, true);
      assertEquals(report.result.outputsByStage.lua_stage, {
        ok: true,
        stage: "lua_stage",
      });
      assertEquals(outputRecord, {
        ok: true,
        stage: "lua_stage",
      });
    } finally {
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts runs example 09 turnPostprocess inline think normalization",
  permissions: { read: true, write: true, run: true, env: true, net: true },
  async fn() {
    let callCount = 0;
    const server = startLocalServer(async (_req) => {
      callCount++;
      if (callCount === 1) {
        return Response.json({
          choices: [{
            message: { content: "*text <think>monolog</think>* text" },
          }],
        });
      }
      return Response.json({
        choices: [{
          message: {
            content:
              '*He sighed loudly* "Yes i know"\n*<think>monolog</think>*\nAs he exited the room',
          },
        }],
      });
    });

    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-lua-inline-think-",
    });

    try {
      const output = await new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-env",
          "--allow-sys=hostname",
          "--allow-net",
          "main.ts",
          "--console",
          "full",
          "--provider",
          "openai",
          "--endpoint",
          server.baseUrl,
          "--output-dir",
          outputDir,
          "./examples/09_lua_inline_think_postprocess.pipeline.yaml",
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();

      const report = JSON.parse(new TextDecoder().decode(output.stdout).trim());
      const outputJsonl = await Deno.readTextFile(report.outputJsonlPath);
      const lines = outputJsonl.trim().split("\n");
      const first = JSON.parse(lines[0]);
      const second = JSON.parse(lines[1]);

      assertEquals(output.code, 0);
      assertEquals(report.ok, true);
      assertEquals(report.result.ok, true);
      assertEquals(callCount, 2);
      assertEquals(
        first.conversations[1].value,
        "*text*\n<think>monolog</think>\ntext",
      );
      assertEquals(
        second.conversations[1].value,
        '*He sighed loudly* "Yes i know"\n<think>monolog</think>\nAs he exited the room',
      );
      assertStringIncludes(
        JSON.stringify(report.result.infos ?? []),
        "lua.fixed_inline_think",
      );
    } finally {
      await server.close();
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts surfaces lua stage failures with lua-specific error kind",
  permissions: { read: true, write: true, run: true, env: true, net: true },
  async fn() {
    const pipelinePath = await Deno.makeTempFile({ suffix: ".pipeline.yaml" });
    const outputDir = await Deno.makeTempDir({
      prefix: "datagen-output-lua-failure-",
    });

    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: lua-failure-run
model: yaml-model
outputDir: ${outputDir.replace(/\\/g, "/")}
stages:
  - id: lua_stage
    mode: lua
    instructions: Run lua
    lua:
      source: inline
      code: |
        this is invalid lua
`,
      );

      const output = await new Deno.Command(Deno.execPath(), {
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          "main.ts",
          "--console",
          "full",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();

      const stdout = new TextDecoder().decode(output.stdout).trim();
      const report = JSON.parse(new TextDecoder().decode(output.stderr).trim());

      assertEquals(output.code, 3);
      assertEquals(stdout, "");
      assertEquals(report.ok, false);
      assertEquals(report.result.ok, false);
      assertEquals(report.result.failedStage.stageIdentifier, "lua_stage");
      assertEquals(
        report.result.failedStage.error.kind,
        "lua_execution_failed",
      );
    } finally {
      await Deno.remove(pipelinePath).catch(() => {});
      await Deno.remove(outputDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name: "main.ts prints help to stdout and exits 0",
  permissions: { run: true, read: true },
  async fn() {
    const output = await new Deno.Command(Deno.execPath(), {
      args: [
        "run",
        "--allow-read",
        "--allow-write",
        "--allow-env",
        "--allow-net",
        "--allow-sys=hostname",
        "main.ts",
        "--help",
      ],
      stdout: "piped",
      stderr: "piped",
    }).output();
    assertEquals(output.code, 0);
    assertEquals(new TextDecoder().decode(output.stderr).trim(), "");
    assertStringIncludes(new TextDecoder().decode(output.stdout), "Usage:");
  },
});

Deno.test({
  name: "main.ts writes bare filename --out report paths relative to CWD",
  permissions: { read: true, write: true, net: true, run: true, env: true },
  async fn() {
    const server = startLocalServer(() =>
      Response.json({
        choices: [{ message: { content: "ok" } }],
      })
    );
    const workDir = await Deno.makeTempDir({ prefix: "datagen-cwd-out-" });
    const pipelinePath = `${workDir}/bare.pipeline.yaml`;
    const mainScript = `${Deno.cwd()}/main.ts`;
    try {
      await Deno.writeTextFile(
        pipelinePath,
        `
name: bare-out-run
model: yaml-model
endpoint: ${server.baseUrl}
outputDir: ${workDir.replace(/\\/g, "/")}
stages:
  - id: seed
    instructions: Say ok
`,
      );
      const output = await new Deno.Command(Deno.execPath(), {
        cwd: workDir,
        args: [
          "run",
          "--allow-read",
          "--allow-write",
          "--allow-net",
          "--allow-env",
          "--allow-sys=hostname",
          mainScript,
          "--console",
          "quiet",
          "--out",
          "report.json",
          pipelinePath,
        ],
        stdout: "piped",
        stderr: "piped",
      }).output();
      assertEquals(output.code, 0);
      const report = JSON.parse(
        await Deno.readTextFile(`${workDir}/report.json`),
      );
      assertEquals(report.ok, true);
    } finally {
      await server.close();
      await Deno.remove(workDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "executeWorkflowFile continues writing checkpoints on --resume without --checkpoint-every and rejects non-streaming resume",
  permissions: { read: true, write: true, net: true, env: true },
  async fn() {
    const server = startLocalServer(() =>
      Response.json({
        choices: [{ message: { content: "Rewritten turn" } }],
      })
    );
    const workDir = await Deno.makeTempDir({ prefix: "datagen-resume-ckpt-" });
    const inputPath = `${workDir}/input.jsonl`;
    const pipelinePath = `${workDir}/stream.pipeline.yaml`;
    const nonStreamingPath = `${workDir}/batch.pipeline.yaml`;
    const checkpointPath = `${workDir}/stream-resume.checkpoint.json`;
    try {
      await Deno.writeTextFile(
        inputPath,
        [
          JSON.stringify({
            conversations: [
              { from: "human", value: "Q1" },
              { from: "gpt", value: "A1" },
            ],
          }),
          JSON.stringify({
            conversations: [
              { from: "human", value: "Q2" },
              { from: "gpt", value: "A2" },
            ],
          }),
        ].join("\n"),
      );
      await Deno.writeTextFile(
        pipelinePath,
        `
name: stream-resume
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
  readMode: stream
outputDir: ${workDir.replace(/\\/g, "/")}
stages:
  - id: rewrite
    mode: record_transform
    instructions: Rewrite
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles: [gpt]
`,
      );
      await Deno.writeTextFile(
        `${workDir}/stream-resume.jsonl`,
        JSON.stringify({
          conversations: [
            { from: "human", value: "Q1" },
            { from: "gpt", value: "Prior" },
          ],
        }) + "\n",
      );
      await Deno.writeTextFile(
        checkpointPath,
        JSON.stringify({
          version: 1,
          pipelinePath,
          outputJsonlPath: `${workDir}/stream-resume.jsonl`,
          stageIdentifier: "rewrite",
          inputPath,
          nextRecordOffset: 1,
          updatedAt: new Date().toISOString(),
        }),
      );

      const resumed = await executeWorkflowFile({
        pipelinePath,
        overrides: { resumePath: checkpointPath },
      });
      assertEquals(resumed.result.ok, true);
      const updatedCheckpoint = JSON.parse(
        await Deno.readTextFile(checkpointPath),
      );
      assertEquals(updatedCheckpoint.nextRecordOffset, 2);

      await Deno.writeTextFile(
        nonStreamingPath,
        `
name: non-streaming
model: yaml-model
endpoint: ${server.baseUrl}
outputDir: ${workDir.replace(/\\/g, "/")}
stages:
  - id: seed
    instructions: Seed
`,
      );
      await assertRejects(
        () =>
          executeWorkflowFile({
            pipelinePath: nonStreamingPath,
            overrides: { checkpointEvery: 1 },
          }),
        Error,
        "--resume and --checkpoint-every are only supported",
      );
      const nonStreamingCheckpointPath =
        `${workDir}/non-streaming.checkpoint.json`;
      await Deno.writeTextFile(
        nonStreamingCheckpointPath,
        JSON.stringify({
          version: 1,
          pipelinePath: nonStreamingPath,
          outputJsonlPath: `${workDir}/non-streaming.jsonl`,
          stageIdentifier: "seed",
          nextRecordOffset: 1,
          updatedAt: new Date().toISOString(),
        }),
      );
      await assertRejects(
        () =>
          executeWorkflowFile({
            pipelinePath: nonStreamingPath,
            overrides: { resumePath: nonStreamingCheckpointPath },
          }),
        Error,
        "--resume and --checkpoint-every are only supported",
      );
    } finally {
      await server.close();
      await Deno.remove(workDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "executeWorkflowFile skips child pipeline.input load on workflow_delegate pipeline_input and omits JSONL when final stage is skipped",
  permissions: { read: true, write: true, net: true, env: true },
  async fn() {
    const server = startLocalServer(() =>
      Response.json({
        choices: [{ message: { content: "child-ok" } }],
      })
    );
    const workDir = await Deno.makeTempDir({
      prefix: "datagen-delegate-skip-",
    });
    const childPath = `${workDir}/child.pipeline.yaml`;
    const parentPath = `${workDir}/parent.pipeline.yaml`;
    const skippedPath = `${workDir}/skipped.pipeline.yaml`;
    try {
      await Deno.writeTextFile(
        childPath,
        `
name: child-workflow
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${workDir.replace(/\\/g, "/")}/does-not-exist.jsonl
  format: jsonl
stages:
  - id: consume
    instructions: Process delegated pipeline_input records
    input:
      source: pipeline_input
`,
      );
      await Deno.writeTextFile(
        parentPath,
        `
name: parent-workflow
model: yaml-model
endpoint: ${server.baseUrl}
outputDir: ${workDir.replace(/\\/g, "/")}
stages:
  - id: seed
    mode: lua
    instructions: Emit array
    lua:
      source: inline
      code: 'return { { item = "a" } }'
  - id: delegate_stage
    mode: workflow_delegate
    dependsOn: [seed]
    instructions: Call child
    delegate:
      workflowPath: ./child.pipeline.yaml
      inputFromPath: outputsByStage.seed
      inputAs: pipeline_input
`,
      );
      const delegatedRun = await executeWorkflowFile({
        pipelinePath: parentPath,
        overrides: {},
      });
      assertEquals(delegatedRun.result.ok, true);
      assertEquals(
        delegatedRun.result.outputsByStage.delegate_stage,
        "child-ok",
      );

      await Deno.writeTextFile(
        skippedPath,
        `
name: skipped-final
model: yaml-model
endpoint: ${server.baseUrl}
outputDir: ${workDir.replace(/\\/g, "/")}
stages:
  - id: gate
    mode: lua
    instructions: Emit false
    lua:
      source: inline
      code: 'return { run = false }'
  - id: optional_final
    mode: lua
    dependsOn: [gate]
    instructions: Skipped stage
    when:
      path: outputsByStage.gate.run
      equals: true
    lua:
      source: inline
      code: 'return { done = true }'
`,
      );
      const skippedRun = await executeWorkflowFile({
        pipelinePath: skippedPath,
        overrides: {},
      });
      assertEquals(skippedRun.result.ok, true);
      assertEquals(
        skippedRun.result.stageStatuses.optional_final,
        "skipped",
      );
      const jsonl = await Deno.readTextFile(skippedRun.outputJsonlPath);
      assertEquals(jsonl, "");
    } finally {
      await server.close();
      await Deno.remove(workDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "executeWorkflowFile does not commit streaming record or advance checkpoint when aborted inside Lua turn hook",
  permissions: { read: true, write: true, net: true, env: true },
  async fn() {
    const abortController = new AbortController();
    let callIndex = 0;
    const server = startLocalServer(() => {
      callIndex++;
      // Call 1: rewrite record 0; Call 2: turnPostprocess record 0
      // Call 3: rewrite record 1; Call 4: turnPostprocess record 1 (triggers abort)
      if (callIndex === 4) {
        queueMicrotask(() => abortController.abort(new Error("sigint hook")));
        return new Response("aborted", { status: 500 });
      }
      return Response.json({
        choices: [{ message: { content: `response-${callIndex}` } }],
      });
    });

    const workDir = await Deno.makeTempDir({
      prefix: "datagen-hook-abort-",
    });
    const inputPath = `${workDir}/input.jsonl`;
    const pipelinePath = `${workDir}/stream-hook.pipeline.yaml`;

    try {
      await Deno.writeTextFile(
        inputPath,
        [
          JSON.stringify({
            conversations: [
              { from: "human", value: "Q1" },
              { from: "gpt", value: "A1" },
            ],
          }),
          JSON.stringify({
            conversations: [
              { from: "human", value: "Q2" },
              { from: "gpt", value: "A2" },
            ],
          }),
        ].join("\n"),
      );
      await Deno.writeTextFile(
        pipelinePath,
        `
name: hook-abort-run
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
  readMode: stream
outputDir: ${workDir.replace(/\\/g, "/")}
stages:
  - id: rewrite
    mode: record_transform
    instructions: Rewrite assistant turn
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles: [gpt]
      turnPostprocess:
        source: inline
        code: |
          local ctx = ...
          local turn = Object.clone(ctx.turn)
          turn.checked = LLM.generate("verify"):await()
          return turn
`,
      );

      const run = await executeWorkflowFile({
        pipelinePath,
        overrides: { checkpointEvery: 1 },
        abortSignal: abortController.signal,
      });

      const report = JSON.parse(
        await Deno.readTextFile(`${workDir}/hook-abort-run.report.json`),
      );
      const checkpoint = JSON.parse(
        await Deno.readTextFile(`${workDir}/hook-abort-run.checkpoint.json`),
      );
      const outputLines = (
        await Deno.readTextFile(`${workDir}/hook-abort-run.jsonl`)
      ).trim().split(/\r?\n/);

      assertEquals(run.result.ok, false);
      assertEquals(run.result.failedStage?.error.kind, "interrupted");
      assertEquals(report.ok, false);
      assertEquals(report.processedCount, 1);
      assertEquals(checkpoint.nextRecordOffset, 1);
      assertEquals(outputLines.length, 1);
      assertStringIncludes(outputLines[0], "response-1");
    } finally {
      await server.close();
      await Deno.remove(workDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "executeWorkflowFile fails parent instead of warning when delegated child is aborted",
  permissions: { read: true, write: true, net: true, env: true },
  async fn() {
    const abortController = new AbortController();
    const server = startLocalServer(() => {
      abortController.abort(new Error("child aborted"));
      return Response.json({
        choices: [{ message: { content: "child response" } }],
      });
    });

    const workDir = await Deno.makeTempDir({
      prefix: "datagen-delegate-abort-",
    });
    const childPath = `${workDir}/child.pipeline.yaml`;
    const parentPath = `${workDir}/parent.pipeline.yaml`;

    try {
      await Deno.writeTextFile(
        childPath,
        `
name: child-abort
model: yaml-model
endpoint: ${server.baseUrl}
stages:
  - id: step1
    instructions: Say hello
`,
      );
      await Deno.writeTextFile(
        parentPath,
        `
name: parent-abort
model: yaml-model
endpoint: ${server.baseUrl}
outputDir: ${workDir.replace(/\\/g, "/")}
stages:
  - id: seed
    mode: lua
    instructions: Emit seed context
    lua:
      source: inline
      code: 'return { ok = true }'
  - id: call_child
    mode: workflow_delegate
    dependsOn: [seed]
    instructions: Call child with warn onFailure
    delegate:
      workflowPath: ./child.pipeline.yaml
      inputFromPath: outputsByStage.seed
      onFailure: warn
`,
      );

      const run = await executeWorkflowFile({
        pipelinePath: parentPath,
        overrides: {},
        abortSignal: abortController.signal,
      });

      assertEquals(run.result.ok, false);
      assertEquals(run.result.failedStage?.stageIdentifier, "call_child");
      assertEquals(run.result.failedStage?.error.kind, "interrupted");
      assertEquals("call_child" in run.result.outputsByStage, false);
    } finally {
      await server.close();
      await Deno.remove(workDir, { recursive: true }).catch(() => {});
    }
  },
});

Deno.test({
  name:
    "executeWorkflowFile stops eager and streaming record_transform on 401/403 inside Lua turn hooks without checkpointing failed records",
  permissions: { read: true, write: true, net: true, env: true },
  async fn() {
    let mode: "eager_preprocess" | "stream_postprocess" = "eager_preprocess";
    let callIndex = 0;
    const server = startLocalServer(() => {
      callIndex++;
      if (mode === "eager_preprocess") {
        return Response.json(
          { error: { message: "Incorrect API key" } },
          { status: 401 },
        );
      }
      // Streaming mode:
      // Call 1: rewrite record 0; Call 2: turnPostprocess record 0
      // Call 3: rewrite record 1; Call 4: turnPostprocess record 1 (403 auth error)
      if (callIndex === 4) {
        return Response.json(
          { error: { message: "Forbidden token" } },
          { status: 403 },
        );
      }
      return Response.json({
        choices: [{ message: { content: `ok-${callIndex}` } }],
      });
    });

    const workDir = await Deno.makeTempDir({
      prefix: "datagen-hook-auth-",
    });
    const inputPath = `${workDir}/input.jsonl`;
    const eagerPipelinePath = `${workDir}/eager-hook.pipeline.yaml`;
    const streamPipelinePath = `${workDir}/stream-hook.pipeline.yaml`;

    try {
      await Deno.writeTextFile(
        inputPath,
        [
          JSON.stringify({
            conversations: [
              { from: "human", value: "Q1" },
              { from: "gpt", value: "A1" },
            ],
          }),
          JSON.stringify({
            conversations: [
              { from: "human", value: "Q2" },
              { from: "gpt", value: "A2" },
            ],
          }),
        ].join("\n"),
      );

      await Deno.writeTextFile(
        eagerPipelinePath,
        `
name: eager-hook-auth
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
  readMode: eager
outputDir: ${workDir.replace(/\\/g, "/")}
stages:
  - id: rewrite
    mode: record_transform
    instructions: Rewrite assistant turn
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles: [gpt]
      turnPreprocess:
        source: inline
        code: |
          local ctx = ...
          local note = LLM.generate("check"):await()
          local turn = Object.clone(ctx.turn)
          turn.note = note
          return turn
`,
      );

      const eagerRun = await executeWorkflowFile({
        pipelinePath: eagerPipelinePath,
        overrides: {},
      });
      assertEquals(eagerRun.result.ok, false);
      assertEquals(
        eagerRun.result.failedStage?.error.kind,
        "model_call_failed",
      );
      assertEquals(eagerRun.result.failedStage?.error.retryable, false);
      assertEquals(callIndex, 1);

      mode = "stream_postprocess";
      callIndex = 0;
      await Deno.writeTextFile(
        streamPipelinePath,
        `
name: stream-hook-auth
model: yaml-model
endpoint: ${server.baseUrl}
input:
  path: ${inputPath.replace(/\\/g, "/")}
  format: jsonl
  readMode: stream
outputDir: ${workDir.replace(/\\/g, "/")}
stages:
  - id: rewrite
    mode: record_transform
    instructions: Rewrite assistant turn
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles: [gpt]
      turnPostprocess:
        source: inline
        code: |
          local ctx = ...
          local turn = Object.clone(ctx.turn)
          turn.checked = LLM.generate("verify"):await()
          return turn
`,
      );

      const streamRun = await executeWorkflowFile({
        pipelinePath: streamPipelinePath,
        overrides: { checkpointEvery: 1 },
      });
      const report = JSON.parse(
        await Deno.readTextFile(`${workDir}/stream-hook-auth.report.json`),
      );
      const checkpoint = JSON.parse(
        await Deno.readTextFile(`${workDir}/stream-hook-auth.checkpoint.json`),
      );
      const outputLines = (
        await Deno.readTextFile(`${workDir}/stream-hook-auth.jsonl`)
      ).trim().split(/\r?\n/);

      assertEquals(streamRun.result.ok, false);
      assertEquals(
        streamRun.result.failedStage?.error.kind,
        "model_call_failed",
      );
      assertEquals(streamRun.result.failedStage?.error.retryable, false);
      assertEquals(report.ok, false);
      assertEquals(report.processedCount, 1);
      assertEquals(checkpoint.nextRecordOffset, 1);
      assertEquals(outputLines.length, 1);
      assertStringIncludes(outputLines[0], "ok-1");
    } finally {
      await server.close();
      await Deno.remove(workDir, { recursive: true }).catch(() => {});
    }
  },
});
