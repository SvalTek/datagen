import { assertEquals, assertStringIncludes } from "@std/assert";
import { FunctionModel, setAllowModelRequests } from "@vibesjs/sdk";
import type { ModelMessage } from "ai";
import { VibesLlmExecutor } from "../lib/llm/executor.ts";
import { StageExecutionEngine } from "../lib/StageExecutionEngine.ts";
import { executeWorkflowFile } from "../lib/WorkflowRuntime.ts";
import type { StageInput } from "../structures/TaskSchema.ts";

function response(text: string, reason: "stop" | "length" = "stop") {
  return {
    content: [{ type: "text" as const, text }],
    finishReason: { unified: reason, raw: reason },
    usage: {
      inputTokens: { total: 50, noCache: 50, cacheRead: 0, cacheWrite: 0 },
      outputTokens: { total: 30, text: 30, reasoning: 0 },
    },
    warnings: [],
  };
}
const seed: StageInput = {
  name: "seed",
  instructions: "Generate items",
  constrain: { type: "array", items: { type: "number" } },
};

for (const invalid of ['{"answer":12}', '{"answer":']) {
  Deno.test(`native structured correction retries rejected output: ${invalid}`, async () => {
    setAllowModelRequests(false);
    const seen: ModelMessage[][] = [];
    const executor = new VibesLlmExecutor(
      {},
      () =>
        new FunctionModel(({ messages }) => {
          seen.push(messages);
          return response(
            seen.length === 1
              ? '{"value":[1]}'
              : seen.length === 2
              ? invalid
              : '{"answer":"corrected"}',
          );
        }),
    );
    const result = await new StageExecutionEngine({
      model: "teacher",
      llmExecutor: executor,
    }).executeStages([
      seed,
      {
        name: "rewrite",
        mode: "iter",
        instructions: "Return a string answer",
        includeHistory: true,
        constrain: { type: "object", shape: { answer: { type: "string" } } },
        retry: { enabled: true, maxAttempts: 2 },
      },
    ]);
    assertEquals(result.ok, true);
    assertEquals(seen.length, 3);
    assertEquals(result.outputsByStage.rewrite, [{ answer: "corrected" }]);
    assertEquals(result.traces[1].error?.kind, "constrain_mismatch");
    assertEquals(result.traces[1].rawModelOutput, invalid);
    assertEquals(result.llmRunsByStage.rewrite.runs.length, 2);
    assertEquals(result.llmRunsByStage.rewrite.totals.totalTokens, 160);
    assertEquals(seen[2].filter((message) => message.role === "assistant"), []);
    assertStringIncludes(
      JSON.stringify(seen[2].at(-1)?.content),
      "Previous Attempt Failed",
    );
  });
}

Deno.test("priorTurns bounds accumulated history including an explicit zero", async () => {
  setAllowModelRequests(false);
  for (const limit of [0, 2]) {
    const seen: ModelMessage[][] = [];
    const executor = new VibesLlmExecutor(
      {},
      () =>
        new FunctionModel(({ messages }) => {
          seen.push(messages);
          return response(
            seen.length === 1 ? '{"value":[1,2,3,4]}' : "Accepted answer",
          );
        }),
    );
    const result = await new StageExecutionEngine({
      model: "teacher",
      llmExecutor: executor,
      completionOptions: { num_ctx: 8192, max_tokens: 2048 },
    }).executeStages([
      seed,
      {
        name: "generate",
        mode: "iter",
        instructions: "Generate an answer",
        includeHistory: true,
        priorTurns: limit,
        maxHistoryTokens: 4096,
      },
    ]);
    assertEquals(result.ok, true);
    const last = seen.at(-1)!;
    assertEquals(
      last.filter((message) => message.role !== "system").length,
      limit + 1,
    );
    assertEquals(last.at(-1)?.role, "user");
  }
});

Deno.test("unseeded examples cover the pool and stay stable across item retries", async () => {
  setAllowModelRequests(false);
  const slices: string[][] = [];
  let calls = 0;
  const executor = new VibesLlmExecutor(
    {},
    () =>
      new FunctionModel(({ messages }) => {
        calls++;
        if (calls === 1) return response('{"value":[1,2,3,4]}');
        slices.push(
          JSON.stringify(messages.at(-1)?.content).match(/EXAMPLE_\d+/g) ?? [],
        );
        return response(
          calls === 2 ? "Partial" : "Complete answer",
          calls === 2 ? "length" : "stop",
        );
      }),
  );
  const generation: StageInput = {
    name: "generate",
    mode: "iter",
    instructions: "Generate",
    randomExamples: true,
    exampleCount: 2,
    examples: Array.from(
      { length: 8 },
      (_, i) => ({ input: `EXAMPLE_${i}`, output: `RESULT_${i}` }),
    ),
    retry: { enabled: true, maxAttempts: 2 },
  };
  const result = await new StageExecutionEngine({
    model: "teacher",
    llmExecutor: executor,
  }).executeStages([seed, generation]);
  assertEquals(result.ok, true);
  assertEquals(slices[0], slices[1]);
  assertEquals(new Set([slices[0], ...slices.slice(2)].flat()).size, 8);
  assertEquals(generation.exampleSeed, undefined);
});

for (const status of [400, 401]) {
  Deno.test(`eager and streaming rewrites share provider failure policy (${status})`, async () => {
    setAllowModelRequests(true);
    const directory = await Deno.makeTempDir({
      prefix: "datagen-failure-parity-",
    });
    const server = Deno.serve(
      { hostname: "127.0.0.1", port: 0, onListen() {} },
      () =>
        Response.json({
          error: {
            message: status === 401 ? "Unauthorized" : "Model unavailable",
            type: "model_error",
          },
        }, { status }),
    );
    const root = directory.replaceAll("\\", "/");
    const original = {
      conversations: [{ from: "human", value: "Explain sorting" }, {
        from: "gpt",
        value: "Original answer",
      }],
    };
    try {
      await Deno.writeTextFile(
        `${root}/input.jsonl`,
        JSON.stringify(original) + "\n",
      );
      for (const readMode of ["eager", "stream"]) {
        const pipelinePath = `${root}/${readMode}.yaml`;
        await Deno.writeTextFile(
          pipelinePath,
          `name: ${readMode}
model: teacher
provider: openai
endpoint: http://127.0.0.1:${server.addr.port}
input:
  path: ${root}/input.jsonl
  format: jsonl
  readMode: ${readMode}
outputDir: ${root}
stages:
  - name: rewrite
    mode: record_transform
    instructions: Rewrite assistant turns
    transform:
      kind: conversation_rewrite
      conversationsPath: conversations
      roleField: from
      contentField: value
      targetRoles: [gpt]
`,
        );
        const run = await executeWorkflowFile({ pipelinePath, overrides: {} });
        assertEquals(run.result.ok, status !== 401);
        if (status === 400) {
          assertEquals(run.result.warnings[0].kind, "model_call_failed");
          assertEquals(
            JSON.parse((await Deno.readTextFile(run.outputJsonlPath)).trim()),
            original,
          );
        } else {
          assertEquals(run.result.failedStage?.error.kind, "model_call_failed");
        }
      }
    } finally {
      await server.shutdown();
      await Deno.remove(directory, { recursive: true });
      setAllowModelRequests(false);
    }
  });
}
