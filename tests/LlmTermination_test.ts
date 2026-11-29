import { assertEquals, assertRejects } from "@std/assert";
import { FunctionModel, setAllowModelRequests } from "@vibesjs/sdk";
import { z } from "zod";
import { VibesLlmExecutor } from "../lib/llm/executor.ts";
import { LlmTruncatedOutputError } from "../lib/llm/types.ts";
import { ConversationRewriteAgent } from "../lib/llm/agents/conversation_rewrite_agent.ts";
import { rewriteConversationRecord } from "../lib/ConversationRewrite.ts";
import { StageExecutionEngine } from "../lib/StageExecutionEngine.ts";
import type { StageInput } from "../structures/TaskSchema.ts";

const config = {
  provider: "openai" as const,
  endpoint: "http://unused.invalid",
  model: "test",
};
function response(text: string, reason: "length" | "stop" = "stop") {
  return {
    content: [{ type: "text" as const, text }],
    finishReason: { unified: reason, raw: reason },
    usage: {
      inputTokens: { total: 12, noCache: 12, cacheRead: 0, cacheWrite: 0 },
      outputTokens: { total: 8, text: 8, reasoning: 0 },
    },
    warnings: [],
  };
}
const stage: StageInput = {
  mode: "record_transform",
  instructions: "Rewrite the selected turn.",
  transform: {
    kind: "conversation_rewrite",
    conversationsPath: "conversations",
    roleField: "from",
    contentField: "value",
    targetRoles: ["gpt"],
  },
};
const record = {
  conversations: [{ from: "human", value: "Explain sorting." }, {
    from: "gpt",
    value: "Original complete answer.",
  }],
};

async function withModelRequestsDisabled(
  fn: () => Promise<void>,
): Promise<void> {
  setAllowModelRequests(false);
  try {
    await fn();
  } finally {
    setAllowModelRequests(true);
  }
}

for (const mode of ["text", "structured", "stream"] as const) {
  Deno.test(`executor rejects length termination in ${mode} mode`, async () => {
    await withModelRequestsDisabled(async () => {
      const executor = new VibesLlmExecutor(
        {},
        () =>
          new FunctionModel(() => response('{"answer":"partial"}', "length")),
      );
      const request = {
        agent: "test",
        model: config,
        prompt: "Explain sorting.",
        settings: { max_tokens: 2048 },
      };
      const error = await assertRejects(
        () =>
          mode === "structured"
            ? executor.runStructured({
              ...request,
              schema: z.object({ answer: z.string() }),
            })
            : mode === "stream"
            ? executor.streamText(request, () => {})
            : executor.runText(request),
        LlmTruncatedOutputError,
      );
      assertEquals(error.metadata.finishReason, "length");
      assertEquals(error.metadata.usage.totalTokens, 20);
      assertEquals(error.rawOutput, '{"answer":"partial"}');
    });
  });
}

Deno.test("rewrite truncation preserves original and retries only when configured", async () => {
  await withModelRequestsDisabled(async () => {
    for (const streamed of [false, true]) {
      let calls = 0;
      const executor = new VibesLlmExecutor(
        {},
        () =>
          new FunctionModel(() =>
            response(
              ++calls === 1 ? "Partial" : "Complete replacement",
              calls === 1 ? "length" : "stop",
            )
          ),
      );
      const factory = () => new ConversationRewriteAgent(executor, config);
      const failed = await rewriteConversationRecord({
        record,
        stage,
        agentFactory: factory,
        streamModelCalls: streamed,
      });
      assertEquals(failed.record, record);
      assertEquals(failed.warnings[0].kind, "model_output_truncated");
      assertEquals(failed.llmRuns[0].finishReason, "length");
      calls = 0;
      const retried = await rewriteConversationRecord({
        record,
        stage: { ...stage, retry: { enabled: true, maxAttempts: 2 } },
        agentFactory: factory,
        streamModelCalls: streamed,
      });
      assertEquals(retried.warnings, []);
      assertEquals(retried.record, {
        conversations: [record.conversations[0], {
          from: "gpt",
          value: "Complete replacement",
        }],
      });
      assertEquals(retried.llmRuns.map((run) => run.finishReason), [
        "length",
        "stop",
      ]);
    }
  });
});

Deno.test("rewrite selection does not change source speaker roles", async () => {
  await withModelRequestsDisabled(async () => {
    const seen: string[][] = [];
    const executor = new VibesLlmExecutor(
      {},
      () =>
        new FunctionModel(({ messages }) => {
          seen.push(messages.map((message) => message.role));
          return response("Rewritten user question");
        }),
    );
    await rewriteConversationRecord({
      record: {
        conversations: [...record.conversations, {
          from: "human",
          value: "What about merge sort?",
        }],
      },
      stage: {
        ...stage,
        transform: { ...stage.transform!, targetRoles: ["human"] },
      },
      agentFactory: () => new ConversationRewriteAgent(executor, config),
    });
    assertEquals(seen[1], ["system", "user", "assistant", "user"]);
  });
});

Deno.test("stage retries truncated output and accounts for both model calls", async () => {
  await withModelRequestsDisabled(async () => {
    let calls = 0;
    const executor = new VibesLlmExecutor(
      {},
      () =>
        new FunctionModel(() =>
          response(
            ++calls === 1
              ? '{"value":[{"id":1}]}'
              : calls === 2
              ? "Partial"
              : "Complete",
            calls === 2 ? "length" : "stop",
          )
        ),
    );
    const result = await new StageExecutionEngine({
      model: "test",
      llmExecutor: executor,
    }).executeStages(
      [
        {
          name: "seed",
          instructions: "Return items",
          constrain: {
            type: "array",
            items: { type: "object", shape: { id: { type: "number" } } },
          },
        },
        {
          name: "generate",
          mode: "iter",
          instructions: "Explain sorting",
          retry: { enabled: true, maxAttempts: 2 },
        },
      ],
      undefined,
      [{ id: 1 }],
    );
    assertEquals(result.failedStage, undefined);
    assertEquals(calls, 3);
    assertEquals(
      result.llmRunsByStage.generate.runs.map((run) => run.finishReason),
      ["length", "stop"],
    );
  });
});
