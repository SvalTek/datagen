import {
  assertEquals,
  assertExists,
  assertRejects,
  assertStringIncludes,
} from "@std/assert";
import { APICallError, type LanguageModel } from "ai";
import { FunctionModel, setAllowModelRequests } from "@vibesjs/sdk";
import { z } from "zod";
import { VibesLlmExecutor } from "../lib/llm/executor.ts";
import { compileLlmContext } from "../lib/llm/context_compiler.ts";
import {
  isAuthorizationError,
  LlmStructuredOutputError,
} from "../lib/llm/types.ts";
import {
  STAGE_GENERATION_INSTRUCTIONS,
  STAGE_GENERATION_SYSTEM,
  StageGenerationAgent,
} from "../lib/llm/agents/stage_generation_agent.ts";

const modelConfig = {
  provider: "openai" as const,
  endpoint: "http://model.invalid",
  model: "test-model",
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

function response(text: string) {
  return {
    content: [{ type: "text" as const, text }],
    finishReason: { unified: "stop" as const, raw: "stop" },
    usage: {
      inputTokens: { total: 3, noCache: 3, cacheRead: 0, cacheWrite: 0 },
      outputTokens: { total: 2, text: 2, reasoning: 0 },
    },
    warnings: [],
  };
}

Deno.test("VibesLlmExecutor runs text agents and normalizes metadata", async () => {
  await withModelRequestsDisabled(async () => {
    const seen: unknown[] = [];
    const model = new FunctionModel(({ messages }) => {
      seen.push(messages);
      return response("hello");
    });
    const executor = new VibesLlmExecutor({}, () => model);
    const result = await executor.runText({
      agent: "text-generation",
      model: modelConfig,
      systemPrompt: "System",
      instructions: "Follow this",
      prompt: "Request",
      coordinates: { stageIdentifier: "generate", attempt: 1 },
    });

    assertEquals(result.output, "hello");
    assertEquals(result.metadata.agent, "text-generation");
    assertEquals(result.metadata.stageIdentifier, "generate");
    assertEquals(result.metadata.usage.totalTokens, 5);
    assertExists(result.metadata.callId);
    assertEquals("messages" in result, false);
    assertEquals(seen.length, 1);
  });
});

Deno.test("Vibes Agent boundary preserves compiled semantic message order", async () => {
  await withModelRequestsDisabled(async () => {
    let seenMessages: Array<{ role: string; content: unknown }> = [];
    const model = new FunctionModel(({ messages }) => {
      seenMessages = messages;
      return response("done");
    });
    const executor = new VibesLlmExecutor({}, () => model);
    const agent = new StageGenerationAgent(executor, modelConfig);
    const stage = {
      instructions: "Perform the stage task",
      system: "Follow the workflow policy",
      examples: [{ input: "demo input", output: "demo output" }],
      history: [
        { role: "user" as const, content: "synthetic user turn" },
        { role: "assistant" as const, content: "synthetic assistant turn" },
      ],
    };
    const compiled = await compileLlmContext({
      stage,
      agentSystem: STAGE_GENERATION_SYSTEM,
      agentInstructions: STAGE_GENERATION_INSTRUCTIONS,
      input: { target: true },
      inputText: "CURRENT TARGET",
      sourceHistory: [{ role: "user", content: "source history turn" }],
      templateContext: {
        priorStageOutputs: [],
        stage: { identifier: "ordered", index: 0 },
      },
    });

    const result = await agent.run({
      prompt: compiled.prompt,
      systemPrompt: compiled.systemPrompt,
      instructions: compiled.instructions,
      messageHistory: compiled.messageHistory,
    });

    assertEquals("messages" in result, false);
    assertEquals(seenMessages[0].role, "system");
    const systemMessage = seenMessages[0].content as string;
    const orderedSystemFragments = [
      "You execute one stage",
      "Follow the workflow policy",
      "Work only on the current request.",
    ];
    let previousIndex = -1;
    for (const fragment of orderedSystemFragments) {
      assertStringIncludes(systemMessage, fragment);
      const currentIndex = systemMessage.indexOf(fragment);
      assertEquals(currentIndex > previousIndex, true);
      previousIndex = currentIndex;
    }
    assertEquals(seenMessages.slice(1).map((message) => message.role), [
      "user",
      "assistant",
      "user",
      "user",
    ]);
    const userText = JSON.stringify(seenMessages.at(-1)?.content);
    assertEquals(
      userText,
      JSON.stringify([{
        type: "text",
        text:
          '<examples>\n<example id="ex-1">\n<input>\ndemo input\n</input>\n' +
          "<output>\ndemo output\n</output>\n</example>\n</examples>\n\n" +
          "<instructions>\nPerform the stage task\n</instructions>\n\n" +
          "<input>\nCURRENT TARGET\n</input>",
      }]),
    );
  });
});

Deno.test("VibesLlmExecutor applies the configured generated-history token budget", async () => {
  await withModelRequestsDisabled(async () => {
    let seenMessages: unknown[] = [];
    const model = new FunctionModel(({ messages }) => {
      seenMessages = messages;
      return response("trimmed");
    });
    const executor = new VibesLlmExecutor({}, () => model);
    const messageHistory = Array.from({ length: 12 }, (_, index) => ({
      role: index % 2 === 0 ? "user" as const : "assistant" as const,
      content: `Historical turn ${index}: ${"long context ".repeat(20)}`,
    }));

    await executor.runText({
      agent: "text-generation",
      model: modelConfig,
      prompt: "Current request",
      messageHistory,
      historyTokenBudget: 80,
    });

    assertEquals(seenMessages.length < messageHistory.length + 1, true);
    assertEquals(
      JSON.stringify(
        (seenMessages[seenMessages.length - 1] as { content: unknown }).content,
      ).includes("Current request"),
      true,
    );
  });
});

Deno.test("VibesLlmExecutor preserves current prompt even when historyTokenBudget is very tight", async () => {
  await withModelRequestsDisabled(async () => {
    let seenMessages: Array<{ role: string; content: unknown }> = [];
    const model = new FunctionModel(({ messages }) => {
      seenMessages = messages;
      return response("ok");
    });
    const executor = new VibesLlmExecutor({}, () => model);
    await executor.runText({
      agent: "text-generation",
      model: modelConfig,
      systemPrompt: "Long system prompt ".repeat(10),
      prompt: "Must keep this prompt",
      messageHistory: [
        { role: "user", content: "old user" },
        { role: "assistant", content: "old assistant" },
      ],
      historyTokenBudget: 10,
    });
    assertEquals(seenMessages.map((m) => m.role), ["system", "user"]);
    assertStringIncludes(
      JSON.stringify(seenMessages[1].content),
      "Must keep this prompt",
    );
  });
});

Deno.test("VibesLlmExecutor validates native structured output", async () => {
  await withModelRequestsDisabled(async () => {
    const model = new FunctionModel(() => response('{"name":"Ada"}'));
    const executor = new VibesLlmExecutor({}, () => model);
    const result = await executor.runStructured({
      agent: "stage-generation",
      model: modelConfig,
      prompt: "Return a person",
      schema: z.object({ name: z.string() }),
      outputMode: "native",
    });
    assertEquals(result.output, { name: "Ada" });
  });
});

Deno.test("VibesLlmExecutor privately envelopes root arrays", async () => {
  await withModelRequestsDisabled(async () => {
    const model = new FunctionModel(() => response('{"value":[1,2]}'));
    const executor = new VibesLlmExecutor({}, () => model);
    const result = await executor.runStructured({
      agent: "stage-generation",
      model: modelConfig,
      prompt: "Return numbers",
      schema: z.array(z.number()),
    });
    assertEquals(result.output, [1, 2]);
  });
});

Deno.test("VibesLlmExecutor exposes structured validation failure", async () => {
  await withModelRequestsDisabled(async () => {
    const model = new FunctionModel(() => response('{"name":4}'));
    const executor = new VibesLlmExecutor({}, () => model);
    await assertRejects(() =>
      executor.runStructured({
        agent: "stage-generation",
        model: modelConfig,
        prompt: "Return a person",
        schema: z.object({ name: z.string() }),
      })
    );
  });
});

Deno.test("VibesLlmExecutor preserves structured provider failures", async () => {
  await withModelRequestsDisabled(async () => {
    class ProviderFailure extends Error {}
    const model = new FunctionModel(() => {
      throw new ProviderFailure("HTTP 401 unauthorized");
    });
    const executor = new VibesLlmExecutor({}, () => model);
    await assertRejects(
      () =>
        executor.runStructured({
          agent: "stage-generation",
          model: modelConfig,
          prompt: "Return a person",
          schema: z.object({ name: z.string() }),
        }),
      ProviderFailure,
      "HTTP 401 unauthorized",
    );
  });
});

Deno.test("VibesLlmExecutor streams tokens through the Agent boundary", async () => {
  await withModelRequestsDisabled(async () => {
    const model = new FunctionModel(() => response("streamed"));
    const executor = new VibesLlmExecutor({}, () => model);
    const chunks: string[] = [];
    const result = await executor.streamText({
      agent: "text-generation",
      model: modelConfig,
      prompt: "Stream",
    }, (token) => chunks.push(token));

    assertEquals(chunks.join(""), "streamed");
    assertEquals(result.output, "streamed");
    assertEquals(result.metadata.streamed, true);
  });
});

Deno.test("VibesLlmExecutor rejects mid-stream error chunks instead of returning partial output", async () => {
  await withModelRequestsDisabled(async () => {
    const errorStreamModel: Exclude<LanguageModel, string> = {
      specificationVersion: "v3",
      provider: "test",
      modelId: "test-model",
      supportedUrls: {},
      doGenerate: () => {
        throw new Error("unused");
      },
      doStream: () =>
        Promise.resolve({
          stream: new ReadableStream({
            start(controller) {
              controller.enqueue({
                type: "text-delta",
                id: "1",
                delta: "partial ",
              });
              controller.enqueue({
                type: "error",
                error: { message: "Incorrect API key", statusCode: 401 },
              });
              controller.enqueue({
                type: "finish",
                finishReason: { unified: "error", raw: "error" },
                usage: {
                  inputTokens: {
                    total: 1,
                    noCache: 1,
                    cacheRead: 0,
                    cacheWrite: 0,
                  },
                  outputTokens: { total: 1, text: 1, reasoning: 0 },
                },
              });
              controller.close();
            },
          }),
        }),
    };
    const executor = new VibesLlmExecutor({}, () => errorStreamModel);
    const err = await assertRejects(
      () =>
        executor.streamText({
          agent: "text-generation",
          model: modelConfig,
          prompt: "Stream",
        }, () => {}),
      Error,
      "Incorrect API key",
    );
    assertEquals(isAuthorizationError(err), true);
  });
});

Deno.test("VibesLlmExecutor supports prompted structured mode", async () => {
  await withModelRequestsDisabled(async () => {
    const model = new FunctionModel(() => response('{"name":"Ada"}'));
    const executor = new VibesLlmExecutor({}, () => model);
    const result = await executor.runStructured({
      agent: "stage-generation",
      model: modelConfig,
      prompt: "Return a person",
      schema: z.object({ name: z.string() }),
      outputMode: "prompted",
    });
    assertEquals(result.output, { name: "Ada" });
  });
});

Deno.test("VibesLlmExecutor supports tool structured mode", async () => {
  await withModelRequestsDisabled(async () => {
    const model = new FunctionModel(({ tools }) => ({
      content: [{
        type: "tool-call" as const,
        toolCallId: "structured-1",
        toolName: tools[0].name,
        input: '{"name":"Ada"}',
      }],
      finishReason: { unified: "tool-calls" as const, raw: "tool_calls" },
      usage: {
        inputTokens: { total: 3, noCache: 3, cacheRead: 0, cacheWrite: 0 },
        outputTokens: { total: 2, text: 0, reasoning: 0 },
      },
      warnings: [],
    }));
    const executor = new VibesLlmExecutor({}, () => model);
    const result = await executor.runStructured({
      agent: "stage-generation",
      model: modelConfig,
      prompt: "Return a person",
      schema: z.object({ name: z.string() }),
      outputMode: "tool",
    });
    assertEquals(result.output, { name: "Ada" });
  });
});

Deno.test("VibesLlmExecutor retains rawOutput on prompted MaxRetriesError and honors abortSignal", async () => {
  await withModelRequestsDisabled(async () => {
    const badModel = new FunctionModel(() => response("not json at all"));
    const executor = new VibesLlmExecutor({}, () => badModel);
    const err = await assertRejects(
      () =>
        executor.runStructured({
          agent: "stage-generation",
          model: modelConfig,
          prompt: "Return JSON",
          schema: z.object({ name: z.string() }),
          outputMode: "prompted",
        }),
      LlmStructuredOutputError,
    );
    assertEquals(err.rawOutput, "not json at all");

    const controller = new AbortController();
    controller.abort(new Error("User cancelled"));
    await assertRejects(
      () =>
        executor.runText({
          agent: "text-generation",
          model: modelConfig,
          prompt: "Should abort",
          abortSignal: controller.signal,
        }),
      Error,
      "User cancelled",
    );
  });
});

Deno.test("isAuthorizationError inspects APICallError status codes and provider messages", () => {
  const api401 = new APICallError({
    message: "Incorrect API key provided",
    url: "https://api.example.com/v1/chat/completions",
    requestBodyValues: {},
    statusCode: 401,
    isRetryable: false,
  });
  assertEquals(isAuthorizationError(api401), true);
  assertEquals(isAuthorizationError({ statusCode: 403, message: "No" }), true);
  assertEquals(
    isAuthorizationError(new Error("No auth credentials found")),
    true,
  );
  assertEquals(isAuthorizationError(new Error("Rate limit exceeded")), false);
});
