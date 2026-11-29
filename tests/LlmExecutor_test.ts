import {
  assertEquals,
  assertExists,
  assertRejects,
  assertStringIncludes,
} from "@std/assert";
import { FunctionModel, setAllowModelRequests } from "@vibesjs/sdk";
import { z } from "zod";
import { VibesLlmExecutor } from "../lib/llm/executor.ts";
import { compileLlmContext } from "../lib/llm/context_compiler.ts";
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
  setAllowModelRequests(false);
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

Deno.test("Vibes Agent boundary preserves compiled semantic message order", async () => {
  setAllowModelRequests(false);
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
    instructions: compiled.instructions ?? "",
    messageHistory: compiled.messageHistory,
  });

  assertEquals("messages" in result, false);
  // One leading system message carries the agent role, then stage.system, then
  // the agent's standing contract. History turns follow, and the final user
  // turn holds every static stage block plus the current input.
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
  // Synthetic history, then the real source turn, then the current input.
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
      text: '<examples>\n<example id="ex-1">\n<input>\ndemo input</input>\n' +
        "<output>\ndemo output</output>\n</example>\n</examples>\n\n" +
        "<instructions>\nPerform the stage task\n</instructions>\n\n" +
        "CURRENT TARGET",
    }]),
  );
});

Deno.test("VibesLlmExecutor applies the configured generated-history token budget", async () => {
  setAllowModelRequests(false);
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

Deno.test("VibesLlmExecutor validates native structured output", async () => {
  setAllowModelRequests(false);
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

Deno.test("VibesLlmExecutor privately envelopes root arrays", async () => {
  setAllowModelRequests(false);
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

Deno.test("VibesLlmExecutor exposes structured validation failure", async () => {
  setAllowModelRequests(false);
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

Deno.test("VibesLlmExecutor preserves structured provider failures", async () => {
  setAllowModelRequests(false);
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

Deno.test("VibesLlmExecutor streams tokens through the Agent boundary", async () => {
  setAllowModelRequests(false);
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

Deno.test("VibesLlmExecutor supports prompted structured mode", async () => {
  setAllowModelRequests(false);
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

Deno.test("VibesLlmExecutor supports tool structured mode", async () => {
  setAllowModelRequests(false);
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
