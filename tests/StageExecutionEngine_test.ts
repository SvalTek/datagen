import { assertEquals, assertExists, assertStringIncludes } from "@std/assert";
import {
  type ChatTransport,
  type ChatTransportPayload,
  TestLlmExecutor,
} from "./TestLlmExecutor.ts";
import { renderStageField } from "../lib/StageTemplate.ts";
import {
  buildStagePrompt,
  StageExecutionEngine,
} from "../lib/StageExecutionEngine.ts";
import type { StageInput } from "../structures/TaskSchema.ts";

function makeExecutorFromResponses(
  responses: Array<string | Error>,
  seenPayloads: ChatTransportPayload[],
): TestLlmExecutor {
  let callIndex = 0;

  const transport: ChatTransport = {
    endpoint: "mock://stage-execution",
    async request(payload) {
      seenPayloads.push(payload);
      const response = responses[callIndex++];

      if (response instanceof Error) {
        throw response;
      }

      return {
        choices: [{ message: { content: response ?? "{}" } }],
      };
    },
  };

  return new TestLlmExecutor("mock-model", {}, transport);
}

function getUserPrompt(payload: ChatTransportPayload): string {
  const userMessage = payload.messages[payload.messages.length - 1];
  return userMessage?.content ?? "";
}

function getSystemMessage(payload: ChatTransportPayload): string {
  return payload.messages.find((message) => message.role === "system")
    ?.content ??
    "";
}

Deno.test("StageExecutionEngine executes stages sequentially and chains prior JSON outputs", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [
      JSON.stringify({ seed: [1, 2] }),
      JSON.stringify({ refined: true }),
    ],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
    completionOptions: { temperature: 0, max_tokens: 128 },
  });

  const stages: StageInput[] = [
    {
      name: "seed",
      instructions: "Generate seed data",
      rules: { include: ["valid json"] },
      constrain: {
        type: "object",
        shape: {
          seed: { type: "array", items: { type: "number" } },
        },
      },
    },
    {
      name: "refine",
      instructions: "Refine using previous stage output",
      context: "Prior stage output should be visible",
      constrain: {
        type: "object",
        shape: { refined: { type: "boolean" } },
      },
    },
  ];

  const result = await engine.executeStages(stages, { dataset: "customers" });

  assertEquals(result.ok, true);
  assertEquals(result.traces.length, 2);
  assertEquals(result.outputsByStage.seed, { seed: [1, 2] });
  assertEquals(result.outputsByStage.refine, { refined: true });

  // Static stage blocks (context, examples, rules, instructions) all ride in
  // the final user turn, ahead of the rendered per-call input.
  const firstSystem = getSystemMessage(seenPayloads[0]);
  assertStringIncludes(
    firstSystem,
    "You execute one stage of a Datagen dataset-generation workflow.",
  );
  assertStringIncludes(
    firstSystem,
    "Work only on the current request.",
  );
  const firstPrompt = getUserPrompt(seenPayloads[0]);
  assertEquals(
    firstPrompt.indexOf("<rules>") <
        firstPrompt.indexOf("<instructions>\nGenerate seed data") &&
      firstPrompt.indexOf("<instructions>\nGenerate seed data") <
        firstPrompt.indexOf("Initial Context (JSON):"),
    true,
  );
  assertStringIncludes(
    firstPrompt,
    "<instructions>\nGenerate seed data\n</instructions>",
  );
  assertStringIncludes(firstPrompt, "- valid json");
  assertStringIncludes(firstPrompt, "Initial Context (JSON):");
  assertStringIncludes(firstPrompt, '"dataset": "customers"');

  const secondPrompt = getUserPrompt(seenPayloads[1]);
  assertStringIncludes(
    secondPrompt,
    "<context>\nPrior stage output should be visible\n</context>",
  );
  assertStringIncludes(
    secondPrompt,
    "<instructions>\nRefine using previous stage output\n</instructions>",
  );
  assertStringIncludes(
    secondPrompt,
    "Prior Stage Outputs For Chaining (JSON):",
  );
  assertStringIncludes(secondPrompt, '"stageIdentifier": "seed"');
  assertStringIncludes(secondPrompt, '"seed": [');
});

Deno.test("StageExecutionEngine sends stage system as a system message", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [JSON.stringify({ ok: true })],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages([{
    name: "system-stage",
    system: "You are a strict JSON reviewer.",
    instructions: "Emit an object.",
  }]);

  assertEquals(result.ok, true);
  assertEquals(seenPayloads[0].messages.map((message) => message.role), [
    "system",
    "user",
  ]);
  const systemMessage = getSystemMessage(seenPayloads[0]);
  assertStringIncludes(
    systemMessage,
    "You are a strict JSON reviewer.",
  );
  assertEquals(getUserPrompt(seenPayloads[0]).includes("System:\n"), false);
  // stage.instructions is a static block: it renders into the final user turn
  // and never joins the system channel.
  assertStringIncludes(
    getUserPrompt(seenPayloads[0]),
    "<instructions>\nEmit an object.\n</instructions>",
  );
  assertEquals(
    systemMessage.includes("<instructions>\nEmit an object."),
    false,
  );
});

Deno.test("StageExecutionEngine preserves model_call_failed for constrained provider failures", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [new Error("upstream unavailable")],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages([{
    name: "seed",
    instructions: "Emit object",
    constrain: {
      type: "object",
      shape: { value: { type: "string" } },
    },
  }]);

  assertEquals(result.ok, false);
  assertEquals(result.traces.length, 1);
  assertExists(result.failedStage);
  assertEquals(result.failedStage!.error.kind, "model_call_failed");
  assertEquals(result.failedStage!.error.stageIdentifier, "seed");
  assertEquals(result.failedStage!.error.stageIndex, 0);
  assertEquals(result.failedStage!.error.retryable, true);
  assertStringIncludes(
    result.failedStage!.error.message,
    "upstream unavailable",
  );
});

Deno.test("StageExecutionEngine validates constrain schema successfully and continues chaining", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [
      JSON.stringify({ user: { name: "Ada", active: true, score: 42 } }),
      JSON.stringify({ done: true }),
    ],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const stages: StageInput[] = [
    {
      name: "validate",
      instructions: "Emit validated object",
      constrain: {
        type: "object",
        shape: {
          user: {
            type: "object",
            shape: {
              name: { type: "string" },
              active: { type: "boolean" },
              score: { type: "number" },
            },
          },
        },
      },
    },
    {
      name: "follow-up",
      instructions: "Use prior output",
      constrain: {
        type: "object",
        shape: { done: { type: "boolean" } },
      },
    },
  ];

  const result = await engine.executeStages(stages);

  assertEquals(result.ok, true);
  assertEquals(result.traces.length, 2);
  assertEquals(result.outputsByStage.validate, {
    user: { name: "Ada", active: true, score: 42 },
  });
  assertEquals(result.outputsByStage["follow-up"], { done: true });

  const secondPrompt = getUserPrompt(seenPayloads[1]);
  assertStringIncludes(secondPrompt, '"stageIdentifier": "validate"');
});

Deno.test("StageExecutionEngine returns constrain_mismatch failure when parsed JSON violates constrain schema", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [JSON.stringify({ count: "not-a-number" })],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages([
    {
      name: "typed",
      instructions: "Emit typed object",
      constrain: {
        type: "object",
        shape: {
          count: { type: "number" },
        },
      },
    },
  ]);

  assertEquals(result.ok, false);
  assertExists(result.failedStage);
  assertEquals(result.failedStage!.stageIdentifier, "typed");
  assertEquals(result.failedStage!.error.kind, "constrain_mismatch");
  assertEquals(result.failedStage!.error.stageIdentifier, "typed");
  assertEquals(result.failedStage!.error.stageIndex, 0);
  assertEquals(result.failedStage!.error.retryable, true);
  assertEquals(
    result.failedStage!.error.rawModelOutput,
    JSON.stringify({ count: "not-a-number" }),
  );
  assertEquals(result.traces.length, 1);
  assertEquals(result.traces[0].parsedJsonOutput, undefined);
  assertEquals(result.outputsByStage, {});
});

Deno.test("StageExecutionEngine stops chaining when constrain validation fails", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [
      JSON.stringify({ items: ["x", "y"] }),
      JSON.stringify({ shouldNotRun: true }),
    ],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages([
    {
      name: "first",
      instructions: "Emit object",
      constrain: {
        type: "object",
        shape: {
          items: {
            type: "array",
            items: { type: "number" },
          },
        },
      },
    },
    {
      name: "second",
      instructions: "This stage must not execute",
    },
  ]);

  assertEquals(result.ok, false);
  assertExists(result.failedStage);
  assertEquals(result.failedStage!.stageIdentifier, "first");
  assertEquals(result.failedStage!.error.kind, "constrain_mismatch");
  assertEquals(result.traces.length, 1);
  assertEquals(seenPayloads.length, 1);
  assertEquals(result.outputsByStage, {});
});

Deno.test("StageExecutionEngine returns constrain_mismatch failure for nested constrain declaration violations", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [JSON.stringify({ user: { name: "Ada", profile: { age: "42" } } })],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages([
    {
      name: "nested",
      instructions: "Emit nested object",
      constrain: {
        type: "object",
        shape: {
          user: {
            type: "object",
            shape: {
              name: { type: "string" },
              profile: {
                type: "object",
                shape: {
                  age: { type: "number" },
                },
              },
            },
          },
        },
      },
    },
  ]);

  assertEquals(result.ok, false);
  assertExists(result.failedStage);
  assertEquals(result.failedStage!.error.kind, "constrain_mismatch");
  assertStringIncludes(
    result.failedStage!.error.message,
    "Structured output validation failed",
  );
  assertEquals(result.failedStage!.error.stageIdentifier, "nested");
  assertEquals(result.failedStage!.error.stageIndex, 0);
});

Deno.test("StageExecutionEngine supports multi-stage chain with constrain on stage 2", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [
      JSON.stringify({ seed: [1, 2, 3] }),
      JSON.stringify({ summary: { count: 3 } }),
    ],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });
  const result = await engine.executeStages([
    { name: "stage-1", instructions: "Generate seed data" },
    {
      name: "stage-2",
      instructions: "Summarize seed",
      constrain: {
        type: "object",
        shape: {
          summary: {
            type: "object",
            shape: {
              count: { type: "number" },
            },
          },
        },
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage["stage-2"], { summary: { count: 3 } });
  assertEquals(seenPayloads.length, 2);
  const secondPrompt = getUserPrompt(seenPayloads[1]);
  assertStringIncludes(secondPrompt, '"stageIdentifier": "stage-1"');
});

Deno.test("StageExecutionEngine normalizes invalid constrain declaration failures", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [JSON.stringify({ values: [1, 2, 3] })],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });
  const result = await engine.executeStages([
    {
      name: "invalid-constrain",
      instructions: "Emit array values",
      constrain: {
        type: "object",
        shape: {
          values: {
            type: "array",
            // invalid on purpose: missing `items`
          } as unknown as any,
        },
      },
    },
  ]);

  assertEquals(result.ok, false);
  assertExists(result.failedStage);
  assertEquals(result.failedStage!.error.kind, "constrain_mismatch");
  assertStringIncludes(
    result.failedStage!.error.message,
    "Invalid stage constrain declaration:",
  );
  assertStringIncludes(
    result.failedStage!.error.message,
    "Invalid constrain declaration",
  );
  assertEquals(result.failedStage!.error.stageIdentifier, "invalid-constrain");
  assertEquals(result.failedStage!.error.stageIndex, 0);
});

Deno.test("StageExecutionEngine starts each execution with isolated Agent state", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [
      JSON.stringify({ run: 1 }),
      JSON.stringify({ run: 2 }),
    ],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  await engine.executeStages([{ name: "first", instructions: "Run one" }]);
  await engine.executeStages([{ name: "second", instructions: "Run two" }]);

  assertEquals(seenPayloads.length, 2);
  assertEquals(seenPayloads[0].messages.length, 2);
  assertEquals(seenPayloads[1].messages.length, 2);
  assertStringIncludes(
    getUserPrompt(seenPayloads[1]),
    "<instructions>\nRun two\n</instructions>",
  );
  assertEquals(
    getUserPrompt(seenPayloads[0]).includes("Run two"),
    false,
  );
});

Deno.test("StageExecutionEngine isolates sequential batch stages from prior chat history", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [
      JSON.stringify({ seed: true }),
      JSON.stringify({ refined: true }),
    ],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages([
    { name: "seed", instructions: "Generate seed output" },
    { name: "refine", instructions: "Refine using previous stage output" },
  ]);

  assertEquals(result.ok, true);
  assertEquals(seenPayloads.length, 2);
  assertEquals(seenPayloads[0].messages.length, 2);
  assertEquals(seenPayloads[1].messages.length, 2);
  assertStringIncludes(
    getUserPrompt(seenPayloads[1]),
    '"stageIdentifier": "seed"',
  );
});

Deno.test("StageExecutionEngine isolates iter item requests under parallelism", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [
      JSON.stringify([{ id: 1 }, { id: 2 }, { id: 3 }]),
      JSON.stringify({ normalized: 1 }),
      JSON.stringify({ normalized: 2 }),
      JSON.stringify({ normalized: 3 }),
    ],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
    globalParallelism: 2,
  });

  const result = await engine.executeStages([
    {
      name: "seed",
      instructions: "Emit array",
      constrain: {
        type: "array",
        items: { type: "object", shape: { id: { type: "number" } } },
      },
    },
    {
      name: "normalize",
      mode: "iter",
      parallelism: 2,
      instructions: "Normalize each item",
      constrain: {
        type: "object",
        shape: { normalized: { type: "number" } },
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(seenPayloads.length, 4);
  for (const payload of seenPayloads.slice(1)) {
    assertEquals(payload.messages.length, 2);
  }
});

Deno.test("StageExecutionEngine accumulates successful iter Agent history when enabled", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [
        JSON.stringify([{ id: 1 }, { id: 2 }]),
        JSON.stringify({ normalized: 1 }),
        JSON.stringify({ normalized: 2 }),
      ],
      seenPayloads,
    ),
  });

  const result = await engine.executeStages([
    {
      name: "seed",
      instructions: "Emit array",
      constrain: {
        type: "array",
        items: { type: "object", shape: { id: { type: "number" } } },
      },
    },
    {
      name: "normalize",
      mode: "iter",
      includeHistory: true,
      instructions: "Normalize each item",
      constrain: {
        type: "object",
        shape: { normalized: { type: "number" } },
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(
    seenPayloads[2].messages.map((message) => message.role),
    ["system", "user", "assistant", "user"],
  );
  assertStringIncludes(seenPayloads[2].messages[1].content, '"id": 1');
  assertStringIncludes(seenPayloads[2].messages[3].content, '"id": 2');
});

Deno.test("StageExecutionEngine retries iter items without inheriting prior attempt chat history", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [
      JSON.stringify([{ id: 1 }]),
      "not-json",
      JSON.stringify({ repaired: true }),
    ],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages([
    {
      name: "seed",
      instructions: "Emit array",
      constrain: {
        type: "array",
        items: { type: "object", shape: { id: { type: "number" } } },
      },
    },
    {
      name: "repair",
      mode: "iter",
      instructions: "Repair the item",
      retry: { enabled: true, maxAttempts: 2 },
      constrain: {
        type: "object",
        shape: { repaired: { type: "boolean" } },
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(seenPayloads.length, 3);
  assertEquals(seenPayloads[2].messages.length, 2);
  assertStringIncludes(
    getUserPrompt(seenPayloads[2]),
    "Previous Attempt Failed:",
  );
});

Deno.test("StageExecutionEngine excludes failed attempts from generated iter history", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [
        JSON.stringify([{ id: 1 }, { id: 2 }]),
        "not-json",
        JSON.stringify({ normalized: 1 }),
        JSON.stringify({ normalized: 2 }),
      ],
      seenPayloads,
    ),
  });

  const result = await engine.executeStages([
    {
      name: "seed",
      instructions: "Emit array",
      constrain: {
        type: "array",
        items: { type: "object", shape: { id: { type: "number" } } },
      },
    },
    {
      name: "normalize",
      mode: "iter",
      includeHistory: true,
      instructions: "Normalize each item",
      retry: { enabled: true, maxAttempts: 2 },
      constrain: {
        type: "object",
        shape: { normalized: { type: "number" } },
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(seenPayloads[2].messages.length, 2);
  assertStringIncludes(
    getUserPrompt(seenPayloads[2]),
    "Previous Attempt Failed:",
  );
  assertEquals(seenPayloads[3].messages.length, 4);
  assertEquals(
    seenPayloads[3].messages.some((message) =>
      message.role === "assistant" && message.content === "not-json"
    ),
    false,
  );
  assertStringIncludes(seenPayloads[3].messages[1].content, '"id": 1');
  assertStringIncludes(seenPayloads[3].messages[3].content, '"id": 2');
});

Deno.test("StageExecutionEngine isolates constrained stages from prior chat history", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [
      JSON.stringify({ id: 1 }),
      JSON.stringify({ id: 2 }),
    ],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const constrain = {
    type: "object" as const,
    shape: {
      id: { type: "number" as const },
    },
  };

  const result = await engine.executeStages([
    {
      name: "first",
      instructions: "Emit object",
      constrain,
    },
    {
      name: "second",
      instructions: "Emit object",
      constrain,
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(seenPayloads.length, 2);
  assertEquals(seenPayloads[0].messages.length, 2);
  assertEquals(seenPayloads[1].messages.length, 2);
});

Deno.test("StageExecutionEngine applies per-stage reasoning to transport think flag", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const transport: ChatTransport = {
    endpoint: "mock://stage-execution",
    async request(payload) {
      seenPayloads.push(payload);
      return {
        choices: [{ message: { content: JSON.stringify({ ok: true }) } }],
      };
    },
  };
  const session = new TestLlmExecutor(
    "mock-model",
    { reasoning_mode: "think" },
    transport,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });
  const result = await engine.executeStages([
    { name: "stage-1", instructions: "No reasoning" },
    { name: "stage-2", instructions: "With reasoning", reasoning: true },
  ]);

  assertEquals(result.ok, true);
  assertEquals(seenPayloads[0].think, false);
  assertEquals(seenPayloads[1].think, true);
  assertEquals(seenPayloads[0].extra_body, undefined);
  assertEquals(seenPayloads[1].extra_body, undefined);
});

Deno.test("StageExecutionEngine reasoning false overrides inherited true defaults", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const transport: ChatTransport = {
    endpoint: "mock://stage-execution",
    async request(payload) {
      seenPayloads.push(payload);
      return {
        choices: [{ message: { content: JSON.stringify({ ok: true }) } }],
      };
    },
  };
  const session = new TestLlmExecutor(
    "mock-model",
    { think: true, reasoning_mode: "think" },
    transport,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });
  const result = await engine.executeStages([
    { name: "stage-1", instructions: "Force off", reasoning: false },
    { name: "stage-2", instructions: "Force on", reasoning: true },
  ]);

  assertEquals(result.ok, true);
  assertEquals(seenPayloads[0].think, false);
  assertEquals(seenPayloads[1].think, true);
});

Deno.test("StageExecutionEngine iter mode transforms each previous-array item as single-object input", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [
      JSON.stringify([{ id: 1, value: "a" }, { id: 2, value: "b" }]),
      JSON.stringify({ id: 1, value: "a", normalized: true }),
      JSON.stringify({ id: 2, value: "b", normalized: true }),
    ],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages([
    {
      name: "seed",
      instructions: "Emit array",
      constrain: {
        type: "array",
        items: {
          type: "object",
          shape: {
            id: { type: "number" },
            value: { type: "string" },
          },
        },
      },
    },
    {
      name: "normalize",
      mode: "iter",
      instructions: "Normalize one record",
      constrain: {
        type: "object",
        shape: {
          id: { type: "number" },
          value: { type: "string" },
          normalized: { type: "boolean" },
        },
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage.seed, [{ id: 1, value: "a" }, {
    id: 2,
    value: "b",
  }]);
  assertEquals(result.outputsByStage.normalize, [
    { id: 1, value: "a", normalized: true },
    { id: 2, value: "b", normalized: true },
  ]);
  assertEquals(seenPayloads.length, 3);

  const iterPrompt1 = getUserPrompt(seenPayloads[1]);
  const iterPrompt2 = getUserPrompt(seenPayloads[2]);
  assertStringIncludes(iterPrompt1, "Current Iter Item (JSON):");
  assertStringIncludes(iterPrompt1, '"id": 1');
  assertStringIncludes(iterPrompt2, '"id": 2');
});

Deno.test("StageExecutionEngine iter mode fails when previous stage output is not an array", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [JSON.stringify({ not: "array" })],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages([
    { name: "seed", instructions: "Emit object" },
    { name: "normalize", mode: "iter", instructions: "Normalize one record" },
  ]);

  assertEquals(result.ok, false);
  assertExists(result.failedStage);
  assertEquals(result.failedStage!.error.kind, "invalid_iter_input");
  assertStringIncludes(
    result.failedStage!.error.message,
    "requires previous stage 'seed' output to be a JSON array",
  );
});

Deno.test("StageExecutionEngine record_transform rewrites pipeline input records and accumulates warnings", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [
      "<reasoning>A</reasoning>\nHello",
      "   ",
    ],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages(
    [
      {
        name: "rewrite",
        mode: "record_transform",
        instructions: "Rewrite assistant turns.",
        transform: {
          kind: "conversation_rewrite",
          conversationsPath: "conversations",
          roleField: "from",
          contentField: "value",
          targetRoles: ["gpt"],
        },
      },
    ],
    undefined,
    [
      {
        conversations: [
          { from: "human", value: "Hi" },
          { from: "gpt", value: "Hello" },
        ],
      },
      {
        conversations: [
          { from: "human", value: "Hi again" },
          { from: "gpt", value: "Original" },
        ],
      },
    ],
  );

  assertEquals(result.ok, true);
  assertEquals(
    (result.outputsByStage.rewrite as any[])[0].conversations[1].value,
    "<reasoning>A</reasoning>\nHello",
  );
  assertEquals(
    (result.outputsByStage.rewrite as any[])[1].conversations[1].value,
    "Original",
  );
  assertEquals(result.warnings.length, 1);
  assertEquals(result.warnings[0].recordIndex, 1);
  assertEquals(result.warnings[0].kind, "empty_output");
});

Deno.test("StageExecutionEngine record_transform can consume previous stage arrays", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [
      JSON.stringify([
        {
          conversations: [
            { from: "human", value: "Hi" },
            { from: "gpt", value: "Hello" },
          ],
        },
      ]),
      "<reasoning>X</reasoning>\nHello",
    ],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages([
    {
      name: "seed",
      instructions: "Emit array",
      constrain: {
        type: "array",
        items: {
          type: "object",
          shape: {
            conversations: {
              type: "array",
              items: {
                type: "object",
                shape: {
                  from: { type: "string" },
                  value: { type: "string" },
                },
              },
            },
          },
        },
      },
    },
    {
      name: "rewrite",
      mode: "record_transform",
      instructions: "Rewrite assistant turns.",
      transform: {
        kind: "conversation_rewrite",
        conversationsPath: "conversations",
        roleField: "from",
        contentField: "value",
        targetRoles: ["gpt"],
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(
    (result.outputsByStage.rewrite as any[])[0].conversations[1].value,
    "<reasoning>X</reasoning>\nHello",
  );
});

Deno.test("StageExecutionEngine record_transform fails when required input array is missing", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses([], []),
  });

  const result = await engine.executeStages([
    {
      name: "rewrite",
      mode: "record_transform",
      instructions: "Rewrite assistant turns.",
      transform: {
        kind: "conversation_rewrite",
        conversationsPath: "conversations",
        roleField: "from",
        contentField: "value",
        targetRoles: ["gpt"],
      },
    },
  ]);

  assertEquals(result.ok, false);
  assertExists(result.failedStage);
  assertEquals(
    result.failedStage!.error.kind,
    "invalid_record_transform_input",
  );
});

Deno.test("StageExecutionEngine batch validator failure hard-fails stage by default", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [JSON.stringify({ content: "hello" })],
      [],
    ),
  });

  const result = await engine.executeStages([{
    name: "validate",
    instructions: "Emit object",
    validate: {
      rules: [{ path: "content", kind: "contains", value: "<reasoning>" }],
    },
  }]);

  assertEquals(result.ok, false);
  assertExists(result.failedStage);
  assertEquals(result.failedStage!.error.kind, "validator_mismatch");
});

Deno.test("StageExecutionEngine batch validator warning mode accumulates warnings and continues", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [JSON.stringify({ content: "hello" }), JSON.stringify({ done: true })],
      [],
    ),
  });

  const result = await engine.executeStages([
    {
      name: "validate",
      instructions: "Emit object",
      constrain: {
        type: "object",
        shape: { content: { type: "string" } },
      },
      validate: {
        onFailure: "warn",
        rules: [{ path: "content", kind: "contains", value: "<reasoning>" }],
      },
    },
    {
      name: "follow-up",
      instructions: "Continue",
      constrain: {
        type: "object",
        shape: { done: { type: "boolean" } },
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(result.warnings.length, 1);
  assertEquals(result.warnings[0].kind, "validator_mismatch.contains");
  assertEquals(result.outputsByStage["follow-up"], { done: true });
});

Deno.test("StageExecutionEngine batch mode pipeline_input source includes pipeline records in prompt", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [JSON.stringify({ processed: true })],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages(
    [{
      name: "process",
      mode: "batch",
      input: { source: "pipeline_input" },
      instructions: "Process input records",
    }],
    undefined,
    [{ id: 1 }, { id: 2 }],
  );

  assertEquals(result.ok, true);
  const prompt = getUserPrompt(seenPayloads[0]);
  assertStringIncludes(prompt, "Pipeline Input Records");
  assertStringIncludes(prompt, `"id": 1`);
  assertStringIncludes(prompt, `"id": 2`);
});

Deno.test("StageExecutionEngine batch mode defaults to pipeline_input for first stage", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [JSON.stringify({ processed: true })],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages(
    [{
      name: "process",
      instructions: "Process input records",
    }],
    undefined,
    [{ id: 1 }, { id: 2 }],
  );

  assertEquals(result.ok, true);
  const prompt = getUserPrompt(seenPayloads[0]);
  assertStringIncludes(prompt, "Pipeline Input Records");
  assertStringIncludes(prompt, `"id": 1`);
});

Deno.test("StageExecutionEngine batch mode previous_stage source does not include pipeline records", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [JSON.stringify({ first: true }), JSON.stringify({ second: true })],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages(
    [
      { name: "first", instructions: "First stage" },
      {
        name: "second",
        mode: "batch",
        input: { source: "previous_stage" },
        instructions: "Second stage",
      },
    ],
    undefined,
    [{ id: 1 }],
  );

  assertEquals(result.ok, true);
  const secondPrompt = getUserPrompt(seenPayloads[1]);
  assertStringIncludes(secondPrompt, "Prior Stage Outputs For Chaining");
  assertStringIncludes(secondPrompt, "first");
});

Deno.test("StageExecutionEngine record_transform validator failures keep original turn and capture subtraces", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [JSON.stringify({ content: "Hello" })],
      seenPayloads,
    ),
  });

  const result = await engine.executeStages(
    [{
      name: "rewrite",
      mode: "record_transform",
      instructions: "Rewrite assistant turns.",
      validate: {
        rules: [{ path: "content", kind: "contains", value: "<reasoning>" }],
      },
      transform: {
        kind: "conversation_rewrite",
        conversationsPath: "conversations",
        roleField: "from",
        contentField: "value",
        targetRoles: ["gpt"],
      },
    }],
    undefined,
    [{
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello" },
      ],
    }],
  );

  assertEquals(result.ok, true);
  assertEquals(
    (result.outputsByStage.rewrite as any[])[0].conversations[1].value,
    "Hello",
  );
  assertEquals(result.warnings.length, 1);
  assertEquals(result.warnings[0].kind, "validator_mismatch.contains");
  assertEquals(result.traces[0].subtraces?.length, 1);
  assertEquals(
    (result.traces[0].subtraces?.[0] as any).validationIssues[0].kind,
    "contains",
  );
});

Deno.test("StageExecutionEngine record_transform fails fast on authorization errors", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [new Error("HTTP 401: Unauthorized")],
      [],
    ),
  });

  const result = await engine.executeStages(
    [{
      name: "rewrite",
      mode: "record_transform",
      instructions: "Rewrite assistant turns.",
      transform: {
        kind: "conversation_rewrite",
        conversationsPath: "conversations",
        roleField: "from",
        contentField: "value",
        targetRoles: ["gpt"],
      },
    }],
    undefined,
    [{
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello" },
      ],
    }],
  );

  assertEquals(result.ok, false);
  assertExists(result.failedStage);
  assertEquals(result.failedStage!.error.kind, "model_call_failed");
  assertEquals(result.failedStage!.error.retryable, false);
  assertStringIncludes(result.failedStage!.error.message, "401");
  assertEquals(result.traces.length, 1);
  assertEquals(result.traces[0].success, false);
});

Deno.test("StageExecutionEngine record_transform preserves non-auth model call warnings", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [new Error("HTTP 429: Too Many Requests")],
      [],
    ),
  });

  const result = await engine.executeStages(
    [{
      name: "rewrite",
      mode: "record_transform",
      instructions: "Rewrite assistant turns.",
      transform: {
        kind: "conversation_rewrite",
        conversationsPath: "conversations",
        roleField: "from",
        contentField: "value",
        targetRoles: ["gpt"],
      },
    }],
    undefined,
    [{
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello" },
      ],
    }],
  );

  assertEquals(result.ok, true);
  assertEquals(result.warnings.length, 1);
  assertEquals(result.warnings[0].kind, "model_call_failed");
  assertStringIncludes(result.warnings[0].message, "429");
});

Deno.test("StageExecutionEngine iter retries after invalid structured output and succeeds", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [
        JSON.stringify([{ id: 1 }]),
        "not-json",
        JSON.stringify({ id: 1, normalized: true }),
      ],
      seenPayloads,
    ),
  });

  const result = await engine.executeStages([
    {
      name: "seed",
      instructions: "Emit array",
      constrain: {
        type: "array",
        items: { type: "object", shape: { id: { type: "number" } } },
      },
    },
    {
      name: "normalize",
      mode: "iter",
      instructions: "Normalize one record",
      retry: {
        enabled: true,
        maxAttempts: 2,
      },
      constrain: {
        type: "object",
        shape: {
          id: { type: "number" },
          normalized: { type: "boolean" },
        },
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals((result.outputsByStage.normalize as any[])[0].normalized, true);
  assertEquals(result.traces.length, 3);
  assertEquals(result.traces[1].attempt, 1);
  assertEquals(result.traces[2].attempt, 2);
  assertStringIncludes(
    getUserPrompt(seenPayloads[2]),
    "Previous Attempt Failed:",
  );
});

Deno.test("StageExecutionEngine iter retries after validator mismatch and succeeds", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [
        JSON.stringify([{ id: 1 }]),
        JSON.stringify({ normalized: false }),
        JSON.stringify({ normalized: true }),
      ],
      seenPayloads,
    ),
  });

  const result = await engine.executeStages([
    {
      name: "seed",
      instructions: "Emit array",
      constrain: {
        type: "array",
        items: { type: "object", shape: { id: { type: "number" } } },
      },
    },
    {
      name: "normalize",
      mode: "iter",
      instructions: "Normalize one record",
      retry: {
        enabled: true,
        maxAttempts: 2,
      },
      constrain: {
        type: "object",
        shape: { normalized: { type: "boolean" } },
      },
      validate: {
        rules: [{ path: "normalized", kind: "equals", value: true }],
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals((result.outputsByStage.normalize as any[])[0].normalized, true);
  assertStringIncludes(
    getUserPrompt(seenPayloads[2]),
    "- Reason:",
  );
  assertStringIncludes(
    getUserPrompt(seenPayloads[2]),
    "Next Attempt: 2 of 2",
  );
});

Deno.test("StageExecutionEngine iter still fails after exhausted retries", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [
        JSON.stringify([{ id: 1 }]),
        "not-json",
        "still-not-json",
      ],
      [],
    ),
  });

  const result = await engine.executeStages([
    {
      name: "seed",
      instructions: "Emit array",
      constrain: {
        type: "array",
        items: { type: "object", shape: { id: { type: "number" } } },
      },
    },
    {
      name: "normalize",
      mode: "iter",
      instructions: "Normalize one record",
      retry: {
        enabled: true,
        maxAttempts: 2,
      },
      constrain: {
        type: "object",
        shape: { normalized: { type: "boolean" } },
      },
    },
  ]);

  assertEquals(result.ok, false);
  assertExists(result.failedStage);
  assertEquals(result.traces.length, 3);
  assertEquals(result.failedStage!.error.kind, "constrain_mismatch");
});

Deno.test("StageExecutionEngine iter supports not_equal_to_path comparison validators", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [
        JSON.stringify([{ original: "Hello world" }]),
        JSON.stringify({ original: "Hello world", rewritten: "Hello there" }),
      ],
      [],
    ),
  });

  const result = await engine.executeStages([
    {
      name: "seed",
      instructions: "Emit array",
      constrain: {
        type: "array",
        items: {
          type: "object",
          shape: { original: { type: "string" } },
        },
      },
    },
    {
      name: "rewrite",
      mode: "iter",
      instructions: "Rewrite one record",
      constrain: {
        type: "object",
        shape: {
          original: { type: "string" },
          rewritten: { type: "string" },
        },
      },
      validate: {
        rules: [{
          path: "rewritten",
          kind: "not_equal_to_path",
          otherPath: "original",
        }],
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(
    (result.outputsByStage.rewrite as any[])[0].rewritten,
    "Hello there",
  );
});

Deno.test("StageExecutionEngine iter reports ref_missing when ref validators are used without refs", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [
        JSON.stringify([{ content: "Hello there" }]),
        JSON.stringify({ content: "Hello there" }),
      ],
      [],
    ),
  });

  const result = await engine.executeStages([
    {
      name: "seed",
      instructions: "Emit array",
      constrain: {
        type: "array",
        items: {
          type: "object",
          shape: { content: { type: "string" } },
        },
      },
    },
    {
      name: "rewrite",
      mode: "iter",
      instructions: "Rewrite one record",
      constrain: {
        type: "object",
        shape: { content: { type: "string" } },
      },
      validate: {
        rules: [{
          path: "content",
          kind: "max_similarity_to_ref",
          ref: "previous_same_role_turn.value",
          threshold: 0.82,
        }],
      },
    },
  ]);

  assertEquals(result.ok, false);
  assertExists(result.failedStage);
  assertEquals(result.failedStage!.error.kind, "validator_mismatch");
  assertStringIncludes(
    result.failedStage!.error.message,
    "Reference 'previous_same_role_turn'",
  );
});

Deno.test("StageExecutionEngine iter supports scoped comparison validators", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [
        JSON.stringify([{
          original: "<reasoning>chain</reasoning> Final answer A",
        }]),
        JSON.stringify({
          original: "<reasoning>chain</reasoning> Final answer A",
          rewritten: "<reasoning>chain</reasoning> Final answer B",
        }),
      ],
      [],
    ),
  });

  const result = await engine.executeStages([
    {
      name: "seed",
      instructions: "Emit array",
      constrain: {
        type: "array",
        items: {
          type: "object",
          shape: { original: { type: "string" } },
        },
      },
    },
    {
      name: "rewrite",
      mode: "iter",
      instructions: "Rewrite one record",
      constrain: {
        type: "object",
        shape: {
          original: { type: "string" },
          rewritten: { type: "string" },
        },
      },
      validate: {
        rules: [{
          path: "rewritten",
          kind: "max_similarity_to_path",
          otherPath: "original",
          threshold: 0.82,
          scope: {
            excludePatterns: [{
              pattern: "<reasoning>[\\s\\S]*?</reasoning>",
            }],
          },
        }],
      },
    },
  ]);

  assertEquals(result.ok, true);
});

Deno.test("StageExecutionEngine iter supports must_change_from_path and retries no-op outputs", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [
        JSON.stringify([{ original: "Hello world" }]),
        JSON.stringify({ original: "Hello world", rewritten: "Hello world" }),
        JSON.stringify({ original: "Hello world", rewritten: "Hello there" }),
      ],
      seenPayloads,
    ),
  });

  const result = await engine.executeStages([
    {
      name: "seed",
      instructions: "Emit array",
      constrain: {
        type: "array",
        items: {
          type: "object",
          shape: { original: { type: "string" } },
        },
      },
    },
    {
      name: "rewrite",
      mode: "iter",
      instructions: "Rewrite one record",
      retry: {
        enabled: true,
        maxAttempts: 2,
      },
      constrain: {
        type: "object",
        shape: {
          original: { type: "string" },
          rewritten: { type: "string" },
        },
      },
      validate: {
        rules: [{
          path: "rewritten",
          kind: "must_change_from_path",
          otherPath: "original",
        }],
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(
    (result.outputsByStage.rewrite as any[])[0].rewritten,
    "Hello there",
  );
  assertStringIncludes(
    getUserPrompt(seenPayloads[2]),
    "Value must differ from value at path 'original'",
  );
});

Deno.test("StageExecutionEngine emits one iter progress event per item", async () => {
  const progressEvents: Array<{
    stageIdentifier: string;
    current: number;
    total?: number;
    warningsSoFar: number;
  }> = [];
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [
        JSON.stringify([{ id: 1 }, { id: 2 }]),
        JSON.stringify({ id: 1, normalized: true }),
        JSON.stringify({ id: 2, normalized: true }),
      ],
      [],
    ),
    progress: {
      onProgress: (event) =>
        progressEvents.push({
          stageIdentifier: event.stageIdentifier,
          current: event.current,
          total: event.total,
          warningsSoFar: event.warningsSoFar,
        }),
    },
  });

  const result = await engine.executeStages([
    {
      name: "seed",
      instructions: "Emit array",
      constrain: {
        type: "array",
        items: { type: "object", shape: { id: { type: "number" } } },
      },
    },
    {
      name: "normalize",
      mode: "iter",
      instructions: "Normalize one item",
      constrain: {
        type: "object",
        shape: {
          id: { type: "number" },
          normalized: { type: "boolean" },
        },
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(progressEvents, [
    { stageIdentifier: "normalize", current: 0, total: 2, warningsSoFar: 0 },
    { stageIdentifier: "normalize", current: 1, total: 2, warningsSoFar: 0 },
    { stageIdentifier: "normalize", current: 2, total: 2, warningsSoFar: 0 },
  ]);
});

Deno.test("StageExecutionEngine emits record_transform progress events with warning counts", async () => {
  const progressEvents: Array<{
    current: number;
    total?: number;
    warningsSoFar: number;
  }> = [];
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [
        "<reasoning>One</reasoning>\nHello",
        "   ",
      ],
      [],
    ),
    progress: {
      onProgress: (event) =>
        progressEvents.push({
          current: event.current,
          total: event.total,
          warningsSoFar: event.warningsSoFar,
        }),
    },
  });

  const result = await engine.executeStages(
    [{
      name: "rewrite",
      mode: "record_transform",
      instructions: "Rewrite assistant turns",
      transform: {
        kind: "conversation_rewrite",
        conversationsPath: "conversations",
        roleField: "from",
        contentField: "value",
        targetRoles: ["gpt"],
      },
    }],
    undefined,
    [
      {
        conversations: [
          { from: "human", value: "Hi" },
          { from: "gpt", value: "Hello" },
        ],
      },
      {
        conversations: [
          { from: "human", value: "Hi again" },
          { from: "gpt", value: "Original" },
        ],
      },
    ],
  );

  assertEquals(result.ok, true);
  assertEquals(progressEvents, [
    { current: 0, total: 2, warningsSoFar: 0 },
    { current: 1, total: 2, warningsSoFar: 0 },
    { current: 2, total: 2, warningsSoFar: 1 },
  ]);
});

Deno.test("StageExecutionEngine emits record_transform progress before all parallel work finishes", async () => {
  const progressEvents: Array<{
    current: number;
    total?: number;
    warningsSoFar: number;
  }> = [];
  let resolveFirstProgress: (() => void) | undefined;
  const firstProgressSeen = new Promise<void>((resolve) => {
    resolveFirstProgress = resolve;
  });
  let finished = false;
  let callIndex = 0;

  const transport: ChatTransport = {
    endpoint: "mock://stage-execution-delayed",
    async request() {
      const responseIndex = callIndex++;
      if (responseIndex === 0) {
        await new Promise((resolve) => setTimeout(resolve, 50));
        return {
          choices: [{
            message: { content: "<reasoning>Slow</reasoning>\nHello" },
          }],
        };
      }

      return {
        choices: [{
          message: { content: "<reasoning>Fast</reasoning>\nHello again" },
        }],
      };
    },
  };

  const engine = new StageExecutionEngine({
    model: "mock-model",
    globalParallelism: 2,
    llmExecutor: new TestLlmExecutor("mock-model", {}, transport),
    progress: {
      onProgress: (event) => {
        progressEvents.push({
          current: event.current,
          total: event.total,
          warningsSoFar: event.warningsSoFar,
        });
        if (event.current === 1) {
          resolveFirstProgress?.();
          resolveFirstProgress = undefined;
        }
      },
    },
  });

  const execution = engine.executeStages(
    [{
      name: "rewrite",
      mode: "record_transform",
      instructions: "Rewrite assistant turns",
      transform: {
        kind: "conversation_rewrite",
        conversationsPath: "conversations",
        roleField: "from",
        contentField: "value",
        targetRoles: ["gpt"],
      },
    }],
    undefined,
    [
      {
        conversations: [
          { from: "human", value: "Hi" },
          { from: "gpt", value: "Hello" },
        ],
      },
      {
        conversations: [
          { from: "human", value: "Hi again" },
          { from: "gpt", value: "Hello again" },
        ],
      },
    ],
  );
  execution.then(() => {
    finished = true;
  });

  await firstProgressSeen;
  assertEquals(finished, false);

  const result = await execution;
  assertEquals(result.ok, true);
  assertEquals(progressEvents, [
    { current: 0, total: 2, warningsSoFar: 0 },
    { current: 1, total: 2, warningsSoFar: 0 },
    { current: 2, total: 2, warningsSoFar: 0 },
  ]);
});

Deno.test("StageExecutionEngine emits warnings as they are generated", async () => {
  const warnings: Array<{
    stageIdentifier: string;
    recordIndex?: number;
    kind: string;
  }> = [];
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [
        "<reasoning>One</reasoning>\nHello",
        "   ",
      ],
      [],
    ),
    progress: {
      onWarning: (warning) =>
        warnings.push({
          stageIdentifier: warning.stageIdentifier,
          recordIndex: warning.recordIndex,
          kind: warning.kind,
        }),
    },
  });

  const result = await engine.executeStages(
    [{
      name: "rewrite",
      mode: "record_transform",
      instructions: "Rewrite assistant turns",
      transform: {
        kind: "conversation_rewrite",
        conversationsPath: "conversations",
        roleField: "from",
        contentField: "value",
        targetRoles: ["gpt"],
      },
    }],
    undefined,
    [
      {
        conversations: [
          { from: "human", value: "Hi" },
          { from: "gpt", value: "Hello" },
        ],
      },
      {
        conversations: [
          { from: "human", value: "Hi again" },
          { from: "gpt", value: "Original" },
        ],
      },
    ],
  );

  assertEquals(result.ok, true);
  assertEquals(warnings, [
    { stageIdentifier: "rewrite", recordIndex: 1, kind: "empty_output" },
  ]);
  assertEquals(result.warnings.length, 1);
});

Deno.test("StageExecutionEngine emits record_transform warnings before all parallel work finishes", async () => {
  const seenWarnings: Array<{
    stageIdentifier: string;
    recordIndex?: number;
    kind: string;
  }> = [];
  let resolveFirstWarning: (() => void) | undefined;
  const firstWarningSeen = new Promise<void>((resolve) => {
    resolveFirstWarning = resolve;
  });
  let finished = false;
  let callIndex = 0;

  const transport: ChatTransport = {
    endpoint: "mock://stage-execution-warning-delayed",
    async request() {
      const responseIndex = callIndex++;
      if (responseIndex === 0) {
        return {
          choices: [{ message: { content: "   " } }],
        };
      }

      await new Promise((resolve) => setTimeout(resolve, 50));
      return {
        choices: [{
          message: { content: "<reasoning>Slow</reasoning>\nHello again" },
        }],
      };
    },
  };

  const engine = new StageExecutionEngine({
    model: "mock-model",
    globalParallelism: 2,
    llmExecutor: new TestLlmExecutor("mock-model", {}, transport),
    progress: {
      onWarning: (warning) => {
        seenWarnings.push({
          stageIdentifier: warning.stageIdentifier,
          recordIndex: warning.recordIndex,
          kind: warning.kind,
        });
        resolveFirstWarning?.();
        resolveFirstWarning = undefined;
      },
    },
  });

  const execution = engine.executeStages(
    [{
      name: "rewrite",
      mode: "record_transform",
      instructions: "Rewrite assistant turns",
      transform: {
        kind: "conversation_rewrite",
        conversationsPath: "conversations",
        roleField: "from",
        contentField: "value",
        targetRoles: ["gpt"],
      },
    }],
    undefined,
    [
      {
        conversations: [
          { from: "human", value: "Hi" },
          { from: "gpt", value: "Original" },
        ],
      },
      {
        conversations: [
          { from: "human", value: "Hi again" },
          { from: "gpt", value: "Hello again" },
        ],
      },
    ],
  );
  execution.then(() => {
    finished = true;
  });

  await firstWarningSeen;
  assertEquals(finished, false);

  const result = await execution;
  assertEquals(result.ok, true);
  assertEquals(seenWarnings, [
    { stageIdentifier: "rewrite", recordIndex: 0, kind: "empty_output" },
  ]);
});

Deno.test("StageExecutionEngine lua mode executes inline scripts and returns stage output", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
  });

  const result = await engine.executeStages(
    [{
      id: "lua_inline",
      mode: "lua",
      instructions: "Run lua script",
      lua: {
        source: "inline",
        code:
          "local ctx = ...; return { ok = true, stage = ctx.stageIdentifier }",
      },
    }],
    { tenant: "acme" },
    [{ id: 1 }],
  );

  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage.lua_inline, {
    ok: true,
    stage: "lua_inline",
  });
});

Deno.test("StageExecutionEngine lua mode defaults to previous_stage when dependency exists", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [JSON.stringify({ inputValue: 41 })],
      seenPayloads,
    ),
  });

  const result = await engine.executeStages([
    {
      id: "seed",
      instructions: "Return value",
      constrain: {
        type: "object",
        shape: { inputValue: { type: "number" } },
      },
    },
    {
      id: "lua_use_previous",
      mode: "lua",
      instructions: "Use prior stage output",
      dependsOn: ["seed"],
      lua: {
        source: "inline",
        code: "local ctx = ...; return { prior = ctx.stageInput.inputValue }",
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage.lua_use_previous, { prior: 41 });
});

Deno.test("StageExecutionEngine lua mode executes file scripts relative to workflow path", async () => {
  const tempDir = await Deno.makeTempDir({ prefix: "datagen-lua-stage-" });
  const workflowPath = `${tempDir}/workflows/main.pipeline.yaml`;
  const scriptDir = `${tempDir}/workflows/scripts`;
  const scriptPath = `${scriptDir}/compute.lua`;
  await Deno.mkdir(scriptDir, { recursive: true });
  await Deno.writeTextFile(
    scriptPath,
    "local ctx = ...; return { fromFile = true, stage = ctx.stageIdentifier }",
  );

  try {
    const engine = new StageExecutionEngine({
      model: "mock-model",
      workflowPath,
    });

    const result = await engine.executeStages([{
      id: "lua_file",
      mode: "lua",
      instructions: "Run lua file",
      lua: {
        source: "file",
        filePath: "./scripts/compute.lua",
      },
    }]);

    assertEquals(result.ok, true);
    assertEquals(result.outputsByStage.lua_file, {
      fromFile: true,
      stage: "lua_file",
    });
  } finally {
    await Deno.remove(tempDir, { recursive: true }).catch(() => {});
  }
});

Deno.test("StageExecutionEngine lua mode records script and stage input in traces", async () => {
  const tempDir = await Deno.makeTempDir({ prefix: "datagen-lua-trace-" });
  const workflowPath = `${tempDir}/workflows/main.pipeline.yaml`;
  const scriptDir = `${tempDir}/workflows/scripts`;
  const scriptPath = `${scriptDir}/trace.lua`;
  await Deno.mkdir(scriptDir, { recursive: true });
  await Deno.writeTextFile(
    scriptPath,
    "local ctx = ...; return { inputValue = ctx.stageInput.inputValue }",
  );

  try {
    const session = makeExecutorFromResponses(
      [JSON.stringify({ inputValue: 9 })],
      [],
    );
    const engine = new StageExecutionEngine({
      model: "mock-model",
      workflowPath,
      llmExecutor: session,
    });

    const result = await engine.executeStages([
      {
        id: "seed",
        instructions: "Seed",
        constrain: {
          type: "object",
          shape: { inputValue: { type: "number" } },
        },
      },
      {
        id: "lua_trace",
        mode: "lua",
        instructions: "Trace lua execution",
        dependsOn: ["seed"],
        lua: {
          source: "file",
          filePath: "./scripts/trace.lua",
        },
      },
    ]);

    assertEquals(result.ok, true);
    assertEquals(result.outputsByStage.lua_trace, { inputValue: 9 });
    assertEquals(result.traces.length, 2);
    assertEquals(
      result.traces[1].luaScriptPath?.replace(/\\/g, "/"),
      scriptPath.replace(/\\/g, "/"),
    );
    assertStringIncludes(
      result.traces[1].luaScriptSnapshot ?? "",
      "ctx.stageInput.inputValue",
    );
    assertEquals(result.traces[1].inputContextSnapshot.stageInput, {
      inputValue: 9,
    });
  } finally {
    await Deno.remove(tempDir, { recursive: true }).catch(() => {});
  }
});

Deno.test("StageExecutionEngine lua mode emits warnings through Diagnostics", async () => {
  const resultWarnings: Array<{ kind: string; message: string }> = [];
  const engine = new StageExecutionEngine({
    model: "mock-model",
    progress: {
      onWarning: (warning) => {
        resultWarnings.push({ kind: warning.kind, message: warning.message });
      },
    },
  });

  const result = await engine.executeStages([{
    id: "lua_warn",
    mode: "lua",
    instructions: "Emit warning",
    lua: {
      source: "inline",
      code:
        "Diagnostics.warning('lua.custom_warning', 'from lua'); return { done = true }",
    },
  }]);

  assertEquals(result.ok, true);
  assertEquals(result.warnings.length, 1);
  assertEquals(result.warnings[0].kind, "lua.custom_warning");
  assertEquals(resultWarnings[0].message, "from lua");
});

Deno.test("StageExecutionEngine lua mode emits infos through Diagnostics", async () => {
  const resultInfos: Array<{ kind: string; message: string }> = [];
  const engine = new StageExecutionEngine({
    model: "mock-model",
    progress: {
      onInfo: (info) => {
        resultInfos.push({ kind: info.kind, message: info.message });
      },
    },
  });

  const result = await engine.executeStages([{
    id: "lua_info",
    mode: "lua",
    instructions: "Emit info",
    lua: {
      source: "inline",
      code:
        "Diagnostics.info('lua.fixed_inline_think', 'fixed inline think block'); return { done = true }",
    },
  }]);

  assertEquals(result.ok, true);
  assertEquals(result.infos?.length, 1);
  assertEquals(result.infos?.[0].kind, "lua.fixed_inline_think");
  assertEquals(resultInfos[0].message, "fixed inline think block");
  assertEquals(result.traces[0].luaInfos?.[0].kind, "lua.fixed_inline_think");
});

Deno.test("StageExecutionEngine lua mode returns lua_execution_failed on script errors", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
  });

  const result = await engine.executeStages([{
    id: "lua_bad",
    mode: "lua",
    instructions: "Run invalid lua",
    lua: {
      source: "inline",
      code: "this is not valid lua",
    },
  }]);

  assertEquals(result.ok, false);
  assertExists(result.failedStage);
  assertEquals(result.failedStage!.error.kind, "lua_execution_failed");
});

Deno.test("StageExecutionEngine lua mode returns lua_invalid_output on non-serializable output", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
  });

  const result = await engine.executeStages([{
    id: "lua_bad_output",
    mode: "lua",
    instructions: "Return invalid output",
    lua: {
      source: "inline",
      code: "return { bad = 0/0 }",
    },
  }]);

  assertEquals(result.ok, false);
  assertExists(result.failedStage);
  assertEquals(result.failedStage!.error.kind, "lua_invalid_output");
});

Deno.test("StageExecutionEngine lua mode rejects circular output as lua_invalid_output", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
  });

  const result = await engine.executeStages([{
    id: "lua_circular_output",
    mode: "lua",
    instructions: "Return circular output",
    lua: {
      source: "inline",
      code: `
local out = {}
out.self = out
return out
`,
    },
  }]);

  assertEquals(result.ok, false);
  assertExists(result.failedStage);
  assertEquals(result.failedStage!.error.kind, "lua_invalid_output");
  assertStringIncludes(result.failedStage!.error.message, "circular reference");
});

Deno.test("StageExecutionEngine lua mode applies constrain and validate to lua output", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
  });

  const result = await engine.executeStages([{
    id: "lua_validated",
    mode: "lua",
    instructions: "Return validated output",
    lua: {
      source: "inline",
      code: "return { content = 'hello world' }",
    },
    constrain: {
      type: "object",
      shape: {
        content: { type: "string" },
      },
    },
    validate: {
      rules: [{
        path: "content",
        kind: "contains",
        value: "world",
      }],
    },
  }]);

  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage.lua_validated, {
    content: "hello world",
  });
});

Deno.test("StageExecutionEngine lua mode exposes Object path and clone helpers", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
  });

  const result = await engine.executeStages([{
    id: "lua_utils_struct",
    mode: "lua",
    instructions: "Use object helpers",
    lua: {
      source: "inline",
      code: `
local ctx = ...
local source = { nested = { value = 7 }, list = { 1, 2 } }
local got = Object.get(source, "nested.value", -1)
local hasOk = Object.has(source, "nested.value")
local hasMissing = Object.has(source, "nested.missing")
local changed = Object.set(source, "nested.value", 99)
local cloned = Object.clone(source)
changed.nested.value = 123
return {
  got = got,
  hasOk = hasOk,
  hasMissing = hasMissing,
  changed = changed.nested.value,
  cloned = cloned.nested.value,
  original = source.nested.value,
  fromCtx = Object.get(ctx, "stageIdentifier", "missing")
}
`,
    },
  }]);

  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage.lua_utils_struct, {
    got: 7,
    hasOk: true,
    hasMissing: false,
    changed: 123,
    cloned: 7,
    original: 7,
    fromCtx: "lua_utils_struct",
  });
});

Deno.test("StageExecutionEngine lua mode exposes Json and Text helpers", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
  });

  const result = await engine.executeStages([{
    id: "lua_utils_text",
    mode: "lua",
    instructions: "Use text/json helpers",
    lua: {
      source: "inline",
      code: `
local jsonText = Json.encode({ a = 1, b = "x" })
local parsed = Json.decode(jsonText, {})
local fallback = Json.decode("{broken", { ok = false })
return {
  jsonText = jsonText,
  parsedA = parsed.a,
  parsedB = parsed.b,
  fallbackOk = fallback.ok,
  trimmed = Text.trim("  hi  "),
  lowered = Text.lower("HeLLo"),
  uppered = Text.upper("HeLLo"),
  slug = Text.slug("Hello, Lua Stage! 2026")
}
`,
    },
  }]);

  assertEquals(result.ok, true);
  const output = result.outputsByStage.lua_utils_text as Record<
    string,
    unknown
  >;
  assertEquals(JSON.parse(String(output.jsonText)), { a: 1, b: "x" });
  assertEquals(output.parsedA, 1);
  assertEquals(output.parsedB, "x");
  assertEquals(output.fallbackOk, false);
  assertEquals(output.trimmed, "hi");
  assertEquals(output.lowered, "hello");
  assertEquals(output.uppered, "HELLO");
  assertEquals(output.slug, "hello-lua-stage-2026");
});

Deno.test("StageExecutionEngine lua mode exposes async Prompt.render", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
  });

  const result = await engine.executeStages([{
    id: "lua_utils_template",
    mode: "lua",
    instructions: "Use Prompt.render",
    lua: {
      source: "inline",
      code: `
local one = Prompt.render("Hello, {name}!", { name = "Ada" }):await()
local two = Prompt.render("all=\${...}; first=$1; second=$2", {}, "x", 2, true):await()
local three = Prompt.render("\\nline-{v}\\n", { v = 3 }):await()
return {
  one = one,
  two = two,
  three = three
}
`,
    },
  }]);

  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage.lua_utils_template, {
    one: "Hello, Ada!",
    two: "all=x 2 true; first=x; second=2",
    three: "line-3",
  });
});

Deno.test("StageExecutionEngine lua mode exposes Regex helpers", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
  });

  const result = await engine.executeStages([{
    id: "lua_regex_helpers",
    mode: "lua",
    instructions: "Use regex helpers",
    lua: {
      source: "inline",
      code: `
local text = "User: Ada Lovelace <ada@example.com>\\nUser: Grace Hopper <grace@example.org>"
local first = Regex.match(text, "User: ([A-Za-z]+) ([A-Za-z]+) <(?<email>[^>]+)>")
local all = Regex.matches(text, "User: ([A-Za-z]+) ([A-Za-z]+) <(?<email>[^>]+)>")
local replaced = Regex.replace(text, "<[^>]+>", "<redacted>")
local split = Regex.split("alpha, beta;gamma", "\\\\s*[,;]\\\\s*")
return {
  hasEmail = Regex.test(text, "\\\\w+@example\\\\.(com|org)"),
  firstValue = first.value,
  firstIndex = first.index,
  firstName = first.captures[1],
  lastName = first.captures[2],
  email = first.groups.email,
  allCount = #all,
  secondEmail = all[2].groups.email,
  replaced = replaced,
  split = split
}
`,
    },
  }]);

  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage.lua_regex_helpers, {
    hasEmail: true,
    firstValue: "User: Ada Lovelace <ada@example.com>",
    firstIndex: 1,
    firstName: "Ada",
    lastName: "Lovelace",
    email: "ada@example.com",
    allCount: 2,
    secondEmail: "grace@example.org",
    replaced: "User: Ada Lovelace <redacted>\nUser: Grace Hopper <redacted>",
    split: ["alpha", "beta", "gamma"],
  });
});

Deno.test("StageExecutionEngine lua mode exposes Stage and Object helpers", async () => {
  const session = makeExecutorFromResponses(
    [JSON.stringify({ data: { answer: 42 } })],
    [],
  );
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages(
    [
      {
        id: "seed",
        instructions: "Return seed object",
        constrain: {
          type: "object",
          shape: {
            data: {
              type: "object",
              shape: { answer: { type: "number" } },
            },
          },
        },
      },
      {
        id: "lua_v2_context",
        mode: "lua",
        dependsOn: ["seed"],
        input: { source: "pipeline_input" },
        instructions: "Use Datagen v2 context helpers",
        lua: {
          source: "inline",
          code: `
local info = Stage.info()
local stageInput = Stage.input()
local initial = Stage.initialContext()
local outputs = Stage.outputs()
local seedOut = Stage.output("seed")
local required = Check.requirePath(stageInput[1], "payload.value")
local requiredType = Check.requireType(required, "number")
local requiredArray = Check.requireType(Json.decode("[1,2,3]"), "array")
local base = { nested = { value = 1 } }
local created = Object.setOrCreate(base, "nested.extra.value", "ok")
local removed = Object.delete({ keep = true, nested = { drop = true } }, "nested.drop")
local merged = Object.merge({ a = 1, nested = { left = true } }, { b = 2, nested = { right = true } })
local picked = Object.pick(seedOut, { "data.answer" })
local omitted = Object.omit({ a = 1, b = 2, nested = { keep = true, drop = true } }, { "nested.drop", "b" })
Check.assert(Object.getOrThrow(seedOut, "data.answer") == 42, "seed missing")
return {
  info = info,
  initialTenant = Object.get(initial, "tenant"),
  stageInputValue = stageInput[1].payload.value,
  outputAnswer = Object.get(seedOut, "data.answer"),
  outputsSeen = Object.get(outputs, "seed.data.answer"),
  requiredType = requiredType,
  requiredArrayCount = #requiredArray,
  created = created,
  removed = removed,
  merged = merged,
  picked = picked,
  omitted = omitted
}
`,
        },
      },
    ],
    { tenant: "acme" },
    [{ payload: { value: 7 } }],
  );

  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage.lua_v2_context, {
    info: {
      id: "lua_v2_context",
      index: 1,
      workflowPath: ".",
      scriptPath: null,
      runtime: {
        functionTimeoutMs: 1000,
        injectObjects: true,
        enableProxy: true,
        traceAllocations: false,
      },
    },
    initialTenant: "acme",
    stageInputValue: 7,
    outputAnswer: 42,
    outputsSeen: 42,
    requiredType: 7,
    requiredArrayCount: 3,
    created: { nested: { value: 1, extra: { value: "ok" } } },
    removed: { keep: true, nested: {} },
    merged: { a: 1, b: 2, nested: { left: true, right: true } },
    picked: { data: { answer: 42 } },
    omitted: { a: 1, nested: { keep: true } },
  });
});

Deno.test("StageExecutionEngine lua mode exposes List, Prompt, Json, and Diagnostics helpers", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
  });

  const result = await engine.executeStages([{
    id: "lua_v2_helpers",
    mode: "lua",
    instructions: "Use Datagen v2 helpers",
    lua: {
      source: "inline",
      code: `
local rows = {
  { id = "a", team = "support", priority = "high" },
  { id = "b", team = "support", priority = "low" },
  { id = "c", team = "billing", priority = "low" }
}
local ids = List.map(rows, function(item) return item.id end)
local low = List.filter(rows, function(item) return item.priority == "low" end)
local joined = List.reduce(ids, "", function(acc, item, index)
  if index == 1 then return item end
  return acc .. "," .. item
end)
local found = List.find(rows, function(item) return item.team == "billing" end)
local flattened = List.flatMap({ 1, 2, 3 }, function(item) return { item, item * 10 } end)
local grouped = List.groupBy(rows, "team")
local indexed = List.indexBy(rows, "id")
local plucked = List.pluck(rows, "priority")
local unique = List.unique({ "a", "a", "b", "b", "c" })
local compact = List.compact(Json.decode("[1,null,2,null,3]"))
local counted = List.countBy(rows, "priority")
local normalized = Text.normalizeWhitespace("  too   much\\nspace\\t")
local split = Text.split("a|b|c", "|")
local joinedSplit = Text.join(split, ":")
local starts = Text.startsWith("datagen", "data")
local ends = Text.endsWith("datagen", "gen")
local contains = Text.contains("datagen", "tag")
local truncated = Text.truncate("abcdefgh", 5)
local bullets = Prompt.bullets({ "one", "two" })
local numbered = Prompt.numbered({ "one", "two" })
local codeFence = Prompt.codeFence("print(1)", "lua")
local prompt = Prompt.join({ "alpha", "", "beta", " gamma " })
local pretty = Json.pretty({ ok = true })
local jsonl = Json.encodeLines(rows)
local parsedJsonl = Json.decodeLines(jsonl)
Diagnostics.metric("row_count", #rows)
Diagnostics.note("lua.summary", { rowCount = #rows })
Diagnostics.debug("lua.grouped", grouped)
return {
  ids = ids,
  lowCount = #low,
  joined = joined,
  foundId = found.id,
  flattened = flattened,
  grouped = grouped,
  indexed = indexed,
  plucked = plucked,
  unique = unique,
  compact = compact,
  counted = counted,
  normalized = normalized,
  joinedSplit = joinedSplit,
  starts = starts,
  ends = ends,
  contains = contains,
  truncated = truncated,
  bullets = bullets,
  numbered = numbered,
  codeFence = codeFence,
  prompt = prompt,
  pretty = pretty,
  parsedJsonlCount = #parsedJsonl
}
`,
    },
  }]);

  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage.lua_v2_helpers, {
    ids: ["a", "b", "c"],
    lowCount: 2,
    joined: "a,b,c",
    foundId: "c",
    flattened: [1, 10, 2, 20, 3, 30],
    grouped: {
      support: [
        { id: "a", team: "support", priority: "high" },
        { id: "b", team: "support", priority: "low" },
      ],
      billing: [
        { id: "c", team: "billing", priority: "low" },
      ],
    },
    indexed: {
      a: { id: "a", team: "support", priority: "high" },
      b: { id: "b", team: "support", priority: "low" },
      c: { id: "c", team: "billing", priority: "low" },
    },
    plucked: ["high", "low", "low"],
    unique: ["a", "b", "c"],
    compact: [1, 2, 3],
    counted: { high: 1, low: 2 },
    normalized: "too much space",
    joinedSplit: "a:b:c",
    starts: true,
    ends: true,
    contains: true,
    truncated: "ab...",
    bullets: "- one\n- two",
    numbered: "1. one\n2. two",
    codeFence: "```lua\nprint(1)\n```",
    prompt: "alpha\n\nbeta\n\ngamma",
    pretty: '{\n  "ok": true\n}',
    parsedJsonlCount: 3,
  });
  assertEquals(result.traces[0].luaMetrics, [{ name: "row_count", value: 3 }]);
  assertEquals(result.traces[0].luaNotes, [{
    kind: "lua.summary",
    value: { rowCount: 3 },
  }]);
  assertEquals(result.traces[0].luaDebugEntries, [{
    label: "lua.grouped",
    value: {
      support: [
        { id: "a", team: "support", priority: "high" },
        { id: "b", team: "support", priority: "low" },
      ],
      billing: [
        { id: "c", team: "billing", priority: "low" },
      ],
    },
  }]);
});

Deno.test("StageExecutionEngine lua mode exposes LLM.generate and LLM.generateObject bindings", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [
      "hello from llm",
      JSON.stringify({ ok: true, name: "Ada" }),
    ],
    seenPayloads,
  );
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages([{
    id: "lua_llm",
    mode: "lua",
    instructions: "Call model from lua",
    lua: {
      source: "inline",
      code: `
local text = LLM.generate("summarize", { max_tokens = 33, temperature = 0.15, think = true, reasoning_mode = "think" }):await()
local obj = LLM.generateObject("return object", { max_tokens = 77, temperature = 0.01, think = false, reasoning_mode = "think" }):await()
return {
  text = text,
  obj = obj,
  ok = obj.ok
}
`,
    },
  }]);

  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage.lua_llm, {
    text: "hello from llm",
    obj: { ok: true, name: "Ada" },
    ok: true,
  });
  assertEquals(seenPayloads.length, 2);
  assertStringIncludes(getUserPrompt(seenPayloads[0]), "summarize");
  assertStringIncludes(getUserPrompt(seenPayloads[1]), "return object");
  assertEquals(seenPayloads[0].messages.length, 2);
  assertEquals(seenPayloads[1].messages.length, 2);
  assertEquals(seenPayloads[0].max_tokens, 33);
  assertEquals(seenPayloads[0].temperature, 0.15);
  assertEquals(seenPayloads[0].think, true);
  assertEquals(seenPayloads[1].max_tokens, 77);
  assertEquals(seenPayloads[1].temperature, 0.01);
  assertEquals(seenPayloads[1].think, false);
});

Deno.test("StageExecutionEngine lua mode exposes LLM JSON, batch, and retry helpers", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [
      JSON.stringify([1, 2, 3]),
      "first",
      "second",
      new Error("temporary upstream failure"),
      "retried text",
      "not-json",
      JSON.stringify({ ok: true }),
    ],
    seenPayloads,
  );
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages([{
    id: "lua_llm_v2",
    mode: "lua",
    instructions: "Use LLM v2 helpers",
    lua: {
      source: "inline",
      code: `
local jsonValue = LLM.generateJson("json value"):await()
local many = LLM.generateMany({ "first prompt", "second prompt" }):await()
local retried = LLM.withRetry("retry prompt", {}, { maxAttempts = 2, backoffMs = 0 }):await()
local retriedObj = LLM.generateObjectWithRetry("retry object", {}, { maxAttempts = 2, backoffMs = 0 }):await()
return {
  jsonValue = jsonValue,
  many = many,
  retried = retried,
  retriedObj = retriedObj
}
`,
    },
  }]);

  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage.lua_llm_v2, {
    jsonValue: [1, 2, 3],
    many: ["first", "second"],
    retried: "retried text",
    retriedObj: { ok: true },
  });
  assertEquals(seenPayloads.length, 7);
  assertStringIncludes(getUserPrompt(seenPayloads[0]), "json value");
  assertStringIncludes(getUserPrompt(seenPayloads[1]), "first prompt");
  assertStringIncludes(getUserPrompt(seenPayloads[2]), "second prompt");
  assertStringIncludes(getUserPrompt(seenPayloads[3]), "retry prompt");
  assertStringIncludes(getUserPrompt(seenPayloads[4]), "retry prompt");
  assertStringIncludes(getUserPrompt(seenPayloads[5]), "retry object");
  assertStringIncludes(getUserPrompt(seenPayloads[6]), "retry object");
  for (const payload of seenPayloads) {
    assertEquals(payload.messages.length, 2);
  }
});

Deno.test("StageExecutionEngine lua mode optionally accumulates successful LLM history", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      ["first answer", "second answer"],
      seenPayloads,
    ),
  });

  const result = await engine.executeStages([{
    id: "lua_history",
    mode: "lua",
    instructions: "This descriptive text is rendered in the instructions block",
    includeHistory: true,
    lua: {
      source: "inline",
      code: `
local first = LLM.generate("first prompt"):await()
local second = LLM.generate("second prompt"):await()
return { first = first, second = second }
`,
    },
  }]);

  assertEquals(result.ok, true);
  assertEquals(
    seenPayloads[1].messages.map((message) => message.role),
    ["system", "user", "assistant", "user"],
  );
  assertStringIncludes(seenPayloads[0].messages[1].content, "first prompt");
  assertStringIncludes(seenPayloads[1].messages[1].content, "first prompt");
  assertEquals(seenPayloads[1].messages[2].content, "first answer");
  assertStringIncludes(seenPayloads[1].messages[3].content, "second prompt");
  // The stage description is a static block: it renders into the final user
  // turn, not the system channel.
  assertStringIncludes(
    getUserPrompt(seenPayloads[0]),
    "<instructions>\nThis descriptive text is rendered in the instructions block",
  );
  // The agent contract itself mentions <instructions> in prose, so anchor the
  // check on the wrapped stage block.
  assertEquals(
    getSystemMessage(seenPayloads[0]).includes(
      "<instructions>\nThis descriptive text",
    ),
    false,
  );
});

Deno.test("StageExecutionEngine excludes failed Lua helper attempts from generated history", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      ["not-json", JSON.stringify({ ok: true }), "after"],
      seenPayloads,
    ),
  });

  const result = await engine.executeStages([{
    id: "lua_transactional_history",
    mode: "lua",
    instructions: "Exercise transactional helper history",
    includeHistory: true,
    lua: {
      source: "inline",
      code: `
local parsed = LLM.generateObjectWithRetry(
  "return object",
  {},
  { maxAttempts = 2, backoffMs = 0 }
):await()
local after = LLM.generate("after object"):await()
return { parsed = parsed, after = after }
`,
    },
  }]);

  assertEquals(result.ok, true);
  assertEquals(seenPayloads.length, 3);
  assertEquals(seenPayloads[0].messages.length, 2);
  assertEquals(seenPayloads[1].messages.length, 2);
  assertEquals(seenPayloads[2].messages.length, 4);
  assertEquals(
    seenPayloads.slice(1).some((payload) =>
      payload.messages.some((message) => message.content.includes("not-json"))
    ),
    false,
  );
  assertEquals(
    seenPayloads[2].messages[2].content,
    JSON.stringify({ ok: true }),
  );
  assertStringIncludes(seenPayloads[2].messages[3].content, "after object");
});

Deno.test("StageExecutionEngine lua prompt templates can render stage instructions", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(["templated answer"], seenPayloads),
  });

  const result = await engine.executeStages([{
    id: "lua_prompt_template",
    mode: "lua",
    instructions: "Lua workflow instructions",
    promptTemplates: {
      system: "system: {{ stageInstructions }}",
      instructions: "instructions: {{ stageInstructions }}",
      user: "{{ stageInstructions }} :: {{ inputText }}",
    },
    lua: {
      source: "inline",
      code: `return LLM.generate("runtime prompt"):await()`,
    },
  }]);

  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage.lua_prompt_template, "templated answer");
  assertStringIncludes(
    seenPayloads[0].messages[0].content,
    "system: Lua workflow instructions",
  );
  assertStringIncludes(
    seenPayloads[0].messages[0].content,
    "instructions: Lua workflow instructions",
  );
  assertEquals(
    getUserPrompt(seenPayloads[0]),
    "Lua workflow instructions :: runtime prompt",
  );
});

Deno.test("StageExecutionEngine lua mode fails when Diagnostics.metric receives a non-finite number", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
  });

  const result = await engine.executeStages([{
    id: "lua_metric_bad",
    mode: "lua",
    instructions: "Emit invalid metric",
    lua: {
      source: "inline",
      code: `
Diagnostics.metric("broken", 0/0)
return { ok = true }
`,
    },
  }]);

  assertEquals(result.ok, false);
  assertExists(result.failedStage);
  assertEquals(result.failedStage!.error.kind, "lua_execution_failed");
  assertStringIncludes(
    result.failedStage!.error.message,
    "finite numeric value",
  );
});

Deno.test("StageExecutionEngine lua mode reports lua_execution_failed when LLM.generateObject gets non-JSON", async () => {
  const session = makeExecutorFromResponses(
    ["not-json"],
    [],
  );
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages([{
    id: "lua_llm_bad_json",
    mode: "lua",
    instructions: "Call object generation",
    lua: {
      source: "inline",
      code: `
local obj = LLM.generateObject("return object"):await()
return obj
`,
    },
  }]);

  assertEquals(result.ok, false);
  assertExists(result.failedStage);
  assertEquals(result.failedStage!.error.kind, "lua_execution_failed");
  assertStringIncludes(result.failedStage!.error.message, "not valid JSON");
});

Deno.test("StageExecutionEngine lua mode always enables standard libraries", async () => {
  const engine = new StageExecutionEngine({ model: "mock-model" });
  const result = await engine.executeStages([{
    id: "lua_stdlib",
    mode: "lua",
    instructions: "Use standard libraries",
    lua: {
      source: "inline",
      code:
        'return { kind = type(123), joined = table.concat({"a", "b"}, ","), upper = string.upper("hello"), root = _G ~= nil }',
    },
  }]);
  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage.lua_stdlib, {
    kind: "number",
    joined: "a,b",
    upper: "HELLO",
    root: true,
  });
});

Deno.test("StageExecutionEngine lua mode lets stage runtime override workflow defaults", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
    luaRuntimeDefaults: { functionTimeoutMs: 2000 },
  });
  const result = await engine.executeStages([{
    id: "lua_runtime_override",
    mode: "lua",
    instructions: "Inspect runtime overrides",
    lua: {
      source: "inline",
      code: "return Stage.info().runtime",
      runtime: { functionTimeoutMs: 3000 },
    },
  }]);
  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage.lua_runtime_override, {
    functionTimeoutMs: 3000,
    injectObjects: true,
    enableProxy: true,
    traceAllocations: false,
  });
});

Deno.test("StageExecutionEngine supports DAG dependencies with fan-out and fan-in", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [
      JSON.stringify({ seed: true }),
      JSON.stringify({ a: 1 }),
      JSON.stringify({ b: 2 }),
      JSON.stringify({ merged: true }),
    ],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages([
    { id: "seed", instructions: "Seed data" },
    { id: "a", instructions: "Branch A", dependsOn: ["seed"] },
    { id: "b", instructions: "Branch B", dependsOn: ["seed"] },
    { id: "merge", instructions: "Merge outputs", dependsOn: ["a", "b"] },
  ]);

  assertEquals(result.ok, true);
  assertEquals(Object.keys(result.outputsByStage), ["seed", "a", "b", "merge"]);
  assertEquals(result.stageStatuses, {
    seed: "executed",
    a: "executed",
    b: "executed",
    merge: "executed",
  });
  assertEquals(result.dependencyGraph, {
    seed: [],
    a: ["seed"],
    b: ["seed"],
    merge: ["a", "b"],
  });

  const mergePrompt = getUserPrompt(seenPayloads[3]);
  assertStringIncludes(mergePrompt, '"stageIdentifier": "a"');
  assertStringIncludes(mergePrompt, '"stageIdentifier": "b"');
});

Deno.test("StageExecutionEngine skips conditional stages and blocks dependents", async () => {
  const session = makeExecutorFromResponses(
    [JSON.stringify({ enabled: false })],
    [],
  );
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages([
    {
      id: "seed",
      instructions: "Seed data",
      constrain: {
        type: "object",
        shape: { enabled: { type: "boolean" } },
      },
    },
    {
      id: "conditional",
      instructions: "Run only when enabled",
      dependsOn: ["seed"],
      when: {
        path: "outputsByStage.seed.enabled",
        equals: true,
      },
    },
    {
      id: "downstream",
      instructions: "Depends on conditional",
      dependsOn: ["conditional"],
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(result.stageStatuses, {
    seed: "executed",
    conditional: "skipped",
    downstream: "blocked",
  });
  assertEquals(result.outputsByStage.seed, { enabled: false });
  assertEquals(result.outputsByStage.conditional, undefined);
});

Deno.test("StageExecutionEngine supports any in stage when", async () => {
  const session = makeExecutorFromResponses(
    [JSON.stringify({ route: "audit" }), JSON.stringify({ ok: true })],
    [],
  );
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const result = await engine.executeStages([
    {
      id: "seed",
      instructions: "Seed data",
      constrain: {
        type: "object",
        shape: { route: { type: "string" } },
      },
    },
    {
      id: "conditional",
      instructions: "Run when route is allowed",
      dependsOn: ["seed"],
      when: {
        path: "outputsByStage.seed.route",
        any: ["audit", "review"],
      },
      constrain: {
        type: "object",
        shape: { ok: { type: "boolean" } },
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(result.stageStatuses, {
    seed: "executed",
    conditional: "executed",
  });
  assertEquals(result.outputsByStage.seed, { route: "audit" });
  assertEquals(result.outputsByStage.conditional, { ok: true });
});

Deno.test("StageExecutionEngine fails when when.strict is true and path does not exist", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [JSON.stringify({ status: "done" })],
      [],
    ),
  });

  const result = await engine.executeStages([
    { id: "seed", instructions: "Seed data" },
    {
      id: "conditional",
      instructions: "Run when status matches",
      dependsOn: ["seed"],
      when: {
        path: "outputsByStage.seed.misspelled",
        equals: "done",
        strict: true,
      },
    },
  ]);

  assertEquals(result.ok, false);
  assertExists(result.failedStage);
  assertEquals(result.failedStage!.stageIdentifier, "conditional");
  assertStringIncludes(result.failedStage!.error.message, "does not exist");
});

Deno.test("StageExecutionEngine silently skips when when.strict is not set and path does not exist", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [JSON.stringify({ status: "done" })],
      [],
    ),
  });

  const result = await engine.executeStages([
    { id: "seed", instructions: "Seed data" },
    {
      id: "conditional",
      instructions: "Run when status matches",
      dependsOn: ["seed"],
      when: {
        path: "outputsByStage.seed.misspelled",
        equals: "done",
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(result.stageStatuses.conditional, "skipped");
});

Deno.test("StageExecutionEngine reports dependency cycle failures", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses([], []),
  });

  const result = await engine.executeStages([
    { id: "a", instructions: "A", dependsOn: ["b"] },
    { id: "b", instructions: "B", dependsOn: ["a"] },
  ]);

  assertEquals(result.ok, false);
  assertExists(result.failedStage);
  assertStringIncludes(result.failedStage!.error.message, "Cycle detected");
});

Deno.test("StageExecutionEngine workflow_delegate maps input and stores delegated output", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses([
      JSON.stringify({ shouldRun: true }),
    ], []),
    runDelegatedWorkflow: async (request) => {
      assertEquals(request.delegate.workflowPath, "./child.pipeline.yaml");
      assertEquals(request.mappedInput, true);
      return {
        ok: true,
        workflowPath: request.delegate.workflowPath,
        resolvedWorkflowPath: "E:/tmp/child.pipeline.yaml",
        durationMs: 12,
        model: "child-model",
        provider: "openai",
        endpoint: "http://child.local/",
        finalStageKey: "judge",
        result: {
          ok: true,
          traces: [],
          outputsByStage: {
            judge: {
              route: "audit",
              score: 0.82,
            },
          },
          llmRunsByStage: {},
          warnings: [],
          stageStatuses: { judge: "executed" },
          dependencyGraph: { judge: [] },
        },
      };
    },
  });

  const result = await engine.executeStages([
    {
      id: "seed",
      instructions: "Seed run flag",
      constrain: {
        type: "object",
        shape: { shouldRun: { type: "boolean" } },
      },
    },
    {
      id: "delegate_judge",
      mode: "workflow_delegate",
      dependsOn: ["seed"],
      instructions: "Delegate to child workflow",
      delegate: {
        workflowPath: "./child.pipeline.yaml",
        inputFromPath: "outputsByStage.seed.shouldRun",
        outputFrom: "final_stage_output",
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage.delegate_judge, {
    route: "audit",
    score: 0.82,
  });
  assertEquals(result.stageStatuses.delegate_judge, "executed");
  assertExists(
    result.traces.find((trace) =>
      trace.stageIdentifier === "delegate_judge" && !!trace.delegatedRun
    ),
  );
});

Deno.test("StageExecutionEngine workflow_delegate onFailure=warn emits warning and returns null output", async () => {
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses([
      JSON.stringify({ enabled: true }),
    ], []),
    runDelegatedWorkflow: async () => ({
      ok: false,
      workflowPath: "./child.pipeline.yaml",
      resolvedWorkflowPath: "E:/tmp/child.pipeline.yaml",
      durationMs: 10,
      finalStageKey: "judge",
      warningMessage: "Child workflow failed",
      result: {
        ok: false,
        traces: [],
        outputsByStage: {},
        llmRunsByStage: {},
        warnings: [],
        stageStatuses: { judge: "blocked" },
        dependencyGraph: { judge: [] },
        failedStage: {
          stageIdentifier: "judge",
          stageIndex: 0,
          error: {
            kind: "model_call_failed",
            stageIdentifier: "judge",
            stageIndex: 0,
            message: "Child workflow failed",
            retryable: false,
          },
        },
      },
    }),
  });

  const result = await engine.executeStages([
    { id: "seed", instructions: "Seed" },
    {
      id: "delegate_judge",
      mode: "workflow_delegate",
      dependsOn: ["seed"],
      instructions: "Delegate to child workflow",
      delegate: {
        workflowPath: "./child.pipeline.yaml",
        inputFromPath: "outputsByStage.seed.enabled",
        onFailure: "warn",
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage.delegate_judge, null);
  assertEquals(
    result.warnings.some((warning) =>
      warning.kind === "delegated_workflow_failed"
    ),
    true,
  );
});

Deno.test("StageExecutionEngine preserves iter output order under parallelism", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const transport: ChatTransport = {
    endpoint: "mock://parallel-order",
    async request(payload) {
      seenPayloads.push(payload);
      const userPrompt = getUserPrompt(payload);
      if (
        payload.messages.some((message) =>
          message.content.includes("Emit array")
        )
      ) {
        return {
          choices: [{
            message: {
              content: JSON.stringify([{ id: 1 }, { id: 2 }, { id: 3 }]),
            },
          }],
        };
      }

      const idMatch = userPrompt.match(/"id":\s*(\d+)/);
      const id = idMatch ? Number(idMatch[1]) : 0;
      const delayMs = id === 1 ? 40 : id === 2 ? 10 : 1;
      await new Promise((resolve) => setTimeout(resolve, delayMs));
      return {
        choices: [{
          message: { content: JSON.stringify({ id, normalized: true }) },
        }],
      };
    },
  };

  const session = new TestLlmExecutor("mock-model", {}, transport);
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
    globalParallelism: 3,
  });

  const result = await engine.executeStages([
    {
      id: "seed",
      instructions: "Emit array",
      constrain: {
        type: "array",
        items: { type: "object", shape: { id: { type: "number" } } },
      },
    },
    {
      id: "normalize",
      mode: "iter",
      instructions: "Normalize item",
      parallelism: 3,
      constrain: {
        type: "object",
        shape: {
          id: { type: "number" },
          normalized: { type: "boolean" },
        },
      },
    },
  ]);

  assertEquals(result.ok, true);
  assertEquals(result.outputsByStage.normalize, [
    { id: 1, normalized: true },
    { id: 2, normalized: true },
    { id: 3, normalized: true },
  ]);
});

Deno.test("buildStagePrompt labels initial context independently from instructions", async () => {
  const prompt = await buildStagePrompt(
    {
      name: "template-test",
      instructions: "Process region: {{ initialContext.region }}",
    },
    {
      initialContext: { region: "EU", dataset: "customers" },
      priorStageOutputs: [],
    },
  );
  assertStringIncludes(prompt, '"region": "EU"');
  assertEquals(prompt.includes("Process region"), false);
});

Deno.test("buildStagePrompt labels dependency outputs", async () => {
  const prompt = await buildStagePrompt(
    {
      name: "template-test",
      instructions:
        "Refine based on count: {{ outputsByStage.seed.totalRecords }}",
    },
    {
      initialContext: {},
      priorStageOutputs: [
        { stageIdentifier: "seed", output: { totalRecords: 42 } },
      ],
    },
  );
  assertStringIncludes(prompt, '"totalRecords": 42');
});

Deno.test("buildStagePrompt labels the current iter item", async () => {
  const prompt = await buildStagePrompt(
    {
      name: "template-test",
      instructions: "Normalize item: {{ currentIterItem.name }}",
    },
    {
      initialContext: {},
      priorStageOutputs: [],
      currentIterItem: { name: "Alice", age: 30 },
    },
  );
  assertStringIncludes(prompt, '"name": "Alice"');
});

Deno.test("buildStagePrompt labels pipeline input records", async () => {
  const prompt = await buildStagePrompt(
    {
      name: "template-test",
      instructions: "Input count: {{ pipelineInputRecords | length }}",
    },
    {
      initialContext: {},
      priorStageOutputs: [],
      pipelineInputRecords: [{ id: 1 }, { id: 2 }],
    },
  );
  assertStringIncludes(prompt, "Pipeline Input Records (JSON):");
});

Deno.test("buildStagePrompt keeps instructions out of request context", async () => {
  const prompt = await buildStagePrompt(
    {
      name: "plain",
      instructions: "Generate seed data",
    },
    {
      initialContext: {},
      priorStageOutputs: [],
    },
  );
  assertEquals(prompt.includes("Generate seed data"), false);
  assertEquals(prompt.includes("{{"), false);
});

Deno.test("renderStageField renders system-like field as template", async () => {
  const rendered = await renderStageField(
    "You are a {{ initialContext.role }} specialist",
    {
      initialContext: { role: "compliance" },
      priorStageOutputs: [],
    },
  );
  assertEquals(rendered, "You are a compliance specialist");
});

Deno.test("buildStagePrompt keeps rules out of request context", async () => {
  const prompt = await buildStagePrompt(
    {
      name: "template-rules",
      instructions: "Generate data",
      rules: {
        include: ["Focus on {{ initialContext.focus }}"],
        exclude: ["Avoid {{ initialContext.avoid }}"],
      },
    },
    {
      initialContext: { focus: "accuracy", avoid: "hallucinations" },
      priorStageOutputs: [],
    },
  );
  assertEquals(prompt.includes("Focus on accuracy"), false);
  assertEquals(prompt.includes("Avoid hallucinations"), false);
});

Deno.test("buildStagePrompt does not mix missing instruction templates into context", async () => {
  const prompt = await buildStagePrompt(
    {
      name: "template-missing",
      instructions: "Value: {{ initialContext.nonexistent }}",
    },
    {
      initialContext: { region: "EU" },
      priorStageOutputs: [],
    },
  );
  assertEquals(prompt.includes("Value:"), false);
});

Deno.test("StageExecutionEngine executes stages with template instructions using outputsByStage", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const session = makeExecutorFromResponses(
    [
      JSON.stringify({ items: ["a", "b"] }),
      JSON.stringify({ result: "refined" }),
    ],
    seenPayloads,
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: session,
  });

  const stages: StageInput[] = [
    {
      name: "seed",
      instructions: "Generate items for {{ initialContext.type }}",
      constrain: {
        type: "object",
        shape: { items: { type: "array", items: { type: "string" } } },
      },
    },
    {
      name: "refine",
      instructions:
        "Refine {{ outputsByStage.seed.items | length }} items with {{ initialContext.quality }}",
      constrain: {
        type: "object",
        shape: { result: { type: "string" } },
      },
    },
  ];

  const result = await engine.executeStages(stages, {
    type: "test",
    quality: "high",
  });

  assertEquals(result.ok, true);
  // stage.instructions renders as a template into the final user turn.
  assertStringIncludes(
    getUserPrompt(seenPayloads[0]),
    "<instructions>\nGenerate items for test\n</instructions>",
  );
  assertStringIncludes(
    getUserPrompt(seenPayloads[1]),
    "<instructions>\nRefine 2 items with high\n</instructions>",
  );
});

Deno.test("StageExecutionEngine exposes ordered LLM metadata to templates and Lua", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const executor = makeExecutorFromResponses(
    [
      JSON.stringify({ seeded: true }),
      JSON.stringify({ observed: true }),
    ],
    seenPayloads,
  );
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: executor,
  });

  const result = await engine.executeStages([{
    id: "seed",
    instructions: "Generate seed",
  }, {
    id: "metadata_template",
    dependsOn: ["seed"],
    instructions:
      "Observe {{ llmRunsByStage.seed.totals.requests }} completed request",
  }, {
    id: "metadata_lua",
    mode: "lua",
    dependsOn: ["metadata_template"],
    when: {
      path: "llmRunsByStage.seed.totals.requests",
      equals: 1,
    },
    instructions: "Read prior LLM metadata",
    lua: {
      source: "inline",
      code: `
local ctx = ...
return {
  requests = Object.get(ctx, "llmRunsByStage.seed.totals.requests", -1),
  agent = Object.get(ctx, "llmRunsByStage.seed.last.agent", "missing")
}
`,
    },
  }]);

  assertEquals(result.ok, true);
  assertEquals(result.llmRunsByStage?.seed.runs.length, 1);
  assertEquals(result.llmRunsByStage?.seed.totals.requests, 1);
  // The metadata-derived instruction renders into the final user turn.
  assertStringIncludes(
    getUserPrompt(seenPayloads[1]),
    "<instructions>\nObserve 1 completed request\n</instructions>",
  );
  assertEquals(result.outputsByStage.metadata_lua, {
    requests: 1,
    agent: "stage-generation",
  });
});

Deno.test("StageExecutionEngine batch mode supports stage.retry", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      ["not json", JSON.stringify({ ok: true, count: 2 })],
      seenPayloads,
    ),
  });

  const result = await engine.executeStages([{
    id: "batch_retry",
    mode: "batch",
    instructions: "Return JSON",
    constrain: {
      type: "object",
      shape: {
        ok: { type: "boolean" },
        count: { type: "number" },
      },
    },
    retry: { enabled: true, maxAttempts: 2 },
  }]);

  assertEquals(result.ok, true);
  assertEquals(seenPayloads.length, 2);
  assertEquals(result.outputsByStage.batch_retry, { ok: true, count: 2 });
  assertEquals(result.traces.length, 2);
});

Deno.test("StageExecutionEngine iter mode preserves non-iter dependencies alongside current item", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses(
      [
        JSON.stringify({ tone: "concise" }),
        JSON.stringify(["alpha"]),
        JSON.stringify({ rewritten: "alpha-concise" }),
      ],
      seenPayloads,
    ),
  });

  const result = await engine.executeStages([
    {
      id: "config",
      instructions: "Emit config",
      constrain: {
        type: "object",
        shape: { tone: { type: "string" } },
      },
    },
    {
      id: "items",
      instructions: "Emit items",
      dependsOn: ["config"],
      constrain: {
        type: "array",
        items: { type: "string" },
      },
    },
    {
      id: "refine",
      mode: "iter",
      dependsOn: ["config", "items"],
      instructions: "Refine item",
    },
  ]);

  assertEquals(result.ok, true);
  const iterPrompt = getUserPrompt(seenPayloads[2]);
  assertStringIncludes(iterPrompt, '"tone": "concise"');
  assertStringIncludes(iterPrompt, '"alpha"');
});

Deno.test("StageExecutionEngine workflow_delegate extracts outputSelectPath and handles thrown errors", async () => {
  const throwingEngine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses([], []),
    runDelegatedWorkflow: () => {
      throw new Error("delegate exploded");
    },
  });

  const failed = await throwingEngine.executeStages(
    [{
      id: "sub",
      mode: "workflow_delegate",
      instructions: "Run child workflow",
      delegate: {
        workflowPath: "./child.yaml",
        inputFromPath: "initialContext",
      },
    }],
    { value: 1 },
  );
  assertEquals(failed.ok, false);
  assertEquals(failed.failedStage?.error.kind, "delegated_workflow_failed");
  assertStringIncludes(
    failed.failedStage?.error.message ?? "",
    "delegate exploded",
  );

  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses([], []),
    runDelegatedWorkflow: async () => ({
      ok: true,
      workflowPath: "./child.yaml",
      resolvedWorkflowPath: "E:/tmp/child.yaml",
      durationMs: 5,
      model: "mock-model",
      provider: "openai",
      endpoint: "http://mock.local/",
      finalStageKey: "judge",
      result: {
        ok: true,
        traces: [],
        outputsByStage: { judge: { nested: { answer: 42 } } },
        llmRunsByStage: {},
        warnings: [],
        infos: [{
          stageIdentifier: "child",
          stageIndex: 0,
          kind: "custom.note",
          message: "child info",
        }],
        stageStatuses: { judge: "executed" },
        dependencyGraph: { judge: [] },
      },
    }),
  });

  const okResult = await engine.executeStages(
    [{
      id: "sub",
      mode: "workflow_delegate",
      instructions: "Run child workflow",
      delegate: {
        workflowPath: "./child.yaml",
        inputFromPath: "initialContext",
        outputSelectPath: "nested.answer",
      },
    }],
    { value: 1 },
  );
  assertEquals(okResult.ok, true);
  assertEquals(okResult.outputsByStage.sub, 42);
  assertEquals(okResult.infos?.length, 1);
});

Deno.test("StageExecutionEngine honors AbortSignal and stops with interrupted error", async () => {
  const controller = new AbortController();
  controller.abort(new Error("user cancelled"));
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses([JSON.stringify({ ok: true })], []),
  });

  const result = await engine.executeStages(
    [{ id: "seed", instructions: "Seed" }],
    undefined,
    undefined,
    controller.signal,
  );

  assertEquals(result.ok, false);
  assertEquals(result.failedStage?.error.kind, "interrupted");
});

Deno.test("StageExecutionEngine workflow_delegate with onFailure=warn does not downgrade child interruption", async () => {
  const controller = new AbortController();
  const engine = new StageExecutionEngine({
    model: "mock-model",
    llmExecutor: makeExecutorFromResponses([], []),
    runDelegatedWorkflow: async () => {
      controller.abort(new Error("cancelled mid-child"));
      return {
        ok: false,
        workflowPath: "./child.yaml",
        resolvedWorkflowPath: "E:/tmp/child.yaml",
        durationMs: 5,
        model: "mock-model",
        provider: "openai",
        endpoint: "http://mock.local/",
        finalStageKey: "child_stage",
        result: {
          ok: false,
          traces: [],
          outputsByStage: {},
          llmRunsByStage: {},
          warnings: [],
          infos: [],
          stageStatuses: { child_stage: "executed" },
          dependencyGraph: { child_stage: [] },
          failedStage: {
            stageIdentifier: "child_stage",
            stageIndex: 0,
            error: {
              kind: "interrupted",
              stageIdentifier: "child_stage",
              stageIndex: 0,
              message: "Workflow interrupted by user",
              retryable: false,
            },
          },
        },
      };
    },
  });

  const result = await engine.executeStages(
    [{
      id: "sub",
      mode: "workflow_delegate",
      instructions: "Run child",
      delegate: {
        workflowPath: "./child.yaml",
        inputFromPath: "initialContext",
        onFailure: "warn",
      },
    }],
    { value: 1 },
    undefined,
    controller.signal,
  );

  assertEquals(result.ok, false);
  assertEquals(result.failedStage?.stageIdentifier, "sub");
  assertEquals(result.failedStage?.error.kind, "interrupted");
  assertEquals(result.stageStatuses.sub, "executed");
  assertEquals("sub" in result.outputsByStage, false);
});
