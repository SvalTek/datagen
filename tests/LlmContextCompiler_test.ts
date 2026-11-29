import { assertEquals, assertNotEquals, assertRejects } from "@std/assert";
import type { ModelMessage } from "ai";
import {
  compileLlmContext,
  formatTaskExamples,
} from "../lib/llm/context_compiler.ts";
import {
  GeneratedHistoryController,
  resolveHistoryTokenBudget,
} from "../lib/llm/generated_history.ts";
import type { StageInput } from "../structures/TaskSchema.ts";

const templateContext = {
  initialContext: { audience: "experts" },
  currentIterItem: { id: 7, question: "Why?" },
  priorStageOutputs: [{
    stageIdentifier: "seed",
    output: { status: "ready" },
  }],
  pipelineInputRecords: [{ id: 1 }],
  stage: { identifier: "rewrite", index: 1 },
};

Deno.test("context compiler preserves semantic block order and real history turns", async () => {
  const stage: StageInput = {
    name: "rewrite",
    system: "Use {{ initialContext.audience }} terminology.",
    instructions: "Rewrite the current item.",
    context: "Seed is {{ outputsByStage.seed.status }}.",
    rules: {
      include: ["Keep the answer precise"],
      exclude: ["Do not add facts"],
    },
    examples: [{
      input: ["Question", "Old answer"],
      output: "New answer",
    }],
    history: [
      { role: "user", content: "Synthetic question" },
      { role: "assistant", content: "Synthetic answer" },
    ],
  };

  const compiled = await compileLlmContext({
    stage,
    agentSystem: "DATAGEN CONTRACT",
    agentInstructions: "STANDING CONTRACT",
    input: templateContext.currentIterItem,
    inputText: "CURRENT TARGET",
    hint: "Previous Attempt Failed: fix the validator mismatch.",
    sourceHistory: [{ role: "user", content: "Source question" }],
    templateContext,
    currentTurn: "Old answer",
  });

  // The agent role and the stage system block share the per-call system channel.
  assertEquals(
    compiled.systemPrompt,
    "DATAGEN CONTRACT\n\nUse experts terminology.",
  );
  // The instructions channel carries only the agent's standing contract.
  assertEquals(compiled.instructions, "STANDING CONTRACT");

  // Everything the pipeline author wrote lives in the final user turn, in the
  // order context < examples < rules < instructions < previous_attempt < input.
  assertEquals(
    compiled.prompt,
    "<context>\nSeed is ready.\n</context>\n\n" +
      '<examples>\n<example id="ex-1">\n<input>\n[\n  "Question",\n' +
      '  "Old answer"\n]\n</input>\n<output>\nNew answer\n</output>\n' +
      "</example>\n</examples>\n\n" +
      "<rules>\nRules (include):\n- Keep the answer precise\n\n" +
      "Rules (exclude):\n- Do not add facts\n</rules>\n\n" +
      "<instructions>\nRewrite the current item.\n</instructions>\n\n" +
      "<previous_attempt>\nPrevious Attempt Failed: fix the validator mismatch.\n" +
      "</previous_attempt>\n\n<input>\nCURRENT TARGET\n</input>",
  );
  const contextAt = compiled.prompt.indexOf("<context>\n");
  const examplesAt = compiled.prompt.indexOf("<examples>\n");
  const rulesAt = compiled.prompt.indexOf("<rules>\n");
  const stageInstructionsAt = compiled.prompt.indexOf("<instructions>\n");
  const hintAt = compiled.prompt.indexOf("<previous_attempt>\n");
  const inputAt = compiled.prompt.indexOf("<input>\nCURRENT TARGET\n</input>");
  assertEquals(
    contextAt < examplesAt && examplesAt < rulesAt &&
      rulesAt < stageInstructionsAt && stageInstructionsAt < hintAt &&
      hintAt < inputAt,
    true,
  );

  // Synthetic stage history leads, then the real source conversation turns.
  assertEquals(compiled.messageHistory, [
    { role: "user", content: "Synthetic question" },
    { role: "assistant", content: "Synthetic answer" },
    { role: "user", content: "Source question" },
  ]);
});

Deno.test("context compiler keeps examples out of message history", async () => {
  const compiled = await compileLlmContext({
    stage: {
      name: "examples",
      instructions: "Do the task",
      examples: [{ input: "Example input", output: "Example output" }],
    },
    agentSystem: "SYSTEM",
    agentInstructions: "STANDING CONTRACT",
    inputText: "CURRENT",
    sourceHistory: [{ role: "user", content: "Actual prior turn" }],
    templateContext,
  });

  assertEquals(compiled.instructions, "STANDING CONTRACT");
  assertEquals(
    compiled.prompt,
    '<examples>\n<example id="ex-1">\n<input>\nExample input\n</input>\n' +
      "<output>\nExample output\n</output>\n</example>\n</examples>\n\n" +
      "<instructions>\nDo the task\n</instructions>\n\n<input>\nCURRENT\n</input>",
  );
  // Examples are instructional: they are shown once in the final user turn and
  // never enter history.
  assertEquals(compiled.messageHistory, [{
    role: "user",
    content: "Actual prior turn",
  }]);
});

Deno.test("context compiler supports complete prompt template overrides", async () => {
  const compiled = await compileLlmContext({
    stage: {
      name: "custom",
      system: "workflow system",
      instructions: "workflow task",
      examples: [{ input: "A", output: "B" }],
      promptTemplates: {
        system: "{{ agentSystem }} :: {{ stageSystem }}",
        instructions:
          "{% for example in examples %}{{ example.input }}=>{{ example.output }}{% endfor %}",
        user:
          "{% if hint %}{{ hint }} / {% endif %}{{ stageInstructions }} / {{ currentIterItem.id }} / {{ inputText }}",
      },
    },
    agentSystem: "agent contract",
    input: { id: 7 },
    inputText: "CURRENT",
    hint: "retry",
    templateContext,
  });

  assertEquals(compiled.systemPrompt, "agent contract :: workflow system");
  assertEquals(compiled.instructions, "A=>B");
  assertEquals(compiled.prompt, "retry / workflow task / 7 / CURRENT");
});

Deno.test("context compiler allows empty system blocks but rejects empty user prompts", async () => {
  const stage: StageInput = {
    name: "empty",
    instructions: "unused",
    promptTemplates: {
      system: "",
      instructions: "",
      user: "",
    },
  };

  await assertRejects(
    () =>
      compileLlmContext({
        stage,
        agentSystem: "SYSTEM",
        inputText: "CURRENT",
        templateContext,
      }),
    Error,
    "Rendered final user prompt must not be empty",
  );
});

Deno.test("task examples preserve strings and pretty-print arrays", () => {
  assertEquals(
    formatTaskExamples([{
      input: ["one", "two"],
      output: "three",
    }]),
    '<example id="ex-1">\n<input>\n[\n  "one",\n  "two"\n]\n</input>\n' +
      "<output>\nthree\n</output>\n</example>",
  );
});

Deno.test("context compiler bounds resolved history to the most recent priorTurns", async () => {
  const stage: StageInput = {
    instructions: "Continue the thread.",
    priorTurns: 2,
    history: [
      { role: "user", content: "authored-1" },
      { role: "assistant", content: "authored-2" },
      { role: "user", content: "authored-3" },
    ],
  };

  const compiled = await compileLlmContext({
    stage,
    agentSystem: "SYSTEM",
    inputText: "CURRENT",
    sourceHistory: [
      { role: "user", content: "source-1" },
      { role: "assistant", content: "source-2" },
    ],
    templateContext,
  });

  // Resolved history is authored turns first, then source turns, so the tail
  // is the source pair -- the ones actually adjacent to the current input.
  // Keeping the tail is what preserves continuity; keeping the head would
  // discard exactly the turns nearest the input.
  assertEquals(compiled.messageHistory, [
    { role: "user", content: "source-1" },
    { role: "assistant", content: "source-2" },
  ]);
});

Deno.test("context compiler priorTurns zero sends no history at all", async () => {
  const compiled = await compileLlmContext({
    stage: {
      instructions: "Answer cold.",
      priorTurns: 0,
      history: [{ role: "user", content: "authored-1" }],
    },
    agentSystem: "SYSTEM",
    inputText: "CURRENT",
    sourceHistory: [{ role: "user", content: "source-1" }],
    templateContext,
  });

  assertEquals(compiled.messageHistory, []);
});

Deno.test("context compiler explicit priorTurns overrides the stage value", async () => {
  const compiled = await compileLlmContext({
    stage: {
      instructions: "Answer.",
      priorTurns: 1,
      history: [
        { role: "user", content: "authored-1" },
        { role: "user", content: "authored-2" },
        { role: "user", content: "authored-3" },
      ],
    },
    agentSystem: "SYSTEM",
    inputText: "CURRENT",
    priorTurns: 2,
    templateContext,
  });

  assertEquals(compiled.messageHistory?.map((turn) => turn.content), [
    "authored-2",
    "authored-3",
  ]);
});

Deno.test("context compiler leaves history untouched when priorTurns is unset", async () => {
  const compiled = await compileLlmContext({
    stage: {
      instructions: "Answer.",
      history: [{ role: "user", content: "authored-1" }],
    },
    agentSystem: "SYSTEM",
    inputText: "CURRENT",
    sourceHistory: [{ role: "user", content: "source-1" }],
    templateContext,
  });

  assertEquals(compiled.messageHistory?.map((turn) => turn.content), [
    "authored-1",
    "source-1",
  ]);
});

Deno.test("randomExamples deals a different slice per call and a stable one per retry", async () => {
  const stage: StageInput = {
    instructions: "Answer.",
    examples: Array.from({ length: 5 }, (_, i) => ({
      input: `in-${i}`,
      output: `out-${i}`,
    })),
    exampleCount: 2,
    randomExamples: true,
    exampleSeed: 7,
  };

  const sliceFor = async (callOffset: number) => {
    const compiled = await compileLlmContext({
      stage,
      agentSystem: "SYSTEM",
      inputText: "CURRENT",
      exampleOffset: callOffset,
      templateContext,
    });
    const examplesBlock = compiled.prompt.match(
      /<examples>([\s\S]*?)<\/examples>/,
    )?.[1] ?? "";
    return [...examplesBlock.matchAll(/<input>\n([\s\S]*?)\n<\/input>/g)]
      .map((match) => match[1]);
  };

  const first = await sliceFor(0);
  const second = await sliceFor(1);

  // Consecutive calls must not show the same two demonstrations...
  assertEquals(first.length, 2);
  assertEquals(second.length, 2);
  assertNotEquals(first.join(","), second.join(","));
  // ...but a retry of one call reuses its slice, so it still tests the same
  // thing rather than silently changing the target mid-retry.
  assertEquals(await sliceFor(1), second);
});

Deno.test("exampleCount without randomExamples keeps the first examples on every call", async () => {
  const stage: StageInput = {
    instructions: "Answer.",
    examples: Array.from({ length: 5 }, (_, i) => ({
      input: `in-${i}`,
      output: `out-${i}`,
    })),
    exampleCount: 2,
  };

  const sliceFor = async (callOffset: number) => {
    const compiled = await compileLlmContext({
      stage,
      agentSystem: "SYSTEM",
      inputText: "CURRENT",
      exampleOffset: callOffset,
      templateContext,
    });
    const examplesBlock = compiled.prompt.match(
      /<examples>([\s\S]*?)<\/examples>/,
    )?.[1] ?? "";
    return [...examplesBlock.matchAll(/<input>\n([\s\S]*?)\n<\/input>/g)]
      .map((match) => match[1]);
  };

  assertEquals(await sliceFor(0), ["in-0", "in-1"]);
  assertEquals(await sliceFor(3), ["in-0", "in-1"]);
});

Deno.test("generated history budget resolves from config, numCtx, or the default", () => {
  assertEquals(resolveHistoryTokenBudget(undefined, undefined), 4096);
  assertEquals(resolveHistoryTokenBudget(undefined, { num_ctx: 8193 }), 4096);
  assertEquals(resolveHistoryTokenBudget(undefined, { num_ctx: 0 }), 4096);
  assertEquals(resolveHistoryTokenBudget(123, { num_ctx: 8192 }), 123);
});

Deno.test("context compiler omits empty target_turn, trims whitespace-only conditionals, and shuffles full pools", async () => {
  const compiled = await compileLlmContext({
    stage: {
      instructions: "Rewrite turn.",
      context: "{% if false %}hidden{% endif %}   ",
      rules: { include: ["{% if false %}skip{% endif %}  ", "Keep valid"] },
      examples: [
        { input: "a", output: "1" },
        { input: "b", output: "2" },
        { input: "c", output: "3" },
        { input: "d", output: "4" },
      ],
      randomExamples: true,
      exampleSeed: 42,
    },
    agentSystem: "SYSTEM",
    inputText: "",
    targetTurn: true,
    exampleOffset: -1,
    priorTurns: -2,
    sourceHistory: [{ role: "user", content: "hi" }],
    templateContext,
  });
  assertEquals(compiled.prompt.includes("<context>"), false);
  assertEquals(compiled.prompt.includes("<target_turn>"), false);
  assertEquals(compiled.prompt.includes("- \n"), false);
  assertEquals(compiled.messageHistory, []);
});

Deno.test("generated history commits are isolated from the caller's array", () => {
  const history = new GeneratedHistoryController();
  const committed: ModelMessage[] = [{
    role: "user",
    content: "Call the tool",
  }];

  history.commit(committed);
  // Mutating the caller's array after committing must not corrupt the
  // controller: the engine holds this history across many model calls.
  committed.push({ role: "assistant", content: "Injected later" });

  assertEquals(history.current(), [{
    role: "user",
    content: "Call the tool",
  }]);
});

Deno.test("generated history falls back to the stage seed before anything commits", () => {
  const history = new GeneratedHistoryController();
  assertEquals(history.current(), undefined);
  // Before the first commit the caller's own history is used, so an
  // includeHistory stage still sees its authored turns on the first call.
  assertEquals(history.current([{ role: "user", content: "seed" }]), [{
    role: "user",
    content: "seed",
  }]);
});
