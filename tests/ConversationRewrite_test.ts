import { assertEquals, assertRejects, assertStringIncludes } from "@std/assert";
import {
  type ChatTransport,
  type ChatTransportPayload,
  TestLlmExecutor,
} from "./TestLlmExecutor.ts";
import { ConversationRewriteAgent } from "../lib/llm/agents/conversation_rewrite_agent.ts";
import { rewriteConversationRecord } from "../lib/ConversationRewrite.ts";
import type { StageInput } from "../structures/TaskSchema.ts";

function makeSessionFactory(
  responses: Array<string | Error>,
  seenPayloads: ChatTransportPayload[],
  defaultOptions: ConstructorParameters<typeof TestLlmExecutor>[1] = {},
): () => ConversationRewriteAgent {
  let callIndex = 0;
  const transport: ChatTransport = {
    endpoint: "mock://rewrite",
    async request(payload) {
      seenPayloads.push(payload);
      const response = responses[callIndex++];
      if (response instanceof Error) throw response;
      return {
        choices: [{ message: { content: response ?? "{}" } }],
      };
    },
  };

  const baseSession = new TestLlmExecutor(
    "mock-model",
    defaultOptions,
    transport,
  );
  return () =>
    new ConversationRewriteAgent(baseSession, {
      provider: "openai",
      model: "mock-model",
      endpoint: "http://mock.local",
    });
}

Deno.test("rewriteConversationRecord limits history to the most recent priorTurns", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
      priorTurns: 2,
    },
  };

  await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "turn 0" },
        { from: "human", value: "turn 1" },
        { from: "human", value: "turn 2" },
        { from: "human", value: "turn 3" },
        { from: "gpt", value: "the answer" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(["rewritten"], seenPayloads),
  });

  // The two turns adjacent to the target survive; the earlier ones are
  // dropped, because the head of a conversation carries the least relevance
  // to the turn being rewritten.
  const history = seenPayloads[0].messages.slice(1, -1);
  assertEquals(history.map((message) => message.content), [
    "turn 2",
    "turn 3",
  ]);
});

Deno.test("rewriteConversationRecord priorTurns zero sends no conversation history", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
      priorTurns: 0,
    },
  };

  await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "turn 0" },
        { from: "gpt", value: "the answer" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(["rewritten"], seenPayloads),
  });

  // Only the system message and the final target-turn prompt remain.
  assertEquals(seenPayloads[0].messages.map((message) => message.role), [
    "system",
    "user",
  ]);
});

Deno.test("rewriteConversationRecord stage priorTurns applies when transform omits it", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    priorTurns: 1,
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
  };

  await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "turn 0" },
        { from: "human", value: "turn 1" },
        { from: "gpt", value: "the answer" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(["rewritten"], seenPayloads),
  });

  assertEquals(
    seenPayloads[0].messages.slice(1, -1).map((message) => message.content),
    ["turn 1"],
  );
});

Deno.test("rewriteConversationRecord transform priorTurns overrides the stage value", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    priorTurns: 1,
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
      priorTurns: 2,
    },
  };

  await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "turn 0" },
        { from: "human", value: "turn 1" },
        { from: "gpt", value: "the answer" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(["rewritten"], seenPayloads),
  });

  assertEquals(
    seenPayloads[0].messages.slice(1, -1).map((message) => message.content),
    ["turn 0", "turn 1"],
  );
});

Deno.test("rewriteConversationRecord sends stage system as a system message", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    system: "Use a dry editorial voice.",
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(["Hello there, rewritten"], seenPayloads),
  });

  assertEquals(result.warnings, []);
  assertEquals(seenPayloads[0].messages.map((message) => message.role), [
    "system",
    "user",
    "user",
  ]);
  // The per-call system channel carries the agent role, then the stage system
  // block, then the free instructions channel with the standing contract.
  const systemMessage = seenPayloads[0].messages[0].content;
  assertStringIncludes(
    systemMessage,
    "You rewrite one target turn in a Datagen conversation record.",
  );
  assertStringIncludes(systemMessage, "Use a dry editorial voice.");
  assertStringIncludes(
    systemMessage,
    "Return only the complete rewritten target-turn text",
  );
  assertEquals(
    systemMessage.indexOf(
      "You rewrite one target turn in a Datagen conversation record.",
    ) < systemMessage.indexOf("Use a dry editorial voice."),
    true,
  );
  // The agent standing contract is folded into the same system message; the
  // stage.instructions block belongs to the final user turn, not that channel.
  assertEquals(
    systemMessage.includes("<instructions>\nRewrite the assistant turn."),
    false,
  );
  // The source history turn is a real user message, not part of the prompt.
  assertEquals(seenPayloads[0].messages[1].content, "Hi");
  const finalPrompt =
    seenPayloads[0].messages[seenPayloads[0].messages.length - 1].content;
  assertEquals(
    finalPrompt,
    "<instructions>\nRewrite the assistant turn.\n</instructions>\n\n" +
      "<target_turn>\nHello there\n</target_turn>",
  );
});

Deno.test("rewriteConversationRecord keeps examples instructional and source history as turns", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    system: "Use a dry editorial voice.",
    instructions: "Rewrite the assistant turn.",
    context: "The user prefers British spelling.",
    rules: {
      include: ["Keep proper names unchanged"],
      exclude: ["Do not add emojis"],
    },
    examples: [
      {
        input: "Hello",
        output: "Hello, rewritten",
      },
    ],
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(["Hello there, rewritten"], seenPayloads),
  });

  assertEquals(result.warnings, []);
  const systemMessage = seenPayloads[0].messages[0].content;
  const finalPrompt =
    seenPayloads[0].messages[seenPayloads[0].messages.length - 1].content;

  assertStringIncludes(systemMessage, "Use a dry editorial voice.");

  // Static stage blocks live in the final user turn, ordered
  // context < examples < rules < instructions < target_turn.
  const contextAt = finalPrompt.indexOf("<context>\n");
  const examplesAt = finalPrompt.indexOf("<examples>\n");
  const rulesAt = finalPrompt.indexOf("<rules>\n");
  // The agent contract itself mentions <instructions> in prose, so anchor the
  // ordering on the wrapped stage block.
  const stageInstructionsAt = finalPrompt.indexOf(
    "<instructions>\nRewrite the assistant turn.",
  );
  const targetTurnAt = finalPrompt.indexOf("<target_turn>\n");
  assertEquals(
    contextAt < examplesAt && examplesAt < rulesAt &&
      rulesAt < stageInstructionsAt && stageInstructionsAt < targetTurnAt,
    true,
  );
  // The system channel holds the agent role, stage.system and the agent
  // standing contract. The agent prose names the block tags, so anchor on the
  // wrapped blocks, not on the bare tag names.
  assertStringIncludes(
    systemMessage,
    "You rewrite one target turn in a Datagen conversation record.",
  );
  assertEquals(
    systemMessage.includes("<context>\n") ||
      systemMessage.includes("<examples>\n"),
    false,
  );
  assertStringIncludes(
    finalPrompt,
    "<context>\nThe user prefers British spelling.\n</context>",
  );
  assertStringIncludes(
    finalPrompt,
    "Rules (include):\n- Keep proper names unchanged",
  );
  assertStringIncludes(finalPrompt, "Rules (exclude):\n- Do not add emojis");
  assertStringIncludes(finalPrompt, '<example id="ex-1">');
  assertStringIncludes(finalPrompt, "<input>\nHello\n</input>");
  assertStringIncludes(finalPrompt, "<output>\nHello, rewritten\n</output>");
  assertStringIncludes(
    finalPrompt,
    "<instructions>\nRewrite the assistant turn.\n</instructions>",
  );
  // The user turn ends with the target turn; no static block follows it.
  assertEquals(finalPrompt.trimEnd().endsWith("</target_turn>"), true);
  assertEquals(
    seenPayloads[0].messages.some((message) =>
      message.role === "assistant" && message.content === "Hello, rewritten"
    ),
    false,
  );
});

Deno.test("rewriteConversationRecord rewrites only target turns and uses prior rewritten turns", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn with a reasoning prefix.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      id: 1,
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
        { from: "human", value: "Tell me more" },
        { from: "gpt", value: "More details" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(
      [
        "<reasoning>First</reasoning>\nHello there",
        "<reasoning>Second</reasoning>\nMore details",
      ],
      seenPayloads,
    ),
  });

  assertEquals(result.warnings, []);
  assertEquals((result.record as any).conversations[0].value, "Hi");
  assertEquals(
    (result.record as any).conversations[1].value,
    "<reasoning>First</reasoning>\nHello there",
  );
  assertEquals(
    (result.record as any).conversations[3].value,
    "<reasoning>Second</reasoning>\nMore details",
  );

  const secondPrompt =
    seenPayloads[1].messages[seenPayloads[1].messages.length - 1]
      .content;
  const secondPriorMessages = seenPayloads[1].messages
    .slice(0, -1)
    .filter((message) => message.role !== "system");
  assertEquals(
    secondPriorMessages.map((message) => `${message.role}:${message.content}`),
    [
      "user:Hi",
      "assistant:<reasoning>First</reasoning>\nHello there",
      "user:Tell me more",
    ],
  );
  assertStringIncludes(
    secondPriorMessages[1].content,
    "<reasoning>First</reasoning>",
  );
  assertStringIncludes(secondPriorMessages[1].content, "Hello there");
  assertStringIncludes(
    secondPrompt,
    "<target_turn>\nMore details\n</target_turn>",
  );
  assertEquals(secondPrompt.trimEnd().endsWith("</target_turn>"), true);
});

Deno.test("rewriteConversationRecord traces raw outputs against matching multi-turn attempts", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "User 1" },
        { from: "gpt", value: "Assistant 1 original" },
        { from: "human", value: "User 2" },
        { from: "gpt", value: "Assistant 2 original" },
        { from: "human", value: "User 3" },
        { from: "gpt", value: "Assistant 3 original" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(
      [
        "Assistant 1 rewritten",
        "Assistant 2 rewritten",
        "Assistant 3 rewritten",
      ],
      seenPayloads,
    ),
  });

  assertEquals(result.warnings, []);
  assertEquals(result.traces.map((trace) => trace.turnIndex), [1, 3, 5]);
  assertEquals(result.traces.map((trace) => trace.rawModelOutput), [
    "Assistant 1 rewritten",
    "Assistant 2 rewritten",
    "Assistant 3 rewritten",
  ]);
  assertStringIncludes(
    seenPayloads[2].messages
      .slice(0, -1)
      .map((message) => message.content)
      .join("\n"),
    "Assistant 2 rewritten",
  );
  assertEquals(
    (result.record as any).conversations[5].value,
    "Assistant 3 rewritten",
  );
});

Deno.test("rewriteConversationRecord can preprocess target turns and gate rewrites with turnWhen", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    instructions: "Rewrite only short assistant turns with a reasoning prefix.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
      turnPreprocess: {
        source: "inline",
        code: `
local ctx = ...
local turn = Object.clone(ctx.turn)
local text = Object.get(turn, "value", "")
turn.length_class = (#text <= 12) and "short" or "long"
return turn
`,
      },
      turnWhen: {
        path: "length_class",
        equals: "short",
      },
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello" },
        { from: "human", value: "Tell me more" },
        {
          from: "gpt",
          value: "This answer is definitely too long to classify as short.",
        },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(
      ["<reasoning>Short</reasoning>\nHello"],
      seenPayloads,
    ),
  });

  assertEquals(result.warnings, []);
  assertEquals(seenPayloads.length, 1);
  assertEquals(
    (result.record as any).conversations[1],
    {
      from: "gpt",
      value: "<reasoning>Short</reasoning>\nHello",
      length_class: "short",
    },
  );
  assertEquals(
    (result.record as any).conversations[3],
    {
      from: "gpt",
      value: "This answer is definitely too long to classify as short.",
      length_class: "long",
    },
  );
});

Deno.test("rewriteConversationRecord turnPreprocess always has standard-library access", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    instructions:
      "Rewrite only turns that preprocess successfully with stdlib access.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
      turnPreprocess: {
        source: "inline",
        code: `
local ctx = ...
local turn = Object.clone(ctx.turn)
turn.seed = table.concat({ "a", "b", "c" }, "|")
turn.should_rewrite = true
return turn
`,
      },
      turnWhen: {
        path: "should_rewrite",
        equals: true,
      },
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(
      ["<reasoning>Short</reasoning>\nHello"],
      seenPayloads,
    ),
    pipelineRuntime: {},
  });

  assertEquals(result.warnings, []);
  assertEquals(seenPayloads.length, 1);
  assertEquals((result.record as any).conversations[1].seed, "a|b|c");
});

Deno.test("rewriteConversationRecord supports any in turnWhen", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    instructions: "Rewrite allowed assistant turns.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
      turnPreprocess: {
        source: "inline",
        code: `
local ctx = ...
local turn = Object.clone(ctx.turn)
local text = Object.get(turn, "value", "")
if #text <= 5 then
  turn.length_class = "short"
elseif #text <= 20 then
  turn.length_class = "medium"
else
  turn.length_class = "long"
end
return turn
`,
      },
      turnWhen: {
        path: "length_class",
        any: ["short", "medium"],
      },
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hey" },
        { from: "human", value: "Continue" },
        { from: "gpt", value: "Some medium text" },
        { from: "human", value: "More" },
        {
          from: "gpt",
          value: "This one is definitely much longer than twenty characters.",
        },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(
      [
        "<reasoning>A</reasoning>\nHey",
        "<reasoning>B</reasoning>\nSome medium text",
      ],
      seenPayloads,
    ),
  });

  assertEquals(seenPayloads.length, 2);
  assertEquals((result.record as any).conversations[1].length_class, "short");
  assertEquals((result.record as any).conversations[3].length_class, "medium");
  assertEquals((result.record as any).conversations[5].length_class, "long");
  assertEquals(
    (result.record as any).conversations[5].value,
    "This one is definitely much longer than twenty characters.",
  );
});

Deno.test("rewriteConversationRecord keeps original turn when turnPreprocess returns a non-object", async () => {
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
      turnPreprocess: {
        source: "inline",
        code: `return "bad-output"`,
      },
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory([], []),
  });

  assertEquals((result.record as any).conversations[1].value, "Hello there");
  assertEquals(result.warnings.length, 1);
  assertEquals(result.warnings[0].kind, "invalid_turn_preprocess_output");
});

Deno.test("rewriteConversationRecord skips rewrite when turnPreprocess changes role to a non-target role", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
      turnPreprocess: {
        source: "inline",
        code: `
local ctx = ...
local turn = Object.clone(ctx.turn)
turn.from = "system"
return turn
`,
      },
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(["should-not-be-used"], seenPayloads),
  });

  assertEquals(seenPayloads.length, 0);
  assertEquals(result.warnings, []);
  assertEquals((result.record as any).conversations[1], {
    from: "system",
    value: "Hello there",
  });
});

Deno.test("rewriteConversationRecord turnPostprocess can fix inline think blocks before validation", async () => {
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    validate: {
      rules: [{
        path: "content",
        kind: "regex",
        pattern: "(?:^|\\n)<think>[\\s\\S]*?</think>(?=\\n|$)",
      }],
    },
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
      turnPostprocess: {
        source: "inline",
        code: `
local ctx = ...
local turn = Object.clone(ctx.turn)
local text = Object.get(turn, "value", "")
local start_pos = text:find("<think>", 1, true)
if not start_pos then
  return turn
end
local end_pos = text:find("</think>", start_pos, true)
if not end_pos then
  return turn
end
local close_end = end_pos + #"</think>" - 1
local before = text:sub(1, start_pos - 1)
local think_block = text:sub(start_pos, close_end)
local after = text:sub(close_end + 1)
before = before:gsub("%s+$", "")
after = after:gsub("^%s+", "")
local parts = {}
if before ~= "" then table.insert(parts, before) end
table.insert(parts, think_block)
if after ~= "" then table.insert(parts, after) end
turn.value = table.concat(parts, "\\n")
return turn
`,
        runtime: {},
      },
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory([
      'Hello there <think>I should stay careful.</think> "Fine."',
    ], []),
  });

  assertEquals(result.warnings, []);
  assertEquals(result.traces.length, 1);
  assertEquals(result.traces[0].success, true);
  assertEquals(
    (result.record as any).conversations[1].value,
    'Hello there\n<think>I should stay careful.</think>\n"Fine."',
  );
});

Deno.test("rewriteConversationRecord keeps original turn and emits warning on empty output", async () => {
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(["   "], []),
  });

  assertEquals((result.record as any).conversations[1].value, "Hello there");
  assertEquals(result.warnings.length, 1);
  assertEquals(result.warnings[0].kind, "empty_output");
});

Deno.test("rewriteConversationRecord reasoning false overrides inherited think default", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    reasoning: false,
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(
      ["Hello there, rewritten"],
      seenPayloads,
      { think: true, reasoning_mode: "think" },
    ),
  });

  assertEquals(result.warnings.length, 0);
  assertEquals(seenPayloads[0].think, false);
  assertEquals(seenPayloads[0].extra_body, undefined);
});

Deno.test("rewriteConversationRecord uses openai reasoning payload when configured", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    reasoning: true,
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(
      ["Hello there, rewritten"],
      seenPayloads,
      { reasoning_mode: "openai" },
    ),
  });

  assertEquals(result.warnings.length, 0);
  assertEquals(seenPayloads[0].think, true);
  assertEquals(seenPayloads[0].reasoning_mode, "openai");
});

Deno.test("rewriteConversationRecord keeps original turn when turn-level validators fail", async () => {
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    validate: {
      rules: [{
        name: "reasoning_prefix",
        path: "content",
        kind: "contains",
        value: "<reasoning>",
      }],
    },
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(["Hello there"], []),
  });

  assertEquals((result.record as any).conversations[1].value, "Hello there");
  assertEquals(result.warnings.length, 1);
  assertEquals(result.warnings[0].kind, "validator_mismatch.contains");
  assertEquals(result.warnings[0].validatorName, "reasoning_prefix");
  assertEquals(result.traces.length, 1);
  assertEquals(result.traces[0].success, false);
  assertEquals(result.traces[0].validationIssues?.[0].kind, "contains");
});

Deno.test("rewriteConversationRecord retries failed turn rewrite and succeeds on second attempt", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    retry: {
      enabled: true,
      maxAttempts: 2,
    },
    validate: {
      rules: [{
        path: "content",
        kind: "contains",
        value: "<reasoning>",
        hint: "Start with a <reasoning> block before the final answer.",
      }],
    },
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory([
      "Hello there",
      "<reasoning>ok</reasoning>\nHello there",
    ], seenPayloads),
  });

  assertEquals(result.warnings.length, 0);
  assertEquals(result.traces.length, 2);
  assertEquals(result.traces[0].attempt, 1);
  assertEquals(result.traces[1].attempt, 2);
  assertEquals(result.traces[1].success, true);
  assertEquals(
    (result.record as any).conversations[1].value,
    "<reasoning>ok</reasoning>\nHello there",
  );
  const secondPrompt =
    seenPayloads[1].messages[seenPayloads[1].messages.length - 1]
      .content;
  assertStringIncludes(
    secondPrompt,
    "<previous_attempt>\nPrevious Attempt Failed:",
  );
  assertStringIncludes(secondPrompt, "- Reason:");
  assertStringIncludes(secondPrompt, "Next Attempt: 2 of 2");
  assertStringIncludes(secondPrompt, "Final Retry:");
  assertStringIncludes(
    secondPrompt,
    "Start with a <reasoning> block before the final answer.",
  );
  // The retry user turn holds the stage block, then the hint, then
  // <target_turn>; the system channel carries only the agent contract.
  assertStringIncludes(
    secondPrompt,
    "<instructions>\nRewrite the assistant turn.\n</instructions>",
  );
  assertEquals(
    seenPayloads[1].messages[0].content.includes(
      "<instructions>\nRewrite the assistant turn.",
    ),
    false,
  );
  assertEquals(
    secondPrompt.indexOf("<previous_attempt>") <
      secondPrompt.indexOf("<target_turn>"),
    true,
  );
  assertEquals(secondPrompt.trimEnd().endsWith("</target_turn>"), true);
});

Deno.test("rewriteConversationRecord strips one surrounding markdown fence block", async () => {
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory([
      "```text\n<reasoning>Plan</reasoning> Hello there\n```",
    ], []),
  });

  assertEquals(result.warnings, []);
  assertEquals(
    (result.record as any).conversations[1].value,
    "<reasoning>Plan</reasoning> Hello there",
  );
});

Deno.test("rewriteConversationRecord keeps original turn after exhausted retries", async () => {
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    retry: {
      enabled: true,
      maxAttempts: 2,
    },
    validate: {
      rules: [{
        path: "content",
        kind: "contains",
        value: "<reasoning>",
      }],
    },
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory([
      "Hello there",
      "Still wrong",
    ], []),
  });

  assertEquals(result.warnings.length, 1);
  assertEquals(result.warnings[0].attempt, 2);
  assertEquals(result.warnings[0].maxAttempts, 2);
  assertEquals((result.record as any).conversations[1].value, "Hello there");
});

Deno.test("rewriteConversationRecord retries repeated assistant content against previous same-role turn", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    retry: {
      enabled: true,
      maxAttempts: 2,
    },
    validate: {
      rules: [{
        path: "content",
        kind: "max_similarity_to_ref",
        ref: "previous_same_role_turn.value",
        threshold: 0.82,
      }],
    },
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Explain a hash map simply." },
        {
          from: "gpt",
          value: "A hash map stores values by key for fast lookup.",
        },
        { from: "human", value: "When would I use one?" },
        { from: "gpt", value: "Use one when you need fast lookups by key." },
      ],
    },
    stage,
    agentFactory: makeSessionFactory([
      "A hash map stores values by key for fast lookup.",
      "A hash map stores values by key for fast lookup.",
      "Use one when you need quick lookups, inserts, or updates by key, such as storing users by ID.",
    ], seenPayloads),
  });

  assertEquals(result.warnings.length, 0);
  assertEquals(result.traces.length, 3);
  assertEquals(result.traces[1].failureKind, "validator_mismatch");
  assertEquals(result.traces[2].success, true);
  const thirdPrompt =
    seenPayloads[2].messages[seenPayloads[2].messages.length - 1].content;
  assertStringIncludes(thirdPrompt, "<previous_attempt>");
  assertStringIncludes(thirdPrompt, "previous_same_role_turn.value");
  assertEquals(thirdPrompt.trimEnd().endsWith("</target_turn>"), true);
  assertEquals(
    (result.record as any).conversations[3].value,
    "Use one when you need quick lookups, inserts, or updates by key, such as storing users by ID.",
  );
});

Deno.test("rewriteConversationRecord can reject copy-through against original target content", async () => {
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    validate: {
      rules: [{
        name: "avoid_copy_through",
        path: "content",
        kind: "max_similarity_to_ref",
        ref: "original_target_content",
        threshold: 0.98,
      }],
    },
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(["hello there"], []),
  });

  assertEquals(result.warnings.length, 1);
  assertEquals(
    result.warnings[0].kind,
    "validator_mismatch.max_similarity_to_ref",
  );
  assertEquals(result.warnings[0].validatorName, "avoid_copy_through");
  assertEquals((result.record as any).conversations[1].value, "Hello there");
});

Deno.test("rewriteConversationRecord accepts reasoning-prefix rewrites with must_change_from_ref and retries exact copies", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    retry: {
      enabled: true,
      maxAttempts: 2,
    },
    validate: {
      rules: [{
        path: "content",
        kind: "must_change_from_ref",
        ref: "original_target_content",
      }],
    },
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
  };

  const success = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory([
      "<reasoning>Plan</reasoning> Hello there",
    ], []),
  });
  assertEquals(success.warnings.length, 0);
  assertEquals(
    (success.record as any).conversations[1].value,
    "<reasoning>Plan</reasoning> Hello there",
  );

  const retry = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory([
      "Hello there",
      "<reasoning>Plan</reasoning> Hello there",
    ], seenPayloads),
  });
  assertEquals(retry.warnings.length, 0);
  assertEquals(retry.traces[0].failureKind, "validator_mismatch");
  assertStringIncludes(
    retry.traces[0].validationIssues?.[0].message ?? "",
    "original_target_content",
  );
  const retryPrompt =
    seenPayloads[1].messages[seenPayloads[1].messages.length - 1].content;
  assertStringIncludes(retryPrompt, "<previous_attempt>");
  assertStringIncludes(
    retryPrompt,
    "Value must differ from ref 'original_target_content'",
  );
  assertEquals(retryPrompt.trimEnd().endsWith("</target_turn>"), true);
});

Deno.test("rewriteConversationRecord scoped similarity ignores repeated reasoning but still rejects repeated answer bodies", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    retry: {
      enabled: true,
      maxAttempts: 2,
    },
    validate: {
      rules: [{
        path: "content",
        kind: "max_similarity_to_ref",
        ref: "previous_same_role_turn.value",
        threshold: 0.82,
        scope: {
          excludePatterns: [{
            pattern: "<reasoning>[\\s\\S]*?</reasoning>",
          }],
        },
      }],
    },
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Explain a hash map simply." },
        {
          from: "gpt",
          value: "A hash map stores values by key for fast lookup.",
        },
        { from: "human", value: "When would I use one?" },
        { from: "gpt", value: "Use one when you need fast lookups by key." },
      ],
    },
    stage,
    agentFactory: makeSessionFactory([
      "<reasoning>Same chain</reasoning> A hash map stores values by key for fast lookup.",
      "<reasoning>Same chain</reasoning> A hash map stores values by key for fast lookup.",
      "<reasoning>Same chain</reasoning> Use one when you need quick lookups, inserts, or updates by key, such as storing users by ID.",
    ], seenPayloads),
  });

  assertEquals(result.warnings.length, 0);
  assertEquals(result.traces.length, 3);
  assertEquals(result.traces[1].failureKind, "validator_mismatch");
  assertStringIncludes(
    result.traces[1].validationIssues?.[0].message ?? "",
    "previous_same_role_turn.value",
  );
  const thirdPrompt =
    seenPayloads[2].messages[seenPayloads[2].messages.length - 1].content;
  assertStringIncludes(thirdPrompt, "<previous_attempt>");
  assertStringIncludes(thirdPrompt, "previous_same_role_turn.value");
  assertEquals(thirdPrompt.trimEnd().endsWith("</target_turn>"), true);
  assertEquals(
    (result.record as any).conversations[3].value,
    "<reasoning>Same chain</reasoning> Use one when you need quick lookups, inserts, or updates by key, such as storing users by ID.",
  );
});

Deno.test("rewriteConversationRecord rejects wrong-topic rewrites that drift away from the original target", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    retry: {
      enabled: true,
      maxAttempts: 2,
    },
    validate: {
      rules: [
        {
          path: "content",
          kind: "contains",
          value: "<think>",
        },
        {
          path: "content",
          kind: "min_similarity_to_ref",
          ref: "original_target_content",
          threshold: 0.45,
          scope: {
            excludePatterns: [{
              pattern: "<think>[\\s\\S]*?</think>",
            }],
          },
        },
      ],
    },
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["assistant"],
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        {
          from: "user",
          value:
            "Is it morally right to try to have a certain percentage of females on managerial positions?",
        },
        {
          from: "assistant",
          value:
            "It is a complex ethical question with arguments about fairness and merit.",
        },
        {
          from: "user",
          value:
            "OK, does pineapple belong on a pizza? Relax and give me fun answer.",
        },
        {
          from: "assistant",
          value:
            "Pineapple on pizza is the chaos goblin of toppings, and whether it belongs depends on whether you like sweet crashing the cheese party.",
        },
      ],
    },
    stage,
    agentFactory: makeSessionFactory([
      "<think>Weigh both ethical sides carefully.</think> It is a complex ethical question with arguments about fairness and merit.",
      "<think>Stay balanced.</think> It is a complex ethical question with arguments about fairness and merit.",
      "<think>Keep it playful.</think> Pineapple on pizza is the chaos goblin of toppings, and whether it belongs depends on whether you like sweet crashing the cheese party.",
    ], seenPayloads),
  });

  assertEquals(result.warnings.length, 0);
  assertEquals(result.traces.length, 3);
  assertEquals(result.traces[1].failureKind, "validator_mismatch");
  assertStringIncludes(
    result.traces[1].validationIssues?.[0].message ?? "",
    "original_target_content",
  );
  const thirdPrompt =
    seenPayloads[2].messages[seenPayloads[2].messages.length - 1].content;
  assertStringIncludes(thirdPrompt, "<previous_attempt>");
  assertStringIncludes(thirdPrompt, "original_target_content");
  assertEquals(thirdPrompt.trimEnd().endsWith("</target_turn>"), true);
  assertEquals(
    (result.record as any).conversations[3].value,
    "<think>Keep it playful.</think> Pineapple on pizza is the chaos goblin of toppings, and whether it belongs depends on whether you like sweet crashing the cheese party.",
  );
});

Deno.test("rewriteConversationRecord preserves multi-code-block assistant replies", async () => {
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
  };

  const multiBlock = [
    "First example:",
    "```ts",
    "const a = 1;",
    "```",
    "Second example:",
    "```ts",
    "const b = 2;",
    "```",
  ].join("\n");

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Show two snippets" },
        { from: "gpt", value: "Old reply" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory([multiBlock], []),
  });

  assertEquals(result.warnings, []);
  assertEquals((result.record as any).conversations[1].value, multiBlock);
});

Deno.test("rewriteConversationRecord ignores invalid turnPreprocess return shapes without mutating turns", async () => {
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
      turnPreprocess: {
        source: "inline",
        code: `return { from = "gpt", value = 12345 }`,
      },
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Original turn" },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(["Rewritten turn"], []),
  });

  assertEquals((result.record as any).conversations[1], {
    from: "gpt",
    value: "Original turn",
  });
  assertEquals(result.warnings.length, 1);
  assertEquals(result.warnings[0].kind, "invalid_turn_shape");
});

Deno.test("rewriteConversationRecord accepts turn on validate onFailure=warn and threads stageIndex without clobbering content", async () => {
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn.",
    mode: "record_transform",
    validate: {
      onFailure: "warn",
      rules: [{
        name: "needs_tag",
        path: "content",
        kind: "contains",
        value: "<tag>",
      }],
    },
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
      turnPostprocess: {
        source: "inline",
        code: `
local ctx = ...
local turn = Object.clone(ctx.turn)
turn.seen_stage_index = ctx.stage.index
return turn
`,
      },
    },
  };

  const result = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Hi" },
        {
          from: "gpt",
          value: "Old value",
          content: "existing-unrelated-content",
        },
      ],
    },
    stage,
    agentFactory: makeSessionFactory(["Rewritten without tag"], []),
    stageIndex: 3,
  });

  assertEquals((result.record as any).conversations[1], {
    from: "gpt",
    value: "Rewritten without tag",
    content: "existing-unrelated-content",
    seen_stage_index: 3,
  });
  assertEquals(result.warnings.length, 1);
  assertEquals(result.warnings[0].kind, "validator_mismatch.contains");
  assertEquals(result.warnings[0].validatorName, "needs_tag");
});

Deno.test("rewriteConversationRecord propagates AbortSignal cancellation inside turnPreprocess and turnPostprocess", async () => {
  const preprocessController = new AbortController();
  const preprocessStage: StageInput = {
    instructions: "Rewrite assistant turns.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
      turnPreprocess: {
        source: "inline",
        code: `
local ctx = ...
local note = LLM.generate("check"):await()
local turn = Object.clone(ctx.turn)
turn.note = note
return turn
`,
      },
    },
  };

  const preprocessAbortFactory = () => {
    const transport: ChatTransport = {
      endpoint: "mock://abort-preprocess",
      request() {
        preprocessController.abort(new Error("aborted in turnPreprocess"));
        return Promise.reject(new DOMException("aborted", "AbortError"));
      },
    };
    const executor = new TestLlmExecutor("mock-model", {}, transport);
    return new ConversationRewriteAgent(executor, {
      provider: "openai",
      model: "mock-model",
      endpoint: "http://mock.local",
    });
  };

  await assertRejects(
    () =>
      rewriteConversationRecord({
        record: {
          conversations: [
            { from: "human", value: "Hi" },
            { from: "gpt", value: "Hello there" },
          ],
        },
        stage: preprocessStage,
        agentFactory: preprocessAbortFactory,
        abortSignal: preprocessController.signal,
      }),
    Error,
    "aborted",
  );

  const postprocessController = new AbortController();
  const postprocessStage: StageInput = {
    instructions: "Rewrite assistant turns.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
      turnPostprocess: {
        source: "inline",
        code: `
local ctx = ...
local note = LLM.generate("postprocess"):await()
local turn = Object.clone(ctx.turn)
turn.note = note
return turn
`,
      },
    },
  };

  let rewriteCalls = 0;
  const postprocessAbortFactory = () => {
    const transport: ChatTransport = {
      endpoint: "mock://abort-postprocess",
      request() {
        rewriteCalls++;
        if (rewriteCalls === 1) {
          return Promise.resolve({
            choices: [{ message: { content: "Rewritten answer" } }],
          });
        }
        postprocessController.abort(new Error("aborted in turnPostprocess"));
        return Promise.reject(new DOMException("aborted", "AbortError"));
      },
    };
    const executor = new TestLlmExecutor("mock-model", {}, transport);
    return new ConversationRewriteAgent(executor, {
      provider: "openai",
      model: "mock-model",
      endpoint: "http://mock.local",
    });
  };

  await assertRejects(
    () =>
      rewriteConversationRecord({
        record: {
          conversations: [
            { from: "human", value: "Hi" },
            { from: "gpt", value: "Hello there" },
          ],
        },
        stage: postprocessStage,
        agentFactory: postprocessAbortFactory,
        abortSignal: postprocessController.signal,
      }),
    Error,
    "aborted",
  );
});

Deno.test("rewriteConversationRecord propagates fatal authorization errors from turnPreprocess and turnPostprocess", async () => {
  const preprocessPayloads: ChatTransportPayload[] = [];
  const preprocessStage: StageInput = {
    instructions: "Rewrite assistant turns.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
      turnPreprocess: {
        source: "inline",
        code: `
local ctx = ...
local note = LLM.generate("check"):await()
local turn = Object.clone(ctx.turn)
turn.note = note
return turn
`,
      },
    },
  };

  const preprocessAuthFactory = () => {
    const transport: ChatTransport = {
      endpoint: "mock://auth-preprocess",
      request(payload) {
        preprocessPayloads.push(payload);
        return Promise.reject(
          Object.assign(new Error("Bad credentials"), { statusCode: 401 }),
        );
      },
    };
    const executor = new TestLlmExecutor("mock-model", {}, transport);
    return new ConversationRewriteAgent(executor, {
      provider: "openai",
      model: "mock-model",
      endpoint: "http://mock.local",
    });
  };

  const preResult = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Q1" },
        { from: "gpt", value: "A1" },
        { from: "human", value: "Q2" },
        { from: "gpt", value: "A2" },
      ],
    },
    stage: preprocessStage,
    agentFactory: preprocessAuthFactory,
  });

  assertEquals(preprocessPayloads.length, 1);
  assertEquals(preResult.warnings.length, 1);
  assertEquals(preResult.warnings[0].kind, "model_call_failed");
  assertEquals(preResult.warnings[0].fatalAuthorization, true);
  assertStringIncludes(preResult.warnings[0].message, "Bad credentials");

  const postprocessPayloads: ChatTransportPayload[] = [];
  const postprocessStage: StageInput = {
    instructions: "Rewrite assistant turns.",
    mode: "record_transform",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
      turnPostprocess: {
        source: "inline",
        code: `
local ctx = ...
local note = LLM.generate("postprocess"):await()
local turn = Object.clone(ctx.turn)
turn.note = note
return turn
`,
      },
    },
  };

  let callCount = 0;
  const postprocessAuthFactory = () => {
    const transport: ChatTransport = {
      endpoint: "mock://auth-postprocess",
      request(payload) {
        postprocessPayloads.push(payload);
        callCount++;
        if (callCount === 1) {
          return Promise.resolve({
            choices: [{ message: { content: "Rewritten turn 1" } }],
          });
        }
        return Promise.reject(
          Object.assign(new Error("Bad credentials"), { statusCode: 403 }),
        );
      },
    };
    const executor = new TestLlmExecutor("mock-model", {}, transport);
    return new ConversationRewriteAgent(executor, {
      provider: "openai",
      model: "mock-model",
      endpoint: "http://mock.local",
    });
  };

  const postResult = await rewriteConversationRecord({
    record: {
      conversations: [
        { from: "human", value: "Q1" },
        { from: "gpt", value: "A1" },
        { from: "human", value: "Q2" },
        { from: "gpt", value: "A2" },
      ],
    },
    stage: postprocessStage,
    agentFactory: postprocessAuthFactory,
  });

  assertEquals(postprocessPayloads.length, 2);
  assertEquals(postResult.warnings.length, 1);
  assertEquals(postResult.warnings[0].kind, "model_call_failed");
  assertEquals(postResult.warnings[0].fatalAuthorization, true);
  assertStringIncludes(postResult.warnings[0].message, "Bad credentials");
});
