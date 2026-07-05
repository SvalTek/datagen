import { assertEquals, assertStringIncludes } from "@std/assert";
import {
  ChatSession,
  type ChatTransport,
  type ChatTransportPayload,
} from "../lib/ChatSession.ts";
import {
  buildConversationRewritePrompt,
  rewriteConversationRecord,
} from "../lib/ConversationRewrite.ts";
import type { StageInput } from "../structures/TaskSchema.ts";

function makeSessionFactory(
  responses: Array<string | Error>,
  seenPayloads: ChatTransportPayload[],
  defaultOptions: ConstructorParameters<typeof ChatSession>[1] = {},
): () => ChatSession {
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

  const baseSession = new ChatSession("mock-model", defaultOptions, transport);
  return () => baseSession.fork();
}

Deno.test("buildConversationRewritePrompt includes prior turns and current target turn", () => {
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
    mode: "record_transform",
  };

  const prompt = buildConversationRewritePrompt(
    stage,
    [{ from: "human", value: "Hi" }],
    { from: "gpt", value: "Hello" },
  );

  assertStringIncludes(prompt, "Rewrite Task:");
  assertStringIncludes(prompt, "Prior Conversation Turns:");
  assertStringIncludes(prompt, "Turn 1:");
  assertStringIncludes(prompt, "[human]: Hi");
  assertStringIncludes(prompt, "Current Target Turn:");
  assertStringIncludes(prompt, "[gpt]: Hello");
  assertStringIncludes(prompt, "Rewrite Output Rules:");
  assertStringIncludes(
    prompt,
    "Return only the full rewritten target turn text.",
  );
  assertStringIncludes(
    prompt,
    "Do not include any text before or after the rewritten turn.",
  );
  assertEquals(
    prompt.indexOf("Prior Conversation Turns:") <
      prompt.indexOf("Rewrite Task:"),
    true,
  );
  assertEquals(
    prompt.indexOf("Rewrite Output Rules:") <
      prompt.indexOf("Current Target Turn:"),
    true,
  );
});

Deno.test("buildConversationRewritePrompt includes rewrite rules and history", () => {
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn",
    history: "The user prefers British spelling.",
    rules: {
      include: ["Keep proper names unchanged"],
      exclude: ["Do not add emojis"],
    },
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
    mode: "record_transform",
  };

  const prompt = buildConversationRewritePrompt(
    stage,
    [{ from: "human", value: "Hi" }],
    { from: "gpt", value: "Hello" },
  );

  assertStringIncludes(
    prompt,
    "Rules (include):\n- Keep proper names unchanged",
  );
  assertStringIncludes(prompt, "Rules (exclude):\n- Do not add emojis");
  assertStringIncludes(prompt, "History:\nThe user prefers British spelling.");
  assertEquals(prompt.includes("System:\n"), false);
  assertEquals(
    prompt.indexOf("Rules (include):") < prompt.indexOf("Rewrite Task:"),
    true,
  );
  assertEquals(
    prompt.indexOf("History:") < prompt.indexOf("Rewrite Task:"),
    true,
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

  const result = await rewriteConversationRecord(
    {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    makeSessionFactory(["Hello there, rewritten"], seenPayloads),
  );

  assertEquals(result.warnings, []);
  assertEquals(seenPayloads[0].messages.map((message) => message.role), [
    "system",
    "user",
    "user",
  ]);
  assertEquals(
    seenPayloads[0].messages[0].content.startsWith(
      "Use a dry editorial voice.",
    ),
    true,
  );
  assertStringIncludes(
    seenPayloads[0].messages[0].content,
    "Rewrite Output Rules:",
  );
  assertEquals(seenPayloads[0].messages[1].content, "Hi");
  assertEquals(
    seenPayloads[0].messages[seenPayloads[0].messages.length - 1].content
      .includes("System:\n"),
    false,
  );
});

Deno.test("rewriteConversationRecord puts rules and examples in system while history stays in final prompt", async () => {
  const seenPayloads: ChatTransportPayload[] = [];
  const stage: StageInput = {
    system: "Use a dry editorial voice.",
    instructions: "Rewrite the assistant turn.",
    history: "The user prefers British spelling.",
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

  const result = await rewriteConversationRecord(
    {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    makeSessionFactory(["Hello there, rewritten"], seenPayloads),
  );

  assertEquals(result.warnings, []);
  const systemMessage = seenPayloads[0].messages[0].content;
  const finalPrompt =
    seenPayloads[0].messages[seenPayloads[0].messages.length - 1].content;

  assertStringIncludes(systemMessage, "Use a dry editorial voice.");
  assertStringIncludes(
    systemMessage,
    "Rules (include):\n- Keep proper names unchanged",
  );
  assertStringIncludes(systemMessage, "Rules (exclude):\n- Do not add emojis");
  assertStringIncludes(systemMessage, "Examples:\nExample 1:");
  assertStringIncludes(systemMessage, "Rewrite Output Rules:");
  assertEquals(systemMessage.includes("History:"), false);

  assertStringIncludes(
    finalPrompt,
    "History:\nThe user prefers British spelling.",
  );
  assertStringIncludes(
    finalPrompt,
    "Rewrite Task:\nRewrite the assistant turn.",
  );
  assertStringIncludes(finalPrompt, "Current Target Turn:\n[gpt]: Hello there");
  assertEquals(finalPrompt.includes("Examples:"), false);
  assertEquals(finalPrompt.includes("Rewrite Output Rules:"), false);
});

Deno.test("buildConversationRewritePrompt places retry feedback before the final rewrite output rules block", () => {
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn",
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
    mode: "record_transform",
  };

  const prompt = buildConversationRewritePrompt(
    stage,
    [{ from: "human", value: "Hi" }],
    { from: "gpt", value: "Hello" },
    "Previous Attempt Failed:\n- Attempt: 1\n- Failure Kind: invalid_json",
  );

  const targetIndex = prompt.indexOf("Current Target Turn:");
  const taskIndex = prompt.indexOf("Rewrite Task:");
  const retryIndex = prompt.indexOf("Previous Attempt Failed:");
  const rulesIndex = prompt.indexOf("Rewrite Output Rules:");
  assertEquals(targetIndex >= 0, true);
  assertEquals(retryIndex >= 0, true);
  assertEquals(taskIndex > prompt.indexOf("Examples:"), true);
  assertEquals(retryIndex > taskIndex, true);
  assertEquals(rulesIndex > retryIndex, true);
  assertEquals(targetIndex > rulesIndex, true);
  assertStringIncludes(
    prompt.slice(rulesIndex, targetIndex),
    "Rewrite Output Rules:",
  );
  assertEquals(prompt.trimEnd().endsWith("[gpt]: Hello"), true);
});

Deno.test("buildConversationRewritePrompt includes stage examples", () => {
  const stage: StageInput = {
    instructions: "Rewrite the assistant turn",
    examples: [
      {
        input: 'She hesitated. "Fine."',
        output:
          'She hesitated.\n<think>I hate that this still matters.</think>\n"Fine."',
      },
    ],
    transform: {
      kind: "conversation_rewrite",
      conversationsPath: "conversations",
      roleField: "from",
      contentField: "value",
      targetRoles: ["gpt"],
    },
    mode: "record_transform",
  };

  const prompt = buildConversationRewritePrompt(
    stage,
    [{ from: "human", value: "Hi" }],
    { from: "gpt", value: "Hello" },
  );

  assertStringIncludes(prompt, "Examples:");
  assertStringIncludes(prompt, "Example 1:");
  assertStringIncludes(prompt, 'Input:\nShe hesitated. "Fine."');
  assertStringIncludes(
    prompt,
    'Output:\nShe hesitated.\n<think>I hate that this still matters.</think>\n"Fine."',
  );
  assertEquals(
    prompt.indexOf("Prior Conversation Turns:") < prompt.indexOf("Examples:"),
    true,
  );
  assertEquals(
    prompt.indexOf("Examples:") < prompt.indexOf("Rewrite Task:"),
    true,
  );
  assertEquals(
    prompt.indexOf("Rewrite Output Rules:") <
      prompt.indexOf("Current Target Turn:"),
    true,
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

  const result = await rewriteConversationRecord(
    {
      id: 1,
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
        { from: "human", value: "Tell me more" },
        { from: "gpt", value: "More details" },
      ],
    },
    stage,
    makeSessionFactory(
      [
        "<reasoning>First</reasoning>\nHello there",
        "<reasoning>Second</reasoning>\nMore details",
      ],
      seenPayloads,
    ),
  );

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
  assertStringIncludes(secondPrompt, "Current Target Turn:");
  assertStringIncludes(secondPrompt, "[gpt]: More details");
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

  const result = await rewriteConversationRecord(
    {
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
    makeSessionFactory(
      [
        "Assistant 1 rewritten",
        "Assistant 2 rewritten",
        "Assistant 3 rewritten",
      ],
      seenPayloads,
    ),
  );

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
local turn = Datagen.clone(ctx.turn)
local text = Datagen.get(turn, "value", "")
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

  const result = await rewriteConversationRecord(
    {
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
    makeSessionFactory(
      ["<reasoning>Short</reasoning>\nHello"],
      seenPayloads,
    ),
  );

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

Deno.test("rewriteConversationRecord turnPreprocess inherits workflow-level lua runtime defaults", async () => {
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
local turn = Datagen.clone(ctx.turn)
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

  const result = await rewriteConversationRecord(
    {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello" },
      ],
    },
    stage,
    makeSessionFactory(
      ["<reasoning>Short</reasoning>\nHello"],
      seenPayloads,
    ),
    undefined,
    undefined,
    {
      openStandardLibs: true,
    },
  );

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
local turn = Datagen.clone(ctx.turn)
local text = Datagen.get(turn, "value", "")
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

  const result = await rewriteConversationRecord(
    {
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
    makeSessionFactory(
      [
        "<reasoning>A</reasoning>\nHey",
        "<reasoning>B</reasoning>\nSome medium text",
      ],
      seenPayloads,
    ),
  );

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

  const result = await rewriteConversationRecord(
    {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    makeSessionFactory([], []),
  );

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
local turn = Datagen.clone(ctx.turn)
turn.from = "system"
return turn
`,
      },
    },
  };

  const result = await rewriteConversationRecord(
    {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    makeSessionFactory(["should-not-be-used"], seenPayloads),
  );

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
local turn = Datagen.clone(ctx.turn)
local text = Datagen.get(turn, "value", "")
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
        runtime: {
          openStandardLibs: true,
        },
      },
    },
  };

  const result = await rewriteConversationRecord(
    {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    makeSessionFactory([
      'Hello there <think>I should stay careful.</think> "Fine."',
    ], []),
  );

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

  const result = await rewriteConversationRecord(
    {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    makeSessionFactory(["   "], []),
  );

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

  const result = await rewriteConversationRecord(
    {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    makeSessionFactory(
      ["Hello there, rewritten"],
      seenPayloads,
      { think: true, reasoning_mode: "think" },
    ),
  );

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

  const result = await rewriteConversationRecord(
    {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    makeSessionFactory(
      ["Hello there, rewritten"],
      seenPayloads,
      { reasoning_mode: "openai" },
    ),
  );

  assertEquals(result.warnings.length, 0);
  assertEquals(seenPayloads[0].think, undefined);
  assertEquals(seenPayloads[0].extra_body, {
    reasoning: { enabled: true },
  });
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

  const result = await rewriteConversationRecord(
    {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    makeSessionFactory(["Hello there"], []),
  );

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

  const result = await rewriteConversationRecord(
    {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    makeSessionFactory([
      "Hello there",
      "<reasoning>ok</reasoning>\nHello there",
    ], seenPayloads),
  );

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
  assertStringIncludes(secondPrompt, "Previous Attempt Failed:");
  assertStringIncludes(secondPrompt, "- Reason:");
  assertStringIncludes(secondPrompt, "Next Attempt: 2 of 2");
  assertStringIncludes(secondPrompt, "Final Retry:");
  assertStringIncludes(
    secondPrompt,
    "Start with a <reasoning> block before the final answer.",
  );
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

  const result = await rewriteConversationRecord(
    {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    makeSessionFactory([
      "```text\n<reasoning>Plan</reasoning> Hello there\n```",
    ], []),
  );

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

  const result = await rewriteConversationRecord(
    {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    makeSessionFactory([
      "Hello there",
      "Still wrong",
    ], []),
  );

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

  const result = await rewriteConversationRecord(
    {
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
    makeSessionFactory([
      "A hash map stores values by key for fast lookup.",
      "A hash map stores values by key for fast lookup.",
      "Use one when you need quick lookups, inserts, or updates by key, such as storing users by ID.",
    ], seenPayloads),
  );

  assertEquals(result.warnings.length, 0);
  assertEquals(result.traces.length, 3);
  assertEquals(result.traces[1].failureKind, "validator_mismatch");
  assertEquals(result.traces[2].success, true);
  assertStringIncludes(
    seenPayloads[2].messages[seenPayloads[2].messages.length - 1].content,
    "previous_same_role_turn.value",
  );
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

  const result = await rewriteConversationRecord(
    {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    makeSessionFactory(["hello there"], []),
  );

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

  const success = await rewriteConversationRecord(
    {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    makeSessionFactory([
      "<reasoning>Plan</reasoning> Hello there",
    ], []),
  );
  assertEquals(success.warnings.length, 0);
  assertEquals(
    (success.record as any).conversations[1].value,
    "<reasoning>Plan</reasoning> Hello there",
  );

  const retry = await rewriteConversationRecord(
    {
      conversations: [
        { from: "human", value: "Hi" },
        { from: "gpt", value: "Hello there" },
      ],
    },
    stage,
    makeSessionFactory([
      "Hello there",
      "<reasoning>Plan</reasoning> Hello there",
    ], seenPayloads),
  );
  assertEquals(retry.warnings.length, 0);
  assertEquals(retry.traces[0].failureKind, "validator_mismatch");
  assertStringIncludes(
    retry.traces[0].validationIssues?.[0].message ?? "",
    "original_target_content",
  );
  assertStringIncludes(
    seenPayloads[1].messages[seenPayloads[1].messages.length - 1].content,
    "Value must differ from ref 'original_target_content'",
  );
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

  const result = await rewriteConversationRecord(
    {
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
    makeSessionFactory([
      "<reasoning>Same chain</reasoning> A hash map stores values by key for fast lookup.",
      "<reasoning>Same chain</reasoning> A hash map stores values by key for fast lookup.",
      "<reasoning>Same chain</reasoning> Use one when you need quick lookups, inserts, or updates by key, such as storing users by ID.",
    ], seenPayloads),
  );

  assertEquals(result.warnings.length, 0);
  assertEquals(result.traces.length, 3);
  assertEquals(result.traces[1].failureKind, "validator_mismatch");
  assertStringIncludes(
    result.traces[1].validationIssues?.[0].message ?? "",
    "previous_same_role_turn.value",
  );
  assertStringIncludes(
    seenPayloads[2].messages[seenPayloads[2].messages.length - 1].content,
    "previous_same_role_turn.value",
  );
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

  const result = await rewriteConversationRecord(
    {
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
    makeSessionFactory([
      "<think>Weigh both ethical sides carefully.</think> It is a complex ethical question with arguments about fairness and merit.",
      "<think>Stay balanced.</think> It is a complex ethical question with arguments about fairness and merit.",
      "<think>Keep it playful.</think> Pineapple on pizza is the chaos goblin of toppings, and whether it belongs depends on whether you like sweet crashing the cheese party.",
    ], seenPayloads),
  );

  assertEquals(result.warnings.length, 0);
  assertEquals(result.traces.length, 3);
  assertEquals(result.traces[1].failureKind, "validator_mismatch");
  assertStringIncludes(
    result.traces[1].validationIssues?.[0].message ?? "",
    "original_target_content",
  );
  assertStringIncludes(
    seenPayloads[2].messages[seenPayloads[2].messages.length - 1].content,
    "original_target_content",
  );
  assertEquals(
    (result.record as any).conversations[3].value,
    "<think>Keep it playful.</think> Pineapple on pizza is the chaos goblin of toppings, and whether it belongs depends on whether you like sweet crashing the cheese party.",
  );
});
