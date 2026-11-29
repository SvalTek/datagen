import {
  assert,
  assertEquals,
  assertInstanceOf,
  assertStringIncludes,
} from "@std/assert";
import { bindingDocs, BridgeError } from "LuaBridge";
import { executeLuaStage } from "../lib/LuaStageRuntime.ts";
import type { ExecuteLuaStageInput } from "../lbindings/types.ts";
import { PromptBindings } from "../lbindings/prompt.ts";
import { LlmBindings } from "../lbindings/llm.ts";

function input(
  code: string,
  extra: Partial<ExecuteLuaStageInput> = {},
): ExecuteLuaStageInput {
  return {
    stage: {
      mode: "lua",
      instructions: "Test Lua bindings",
      lua: { source: "inline", code },
    },
    stageIdentifier: "test",
    stageIndex: 0,
    workflowPath: ".",
    context: {
      stageIdentifier: "test",
      stageIndex: 0,
      stageInput: { value: 7 },
      outputsByStage: {},
    },
    ...extra,
  };
}

Deno.test("Lua bindings expose distinct namespaces and explicit async methods", async () => {
  const result = await executeLuaStage(input(`
return {
  namespaces = { type(Stage), type(Diagnostics), type(Check), type(Object), type(List), type(Json), type(Text), type(Regex), type(Prompt), type(LLM) },
  oldGlobal = Datagen == nil,
  templateType = type(Prompt.render("hello")),
  template = "prefix " .. Prompt.render("{name}-$1", { name = "Ada" }, "x"):await(),
  input = Stage.input().value
}`));
  assert(result.ok);
  assertEquals(result.output, {
    namespaces: Array(10).fill("table"),
    oldGlobal: true,
    templateType: "userdata",
    template: "prefix Ada-x",
    input: 7,
  });
  assertEquals(
    bindingDocs(PromptBindings).methods.find((method) =>
      method.name === "render"
    )?.isAsync,
    true,
  );
  assertEquals(
    bindingDocs(LlmBindings).methods.every((method) => method.isAsync),
    true,
  );
});

Deno.test("Lua template arguments resolve promises and Lua callbacks", async () => {
  let commits = 0;
  const result = await executeLuaStage(input(
    `
local promised = LLM.generate("promise")
local text = Prompt.render("{name} {number} {nested}", {
  name = promised,
  number = function(args, n) return n + 1 end,
  nested = async(function() return LLM.generate("callback"):await() end)
}, 41):await()
return { text = text }
`,
    {
      llmRequest: (prompt) =>
        Promise.resolve({
          output: prompt,
          commit() {
            commits++;
          },
        }),
    },
  ));
  assert(result.ok);
  assertEquals(result.output, { text: "promise 42 callback" });
  assertEquals(commits, 2);
});

Deno.test("Lua LLM retries commit accepted JSON only and generateMany stays sequential", async () => {
  const prompts: string[] = [];
  const committed: string[] = [];
  let attempts = 0;
  let active = 0;
  const result = await executeLuaStage(input(
    `
local object = LLM.generateObjectWithRetry("object", {}, { maxAttempts = 2 }):await()
local many = LLM.generateMany({ "first", "second" }):await()
return { object = object, many = many }
`,
    {
      llmRequest: async (prompt) => {
        assertEquals(active, 0);
        active++;
        prompts.push(prompt);
        await Promise.resolve();
        active--;
        const output = prompt === "object"
          ? (++attempts === 1 ? "[]" : '{"ok":true}')
          : prompt;
        return {
          output,
          commit() {
            committed.push(output);
          },
        };
      },
    },
  ));
  assert(result.ok);
  assertEquals(result.output, {
    object: { ok: true },
    many: ["first", "second"],
  });
  assertEquals(prompts, ["object", "object", "first", "second"]);
  assertEquals(committed, ['{"ok":true}', "first", "second"]);
});

Deno.test("Lua execution instances isolate diagnostics and script globals", async () => {
  const [first, second] = await Promise.all([
    executeLuaStage(
      input(
        'privateValue = 1; Diagnostics.warning("first", "only first"); return Stage.input()',
        {
          context: {
            stageIdentifier: "first",
            stageIndex: 0,
            outputsByStage: {},
            stageInput: "first",
          },
        },
      ),
    ),
    executeLuaStage(
      input(
        'Diagnostics.metric("second", 2); return { privateMissing = privateValue == nil, value = Stage.input() }',
        {
          context: {
            stageIdentifier: "second",
            stageIndex: 1,
            outputsByStage: {},
            stageInput: "second",
          },
        },
      ),
    ),
  ]);
  assert(first.ok && second.ok);
  assertEquals(first.output, "first");
  assertEquals(second.output, { privateMissing: true, value: "second" });
  assertEquals(first.warnings, [{ kind: "first", message: "only first" }]);
  assertEquals(second.warnings, []);
  assertEquals(first.metrics, []);
  assertEquals(second.metrics, [{ name: "second", value: 2 }]);
});

Deno.test("Lua execution failures retain diagnostics and structured bridge errors", async () => {
  const result = await executeLuaStage(
    input('Diagnostics.info("started", "before error"); Check.fail("stop")'),
  );
  assert(!result.ok);
  assertEquals(result.errorKind, "lua_execution_failed");
  assertInstanceOf(result.cause, BridgeError);
  assertStringIncludes(result.message, "stop");
  assertEquals(result.infos, [{ kind: "started", message: "before error" }]);
  const next = await executeLuaStage(input("return { ready = true }"));
  assert(next.ok);
  assertEquals(next.infos, []);
});

Deno.test("Lua binder namespaces reject helper replacement", async () => {
  const result = await executeLuaStage(
    input("Text.upper = function() return 'changed' end; return {}"),
  );
  assert(!result.ok);
  assertStringIncludes(result.message, "Cannot modify read-only table");
});
