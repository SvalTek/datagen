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
import { toCompletionSettings } from "../lbindings/internal/llm.ts";
import { validateSerializable } from "../lbindings/internal/values.ts";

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

Deno.test("Lua list/check/text/prompt helpers handle empty {}, Lua truthiness, nil args, prototype keys, and UTF-8 regex index", async () => {
  const result = await executeLuaStage(input(`
    Check.assert(0, "zero is truthy in Lua")
    Check.assert("", "empty string is truthy in Lua")
    local emptyArr = Check.requireType({}, "array")
    local mappedEmpty = List.map({}, function(x) return x end)
    local flatEmpty = List.flatMap({1, 2}, function() return {} end)
    local filteredTruthy = List.filter({0, "", false, 1}, function(v) return v end)
    local grouped = List.groupBy({ { k = "toString", v = 1 } }, "k")
    local counted = List.countBy({ { k = "toString" } }, "k")
    local uniq = List.unique({ { a = 1, b = 2 }, { b = 2, a = 1 } })
    local splitNil = Text.split("a b", nil)
    local joinNil = Text.join({"a", "b"}, nil)
    local truncNil = Text.truncate("hello world", 5, nil)
    local fenceNil = Prompt.codeFence("hi", nil)
    local utf8Match = Regex.match("😀abc", "abc")
    return {
      emptyArr = emptyArr,
      mappedEmpty = mappedEmpty,
      flatEmpty = flatEmpty,
      filteredTruthy = filteredTruthy,
      grouped = grouped,
      counted = counted,
      uniqCount = #uniq,
      splitNil = splitNil,
      joinNil = joinNil,
      truncNil = truncNil,
      fenceNil = fenceNil,
      utf8Index = utf8Match.index,
      hasProtoProp = Object.has({}, "toString"),
      sandboxHardened = {
        debugNil = debug == nil,
        ioNil = io == nil,
        osExecuteNil = os.execute == nil,
      },
    }
  `));
  assert(result.ok, result.ok ? "" : result.message);
  assertEquals(result.output, {
    emptyArr: [],
    mappedEmpty: [],
    flatEmpty: [],
    filteredTruthy: [0, "", 1],
    grouped: { toString: [{ k: "toString", v: 1 }] },
    counted: { toString: 1 },
    uniqCount: 1,
    splitNil: ["a", "b"],
    joinNil: "ab",
    truncNil: "he...",
    fenceNil: "```\nhi\n```",
    utf8Index: 5,
    hasProtoProp: false,
    sandboxHardened: {
      debugNil: true,
      ioNil: true,
      osExecuteNil: true,
    },
  });
});

Deno.test("Lua host context is isolated from in-place Lua mutations", async () => {
  const outputsByStage = { prev: { score: 10 } };
  const result = await executeLuaStage(input(
    `
    local o = Stage.outputs()
    o.prev.score = 999
    o.injected = true
    return o.prev.score
  `,
    {
      context: {
        stageIdentifier: "test",
        stageIndex: 0,
        outputsByStage,
        stageInput: outputsByStage.prev,
      },
    },
  ));
  assert(result.ok);
  assertEquals(result.output, 999);
  assertEquals(outputsByStage, { prev: { score: 10 } });
});

Deno.test("toCompletionSettings omits undefined keys and LLM.withRetry stops on 401 and keeps exampleOffset stable", async () => {
  assertEquals(toCompletionSettings({}), undefined);
  assertEquals(toCompletionSettings({ temperature: 0.2 }), {
    temperature: 0.2,
  });

  const offsets: Array<number | undefined> = [];
  let attempts = 0;
  const retrySameOffset = await executeLuaStage(input(
    `return LLM.withRetry("hi", {}, { maxAttempts = 2 }):await()`,
    {
      llmRequest: (_prompt, _opts, meta) => {
        offsets.push(meta?.exampleOffset);
        attempts++;
        if (attempts === 1) {
          return Promise.reject(new Error("transient glitch"));
        }
        return Promise.resolve({ output: "ok", commit() {} });
      },
    },
  ));
  assert(retrySameOffset.ok);
  assertEquals(offsets, [0, 0]);

  let authCalls = 0;
  const authFail = await executeLuaStage(input(
    `return LLM.withRetry("hi", {}, { maxAttempts = 3 }):await()`,
    {
      llmRequest: () => {
        authCalls++;
        return Promise.reject(
          Object.assign(new Error("Incorrect API key"), { statusCode: 401 }),
        );
      },
    },
  ));
  assert(!authFail.ok);
  assertEquals(authCalls, 1);
});

Deno.test({
  name:
    "LuaStageRuntime resolves ..-prefixed local scripts and blocks parent traversal",
  permissions: { read: true, write: true },
  async fn() {
    const dir = await Deno.makeTempDir({ prefix: "datagen-lua-dir-" });
    const outsideFile = await Deno.makeTempFile({ suffix: ".lua" });
    try {
      const workflowFile = `${dir}/pipe.yaml`;
      const helperFile = `${dir}/..helper.lua`;
      await Deno.writeTextFile(workflowFile, "stages: []");
      await Deno.writeTextFile(helperFile, "return { ok = true }");
      await Deno.writeTextFile(outsideFile, "return { escaped = true }");

      const okRes = await executeLuaStage({
        ...input(""),
        workflowPath: workflowFile,
        stage: {
          mode: "lua",
          instructions: "File test",
          lua: { source: "file", filePath: "..helper.lua" },
        },
      });
      assert(okRes.ok);
      assertEquals(okRes.output, { ok: true });

      const blockedRes = await executeLuaStage({
        ...input(""),
        workflowPath: workflowFile,
        stage: {
          mode: "lua",
          instructions: "Traversal test",
          lua: { source: "file", filePath: outsideFile },
        },
      });
      assert(!blockedRes.ok);
      assertEquals(blockedRes.errorKind, "lua_script_load_failed");
    } finally {
      await Deno.remove(dir, { recursive: true }).catch(() => {});
      await Deno.remove(outsideFile).catch(() => {});
    }
  },
});

Deno.test("Lua serializability allows shared DAG references while rejecting true cycles", async () => {
  const sharedObj = { role: "assistant", text: "ok" };
  const sharedArr = [1, 2];
  assertEquals(
    validateSerializable({
      first: sharedObj,
      second: sharedObj,
      rows: [sharedArr, sharedArr],
    }),
    null,
  );

  const cyclicObj: Record<string, unknown> = { name: "root" };
  cyclicObj.self = cyclicObj;
  assertStringIncludes(
    validateSerializable(cyclicObj) ?? "",
    "contains a circular reference",
  );

  const a: Record<string, unknown> = {};
  const b: Record<string, unknown> = { a };
  a.b = b;
  assertStringIncludes(
    validateSerializable(a) ?? "",
    "contains a circular reference",
  );

  const sharedBad = { value: Number.NaN };
  assertStringIncludes(
    validateSerializable({ first: sharedBad, second: sharedBad }) ?? "",
    "not a finite number",
  );

  const dagResult = await executeLuaStage(input(`
    local shared = { label = "reused", items = { 1, 2 } }
    return {
      first = shared,
      second = shared,
      list = { shared.items, shared.items }
    }
  `));
  assert(dagResult.ok);
  assertEquals(dagResult.output, {
    first: { label: "reused", items: [1, 2] },
    second: { label: "reused", items: [1, 2] },
    list: [[1, 2], [1, 2]],
  });

  const cyclicLuaResult = await executeLuaStage(input(`
    local a = {}
    local b = { a = a }
    a.b = b
    return a
  `));
  assert(!cyclicLuaResult.ok);
  assertEquals(cyclicLuaResult.errorKind, "lua_invalid_output");
});
