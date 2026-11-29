# LuaStageRuntime — Lua Execution

**File:** `lib/LuaStageRuntime.ts`

Runs an inline or workflow-local Lua script in a fresh WebLuaBridge instance.
The same execution boundary serves Lua stages and conversation-rewrite turn
preprocessing/postprocessing. Binding implementations live in `lbindings/`.

## Core Types

| Type                       | Purpose                                                                                 |
| -------------------------- | --------------------------------------------------------------------------------------- |
| `ExecuteLuaStageInput`     | Stage, workflow path, context, runtime overrides, and optional model-request capability |
| `LuaStageExecutionContext` | Stage inputs and prior outputs, plus caller-specific context fields                     |
| `LuaLlmRequestResult`      | Model output with a callback that commits accepted generated history                    |
| `ExecuteLuaStageResult`    | Success/output or failure/cause, with diagnostics and script metadata                   |

These types are defined in `lbindings/types.ts` and re-exported by this module.

## `executeLuaStage(input)`

Returns `Promise<ExecuteLuaStageResult>`. Inline scripts use `stage.lua.code`;
file scripts resolve relative to the workflow file and must remain within its
directory after resolving symlinks. The script receives context as a vararg:

```lua
local ctx = ...
return { value = Object.get(ctx.stageInput, "value", 0) }
```

Each invocation creates its own bridge and diagnostic buffers with
`structuredClone(input.context)` isolating host state. Standard libraries are
enabled, while dangerous globals (`debug`, `io`, `dofile`, `loadfile`,
`package.loadlib`, `os.execute`, `os.exit`) are removed during sandbox
initialization. Runtime precedence is stage overrides, workflow defaults, then
built-in defaults. The bridge closes safely in `finally`, including
initialization and execution failures.

The result must be JSON-serializable. Missing returns, functions, non-finite
numbers, and circular references fail output validation. Script loading failures
use `lua_script_load_failed`; invalid outputs use `lua_invalid_output`; bridge
initialization or execution failures use `lua_execution_failed`. Structured
WebLuaBridge errors remain available as `cause`.

## Binding Boundary

Decorated modules install `Stage`, `Diagnostics`, `Check`, `Object`, `List`,
`Json`, `Text`, `Regex`, `Prompt`, and `LLM`. Namespace helpers are read-only.
There is no flat `Datagen` table.

`LLM.*` and `Prompt.render` return promises resolved in Lua with `:await()`. The
caller supplies model execution through `llmRequest`; bindings do not access the
workflow runtime or create their own model executor. JSON helpers commit
generated history only after parsing and accepting the returned value.

See [Lua Stage Reference](../lua-stage-reference.md) for script-facing contracts
and [Lua Bindings](./luabindings.md) for module responsibilities.
