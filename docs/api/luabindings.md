# Lua Bindings — Script Capabilities

**Files:** `lbindings/*.ts`

WebLuaBridge `LuaBinder` modules expose focused namespaces to Lua stages and
turn hooks. Factories receive only execution context, diagnostic buffers, and
the model-request callback required by their bindings. Each execution installs
fresh instances; scripts cannot replace namespace helpers.

## Public Namespaces

| Namespace     | Purpose                                                               |
| ------------- | --------------------------------------------------------------------- |
| `Stage`       | Current input, initial context, prior outputs, and execution metadata |
| `Diagnostics` | Warnings, information, metrics, notes, and debug entries              |
| `Check`       | Assertions, required values, paths, and types                         |
| `Object`      | Path lookup, immutable updates, cloning, picking, and merging         |
| `List`        | Synchronous collection callbacks, grouping, indexing, and counting    |
| `Json`        | JSON/JSONL encoding and decoding                                      |
| `Text`        | String normalization, casing, splitting, and truncation               |
| `Regex`       | JavaScript regex matching, replacement, and splitting                 |
| `Prompt`      | Async placeholder rendering and prompt/Markdown formatting            |
| `LLM`         | Async generation, JSON acceptance, sequential batches, and retries    |

Call helpers with dot syntax. Resolve async results explicitly:

```lua
local prompt = Prompt.render("Summarize {topic}", { topic = Stage.input() }):await()
local summary = LLM.generate(prompt):await()
Diagnostics.metric("characters", #summary)
return { summary = summary }
```

Template values may be promises or callbacks. A Lua callback invoked by
JavaScript that needs to await must use WebLuaBridge's coroutine trampoline:

```lua
local text = Prompt.render("{summary}", {
  summary = async(function()
    return LLM.generate("Summarize this topic"):await()
  end)
}):await()
return { text = text }
```

`List` callbacks remain synchronous. Generated history and model-run metadata
belong to the caller's execution boundary. Bindings accept and commit model
results without taking ownership of that orchestration.

See [Lua Stage Reference](../lua-stage-reference.md) for individual helper
signatures and [Lua Stage Patterns](../lua-stage-patterns.md) for workflows.
