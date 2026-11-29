# Lua Stage Patterns

This guide shows practical `mode: lua` usage patterns.

## Binding Quick Reference

Available runtime bindings used in these examples:

- `local ctx = ...`
  - stage execution context object from Datagen
- `Diagnostics.warning(kind, message)`
  - emit non-fatal warnings into run report/console warnings mode
- `Diagnostics.metric / note / debug`
  - attach trace telemetry to the current Lua stage
- `Object.get / getOrThrow / has / set / setOrCreate / delete / merge`
  - path and object manipulation helpers
- `List.map / filter / reduce / groupBy / indexBy / countBy`
  - collection helpers for array-like tables
- `Json.encode / pretty / encodeLines / decode / decodeLines`
  - JSON and JSONL conversion helpers
- `Text.trim / lower / upper / slug / normalizeWhitespace / truncate`
  - string utility helpers
- `Prompt.render / bullets / numbered / codeFence / join`
  - deterministic formatting and prompt-building helpers
- `LLM.generate / generateObject / generateJson / generateMany`
  - model helpers for text and JSON
- `LLM.withRetry / generateObjectWithRetry`
  - helper-local retry wrappers

LLM methods and `Prompt.render` return promises; use `:await()` to obtain their
results. A callback invoked from JavaScript that needs to await must be wrapped
with `async(function(...) ... end)`. Collection callbacks remain synchronous.

## Pattern 1: Compute Branch Flags

Use Lua to derive deterministic flags for `when` conditions.

```yaml
stages:
  - id: seed
    instructions: Return one object with records.

  - id: compute_flags
    mode: lua
    dependsOn: [seed]
    instructions: Compute branch gates
    lua:
      source: inline
      code: |
        local ctx = ...
        local seed = ctx.stageInput or {}
        local count = 0
        if seed.records and #seed.records then
          count = #seed.records
        end
        return {
          recordCount = count,
          runAudit = count >= 100
        }

  - id: audit
    dependsOn: [compute_flags]
    when:
      path: outputsByStage.compute_flags.runAudit
      equals: true
    instructions: Run expensive audit branch.
```

## Pattern 2: Normalize Upstream Data

Use Lua to perform deterministic shape cleanup before LLM stages.

```yaml
stages:
  - id: seed
    instructions: Return one object with records.

  - id: normalize
    mode: lua
    dependsOn: [seed]
    instructions: Normalize records
    lua:
      source: file
      filePath: ./lua/normalize.lua
    constrain:
      type: object
      shape:
        records:
          type: array
          items:
            type: object
            shape:
              id:
                type: string
              text:
                type: string
```

## Pattern 3: Emit Soft Warnings

Use `Diagnostics.warning` for non-fatal quality signals.

```lua
local ctx = ...
if not ctx.stageInput or not ctx.stageInput.records then
  Diagnostics.warning("lua.missing_records", "records array missing; returning empty output")
  return { records = {} }
end
return ctx.stageInput
```

## Pattern 4: Lua + Validate for Policy Rules

Use Lua for deterministic transforms, then `validate` for policy checks.

```yaml
validate:
  rules:
    - path: records
      kind: array_min_length
      value: 1
    - path: flags.route
      kind: not_equals
      value: "unknown"
```

## Pattern 5: Hybrid Lua + LLM Calls

Use this when Lua should orchestrate deterministic logic around a targeted model
call.

```lua
local summary = LLM.generate(
  "Summarize in 1 sentence: " .. Json.encode(ctx.stageInput),
  { max_tokens = 80, temperature = 0.2 }
):await()

local route = LLM.generateObject(
  "Return JSON object only: {\"route\":\"review|approve\"}",
  { max_tokens = 40, temperature = 0 }
):await()

return {
  summary = Text.trim(summary),
  route = route.route
}
```

## Pattern 6: Replace Manual Loops with Collection Helpers

Use collection helpers to keep Lua stages concise and deterministic.

```lua
local tickets = Check.requirePath(Stage.input(), "tickets")
local grouped = List.groupBy(tickets, "product")
local ids = List.pluck(tickets, "id")
local highPriority = List.filter(tickets, function(item)
  return Object.get(item, "priority") == "high"
end)

Diagnostics.metric("ticket_count", #tickets)
Diagnostics.note("lua.products", List.countBy(tickets, "product"))

return {
  ids = ids,
  grouped = grouped,
  highPriorityCount = #highPriority
}
```

## Pattern 7: Build Cleaner Prompts

Use `prompt`, `bullets`, `numbered`, and `codeFence` instead of string
concatenation.

```lua
local payload = {
  title = "Reset password fails",
  body = "Customer reports token is always expired."
}

local prompt = Prompt.join({
  "Summarize this support ticket in one sentence.",
  Prompt.bullets({
    "Focus on customer-visible impact",
    "Do not invent root cause"
  }),
  Prompt.codeFence(Json.pretty(payload), "json")
})

local summary = LLM.withRetry(prompt, { max_tokens = 80 }, { maxAttempts = 2 }):await()
return { summary = Text.normalizeWhitespace(summary) }
```

## Anti-Patterns

1. Using Lua for model-style generation tasks.
2. Returning non-serializable values.
3. Building hidden side effects or stateful lifecycle logic.
4. Encoding fragile business logic without `constrain`/`validate`.

## Migration Advice

When moving from prompt-only transforms:

1. Keep semantic generation in model stages.
2. Move deterministic transformations into Lua stages.
3. Add `constrain` immediately after Lua to lock shape.
4. Add `validate` for policy checks and explainability.
