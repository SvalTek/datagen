# Lua Stage Reference

This document defines Datagen `mode: lua` stage behavior.

Use this with:

- [Workflow Reference](./workflow-reference.md)
- [Lua Stage Patterns](./lua-stage-patterns.md)

## Stage Shape

```yaml
stages:
  - id: compute_flags
    mode: lua
    instructions: Run lua logic
    input:
      source: previous_stage
    lua:
      source: inline
      code: |
        local ctx = ...
        return { ok = true, stage = ctx.stageIdentifier }
      runtime:
        functionTimeoutMs: 1000
        injectObjects: true
        enableProxy: true
        traceAllocations: false
```

## `lua` Block

### `lua.source`

Supported values:

- `inline`
- `file`

### `lua.code`

Required when `lua.source: inline`.

### `lua.filePath`

Required when `lua.source: file`. Path resolves relative to the workflow file
location unless already absolute.

### `lua.runtime`

Optional runtime overrides:

- `functionTimeoutMs` non-negative integer
- `injectObjects` boolean
- `enableProxy` boolean
- `traceAllocations` boolean

## Defaults

When runtime values are omitted, Datagen uses:

- `functionTimeoutMs: 1000`
- `injectObjects: true`
- `enableProxy: true`
- `traceAllocations: false`

## Workflow-Level Lua Runtime Defaults

You can define workflow-wide Lua runtime defaults once at the top level:

```yaml
luaRuntime:
  functionTimeoutMs: 2000
  injectObjects: true
  enableProxy: true
  traceAllocations: false
```

Resolution order for each Lua stage runtime field:

1. built-in defaults
2. workflow `luaRuntime` defaults
3. stage `lua.runtime` overrides

## Execution Context (`ctx`)

Lua receives one vararg argument:

```lua
local ctx = ...
```

`ctx` fields:

- `initialContext`
- `outputsByStage`
- `llmRunsByStage`
- `stageInput`
- `stageIdentifier`
- `stageIndex`

Additional fields may be present for specialized runtime contexts such as
`conversation_rewrite` turn hooks:

- `record`
- `turn`
- `turnIndex`
- `priorTurns`
- `transform`

Context field details:

- `initialContext`
  - value from CLI `--context` / `--context-file`
  - may be `nil`
- `outputsByStage`
  - object keyed by stage key (`id` or fallback key)
  - contains already executed stage outputs only
- `llmRunsByStage`
  - ordered Vibes-backed model call metadata keyed by stage
  - each entry exposes `runs`, aggregate `totals`, and optional `last`
- `stageInput`
  - resolved by `input.source` / stage defaults
  - may be `nil`
- `stageIdentifier`
  - current stage key string
- `stageIndex`
  - zero-based stage index in execution order
- `record`
  - current record when Lua is running as a record-scoped helper
- `turn`
  - current conversation turn object when Lua is running as a
    `conversation_rewrite` turn hook
- `turnIndex`
  - zero-based target turn index within the current conversation
- `priorTurns`
  - array of turns before the current target turn
- `transform`
  - resolved `conversation_rewrite` transform config for the current stage

## Available Lua Bindings

Datagen injects:

- `Stage`, `Diagnostics`, `Check`, `Object`, `List`, `Json`, `Text`, `Regex`,
  `Prompt`, and `LLM` namespace tables

Namespace tables reject replacement of their helpers. Calls use dot syntax
(`Text.upper(value)`), not colon syntax. `LLM.*` and `Prompt.render` return
promises: resolve them with `:await()` before using the value.

Current guaranteed bindings:

- `Diagnostics.warning(kind, message)`
  - `kind`: non-empty string
  - `message`: any value, converted to string
  - effect: emits a non-fatal stage warning into run report + warning console
    mode
  - return value: none
- `Diagnostics.info(kind, message)`
  - `kind`: non-empty string
  - `message`: any value, converted to string
  - effect: emits a non-warning informational event into the Lua stage
    trace/report and summary-oriented console modes
  - return value: none
- `Diagnostics.metric(name, value)`
  - records a numeric metric on the current Lua stage trace
  - `value` must be a finite number
- `Diagnostics.note(kind, value)`
  - records a JSON-serializable note payload on the current Lua stage trace
- `Diagnostics.debug(label, value)`
  - records a JSON-serializable debug payload on the current Lua stage trace
- `Stage.input()`, `Stage.initialContext()`, `Stage.output(stageId)`,
  `Stage.outputs()`, `Stage.info()`
  - convenience accessors over the current runtime context
- `Check.assert(condition, message)`, `Check.fail(message)`,
  `Check.require(value, message?)`, `Check.requirePath(root, path, message?)`,
  `Check.requireType(value, expectedType, message?)`
  - assertion helpers for failing fast with explicit Lua-stage errors
- `Object.get(root, path, defaultValue?)`
  - safe dot-path lookup (`a.b.c`)
  - returns `defaultValue` when path is missing
- `Object.getOrThrow(root, path, message?)`
  - path lookup that throws when the path is missing
- `Object.has(root, path)`
  - returns `true` when path exists, otherwise `false`
- `Object.set(root, path, value)`
  - immutable update (returns cloned object with updated path)
  - path must already exist
- `Object.setOrCreate(root, path, value)`
  - immutable update that creates missing object-path segments
- `Object.delete(root, path)`
  - immutable delete helper for object paths
- `Object.merge(a, b)`, `Object.pick(root, paths)`, `Object.omit(root, paths)`
  - object shaping helpers
- `Object.clone(value)`
  - deep clone utility
- `List.map`, `List.filter`, `List.reduce`, `List.find`, `List.flatMap`,
  `List.groupBy`, `List.indexBy`, `List.pluck`, `List.unique`, `List.compact`,
  `List.countBy`
  - collection helpers for array-like Lua tables
  - `groupBy` returns `{ [key]: array }`
  - `indexBy` returns `{ [key]: item }` and duplicate keys are last-write-wins
- `Json.encode(value)`
  - JSON stringify utility
- `Json.pretty(value)`
  - pretty-printed JSON stringify utility
- `Json.encodeLines(list)`, `Json.decodeLines(text)`
  - JSONL encode/decode helpers
- `Json.decode(text, defaultValue?)`
  - JSON parse utility with fallback when parse fails
- `Text.trim(value)`, `Text.lower(value)`, `Text.upper(value)`,
  `Text.slug(value)`, `Text.isBlank(value)`, `Text.normalizeWhitespace(value)`,
  `Text.split(value, sep)`, `Text.join(list, sep)`,
  `Text.startsWith(value, prefix)`, `Text.endsWith(value, suffix)`,
  `Text.contains(value, needle)`, `Text.truncate(value, maxLen, suffix?)`
  - common string normalization helpers
- `Regex.test(value, pattern, flags?)`
  - returns true when JavaScript `RegExp(pattern, flags)` matches
- `Regex.match(value, pattern, flags?)`
  - returns the first match or `nil`
  - match shape: `{ value, index, captures, groups }`
  - `index` is the 1-based UTF-8 byte index for Lua string compatibility
- `Regex.matches(value, pattern, flags?)`
  - returns all matches; the global flag is applied automatically
- `Regex.replace(value, pattern, replacement, flags?)`
  - replaces all matches; the global flag is applied automatically
- `Regex.split(value, pattern, flags?)`
  - splits text using a JavaScript regex
  - `flags` uses JavaScript regex flags such as `i`, `m`, `s`, and `u`
- `Prompt.render(template, args?, ...positional):await()`
  - templating helper with placeholders:
    - named placeholders: `{name}`
    - spread positional placeholder: `${...}`
    - indexed positional placeholders: `$1`, `$2`, ...
  - unknown named placeholders remain unchanged
  - argument values may be promises or functions; functions receive the other
    named arguments and positional values
- `Prompt.bullets(list)`, `Prompt.numbered(list)`,
  `Prompt.codeFence(text, lang?)`, `Prompt.join(parts)`
  - prompt and formatting helpers
  - `Prompt.join(parts)` joins non-empty parts with blank lines
- `LLM.generate(prompt, options?):await()`
  - calls the current workflow stage's Vibes text-generation Agent and returns
    raw text
  - generated history is retained across accepted calls when the Lua stage sets
    `includeHistory: true`; otherwise include prior outputs in the next prompt
  - returns a Promise; `:await()` resolves its text value
  - `options` supports:
    - `max_tokens` number
    - `temperature` number
    - `num_ctx` integer
    - `top_p` number
    - `top_k` integer
    - `min_p` number
    - `think` boolean
    - `reasoning_mode` one of `off | think | openai`
    - `reasoning_effort` string
- `LLM.generateObject(prompt, options?):await()`
  - same model call path as `LLM.generate`
  - returns a Promise; `:await()` resolves its object value
  - parses model output as JSON
  - requires parsed JSON to be an object (not array/primitive)
  - throws when output is not valid JSON object
- `LLM.generateJson(prompt, options?):await()`
  - parses any valid JSON value and may return object, array, primitive, or
    `null`
- `LLM.generateMany(prompts, options?):await()`
  - sequentially executes an array of prompt strings and returns an array of
    text outputs in matching order
- `LLM.withRetry(prompt, options?, retry?):await()`
  - retries helper-local model call failures using `{ maxAttempts, backoffMs }`
- `LLM.generateObjectWithRetry(prompt, options?, retry?):await()`
  - retries `generateObject` failures while preserving the object-only JSON
    contract

Example:

```lua
Diagnostics.warning("lua.low_confidence", "Fallback branch used")
Diagnostics.info("lua.fixed_inline_think", "Fixed inline think block")
Diagnostics.metric("selected_count", 3)
local greeting = Prompt.render("Hello, {name}!", { name = "Ada" }):await()
local updated = Object.set({ item = { score = 1 } }, "item.score", 2)
local prompt = Prompt.join({
  "Write one line summary.",
  Prompt.codeFence(Json.pretty(updated), "json")
})
local text = LLM.withRetry(prompt, { max_tokens = 64 }, { maxAttempts = 2 }):await()
local obj = LLM.generateObjectWithRetry(
  "Return {\"route\":\"ok\"} JSON only",
  { max_tokens = 64 },
  { maxAttempts = 2 }
):await()
```

## Runtime Globals: What Exists and What Does Not

Guaranteed by Datagen:

- `Stage`, `Diagnostics`, `Check`, `Object`, `List`, `Json`, `Text`, `Regex`,
  `Prompt`, and `LLM` namespace tables
- script vararg context via `local ctx = ...`

Lua standard libraries are always enabled, including `table`, `string`, `math`,
and `_G`, while unsafe host globals (`debug`, `io`, `dofile`, `loadfile`,
`package.loadlib`, `os.execute`, `os.exit`) are removed during sandbox
initialization.

## Input Source Behavior

Lua stages follow `input.source` rules:

- `pipeline_input` -> `ctx.stageInput` is pipeline input records
- `previous_stage` -> `ctx.stageInput` is output of last dependency key

Default selection:

- if stage has dependencies: `previous_stage`
- else if pipeline input exists: `pipeline_input`
- else `undefined`

If `previous_stage` is selected but no dependency exists, stage fails.

## Output Contract

Lua script must return exactly one value.

That value:

- must be JSON-serializable
- becomes `outputsByStage[<stage-key>]`
- is then checked by stage `constrain` and `validate` if configured

## Trace Telemetry from Lua

Datagen stage traces can include:

```lua
Diagnostics.warning(kind, message)
Diagnostics.info(kind, message)
Diagnostics.metric(name, value)
Diagnostics.note(kind, value)
Diagnostics.debug(label, value)
```

- warnings are forwarded to warning reporting and run report output
- metrics, notes, and debug entries are attached to the Lua stage trace/report
- `Diagnostics.metric` rejects non-finite numeric values
- `Diagnostics.note` and `Diagnostics.debug` require JSON-serializable payloads

## Error Kinds

Lua stages may fail with:

- `lua_script_load_failed` file read/resolve failure
- `lua_execution_failed` script runtime or syntax failure
- `lua_invalid_output` non-serializable return value

Constrain/validate failures still use existing kinds:

- `constrain_mismatch`
- `validator_mismatch`

## Troubleshooting

1. `lua_script_load_failed`: verify `lua.filePath` and workflow-relative
   resolution.
2. `lua_execution_failed`: test script body with minimal `return` and add logic
   incrementally.
3. `lua_invalid_output`: remove functions/symbol-like values and ensure finite
   numbers only.
4. Missing data in `ctx.stageInput`: check `input.source`, dependencies, and
   upstream output keys.
