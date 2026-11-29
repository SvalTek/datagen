---@meta

-- Datagen Lua runtime metadata for LuaLS / lua-language-server.
-- This file describes the globals and value shapes injected into Datagen Lua scripts.
--
-- Typical usage inside a Datagen Lua script:
--
--   ---@type DatagenLuaContext
--   local ctx = ...
--
--   ---@type DatagenConversationTurn
--   local turn = Object.clone(ctx.turn)
--
-- This file only provides editor metadata. It is not executed by Datagen.

---@alias DatagenJsonPrimitive string|number|boolean|nil
---@alias DatagenJsonValue DatagenJsonPrimitive|DatagenJsonObject|DatagenJsonArray
---@alias DatagenJsonObject table<string, DatagenJsonValue>
---@alias DatagenJsonArray DatagenJsonValue[]

---@alias DatagenReasoningMode
---| '"off"'
---| '"think"'
---| '"openai"'

---@alias DatagenTypeName
---| '"nil"'
---| '"string"'
---| '"number"'
---| '"boolean"'
---| '"table"'
---| '"array"'

---JavaScript RegExp flags accepted by Datagen regex helpers.
---Common flags are `i` case-insensitive, `m` multiline, `s` dotAll, and `u` unicode.
---@alias DatagenRegexFlags string

---Resolved Lua runtime settings for the current stage.
---These reflect the effective values after defaults and overrides are merged.
---@class DatagenLuaRuntimeInfo
---@field functionTimeoutMs integer
---True when Datagen injects JS/JSON objects directly into the Lua runtime.
---@field injectObjects boolean
---True when the bridge proxy layer is enabled for JS/Lua interop.
---@field enableProxy boolean
---True when allocation tracing is enabled for the Lua runtime.
---@field traceAllocations boolean

---Metadata about the currently executing Lua stage.
---@class DatagenLuaStageInfo
---@field id string
---Zero-based stage index in workflow execution order.
---@field index integer
---Resolved workflow file path used to execute the current run.
---@field workflowPath string
---Resolved Lua script file path when the stage came from `source: file`, otherwise `nil`.
---@field scriptPath string|nil
---Effective Lua runtime settings for this stage.
---@field runtime DatagenLuaRuntimeInfo

---Completion options accepted by `LLM.*` helpers inside Datagen Lua scripts.
---Use these to tune output length, randomness, and provider-supported sampling settings.
---@class DatagenLLMOptions
---Maximum output token budget.
---@field max_tokens? integer
---Sampling temperature. Lower is more deterministic.
---@field temperature? number
---Requested context window where the backend/provider supports it.
---@field num_ctx? integer
---Nucleus sampling probability threshold.
---@field top_p? number
---Top-k sampling limit.
---@field top_k? integer
---Minimum probability threshold.
---@field min_p? number
---Enable provider-native "thinking" behavior where supported.
---@field think? boolean
---Transport reasoning mode used by Datagen compatibility layers.
---@field reasoning_mode? DatagenReasoningMode
---Provider-specific reasoning effort forwarded when reasoning is enabled.
---@field reasoning_effort? string

---Retry settings for `LLM.withRetry` and `LLM.generateObjectWithRetry`.
---@class DatagenLLMRetryOptions
---Maximum attempts, including the first attempt.
---@field maxAttempts? integer
---Delay between attempts in milliseconds.
---@field backoffMs? integer

---A generic conversation turn used by `conversation_rewrite` helpers.
---`from`/`value` are common in ShareGPT-style records, while `role`/`content`
---appear in other formats.
---@class DatagenConversationTurn: table
---@field from? string
---@field role? string
---@field value? string
---@field content? string

---Standard conversation record used by Datagen examples and common pipelines.
---This is the usual schema shape for `conversation_rewrite`:
---`record.conversations[*].from` and `record.conversations[*].value`.
---@class DatagenStandardConversationRecord : table
---@field conversations DatagenConversationTurn[]
---@field id? string|number

---Conditional selector used by `conversation_rewrite.transform.turnWhen`.
---@class DatagenTurnWhen : table
---@field path string
---@field equals? any
---@field notEquals? any
---@field any? any[]
---@field notAny? any[]

---Embedded Lua hook config visible through `ctx.transform` when configured.
---@class DatagenEmbeddedLuaConfig : table
---@field source? '"inline"'|'"file"'
---@field code? string
---@field filePath? string
---@field runtime? table<string, any>

---Subset of transform config available to `turnPreprocess`/`turnPostprocess`.
---@class DatagenConversationRewriteTransform : table
---@field kind '"conversation_rewrite"'
---@field conversationsPath string
---@field roleField string
---@field contentField string
---@field targetRoles string[]
---@field includeOriginalTargetTurn? boolean
---@field turnPreprocess? DatagenEmbeddedLuaConfig
---@field turnPostprocess? DatagenEmbeddedLuaConfig
---@field turnWhen? DatagenTurnWhen

---Context object passed as `local ctx = ...` to Datagen Lua hooks/stages.
---@class DatagenLuaContext : table
---Initial context supplied to the workflow from CLI or parent delegation.
---@field initialContext any
---Map of prior stage outputs keyed by stage id/key.
---@field outputsByStage table<string, any>
---Resolved stage input for the current Lua execution.
---@field stageInput any
---Current stage id/key.
---@field stageIdentifier string
---Zero-based stage index in workflow execution order.
---@field stageIndex integer
---Current record when Lua is running in a record-scoped helper such as conversation rewrite hooks.
---@field record? DatagenStandardConversationRecord
---Current turn object when Lua is running in `turnPreprocess` / `turnPostprocess`.
---@field turn? DatagenConversationTurn
---Zero-based target turn index within the current conversation.
---@field turnIndex? integer
---Array of turns before the current target turn.
---@field priorTurns? DatagenConversationTurn[]
---Resolved `conversation_rewrite` transform config for the current stage.
---@field transform? DatagenConversationRewriteTransform|table<string, any>

---Specialized context for `conversation_rewrite` hooks.
---Use `---@type DatagenConversationRewriteContext` for better LuaLS completion.
---@class DatagenConversationRewriteContext: DatagenLuaContext
---@field record DatagenStandardConversationRecord
---@field turn DatagenConversationTurn
---@field turnIndex integer
---@field priorTurns DatagenConversationTurn[]
---@field transform DatagenConversationRewriteTransform

---Callback used by Datagen collection helpers.
---`index` is 1-based to feel natural in Lua.
---@alias DatagenListCallback fun(item:any, index:integer, values:any[]): any
---Predicate callback used by Datagen collection helpers.
---Return truthy to keep the current item.
---@alias DatagenPredicateCallback fun(item:any, index:integer, values:any[]): boolean
---Reducer callback used by `List.reduce`.
---@alias DatagenReducerCallback fun(acc:any, item:any, index:integer, values:any[]): any
---Either a dot-path string or a selector callback used by grouping/indexing helpers.
---@alias DatagenKeySelector string|fun(item:any, index:integer, values:any[]): any

---Result returned by Datagen regex match helpers.
---@class DatagenRegexMatch
---Full matched text.
---@field value string
---1-based UTF-8 byte index of the match start.
---@field index integer
---Positional capture groups, in pattern order. Missing optional captures are `nil`/null.
---@field captures (string|nil)[]
---Named capture groups, keyed by group name. Missing optional captures are `nil`/null.
---@field groups table<string, string|nil>

---LLM helper table injected into Datagen Lua.
---All methods use the workflow's currently configured model/provider session.
---@class DatagenLLMBindings
---Generate plain text with the current workflow model.
---Use this when you want raw text and will parse or post-process it yourself.
---@field generate fun(prompt:string, options?:DatagenLLMOptions): DatagenPromise<string>
---Generate and parse a JSON object.
---Throws if the model output is not valid JSON or is not an object.
---@field generateObject fun(prompt:string, options?:DatagenLLMOptions): DatagenPromise<table<string, any>>
---Generate and parse any JSON value, including arrays, primitives, or null.
---@field generateJson fun(prompt:string, options?:DatagenLLMOptions): DatagenPromise<any>
---Run multiple prompts sequentially and return text outputs in matching order.
---Useful for deterministic small-batch orchestration inside Lua.
---@field generateMany fun(prompts:string[], options?:DatagenLLMOptions): DatagenPromise<string[]>
---Generate plain text with simple retry behavior for transient failures.
---Retries local helper/model-call failures only; it does not change workflow-level retry policy.
---@field withRetry fun(prompt:string, options?:DatagenLLMOptions, retry?:DatagenLLMRetryOptions): DatagenPromise<string>
---Generate a JSON object with simple retry behavior for transient failures.
---Still enforces the "must be a JSON object" contract on every attempt.
---@field generateObjectWithRetry fun(prompt:string, options?:DatagenLLMOptions, retry?:DatagenLLMRetryOptions): DatagenPromise<table<string, any>>


---Promise returned by asynchronous bindings. Resolve it with `:await()`.
---@class DatagenPromise<T>
---@field await fun(self:DatagenPromise<T>): T

---Wrap a Lua callback that needs to await when invoked from JavaScript.
---@generic T
---@param callback fun(...:any): T
---@return fun(...:any): DatagenPromise<T>
function async(callback) end

---@class DatagenDiagnosticsBindings
---Emit a non-fatal warning into the current run report.
---Warnings are also surfaced in warning-oriented console modes.
---Use this when the stage can continue but you want the run report to highlight an issue.
---@field warning fun(kind:string, message:any)
---Emit a non-warning informational event into the current stage trace/report entry.
---Info events may also be surfaced in human-readable console modes without increasing warning counts.
---@field info fun(kind:string, message:any)
---Emit a numeric metric on the current Lua stage trace/report entry.
---Use metrics for counters, scores, or quantities you want to inspect in traces and reports.
---@field metric fun(name:string, value:number)
---Emit structured note data on the current Lua stage trace/report entry.
---Use notes for informative structured breadcrumbs such as selection summaries or decisions.
---@field note fun(kind:string, value:any)
---Emit structured debug data on the current Lua stage trace/report entry.
---Use debug entries for richer ad-hoc inspection data during development.
---@field debug fun(label:string, value:any)

---@type DatagenDiagnosticsBindings
Diagnostics = Diagnostics

---@class DatagenStageBindings
---Return the current resolved stage input.
---Equivalent to reading `ctx.stageInput`, but convenient when you do not want to thread `ctx`.
---@field input fun(): any
---Return the initial context supplied to the workflow, if any.
---@field initialContext fun(): any
---Return the output of a previous stage by stage id/key.
---Returns `nil` if the stage id/key is missing or has no output.
---@field output fun(stageId:string): any
---Return the full map of outputs keyed by prior stage id/key.
---@field outputs fun(): table<string, any>
---Return metadata about the current Lua stage and runtime config.
---@field info fun(): DatagenLuaStageInfo

---@type DatagenStageBindings
Stage = Stage

---@class DatagenCheckBindings
---Throw if `condition` is falsy. Useful for explicit stage assertions.
---@field assert fun(condition:any, message?:string): true
---Always throw an error with the provided message.
---@field fail fun(message?:string)
---Require a non-nil value and return it, otherwise throw.
---Useful for quickly validating upstream data presence.
---@field require fun(value:any, message?:string): any
---Require that a dot-path exists on `root` and return its value, otherwise throw.
---@field requirePath fun(root:any, path:string, message?:string): any
---Require that `value` matches a Lua/JSON type name.
---Helpful for defensive stage logic when input shape matters.
---@field requireType fun(value:any, expectedType:DatagenTypeName, message?:string): any

---@type DatagenCheckBindings
Check = Check

---@class DatagenObjectBindings
---Safe dot-path lookup. Returns `defaultValue` if the path is missing.
---Use this instead of nested table checks when reading JSON-like objects.
---@field get fun(root:any, path:string, defaultValue?:any): any
---Dot-path lookup that throws if the path is missing.
---@field getOrThrow fun(root:any, path:string, message?:string): any
---Return true if a dot-path exists on `root`.
---@field has fun(root:any, path:string): boolean
---Immutable path update. Returns a cloned object with the value changed.
---Use this when you want deterministic non-mutating updates.
---@field set fun(root:any, path:string, value:any): any
---Immutable path update that creates missing object-path segments.
---@field setOrCreate fun(root:any, path:string, value:any): any
---Immutable path delete helper.
---@field delete fun(root:any, path:string): any
---Deep merge two values/objects and return the merged result.
---@field merge fun(a:any, b:any): any
---Pick only the provided paths from a value/object.
---Useful for extracting small summaries from larger JSON structures.
---@field pick fun(root:any, paths:string[]): any
---Remove the provided paths from a value/object.
---@field omit fun(root:any, paths:string[]): any
---Deep clone a value using Datagen's runtime-safe clone behavior.
---@field clone fun(value:any): any

---@type DatagenObjectBindings
Object = Object

---@class DatagenListBindings
---Map over a Lua array-like table. Callback index is 1-based.
---@field map fun(list:any[], fn:DatagenListCallback): any[]
---Filter a Lua array-like table. Callback index is 1-based.
---@field filter fun(list:any[], fn:DatagenPredicateCallback): any[]
---Reduce a Lua array-like table. Callback index is 1-based.
---@field reduce fun(list:any[], initial:any, fn:DatagenReducerCallback): any
---Find the first item matching the predicate. Callback index is 1-based.
---@field find fun(list:any[], fn:DatagenPredicateCallback): any
---Map each item to zero, one, or many output items and flatten the result.
---@field flatMap fun(list:any[], fn:DatagenListCallback): any[]
---Group list items by a path or key-selector callback.
---Returns a table where each key maps to an array of matching items.
---@field groupBy fun(list:any[], keyOrFn:DatagenKeySelector): table<string, any[]>
---Create a key-to-item map from a list using a path or key-selector callback.
---Duplicate keys are last-write-wins.
---@field indexBy fun(list:any[], keyOrFn:DatagenKeySelector): table<string, any>
---Extract a path from each list item, returning `nil` for missing paths.
---@field pluck fun(list:any[], path:string): any[]
---Remove duplicate values using JSON-style structural comparison.
---@field unique fun(list:any[]): any[]
---Remove `nil` and null-like values from a list.
---@field compact fun(list:any[]): any[]
---Count list items by a path or key-selector callback.
---@field countBy fun(list:any[], keyOrFn:DatagenKeySelector): table<string, integer>

---@type DatagenListBindings
List = List

---@class DatagenJsonBindings
---Serialize a value to compact JSON.
---@field encode fun(value:any): string
---Serialize a value to pretty-printed JSON.
---@field pretty fun(value:any): string
---Serialize a list to JSONL, one item per line.
---@field encodeLines fun(list:any[]): string
---Parse JSON, returning `defaultValue` on parse failure.
---@field decode fun(text:string, defaultValue?:any): any
---Parse JSONL text into an array of decoded values.
---@field decodeLines fun(text:string): any[]

---@type DatagenJsonBindings
Json = Json

---@class DatagenTextBindings
---Trim leading and trailing whitespace.
---@field trim fun(value:any): string
---Lowercase a stringified value.
---@field lower fun(value:any): string
---Uppercase a stringified value.
---@field upper fun(value:any): string
---Slugify a stringified value for stable identifiers/paths.
---@field slug fun(value:any): string
---Return true if the stringified value is empty after trimming.
---@field isBlank fun(value:any): boolean
---Collapse internal whitespace and trim the stringified value.
---@field normalizeWhitespace fun(value:any): string
---Split a stringified value by separator, or whitespace by default.
---@field split fun(value:any, separator?:string): string[]
---Join a list after stringifying each item.
---@field join fun(list:any[], separator?:string): string
---Return true if the stringified value starts with `prefix`.
---@field startsWith fun(value:any, prefix:any): boolean
---Return true if the stringified value ends with `suffix`.
---@field endsWith fun(value:any, suffix:any): boolean
---Return true if the stringified value contains `needle`.
---@field contains fun(value:any, needle:any): boolean
---Truncate text to `maxLen`, appending `suffix` if needed.
---@field truncate fun(value:any, maxLen:integer, suffix?:string): string

---@type DatagenTextBindings
Text = Text

---@class DatagenRegexBindings
---Return true if JavaScript RegExp `pattern` matches the stringified value.
---`flags` uses JavaScript RegExp flags such as "i", "m", "s", and "u".
---@field test fun(value:any, pattern:string, flags?:DatagenRegexFlags): boolean
---Return the first JavaScript RegExp match, including positional and named captures, or `nil`.
---@field match fun(value:any, pattern:string, flags?:DatagenRegexFlags): DatagenRegexMatch|nil
---Return all JavaScript RegExp matches. The global flag is applied automatically.
---@field matches fun(value:any, pattern:string, flags?:DatagenRegexFlags): DatagenRegexMatch[]
---Replace JavaScript RegExp matches with `replacement`. The global flag is applied automatically.
---@field replace fun(value:any, pattern:string, replacement:any, flags?:DatagenRegexFlags): string
---Split text by JavaScript RegExp `pattern`.
---@field split fun(value:any, pattern:string, flags?:DatagenRegexFlags): string[]

---@type DatagenRegexBindings
Regex = Regex

---@class DatagenPromptBindings
---Render a simple template with named placeholders (`{name}`) and positional placeholders (`$1`, `${...}`).
---Use this for concise prompt composition inside Lua.
---@field render fun(template:any, args?:table<string, any>, ...:any): DatagenPromise<string>
---Format a list as markdown bullet lines.
---@field bullets fun(list:any[]): string
---Format a list as markdown numbered lines.
---@field numbered fun(list:any[]): string
---Wrap text in a fenced code block.
---@field codeFence fun(text:any, lang?:string): string
---Join non-empty prompt parts with blank lines.
---Useful for building readable multi-part prompts without manual newline handling.
---@field join fun(parts:any[]): string

---@type DatagenPromptBindings
Prompt = Prompt

---@type DatagenLLMBindings
LLM = LLM
