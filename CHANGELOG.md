# Changelog

## [Unreleased]

### Added

- `priorTurns` to bound the message history sent for a call to the N most recent
  turns, preserving continuity while limiting the context window. It applies to
  every mode and operates on whatever history a call actually sends, so
  `transform.priorTurns` takes precedence for conversation rewrites
- `exampleCount` to cap how many `examples` reach the model, `randomExamples` to
  deal a different slice per `iter` item, per conversation-rewrite turn, and per
  Lua `LLM.*` call, and `exampleSeed` for reproducible selection
- Per-turn `<target_turn>` block for conversation rewrites, with automatic
  stripping of tags echoed by the model
- Vibes-backed LLM subsystem with purpose-specific stage-generation,
  conversation-rewrite, and text-generation Agents
- Per-stage `llmRunsByStage` metadata sidecar with normalized usage, Vibes run
  identifiers, model identity, call coordinates, and JSON-safe tool metadata
- Shared semantic context compiler with inline `promptTemplates` overrides
- Role-bearing synthetic `history`, authored `context`, and opt-in generated
  Agent history with Vibes token trimming
- Initial project scaffolding — Deno CLI for YAML-defined LLM dataset pipeline
  workflows
- Zod-based schema definitions in `structures/TaskSchema.ts` (1,081 lines)
  covering pipeline, task, stage, model configuration, dataset, and output
  definitions
- Pipeline loading and strict schema validation via `lib/PipelineLoader.ts`
- Stage validation engine `lib/StageValidator.ts` with 18 rule kinds, scoped
  pattern matching, and similarity checks
- Workflow orchestration runtime `lib/WorkflowRuntime.ts` with streaming
  checkpoint/resume and depth-limited delegation
- Stage execution engine `lib/StageExecutionEngine.ts` supporting five modes:
  batch, iter, record_transform, workflow_delegate, and lua
- Lua bridge runtime `lib/LuaStageRuntime.ts` for executing Lua scripts within
  pipelines
- Multi-strategy JSON repair pipeline `lib/ModelJson.ts` (7 strategies with
  jsonrepair fallback)
- Record-by-record conversation rewrite engine `lib/ConversationRewrite.ts` with
  retry and validation loops
- Async text templating via `lib/TextTemplate.ts` using `{name}` / `$N`
  placeholders and callable Proxy objects
- Input dataset loading and remapping (`lib/InputDatasetLoader.ts`,
  `lib/InputDatasetRemapper.ts`) with prefixed_string_array and alpaca
  strategies
- CLI reporting (`lib/CliReporter.ts`, `lib/TxtProgress.ts`) and retry feedback
  (`lib/RetryFeedback.ts`)
- Object path traversal utilities (`lib/ObjectPath.ts`) for simple,
  dot-separated object-key paths
- Validation scoping (`lib/ValidationScope.ts`) for field-level error context
- Offline Vibes `FunctionModel` coverage and an opt-in live Ollama Agent test
- Documentation: CLI reference, workflow reference, Lua stage reference, and
  example pipelines

### Changed

- Upgraded WebLuaBridge and split Lua helpers into decorated modules in
  `lbindings/`. Replaced the flat `Datagen` table with purpose-specific
  namespaces; `LLM.*` and `Prompt.render` now return promises resolved with
  `:await()`.
- Restored Lua text rendering through `TextTemplate`, including promise-valued
  and function-valued arguments.

- Lua standard libraries are always enabled. Removed `openStandardLibs` from
  workflow, stage, and conversation-rewrite hook runtime configuration.

- Agent system prompts are now thin routers that name the request blocks and
  point at `<instructions>`. They no longer assert an output format, so they can
  no longer contradict a stage's own instructions
- `stage.system` is appended to the agent system prompt instead of being routed
  to the Vibes instructions channel
- The final user prompt renders named blocks in order: `<context>`,
  `<examples>`, `<rules>`, `<instructions>`, `<previous_attempt>`, then
  `<input>` or `<target_turn>` last
- `examples` are rendered as `<example id="ex-N">` with `<input>`/`<output>`
  children in the user prompt, not as a flat block in the instructions channel
- Example values are dedented, so YAML block-scalar indentation no longer leaks
  into demonstrations

- Replaced `ChatSession`, direct HTTP/SSE parsing, and direct AI SDK
  orchestration with a Datagen-owned `LlmExecutor` backed by `@vibesjs/sdk`
- Constrained stages now use `native`, `tool`, or `prompted` structured-output
  modes and default to `native`
- Removed `models[]` fallback, `completionMode`, `chatTemplate`, and their CLI
  flags; stage-level raw model overrides remain supported
- Lua's public `LLM.*` functions retain their existing signatures and now run
  through the text-generation Agent
- `history` now requires explicit role/content turns; authored prompt text uses
  `context`
- Synthetic `history` is rejected for `conversation_rewrite`; source dataset
  turns are its only conversation history
- The public `LlmExecutor` result boundary now exposes only generated output and
  normalized metadata; Vibes transcripts remain internal to Agent history
  handling

### Fixed

- Native structured-output JSON/schema failures now participate in configured
  correction retries and retain rejected output and usage metadata
- `priorTurns` now bounds accumulated generated history on every call
- Unseeded random example rotation now resolves one shuffle per stage execution,
  preserving each item's demonstrations across retries
- Streaming conversation rewrites now preserve originals on non-authorization
  model failures consistently with eager runs; streamed provider error identity
  is preserved so authorization failures remain fatal

- Conversation rewrite target selection no longer changes source speaker roles
  in the teacher's chat history
- Provider-reported output truncation is rejected across text, structured, and
  streaming calls, with finish reasons retained in metadata and configured
  correction retries available for iter and conversation-rewrite stages

- A stage's `instructions` are no longer silently dropped on Lua `LLM.*` and
  text-generation calls
- Retry feedback is rendered as `<previous_attempt>` again; it was being omitted
  from the compiled prompt
- `priorTurns: 0` sends no history rather than all of it
- Lua JSON/object helper retries no longer commit failed model outputs into
  generated Agent history
- Generated-history parallelism validation now uses the effective iter worker
  count instead of rejecting unrelated sequential stages because of a high CLI
  cap
- `stage.priorTurns` is no longer dead config. It is resolved centrally when the
  prompt context is compiled, so it bounds history for `batch`, `iter`, `lua`,
  and `record_transform` stages alike, not just conversation rewrites
- `randomExamples` now actually rotates across multi-call stages. The example
  offset is the iter item index and a per-stage Lua call counter, so every item
  and helper invocation sees a different slice; a retry of the same call still
  reuses its slice
- `includeHistory` on a `batch` stage is now rejected at validation instead of
  parsing successfully and then doing nothing, since a batch stage makes a
  single model call and has no prior turn to accumulate
- Streamed model calls no longer fabricate run metadata. `vibesRunId`,
  `validationRetryCount`, and `toolMetadata` are now optional and are omitted on
  the streaming path, because Vibes' `StreamResult` and event stream expose none
  of them. Previously `toolMetadata` was hardcoded to `{}` and the other two
  vanished, so `llmRunsByStage` entries silently differed in shape depending on
  whether a call streamed
- Stabilization & cleanup sprint across the full stack:
  - LLM subsystem: cleaned `reasoningMode` (`off` omits vendor keys; `openai`
    forwards top-level `reasoning: { enabled }`), preserved custom API paths and
    query strings in endpoint normalization, wired `abortSignal` / `timeoutMs`,
    fixed streaming error propagation, replaced Vibes history trimming with
    `trimHistoryPreservingCurrentTurn` (capped at 200 stored messages), and
    wrapped non-target prompt inputs in `<input>` blocks
  - Schema & data: eliminated duplicate interfaces in `structures/TaskSchema.ts`
    via `z.infer` + shared `ConstrainSchemaNodeSchema`, enforced strict rule
    schemas, resolved stage key uniqueness, mode/field coherence, and removed
    dead `stage.metadata`
  - Engine, rewrite, runtime & CLI: added `batch` `stage.retry` support,
    decomposed `StageExecutionEngine` handlers, introduced `lib/RunUtils.ts`,
    switched `rewriteConversationRecord` to `RewriteConversationRecordInput`,
    propagated real `stageIndex` and `abortSignal`, made checkpoints/reconcile
    atomic, rejected `--resume` / `--checkpoint-every` on non-streaming
    workflows, and routed `--help` to stdout and full-mode errors/thoughts to
    stderr
  - Lua runtime & bindings: fixed `Regex.match` 1-based UTF-8 byte indexing,
    object prototype pollution guards, empty `{}` list coercion, constant
    `exampleOffset` across retries, and upgrade `@std/*` imports to JSR `^1`

### Removed

- Dead `stage.metadata` schema field (nothing in the runtime consumed it)

- Automatic JSON parsing of unconstrained stage output. A stage without
  `constrain` now returns the model's text as-is; declare `constrain` when
  structured output is required

- The `invalid_json` and `invalid_content_output` retry failure kinds. They lost
  their only producers when automatic JSON parsing of unconstrained output was
  removed; a constrained stage that fails its schema now reports
  `constrain_mismatch`
- `GeneratedHistoryController.serialize()` and `.restore()`. Nothing in the
  runtime called them, and the only checkpointing path is
  `conversation_rewrite`, which rejects generated history, so no checkpoint
  format carries a transcript

### Security

- Lua sandbox hardened (`debug`, `io`, `dofile`, `loadfile`, `package.loadlib`,
  `os.execute`, and `os.exit` stripped on init; host context isolated with
  `structuredClone`) and `lua.filePath` restricted to workflow directory
- Nunjucks `FileSystemLoader` disabled (`new nunjucks.Environment([], ...)`)
- Prototype-pollution key guards (`__proto__`, `constructor`, `prototype`) in
  `ObjectPath` and Lua `Object.merge`
