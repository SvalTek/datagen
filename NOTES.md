# Cleanup Inventory: Weird, Nonstandard, and Workaround-Looking Areas

This is a repo archaeology note, not a bug list. A lot of the odd-looking code appears intentional: compatibility with local OpenAI-compatible servers, permissive handling of imperfect model output, resumable long-running rewrites, and Lua scripting hooks. Treat these as cleanup targets that need tests and migration paths, not obvious deletions.

## High-confidence Duct Tape / Compatibility Layers

### `lib/ChatSession.ts`: dual transport stack

- **Where:** `OpenAICompatibleTransport` at `lib/ChatSession.ts:311`, plus AI SDK provider setup around `lib/ChatSession.ts:486`.
- **What looks weird:** The project keeps a hand-written OpenAI-compatible HTTP/SSE transport while also using the AI SDK (`ai`, `@ai-sdk/openai-compatible`, `ai-sdk-ollama`). Several call paths branch on whether a `ChatTransport` was injected.
- **Likely purpose:** Preserve old tests and direct HTTP behavior while migrating runtime calls onto AI SDK providers.
- **Cleanup risk:** Removing the legacy transport will likely break tests and any callers that instantiate `OpenAICompatibleTransport` directly. If this is retired, first replace test coverage with AI SDK-compatible mocks.

### `lib/ChatSession.ts`: provider-specific reasoning suppression

- **Where:** `applyReasoningFields` and `buildOpenAICompatibleProviderOptions`, especially `lib/ChatSession.ts:127` and `lib/ChatSession.ts:165`.
- **What looks weird:** `reasoning_mode: off` sends multiple vendor-ish knobs at once: `think = false`, `encapsulate_thinking = false`, `reasoning_format = "none"`, and `reasoningEffort = "none"`.
- **Likely purpose:** Force local and OpenAI-compatible backends to stop emitting hidden/thinking text. This seems aimed at Ollama/Kobold/OpenRouter-style compatibility variance.
- **Cleanup risk:** These fields are nonstandard as a bundle. They may be harmless for permissive backends but could annoy stricter providers. A cleaner provider capability map would be safer than globally spraying fields.

### `lib/ChatSession.ts`: streaming send used to avoid reasoning leakage

- **Where:** `shouldUseStreamingTextSend` at `lib/ChatSession.ts:192`, used around `lib/ChatSession.ts:711`.
- **What looks weird:** Normal `send()` chooses `streamText()` for OpenAI-compatible provider when reasoning is off, instead of always using `generateText()`.
- **Likely purpose:** Work around model/provider behavior where non-streaming responses include or mishandle reasoning fields. Streaming only collects `text-delta`.
- **Cleanup risk:** This changes error behavior and response metadata availability. If unified, test against local Ollama/Kobold and hosted OpenAI-compatible endpoints.

### `lib/ChatSession.ts`: malformed SSE is silently ignored

- **Where:** SSE parser around `lib/ChatSession.ts:403`.
- **What looks weird:** JSON parse errors inside SSE events are swallowed.
- **Likely purpose:** Some local servers emit permissive/nonstandard SSE fragments. The code keeps useful text flowing instead of failing the whole stream.
- **Cleanup risk:** This can hide real provider corruption. Consider preserving lenient mode behind a backend option and making strict mode available.

### `lib/ModelJson.ts`: aggressive model JSON repair pipeline

- **Where:** entire file; key helpers at `lib/ModelJson.ts:3`, `lib/ModelJson.ts:20`, `lib/ModelJson.ts:92`, `lib/ModelJson.ts:141`, `lib/ModelJson.ts:195`, and `lib/ModelJson.ts:302`.
- **What looks weird:** JSON parsing strips markdown fences, extracts balanced substrings, merges JavaScript-style concatenated strings, repairs trailing multiline `content`/`value` fields, recognizes a simple rewrite object regex, and finally uses `jsonrepair`.
- **Likely purpose:** Recover structured output from real LLM responses that include prose, fenced code, broken JSON strings, or rewrite-specific malformed objects.
- **Cleanup risk:** This is useful duct tape, but it can accept outputs that are not truly valid JSON. Any cleanup should distinguish "strict JSON parse" from "model-output recovery" and report which repair path was used.

### `lib/ChatSession.ts`: `json-array` mode strips outer arrays

- **Where:** `stripOuterJsonArray` at `lib/ChatSession.ts:301`, used at `lib/ChatSession.ts:825` and `lib/ChatSession.ts:913`.
- **What looks weird:** A structured output mode named `json-array` removes a surrounding array before parsing/validating.
- **Likely purpose:** Work around providers/models returning `[ { ... } ]` when the stage expects a single object.
- **Cleanup risk:** Semantics are surprising. Rename or document as "unwrap singleton array" if kept.

## Workflow Runtime and Execution Oddities

### Streaming/resume only works for one narrow workflow shape

- **Where:** `canUseStreamingRecordTransform` at `lib/WorkflowRuntime.ts:115`, streaming decision around `lib/WorkflowRuntime.ts:753`.
- **What looks weird:** Streaming is only enabled for exactly one stage, mode `record_transform`, transform kind `conversation_rewrite`, and pipeline input source.
- **Likely purpose:** Avoid needing resumable DAG state. Long JSONL rewrite runs can stream and checkpoint without storing all prior stage outputs.
- **Cleanup risk:** This is a pragmatic v1 constraint. Broadening it requires a real durable execution model, not just loosening the condition.

### Resume appends output purely when `--resume` exists

- **Where:** `appendOutput: Boolean(input.overrides.resumePath)` at `lib/WorkflowRuntime.ts:983`.
- **What looks weird:** Resume mode appends to the output file without verifying that the existing file corresponds to the checkpoint/output path.
- **Likely purpose:** Continue a partially completed JSONL output after interruption.
- **Cleanup risk:** Easy to duplicate or mix outputs if the checkpoint/output file was moved or edited. Checkpoint contains `outputJsonlPath`, but the current append decision does not appear to enforce it.

### Checkpoint writes are tied to processed record count

- **Where:** `writeRunCheckpoint` calls around `lib/WorkflowRuntime.ts:499` and `lib/WorkflowRuntime.ts:519`.
- **What looks weird:** The checkpoint records `nextRecordOffset = checkpointBaseOffset + processedCount`.
- **Likely purpose:** Simple JSONL offset resume.
- **Cleanup risk:** This assumes one output record per input record and ordered, non-skipped processing. That is currently true for the streaming rewrite path, but should remain explicit if generalized.

### Delegated workflows are deliberately sandboxed from parent runtime features

- **Where:** delegation setup around `lib/WorkflowRuntime.ts:865`, with child overrides at `lib/WorkflowRuntime.ts:883` and `allowStreaming: false`, `writeArtifacts: false` at `lib/WorkflowRuntime.ts:916`.
- **What looks weird:** Child workflows run without artifacts, without streaming, and with limited CLI inheritance by default.
- **Likely purpose:** Prevent nested runs from writing files, resuming, or inheriting unrelated CLI options accidentally.
- **Cleanup risk:** This is a good safety boundary, but the behavior is easy to miss. If users expect child reports/artifacts, make it configurable rather than changing default behavior.

### Failure report path is reconstructed after load failures

- **Where:** `main.ts:669` through `main.ts:697`.
- **What looks weird:** On errors, `main.ts` may reload the pipeline just to find name/outputDir, then falls back to path-derived naming.
- **Likely purpose:** Always write a report file, even when the first run failed early.
- **Cleanup risk:** Re-loading can fail differently or repeat file IO. Probably fine, but a central "resolve run paths" helper would reduce duplication with `WorkflowRuntime`.

## Stage Engine Behavior That May Surprise Future Refactors

### Default stage dependencies form an implicit chain

- **Where:** `resolveStageGraph` around `lib/StageExecutionEngine.ts:198`, with implicit previous-stage dependency at `lib/StageExecutionEngine.ts:217`.
- **What looks weird:** A stage without explicit `dependsOn` depends on the immediately previous stage.
- **Likely purpose:** Preserve original linear pipeline semantics while allowing DAG branches.
- **Cleanup risk:** This is important compatibility behavior. A DAG cleanup must keep this or require a schema version migration.

### Missing `when` paths silently skip stages

- **Where:** `evaluateStageWhen` at `lib/StageExecutionEngine.ts:293`.
- **What looks weird:** Path lookup failures return `false` rather than an error.
- **Likely purpose:** Optional branches should skip when upstream flags are absent.
- **Cleanup risk:** This can hide misspelled paths. Consider an optional strict mode or warning.

### `runWithConcurrency` stops scheduling after first error, but in-flight work may finish

- **Where:** `runWithConcurrency` at `lib/StageExecutionEngine.ts:494`.
- **What looks weird:** Uses shared `nextIndex` and `firstError` without cancellation.
- **Likely purpose:** Simple bounded concurrency without adding abort plumbing.
- **Cleanup risk:** Side effects can still complete after first failure. Mostly safe for model calls and pure transforms, less safe if stages gain external writes.

### Authorization errors inside record rewrites are treated specially

- **Where:** `isAuthorizationFailure` at `lib/StageExecutionEngine.ts:338`, warning filtering at `lib/StageExecutionEngine.ts:2023`, fatal promotion at `lib/StageExecutionEngine.ts:2151`.
- **What looks weird:** Rewrite warnings are usually nonfatal, but auth-looking `model_call_failed` warnings are converted into a failed stage.
- **Likely purpose:** Avoid continuing a long rewrite run where every record would fall back to original content because credentials are bad.
- **Cleanup risk:** String-matching error messages is fragile. A typed provider error classification would be cleaner.

### Iter mode omits array outputs from prior context

- **Where:** `nonArrayPriorStageOutputs` at `lib/StageExecutionEngine.ts:2319`.
- **What looks weird:** For each iter item, prior stage outputs are filtered so array outputs are not included wholesale, except the current item from the previous array.
- **Likely purpose:** Prevent every item prompt from receiving the entire source array, reducing prompt size and confusion.
- **Cleanup risk:** Useful optimization, but it changes context shape between batch and iter modes. Document it clearly before refactoring prompt construction.

### Lua and record_transform duplicate similar validation plumbing

- **Where:** Lua handling around `lib/StageExecutionEngine.ts:1478`; record transform handling around `lib/StageExecutionEngine.ts:1809`.
- **What looks weird:** Similar constrain/validate/warn/fail trace construction appears in several branches.
- **Likely purpose:** Modes evolved separately.
- **Cleanup risk:** Good candidate for extraction, but only after preserving trace fields like `luaScriptSnapshot`, `subtraces`, validation issues, and warning behavior.

## Conversation Rewrite Duct Tape

### Conversation rewrite preserves records on many failures

- **Where:** `rewriteConversationRecord` starts at `lib/ConversationRewrite.ts:721`; missing paths and invalid shapes return warnings rather than failing.
- **What looks weird:** Missing conversations path, invalid conversations arrays, invalid turns, preprocess/postprocess failures, and final rewrite failures often leave the original record/turn in place.
- **Likely purpose:** Long dataset rewrite jobs should produce usable output and report per-turn problems instead of aborting immediately.
- **Cleanup risk:** This is intentional resilience. If strict mode is added, keep warn-and-preserve as the default for bulk dataset repair.

### Rewrite prompt uses chat history plus a final instruction message

- **Where:** `buildConversationRewriteInstructionPrompt` at `lib/ConversationRewrite.ts:420`, called after `addPriorConversationTurnsToSession` around `lib/ConversationRewrite.ts:632`.
- **What looks weird:** There is also an older exported `buildConversationRewritePrompt` at `lib/ConversationRewrite.ts:530` that formats prior turns directly into the prompt.
- **Likely purpose:** The newer path gives the model actual chat history, while the exported prompt builder may remain for tests/backward usage.
- **Cleanup risk:** Check callers/tests before deleting the older builder. It may be a legacy snapshot helper now.

### Lua turn preprocess/postprocess are embedded fake stages

- **Where:** `preprocessTurn` at `lib/ConversationRewrite.ts:114`, `postprocessTurn` at `lib/ConversationRewrite.ts:225`.
- **What looks weird:** Turn hooks are converted into temporary `StageInput` objects with `stageIndex: -1`.
- **Likely purpose:** Reuse the Lua runtime for per-turn hooks without adding a separate hook executor.
- **Cleanup risk:** `stageIndex: -1` may leak into debug/trace assumptions. A first-class hook execution type would be cleaner.

### Validation uses synthetic `content` regardless of configured content field

- **Where:** validation object around `lib/ConversationRewrite.ts:943`.
- **What looks weird:** The validated turn is spread, then `content: targetContentAfterPostprocess` is added even if `transform.contentField` is something like `value`.
- **Likely purpose:** Validators can use a stable `content` path independent of dataset schema.
- **Cleanup risk:** This is convenient but surprising. It may shadow a real `content` field or diverge from the configured `contentField`.

### Retry feedback only applies to selected rewrite failures

- **Where:** `isRewriteRetryEligible` at `lib/ConversationRewrite.ts:331`, feedback building around `lib/ConversationRewrite.ts:1014` and `lib/ConversationRewrite.ts:1038`.
- **What looks weird:** Empty output and validator mismatch retry; model call failures do not retry here.
- **Likely purpose:** Avoid retrying transport/auth errors while allowing model-quality correction.
- **Cleanup risk:** If transient provider errors should retry, this policy needs typed error kinds and backoff.

### `normalizeRewriteOutput` strips only a full outer fence

- **Where:** `lib/ConversationRewrite.ts:520`.
- **What looks weird:** It removes markdown fences only when the whole output is fenced.
- **Likely purpose:** Clean common "```text ... ```" model output while preserving literal content.
- **Cleanup risk:** More aggressive stripping could corrupt legitimate rewritten content.

## Lua Runtime Bridge

### Lua runtime injects a wrapper script around every stage

- **Where:** `wrappedScript` at `lib/LuaStageRuntime.ts:1081`.
- **What looks weird:** The user script is wrapped in a generated function, async JS LLM calls are exposed as Lua sync-looking calls via `:await()`, and globals are rebound.
- **Likely purpose:** Hide async bridge mechanics and present a simple Lua API.
- **Cleanup risk:** Syntax errors and line numbers may point into the wrapper, not the user's script. If debugging Lua gets harder, source mapping or clearer error decoration would help.

### Runtime defaults are conservative but bridge-specific

- **Where:** `LUA_RUNTIME_DEFAULTS` at `lib/LuaStageRuntime.ts:86`.
- **What looks weird:** `openStandardLibs: false`, `injectObjects: true`, `enableProxy: true`, timeout defaults, and allocation tracing flags are all bridge-specific.
- **Likely purpose:** Keep Lua scripts constrained while still letting them interact with JS objects.
- **Cleanup risk:** Changing these defaults can break examples and security expectations.

### Lua helper layer is a large embedded standard library

- **Where:** `datagenBinding` starts around `lib/LuaStageRuntime.ts:663`.
- **What looks weird:** Many collection/text/json/path/telemetry helpers live inline in one large function.
- **Likely purpose:** Make Lua stages practical without requiring standard libs or user-written boilerplate.
- **Cleanup risk:** This is hard to maintain in-place. Good candidate to split into modules, but keep behavior identical because docs/examples depend on it.

### Lua array handling expects contiguous 1-based tables

- **Where:** `coerceList` at `lib/LuaStageRuntime.ts:321`.
- **What looks weird:** Object-like tables with numeric keys are accepted only if keys are contiguous from 1.
- **Likely purpose:** Bridge Lua arrays to JS arrays predictably.
- **Cleanup risk:** Sparse Lua tables fail. That is probably correct, but error messages/docs should make it explicit.

### `Datagen.fromJson` is stricter than model JSON parsing

- **Where:** `Datagen.fromJson` at `lib/LuaStageRuntime.ts:961`; model parsing helper at `lib/LuaStageRuntime.ts:488`.
- **What looks weird:** Lua `fromJson` uses plain `JSON.parse`, while LLM object parsing uses `parseModelJson`.
- **Likely purpose:** User-provided JSON helper is strict; model-output helper is lenient.
- **Cleanup risk:** Good distinction, but docs should make it clear.

## Input Loading / Path Handling

### JSONL lines are trimmed before parsing

- **Where:** `readNonEmptyLines` at `lib/InputDatasetLoader.ts:34`, in-memory JSONL parsing around `lib/InputDatasetLoader.ts:120`.
- **What looks weird:** Lines are trimmed, and blank lines skipped.
- **Likely purpose:** Tolerate common JSONL formatting.
- **Cleanup risk:** Leading/trailing whitespace outside JSON is insignificant, so this is fine. Blank line skipping may hide malformed datasets if strict JSONL is desired.

### `readMode=stream` is not general streaming

- **Where:** `streamInputDataset` at `lib/InputDatasetLoader.ts:183`; validation message at `lib/InputDatasetLoader.ts:189`.
- **What looks weird:** Streaming only supports JSONL, and non-stream runtime paths may still fully load JSONL unless `readMode` is set.
- **Likely purpose:** Make large JSONL rewrite jobs possible without changing normal array-based execution.
- **Cleanup risk:** Naming may imply all workflows stream. Runtime constraints in `WorkflowRuntime` are the real limiter.

### Dot-path utilities do not support arrays or escaped dots

- **Where:** `lib/ObjectPath.ts:1` and similar duplicated helpers in `InputDatasetRemapper` / `LuaStageRuntime`.
- **What looks weird:** Paths are simple `.` splits; arrays are not traversable by index; keys containing dots cannot be addressed.
- **Likely purpose:** Keep pipeline paths simple.
- **Cleanup risk:** If datasets need array addressing, replace this with one shared path parser and migrate docs/tests carefully.

### Path setter behavior is duplicated with different creation semantics

- **Where:** strict setter in `lib/ObjectPath.ts:21`, create-if-missing setter in `lib/InputDatasetRemapper.ts:18`, another create/delete implementation in `lib/LuaStageRuntime.ts:396`.
- **What looks weird:** Three path implementations differ subtly.
- **Likely purpose:** Different call sites needed strict update vs remap creation vs Lua convenience helpers.
- **Cleanup risk:** Good refactor target. Extract a path module with explicit `strict` vs `create` modes.

## Smaller Cleanup Candidates

### `lib/TextTemplate.ts` is a callable class via `Proxy`

- **Where:** class starts at `lib/TextTemplate.ts:22`, proxy at `lib/TextTemplate.ts:41`, `toString` throws at `lib/TextTemplate.ts:99`.
- **What looks weird:** `TextTemplate` extends `Function`, returns a proxy from the constructor, and throws on string coercion while `Symbol.toPrimitive` returns the template.
- **Likely purpose:** Allow `await template(args)` syntax and avoid accidental sync rendering of async placeholders.
- **Cleanup risk:** Clever but nonstandard. If kept, trim the long example block and make coercion behavior consistent.

### `Taskfile.yml` has starter-template leftovers

- **Where:** `Taskfile.yml`.
- **What looks weird:** `GREETING: Hello, World!` appears unused; install command has a double space before `--config`.
- **Likely purpose:** New task runner convenience file, probably copied from a starter.
- **Cleanup risk:** Low. Remove unused var and tidy command.

### Remote raw GitHub import for `LuaBridge`

- **Where:** `deno.jsonc` import `"LuaBridge": "https://raw.githubusercontent.com/Therosin/WebLuaBridge/refs/heads/develop/mod.ts"`.
- **What looks weird:** Dependency is pinned to a branch ref, not a tag or immutable commit.
- **Likely purpose:** Consume an in-development bridge directly.
- **Cleanup risk:** Builds can change when the branch changes. Prefer a tag, commit SHA, JSR package, or vendored dependency before stabilization.
- **Note:** The Bridge runtime is owned by the same developer and appears stable, so this is not a high risk, but it is unusual for a project dependency.

## Suggested Cleanup Order

1. **Document intentional runtime contracts first:** streaming limitations, warn-and-preserve rewrite behavior, reasoning modes, and JSON repair modes.
2. **Extract duplicated utilities:** dot-path handling, validation result-to-warning conversion, and common trace/error builders.
3. **Separate strict vs lenient behavior:** strict JSON parse vs model JSON repair, strict provider options vs permissive local-backend compatibility.
4. **Stabilize dependencies:** pin `LuaBridge` immutably and decide whether `OpenAICompatibleTransport` is public/legacy/test-only.
5. **Add mode-level tests before refactors:** local provider option payloads, streaming resume append behavior, Lua hook traces, and conversation rewrite fallback semantics.
