# Cleanup Inventory: Weird, Nonstandard, and Workaround-Looking Areas

> Historical note: entries marked `(removed)` describe the pre-Vibes
> implementation and are kept only as migration archaeology. They are summaries
> with no line references, because the files they describe no longer exist.
> Current model execution lives under `lib/llm/`.

This is a repo archaeology note, not a bug list. A lot of the odd-looking code
appears intentional: compatibility with local OpenAI-compatible servers,
permissive handling of imperfect model output, resumable long-running rewrites,
and Lua scripting hooks. Treat these as cleanup targets that need tests and
migration paths, not obvious deletions.

## High-confidence Duct Tape / Compatibility Layers

### (removed) `lib/ChatSession.ts` transport, reasoning, and SSE layers

- **Status:** Deleted. Replaced by the Vibes-backed `lib/llm/` subsystem.
- **What it covered:** a hand-written OpenAI-compatible HTTP/SSE transport
  (`OpenAICompatibleTransport`) alongside AI SDK providers; vendor-ish
  reasoning-suppression fields for `reasoning_mode: off`; a streaming send path
  used to avoid reasoning leakage; lenient SSE parsing that swallowed malformed
  events; and a `json-array` structured-output mode that unwrapped a surrounding
  array before parsing.
- **Why it is only an archaeology note:** every line reference pointed into a
  deleted file, and the behaviors it described no longer exist. The reasoning
  suppression knobs survive in `lib/llm/model_factory.ts`; the streaming
  leniency and SSE handling are Vibes' concern now.
- **Do not resurrect these line numbers.** Read the current sources instead.

### `lib/ModelJson.ts`: aggressive model JSON repair pipeline

- **Where:** entire file; key helpers at `lib/ModelJson.ts:3`,
  `lib/ModelJson.ts:20`, `lib/ModelJson.ts:92`, `lib/ModelJson.ts:141`,
  `lib/ModelJson.ts:195`, and `lib/ModelJson.ts:302`.
- **What looks weird:** JSON parsing strips markdown fences, extracts balanced
  substrings, merges JavaScript-style concatenated strings, repairs trailing
  multiline `content`/`value` fields, recognizes a simple rewrite object regex,
  and finally uses `jsonrepair`.
- **Likely purpose:** Recover structured output from real LLM responses that
  include prose, fenced code, broken JSON strings, or rewrite-specific malformed
  objects.
- **Cleanup risk:** This is useful duct tape, but it can accept outputs that are
  not truly valid JSON. Any cleanup should distinguish "strict JSON parse" from
  "model-output recovery" and report which repair path was used.

## Workflow Runtime and Execution Oddities

### Streaming/resume only works for one narrow workflow shape

- **Where:** `canUseStreamingRecordTransform` at `lib/WorkflowRuntime.ts:115`,
  streaming decision around `lib/WorkflowRuntime.ts:753`.
- **What looks weird:** Streaming is only enabled for exactly one stage, mode
  `record_transform`, transform kind `conversation_rewrite`, and pipeline input
  source.
- **Likely purpose:** Avoid needing resumable DAG state. Long JSONL rewrite runs
  can stream and checkpoint without storing all prior stage outputs.
- **Cleanup risk:** This is a pragmatic v1 constraint. Broadening it requires a
  real durable execution model, not just loosening the condition.

### Checkpoint and resume consistency checks

- **Where:** `lib/WorkflowRuntime.ts`.
- **Current behavior:** Checkpoints validate canonical workflow path, stage
  identifier, input path, and output JSONL path, reconcile existing JSONL rows
  to the checkpoint offset atomically, and continue writing checkpoints even
  when `--checkpoint-every` is omitted on `--resume`. Passing `--resume` or
  `--checkpoint-every` on non-streaming workflows fails fast.

### Checkpoint writes are tied to processed record count

- **Where:** `writeRunCheckpoint` in `lib/WorkflowRuntime.ts`.
- **What it stores:** `nextRecordOffset = checkpointBaseOffset + processedCount`
  plus `llmRunsByStage`.
- **Assumption:** Assumes one output record per input record and ordered
  processing on the streaming rewrite path.

### Delegated workflows are deliberately sandboxed from parent runtime features

- **Where:** delegation setup in `lib/WorkflowRuntime.ts`, with
  `allowStreaming: false` and `writeArtifacts: false`.
- **Likely purpose:** Prevent nested runs from writing files, resuming, or
  inheriting unrelated CLI options accidentally.

### Shared path & error utilities (`lib/RunUtils.ts`)

- **Where:** `lib/RunUtils.ts` shared by `main.ts` and `lib/WorkflowRuntime.ts`.
- **Current behavior:** Single implementation of `toErrorDetail`,
  `stringifyJson`, `ensureParentDir`, and `resolveTaskName` (no longer
  duplicated).

## Stage Engine Behavior That May Surprise Future Refactors

### Default stage dependencies form an implicit chain

- **Where:** `resolveStageGraph` around `lib/StageExecutionEngine.ts:198`, with
  implicit previous-stage dependency at `lib/StageExecutionEngine.ts:217`.
- **What looks weird:** A stage without explicit `dependsOn` depends on the
  immediately previous stage.
- **Likely purpose:** Preserve original linear pipeline semantics while allowing
  DAG branches.
- **Cleanup risk:** This is important compatibility behavior. A DAG cleanup must
  keep this or require a schema version migration.

### Missing `when` paths silently skip stages unless `strict: true`

- **Where:** `evaluateStageWhen` in `lib/StageExecutionEngine.ts`.
- **Behavior:** Path lookup misses skip by default; `when.strict: true` returns
  a structured failed-stage result (`stageExecutionError`) with the stage
  failure reported cleanly.

### `runWithConcurrency` stops scheduling after first error, but in-flight work may finish

- **Where:** `runWithConcurrency` at `lib/StageExecutionEngine.ts:494`.
- **What looks weird:** Uses shared `nextIndex` and `firstError` without
  cancellation.
- **Likely purpose:** Simple bounded concurrency without adding abort plumbing.
- **Cleanup risk:** Side effects can still complete after first failure. Mostly
  safe for model calls and pure transforms, less safe if stages gain external
  writes.

### Authorization errors inside record rewrites are treated specially

- **Where:** `isAuthorizationFailure` at `lib/StageExecutionEngine.ts:338`,
  warning filtering at `lib/StageExecutionEngine.ts:2023`, fatal promotion at
  `lib/StageExecutionEngine.ts:2151`.
- **What looks weird:** Rewrite warnings are usually nonfatal, but auth-looking
  `model_call_failed` warnings are converted into a failed stage.
- **Likely purpose:** Avoid continuing a long rewrite run where every record
  would fall back to original content because credentials are bad.
- **Cleanup risk:** String-matching error messages is fragile. A typed provider
  error classification would be cleaner.

### Iter mode omits array outputs from prior context

- **Where:** `nonArrayPriorStageOutputs` at `lib/StageExecutionEngine.ts:2319`.
- **What looks weird:** For each iter item, prior stage outputs are filtered so
  array outputs are not included wholesale, except the current item from the
  previous array.
- **Likely purpose:** Prevent every item prompt from receiving the entire source
  array, reducing prompt size and confusion.
- **Cleanup risk:** Useful optimization, but it changes context shape between
  batch and iter modes. Document it clearly before refactoring prompt
  construction.

### Lua and record_transform duplicate similar validation plumbing

- **Where:** Lua handling around `lib/StageExecutionEngine.ts:1478`; record
  transform handling around `lib/StageExecutionEngine.ts:1809`.
- **What looks weird:** Similar constrain/validate/warn/fail trace construction
  appears in several branches.
- **Likely purpose:** Modes evolved separately.
- **Cleanup risk:** Good candidate for extraction, but only after preserving
  trace fields like `luaScriptSnapshot`, `subtraces`, validation issues, and
  warning behavior.

## Conversation Rewrite Duct Tape

### Conversation rewrite preserves records on many failures

- **Where:** `rewriteConversationRecord` starts at
  `lib/ConversationRewrite.ts:721`; missing paths and invalid shapes return
  warnings rather than failing.
- **What looks weird:** Missing conversations path, invalid conversations
  arrays, invalid turns, preprocess/postprocess failures, and final rewrite
  failures often leave the original record/turn in place.
- **Likely purpose:** Long dataset rewrite jobs should produce usable output and
  report per-turn problems instead of aborting immediately.
- **Cleanup risk:** This is intentional resilience. If strict mode is added,
  keep warn-and-preserve as the default for bulk dataset repair.

### Historical pre-Vibes rewrite prompt assembly (removed)

- The former rewrite path combined `buildConversationRewriteInstructionPrompt`,
  `addPriorConversationTurnsToSession`, and `buildConversationRewritePrompt`.
- Those functions were removed during the Vibes migration. Current rewrite calls
  use the shared `lib/llm/context_compiler.ts` path, with prior dataset turns
  represented as role-bearing messages and the current target in the final user
  prompt.
- This entry is retained only to explain the older cleanup concern; it is not a
  description of current code or an outstanding deletion.

### Lua turn preprocess/postprocess use `runTurnLuaHook`

- **Where:** `runTurnLuaHook` in `lib/ConversationRewrite.ts`.
- **Behavior:** Executes `turnPreprocess` and `turnPostprocess` hooks using the
  caller's real `stageIndex` and threads `abortSignal` cleanly without
  clobbering unrelated `content` properties when `contentField !== "content"`.

### Validation uses synthetic `content` regardless of configured content field

- **Where:** validation object around `lib/ConversationRewrite.ts:943`.
- **What looks weird:** The validated turn is spread, then
  `content: targetContentAfterPostprocess` is added even if
  `transform.contentField` is something like `value`.
- **Likely purpose:** Validators can use a stable `content` path independent of
  dataset schema.
- **Cleanup risk:** This is convenient but surprising. It may shadow a real
  `content` field or diverge from the configured `contentField`.

### Retry feedback only applies to selected rewrite failures

- **Where:** `isRewriteRetryEligible` at `lib/ConversationRewrite.ts:331`,
  feedback building around `lib/ConversationRewrite.ts:1014` and
  `lib/ConversationRewrite.ts:1038`.
- **What looks weird:** Empty output and validator mismatch retry; model call
  failures do not retry here.
- **Likely purpose:** Avoid retrying transport/auth errors while allowing
  model-quality correction.
- **Cleanup risk:** If transient provider errors should retry, this policy needs
  typed error kinds and backoff.

### `normalizeRewriteOutput` strips only a full outer fence

- **Where:** `lib/ConversationRewrite.ts:520`.
- **What looks weird:** It removes markdown fences only when the whole output is
  fenced.
- **Likely purpose:** Clean common "`text ...`" model output while preserving
  literal content.
- **Cleanup risk:** More aggressive stripping could corrupt legitimate rewritten
  content.

## Lua Runtime Bridge

### Lua runtime injects a wrapper script around every stage

- **Where:** `wrappedScript` at `lib/LuaStageRuntime.ts:1081`.
- **What looks weird:** The user script is wrapped in a generated function,
  async JS LLM calls are exposed as Lua sync-looking calls via `:await()`, and
  globals are rebound.
- **Likely purpose:** Hide async bridge mechanics and present a simple Lua API.
- **Cleanup risk:** Syntax errors and line numbers may point into the wrapper,
  not the user's script. If debugging Lua gets harder, source mapping or clearer
  error decoration would help.

### Hardened Lua sandbox & modular bindings

- **Where:** `lib/LuaStageRuntime.ts` and `lbindings/*.ts`.
- **Behavior:** `LUA_HARDEN_SANDBOX_SCRIPT` strips `debug`, `io`, `dofile`,
  `loadfile`, `package.loadlib`, `os.execute`, and `os.exit` after init, clones
  context via `structuredClone`, and delegates namespaces through `lbindings/`.

### Remote pinned commit for `LuaBridge`

- **Where:** `deno.jsonc` import `"LuaBridge"` (pinned to commit hash
  `a684a62...`).
- **Status:** Pinned immutably in `deno.jsonc`; keep standard library imports on
  `jsr:@std/*@^1`.

### `lib/ObjectPath.ts`: dot-path utilities without arrays or escaped dots

- **Where:** `lib/ObjectPath.ts`, shared by schema validators, remappers, and
  Lua `Object` helpers.
- **Behavior:** Simple `.` object-key traversal blocking `__proto__`,
  `constructor`, and `prototype` segments with `Object.hasOwn` guards.

### `lib/TextTemplate.ts`: callable async template engine

- **Where:** `lib/TextTemplate.ts`, used by `lbindings/prompt.ts`
  (`Prompt.render`).
- **Behavior:** Single-pass tokenizer supporting `{name}`, `$N`, and `${...}`,
  async values, callable proxies, and CRLF-safe edge trimming.

### `Taskfile.yml`

- **Where:** `Taskfile.yml` (`task install`, `task uninstall`,
  `task reinstall`).

## Suggested Cleanup Order

1. **Document intentional runtime contracts first:** streaming limitations,
   warn-and-preserve rewrite behavior, reasoning modes, and JSON repair modes.
2. **Extract duplicated utilities:** dot-path handling, validation
   result-to-warning conversion, and common trace/error builders.
3. **Separate strict vs lenient behavior:** strict JSON parse vs model JSON
   repair, strict provider options vs permissive local-backend compatibility.
4. **Stabilize dependencies:** pin `LuaBridge` immutably. It is pinned to a
   commit hash today, and a newer upstream release is worth evaluating for its
   additional capabilities.
5. **Add mode-level tests before refactors:** local provider option payloads,
   streaming resume append behavior, Lua hook traces, and conversation rewrite
   fallback semantics.
