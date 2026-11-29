# LLM subsystem

**Files:** `lib/llm/`

## Overview

Datagen exposes a small, stable execution boundary backed by Vibes Agents.
Workflow orchestration, retry feedback, validators, checkpoints, Lua, dataset
I/O, and reports remain Datagen responsibilities.

## Core types

| Type                      | Purpose                                                         |
| ------------------------- | --------------------------------------------------------------- |
| `LlmExecutor`             | Text, structured, and streaming execution contract              |
| `LlmTextRequest`          | Agent/model/prompt/settings for a text run                      |
| `LlmStructuredRequest<T>` | Text request plus Zod schema and Vibes output mode              |
| `LlmRunResult<T>`         | Generated value plus normalized run metadata                    |
| `LlmRunMetadata`          | IDs, usage, tool metadata, model identity, and call coordinates |
| `LlmRunsByStage`          | Ordered per-stage run sidecar and usage totals                  |

## Agents

| Agent                      | Use                                                     |
| -------------------------- | ------------------------------------------------------- |
| `StageGenerationAgent`     | Batch and iter stages, with optional constrained output |
| `ConversationRewriteAgent` | Record rewrite with explicit per-record message history |
| `TextGenerationAgent`      | Lua `LLM.*` helpers and simple text generation          |

`VibesLlmExecutor` is the only module that directly constructs and runs Vibes
Agents. Every Agent uses `maxRetries: 0`; Datagen's existing retry and validator
loop remains authoritative.

## Providers

- `openai` means any OpenAI-compatible API. Endpoints are normalized to `/v1` by
  default while preserving explicit non-`/v1` API paths (such as
  `/v1beta/openai` or `/v4`) and query parameters, stripping trailing
  `/chat/completions` or `/chat` segments.
- `ollama` uses `ollama-ai-provider-v2`. Endpoints are normalized to `/api`
  preserving query parameters, forwarding `apiKey` as an `Authorization: Bearer`
  header, and mapping `max_tokens`, `temperature`, and `top_p` into Ollama
  options.
- `reasoningMode: "off"` omits all reasoning/vendor keys;
  `reasoningMode: "openai"` forwards top-level `reasoning: { enabled }`.

The model factory forwards standard sampling settings through Vibes
`modelSettings` and backend-specific options through AI SDK provider options,
and `LlmRequestBase` supports `abortSignal` and `timeoutMs` alongside recursive
`isAuthorizationError` classification.

## Structured output

Constrained stages convert `constrain` declarations to Zod and use Vibes
`native`, `tool`, or `prompted` output mode. Non-object roots are privately
enveloped as `{ value: ... }` and unwrapped before returning the stage value.
Native JSON/schema failures are normalized to `LlmStructuredOutputError`, with
the rejected text and usage metadata, so Datagen's configured correction retries
can handle them. Provider and transport errors retain their original identity.
Unconstrained stages return text. Lua JSON helpers use text Agents followed by
Datagen's JSON parsing and repair.

Provider termination reasons are retained as `finishReason` and
`rawFinishReason` in run metadata. A response ending with `length` throws
`LlmTruncatedOutputError`, carrying the partial output and usage metadata,
before it can be accepted as text or structured output. This also applies to
streaming. Batch, iter, and conversation-rewrite stages can retry these failures
when correction retries are enabled. An exhausted rewrite preserves its original
turn and emits a `model_output_truncated` warning.

## Metadata and history

Completed calls append JSON-safe metadata to `result.llmRunsByStage`. This
sidecar is available to later templates, `when` paths, Lua, reports, repeat
aggregation, and streaming checkpoints.

`vibesRunId`, `validationRetryCount`, and `toolMetadata` are optional and are
omitted on streamed runs. Vibes' `StreamResult` exposes no run identity, retry
count, or tool metadata, and its event stream carries none of them either, so
Datagen omits these rather than synthesizing values the SDK never reported.
Treat an absent `toolMetadata` as "no tools ran". `validationRetryCount` is `0`
on every non-streamed run in practice, because Datagen builds every Agent with
`maxRetries: 0` and owns the retry loop itself.

`context_compiler.ts` builds four semantic inputs for every model call:

- Datagen's agent-specific `systemPrompt`, with workflow `stage.system` appended
- the agent's standing operating contract as Agent instructions
- structured source, synthetic, or generated message history
- a final user prompt carrying `<context>`, `<examples>`, `<rules>`,
  `<instructions>`, `<previous_attempt>`, and ending with `<input>` or
  `<target_turn>`

`generated_history.ts` retains full successful Vibes result messages only when
`includeHistory` is enabled. `trimHistoryPreservingCurrentTurn` trims history to
`maxHistoryTokens`, half the resolved `numCtx`, or `4096`, always preserving
system messages and the current user prompt while avoiding orphaned leading
assistant turns; stored history per controller is capped at 200 messages.
`priorTurns` additionally bounds the accumulated history sent on every call,
including an explicit zero to send no historical messages. Stage-generation
retries commit history only after parsing and validation succeed. Lua text,
JSON, and object helpers likewise commit only after their helper-level output
contract succeeds, so failed helper retries remain fresh.

The public `LlmExecutor` returns only `LlmRunResult<T>` (`output` and
`metadata`). Transcript-bearing Vibes results are confined to the internal Agent
executor capability. Agent modules expose an opaque history-commit operation to
the workflow runtime instead of raw messages. Transcripts are not persisted into
datasets, reports, or `llmRunsByStage`.

Generated history is not persisted. The controller is an in-memory accumulator
scoped to one stage execution, and checkpoints carry only the JSON-safe
`llmRunsByStage` metadata. The current streaming checkpoint path is
`conversation_rewrite`, which rejects generated history, so no checkpoint format
needs to carry a transcript today.
