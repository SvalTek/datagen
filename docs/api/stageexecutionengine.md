# StageExecutionEngine — Stage Lifecycle

**File:** `lib/StageExecutionEngine.ts`

## Overview

Resolves the Datagen stage DAG, evaluates conditions, dispatches the five stage
modes, collects traces/warnings/metadata, and stops dependency chains after a
failure.

## Stage modes

| Mode                | Description                                                  |
| ------------------- | ------------------------------------------------------------ |
| `batch`             | One stage-generation Agent call for the resolved input       |
| `iter`              | One stage-generation Agent call per dependency-array item    |
| `record_transform`  | Conversation rewrite over dataset records                    |
| `workflow_delegate` | Run a child Datagen workflow                                 |
| `lua`               | Execute deterministic Lua, optionally calling the text Agent |

## LLM execution

`batch` and `iter` compile context through `llm/context_compiler.ts` and call a
`StageGenerationAgent`. Constrained stages use Vibes structured output
(`native`, `tool`, or `prompted`); unconstrained stages return text as-is.
Datagen owns retry handling (for `batch`, `iter`, and `record_transform`),
semantic validation, feedback, trace construction, `when.strict` error
reporting, abort cancellation, and metadata aggregation.

An `iter` stage with `includeHistory: true` uses one
`GeneratedHistoryController` across its ordered items. It commits messages only
after the logical call has passed parsing and validation. Ordinary iter calls
remain isolated.

Lua keeps the public `LLM.*` surface unchanged. A history-enabled Lua stage
retains successful interactions across its sequential helper calls without
injecting the Lua stage's descriptive `instructions` into each raw Lua prompt.

## Concurrency

`iter` and `record_transform` use the stage worker count capped by the CLI
parallelism setting. Generated history requires sequential execution and is
rejected for `iter` only when that capped, effective worker count is greater
than one.

Streaming checkpoint/resume is coordinated by `WorkflowRuntime`; it is not
general per-stage checkpointing.
