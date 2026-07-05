# StageExecutionEngine — Stage Lifecycle

**File:** `lib/StageExecutionEngine.ts` (~1,000 lines)

## Overview

StageExecutionEngine is the core runtime that resolves the stage DAG and executes each stage according to its mode. It manages concurrency, checkpoint/restore, and progress reporting.

## Stage Modes

| Mode | Description |
|---|---|
| `llm` | LLM completion via ChatSession |
| `iter` | Iterate over input fields, run sub-stages per value |
| `batch` | Batch-process records with configurable concurrency |
| `record_transform` | Transform each record via field mapping expressions |
| `lua` | Execute Lua script via LuaStageRuntime |
| `agent` | Tool-calling agent loop via ChatSession |
| `delegate` | Delegate to a sub-pipeline (sibling task file) |
| `fetch_url` | HTTP fetch a URL per record |
| `embed` | Generate embeddings via ChatSession |
| `merge` | Merge multiple input datasets |

## Key Functions

### `executeStages()` (lines 937–2498, 1,561 lines)
The main execution orchestrator. Handles:
- Dependency graph resolution and DAG ordering
- Concurrency control via shared work-queue
- Checkpoint save/restore between stages
- Mode-specific dispatch for all 10 modes
- Streaming output to `CliReporter`
- Error collection and first-error-stop semantics

### `callStageOnce()` (lines 565–853, 288 lines)
Per-stage dispatch that routes to the handler for the stage's mode. Contains the mode switch logic and pre/post-processing common to all modes.

## Concurrency Model
- Work-queue with configurable concurrency limit
- First-error-stop: when any stage fails, remaining stages are cancelled
- **Limitation:** In-flight operations are not cancelled upon error — they complete before shutdown
- **Limitation:** No timeout enforcement for individual stage execution

## Known Issues
- `executeStages()` at 1,561 lines is the single largest function in the codebase — mixes DAG resolution, dispatch, checkpointing, streaming, and error handling
- `callStageOnce()` at 288 lines should be decomposed into per-mode handler functions
- No cancellation signal propagation to in-flight ChatSession or Lua calls

## Testing
- Tests via `StageExecutionEngine_test.ts`
- Covers DAG topological sort, deadlock detection
- No concurrency race condition tests
