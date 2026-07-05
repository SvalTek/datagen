# WorkflowRuntime — Workflow Orchestration

**File:** `lib/WorkflowRuntime.ts` (1,182 lines)

## Overview

WorkflowRuntime orchestrates the end-to-end pipeline execution. It sits between the CLI entry point (`main.ts`) and the `StageExecutionEngine`, managing:
- Pipeline loading and lifecycle
- Checkpoint/restore persistence
- Delegation to sub-pipelines
- Template-stage expansion
- Progress reporting

## Key Functions

| Function | Purpose |
|---|---|
| `runPipeline(taskFile)` | Main entry — loads pipeline, runs stages, handles errors |
| `loadPipeline(path)` | Loads YAML, validates schema, resolves imports |
| `checkpointSave(state)` | Serializes pipeline state to checkpoint file |
| `checkpointRestore()` | Loads previous checkpoint and resumes from last completed stage |
| `delegateTo(task, context)` | Runs a sub-pipeline (used for `delegate` mode stages) |
| `expandTemplateStages(pipeline)` | Resolves template-stage references |


## Checkpoint System
- Serializes pipeline state (completed stages, intermediate records) to JSON
- Supports resume on interruption — skips completed stages
- Checkpoint file path derived from pipeline name

## Known Issues
- **Code duplication:** `ensureParentDir()` and `resolveTaskName()` are identical copies of functions in `main.ts`
- No unit tests — only covered indirectly via `Main_test.ts` integration tests
- Checkpoint format is not versioned — schema changes break restore across versions
- Delegation creates nested runtime instances with no depth limit

## Dependencies
- `StageExecutionEngine` for per-stage execution
- `PipelineLoader` for YAML loading
- `ChatSession` for LLM calls
- `CliReporter` for output
