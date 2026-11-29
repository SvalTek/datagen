# WorkflowRuntime — Workflow Orchestration

**File:** `lib/WorkflowRuntime.ts`

## Overview

WorkflowRuntime orchestrates the end-to-end pipeline execution. It sits between
the CLI entry point (`main.ts`) and the `StageExecutionEngine`, managing:

- Pipeline loading and lifecycle
- Streaming record-transform checkpoint/resume
- Depth-limited delegation to child workflows
- Model/provider resolution and stage-engine construction
- Output, report, and progress handling

## Public API

| Export                       | Purpose                                                                     |
| ---------------------------- | --------------------------------------------------------------------------- |
| `executeWorkflowFile(input)` | Loads, validates, executes, reports, and optionally persists a workflow run |
| `ExecuteWorkflowFileInput`   | Pipeline path, CLI overrides, runtime context, and lifecycle controls       |
| `WorkflowRunOverrides`       | Model, provider, completion, output, parallelism, and resume overrides      |
| `WorkflowRunSuccess`         | Execution result, report, output paths, model identity, and timing          |
| `DelegationContext`          | Internal recursion depth and workflow-ancestry state used by child runs     |

## Checkpoint System

- Checkpointing is available for the streaming workflow shape: one
  `record_transform` stage using `conversation_rewrite` over pipeline input
  without stage-level `when` gating. Passing `--resume` or `--checkpoint-every`
  on a non-streaming workflow fails fast.
- Checkpoints and JSONL reconciliations are written atomically (temp file +
  rename).
- The JSON checkpoint records the canonical workflow path, input and output
  paths, stage identifier, next record offset, update time, and validated
  `llmRunsByStage` metadata.
- Resume validates the workflow, stage, input, and output identity, reconciles
  the existing JSONL output to the checkpointed record count, continues from the
  saved input offset, and keeps writing checkpoints even without
  `--checkpoint-every`.
- The default checkpoint path is derived from the pipeline task name. Passing
  `--resume` uses the supplied checkpoint path.
- `ExecuteWorkflowFileInput.pipeline` accepts an already loaded
  `PipelineDocument` to avoid double YAML loading from `main.ts`.
- Provider endpoint fallback isolates `DATAGEN_OPENAI_ENDPOINT` (`openai`) from
  `DATAGEN_OLLAMA_ENDPOINT` / `OLLAMA_HOST` (`ollama`).
- Checkpoints do not serialize completed general-DAG stages, intermediate stage
  outputs, or generated Vibes message history.

## Current Limits

- Checkpoint format is not versioned — schema changes break restore across
  versions
- JSONL reconciliation currently reads the complete output file into memory
- Delegated workflows default to a maximum depth of three and reject ancestry
  cycles

## Dependencies

- `StageExecutionEngine` for per-stage execution
- `PipelineLoader` for YAML loading
- `RunUtils` for shared error serialization, directory creation, and task naming
- `VibesLlmExecutor` and request-specific model configuration for LLM calls
- `CliReporter` for output
