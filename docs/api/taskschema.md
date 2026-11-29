# TaskSchema — Pipeline YAML Schema Definitions

**File:** `structures/TaskSchema.ts`

## Overview

Defines the Zod schemas and TypeScript types for Datagen pipeline YAML. The
loader validates documents strictly, so removed fields, unknown keys, invalid
mode-specific blocks, and incompatible history settings fail before execution.

## Core types

| Type                   | Description                                                                    |
| ---------------------- | ------------------------------------------------------------------------------ |
| `PipelineDocument`     | Top-level provider, model, input, output, repeat, and stage configuration      |
| `Stage`                | One `batch`, `iter`, `record_transform`, `workflow_delegate`, or `lua` stage   |
| `StagePromptTemplates` | Optional Nunjucks replacements for system, instructions, and final-user blocks |
| `SyntheticHistoryTurn` | Workflow-authored `system`, `user`, or `assistant` message                     |
| `ConstrainSchemaNode`  | Declarative schema converted to Zod for constrained Agent output               |
| `StageValidate`        | Post-generation validation rules and failure policy                            |
| `PipelineInput`        | JSON/JSONL loading, slicing, streaming, and remapping                          |

## Prompt and history fields

| Field              | Behavior                                                             |
| ------------------ | -------------------------------------------------------------------- |
| `system`           | Workflow guidance appended to the Vibes Agent `systemPrompt`         |
| `instructions`     | Required task text placed near the end of the final user prompt      |
| `context`          | Authored non-conversational context in the final user prompt         |
| `history`          | Synthetic role-bearing messages; invalid for conversation rewrites   |
| `examples`         | Labelled demonstrations in the final user prompt, never history      |
| `promptTemplates`  | Complete per-block template overrides                                |
| `includeHistory`   | Opt-in generated Agent history within one sequential stage execution |
| `maxHistoryTokens` | Positive trimming budget, valid only with `includeHistory`           |

`history` and `includeHistory` are both rejected for `conversation_rewrite`.
History-enabled `iter` stages are rejected only when the effective worker count
(the lower of stage parallelism and the CLI global cap) is greater than one.
`includeHistory` is also rejected on `batch` stages, which make a single model
call and have no prior turn to accumulate.

See [Workflow Reference](../workflow-reference.md) for every field and its
runtime behavior.

## Dependencies

- `zod` for runtime parsing and validation
