# TaskSchema — Pipeline YAML Schema Definitions

**File:** `structures/TaskSchema.ts` (1,081 lines)

## Overview

Defines the complete Zod schema for pipeline YAML files. Every pipeline definition, stage configuration, model setting, dataset specification, and output format is validated against these types before execution.

## Core Types

| Type | Description |
|---|---|
| `TaskDefinition` | Root pipeline type — task name, stages, model defaults, datasets, output |
| `Stage` | Individual stage — name, mode, dependencies, model config, type-specific params |
| `ModelConfig` | LLM provider settings — endpoint, parameters, format instructions |
| `Dataset` | Input dataset — loader type, path, format |
| `OutputConfig` | Output — format, path, write mode |

## Stage Mode Schemas

Each stage mode has specific validation:
- `llm` — model config, prompt template, stop conditions
- `iter` — input field reference, sub-stage definitions
- `batch` — concurrency, batch size, sub-stages
- `lua` — lua script path/inline code, function entry point
- `agent` — tools, max steps, model config
- `delegate` — target task file, context mapping
- `fetch_url` — URL template, response handling
- `embed` — model config, input field, output field
- `merge` — source datasets, merge strategy

## Known Issues
- Uses `as any` in `superRefine` for type gymnastics around discriminated unions
- 1,081 lines is large for a pure schema file — could split into sub-schemas per concern
- `metadata` field typed loosely as `Record<string, unknown>` in some spots

## Dependencies
- `zod` — runtime type validation and parsing
