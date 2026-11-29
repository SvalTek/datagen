# PipelineLoader — YAML Loading and Validation

**File:** `lib/PipelineLoader.ts`

## Overview

Loads pipeline YAML files from disk, parses them with `@std/yaml`, and validates
the parsed document against `PipelineDocumentSchema` in
`structures/TaskSchema.ts`.

## Key Exports

| Export                        | Purpose                                                           |
| ----------------------------- | ----------------------------------------------------------------- |
| `PipelineParseError`          | Error thrown with parse details when YAML syntax fails            |
| `PipelineValidationError`     | Error thrown with field paths when `PipelineDocumentSchema` fails |
| `parsePipelineYaml(yamlText)` | Parses a YAML string and validates it against `TaskSchema`        |
| `loadPipelineFromFile(path)`  | Reads a YAML file from disk and delegates to `parsePipelineYaml`  |

## Testing

- Tested via `tests/PipelineLoader_test.ts`
- Covers YAML syntax errors (`PipelineParseError`), strict schema rejection,
  mode/field coherence rules, and constrain validation
