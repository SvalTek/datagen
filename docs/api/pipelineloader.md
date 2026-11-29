# PipelineLoader — YAML Loading and Import Resolution

**File:** `lib/PipelineLoader.ts`

## Overview

Loads pipeline YAML files from disk, resolves cross-file imports (`import` field
in pipeline definitions), and passes the result through Zod schema validation.

## Key Functions

| Function                            | Purpose                                                         |
| ----------------------------------- | --------------------------------------------------------------- |
| `loadPipeline(filePath)`            | Loads a single pipeline YAML file, validates against TaskSchema |
| `resolveImports(pipeline, baseDir)` | Resolves `import` references to sibling pipeline files          |
| `mergePipelines(base, imported)`    | Deep-merges imported pipeline definitions into base             |

## Import Resolution

- Relative paths resolved from the importing file's directory
- Supports `import: ./path/to/pipeline.yaml` syntax
- Circular import detection via visited-set tracking

## Known Issues

- No path traversal protection on import paths
- No post-validation processing of pipeline definitions
- Import merge is a shallow merge — nested scope configuration may not compose
  correctly
- Error messages for malformed YAML reference raw file/line positions (no
  friendly wrapper)

## Testing

- Tests via `PipelineLoader_test.ts`
- Covers import resolution and basic validation
