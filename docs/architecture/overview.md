# Datagen Architecture Overview

**Project:** Datagen — Deno CLI for YAML-defined LLM dataset pipeline workflows
**License:** GPLv3
**Language:** TypeScript (Deno 2.x)

## System Architecture

```
┌─────────────┐     ┌────────────────┐     ┌──────────────────┐
│  main.ts    │────▶│ PipelineLoader │────▶│ TaskSchema       │
│  (CLI)      │     │  (YAML → AST)  │     │  (Zod validation)│
└─────────────┘     └────────────────┘     └──────────────────┘
                            │
                            ▼
┌─────────────┐     ┌────────────────┐     ┌──────────────────┐
│  CliReporter│◀────│WorkflowRuntime │────▶│ StageValidator   │
│  TxtProgress│     │  (orchestrator)│     │  (17 rule kinds) │
└─────────────┘     └────────────────┘     └──────────────────┘
                            │
                            ▼
              ┌─────────────────────────┐
              │ StageExecutionEngine    │
              │  (DAG → stage dispatch) │
              └─────────────────────────┘
               │       │        │       │
               ▼       ▼        ▼       ▼
        ┌─────────┐ ┌──────┐ ┌────┐ ┌──────────┐
        │ChatSession││Lua    ││HTTP│ │InputDset │
        │(LLM call)││Runtime││Fetch│ │Loader    │
        └─────────┘ └──────┘ └────┘ └──────────┘
```

## Module Dependencies

| Module | Depends On | Purpose |
|---|---|---|
| `main.ts` | WorkflowRuntime, PipelineLoader | CLI entry point, argument parsing |
| `PipelineLoader.ts` | TaskSchema, ObjectPath | YAML loading with import resolution |
| `TaskSchema.ts` | zod | All Zod type definitions for pipeline YAML |
| `StageValidator.ts` | TaskSchema, TextSimilarity | Cross-field validation rules |
| `WorkflowRuntime.ts` | StageExecutionEngine, PipelineLoader, ChatSession | Orchestration + checkpoint |
| `StageExecutionEngine.ts` | ChatSession, LuaStageRuntime, InputDatasetLoader, CliReporter | Stage lifecycle |
| `ChatSession.ts` | TextTemplate, ModelJson | LLM transport (legacy + AI SDK) |
| `ModelJson.ts` | jsonrepair | JSON repair pipeline |
| `ConversationRewrite.ts` | WorkflowRuntime, ChatSession | Record-by-record rewrite |
| `LuaStageRuntime.ts` | LuaBridge | Lua script execution |
| `InputDatasetRemapper.ts` | ObjectPath | Dataset field remapping |
| `ObjectPath.ts` | (none) | Dot-notation path traversal |
| `TextTemplate.ts` | nunjucks | Template rendering with Proxy |
| `CliReporter.ts` | (none) | CLI output formatting |

## Data Flow

1. **YAML Pipeline Definition** → user writes `.yaml` with task/stage/model/dataset definitions
2. **Validation** → `PipelineLoader` parses YAML, `TaskSchema` validates with Zod, `StageValidator` runs 17 rule checks
3. **Orchestration** → `WorkflowRuntime` loads pipeline, resolves checkpoint, expands templates
4. **DAG Resolution** → `StageExecutionEngine` resolves stage dependency graph (topological sort)
5. **Stage Execution** → each stage dispatched to its mode handler (LLM call, Lua script, HTTP fetch, etc.)
6. **Checkpoint** → state serialized after each stage for resume support
7. **Output** → results written to output dataset, progress reported via `CliReporter`/`TxtProgress`

## Validation Pipeline

Pipeline YAML undergoes multi-stage validation:
1. **YAML parse** → structural errors
2. **Zod schema** → type/field validation via `TaskSchema`
3. **Stage validation** → 17 rule kinds including orphan stages, circular deps, name conflicts
4. **Runtime validation** → `ValidationScope` for field-level error context during execution

## Key Design Decisions

- **Dual transport in ChatSession:** Legacy HTTP/SSE for Ollama and KoboldCPP, AI SDK for managed providers — maintains backward compatibility while adding SDK features
- **Proxy-based templates:** `TextTemplate.ts` uses JavaScript `Proxy` to create callable template objects — enables `{{ template.field }}` syntax via Nunjucks
- **Multi-strategy JSON repair:** `ModelJson.ts` chains 7 heuristic strategies to recover malformed LLM output — trades precision for robustness
- **Checkpoint/restore:** JSON-serialized pipeline state enables resume after interruption — critical for long-running dataset generation
