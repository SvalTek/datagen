# Datagen Architecture Overview

**Project:** Datagen — Deno CLI for YAML-defined LLM dataset pipeline workflows
**License:** GPLv3 **Language:** TypeScript (Deno 2.x)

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
        ┌──────────┐ ┌──────┐ ┌──────────┐
        │LLM Agents│ │Lua   │ │InputDset │
        │(Vibes)   │ │Runtime│ │Loader    │
        └──────────┘ └──────┘ └──────────┘
```

## Module Dependencies

| Module                     | Depends On                                               | Purpose                                           |
| -------------------------- | -------------------------------------------------------- | ------------------------------------------------- |
| `main.ts`                  | WorkflowRuntime, PipelineLoader                          | CLI entry point, argument parsing                 |
| `PipelineLoader.ts`        | TaskSchema, ObjectPath                                   | YAML loading with import resolution               |
| `TaskSchema.ts`            | zod                                                      | All Zod type definitions for pipeline YAML        |
| `StageValidator.ts`        | TaskSchema, TextSimilarity                               | Cross-field validation rules                      |
| `WorkflowRuntime.ts`       | StageExecutionEngine, PipelineLoader, `llm/`             | Orchestration + checkpoint                        |
| `StageExecutionEngine.ts`  | `llm/`, LuaStageRuntime, InputDatasetLoader, CliReporter | Stage lifecycle                                   |
| `llm/context_compiler.ts`  | StageTemplate, TaskSchema                                | Semantic prompt and message compilation           |
| `llm/generated_history.ts` | Vibes SDK                                                | Scoped generated-message retention and trimming   |
| `llm/executor.ts`          | Vibes SDK, model factory                                 | Stable model execution boundary                   |
| `llm/agents/*`             | LLM executor                                             | Purpose-specific stage, text, and rewrite Agents  |
| `ModelJson.ts`             | jsonrepair                                               | JSON repair pipeline                              |
| `ConversationRewrite.ts`   | conversation rewrite Agent                               | Record-by-record rewrite                          |
| `LuaStageRuntime.ts`       | LuaBridge, lbindings                                     | Per-execution Lua lifecycle and output validation |
| `lbindings/*`              | LuaBinder, ObjectPath, TextTemplate                      | Purpose-specific Lua namespaces                   |
| `InputDatasetRemapper.ts`  | ObjectPath                                               | Dataset field remapping                           |
| `ObjectPath.ts`            | (none)                                                   | Dot-notation path traversal                       |
| `TextTemplate.ts`          | (none)                                                   | Async placeholder rendering for Lua prompts       |
| `StageTemplate.ts`         | nunjucks                                                 | Stage and prompt-block rendering                  |
| `CliReporter.ts`           | (none)                                                   | CLI output formatting                             |

## Data Flow

1. **YAML Pipeline Definition** → user writes `.yaml` with
   task/stage/model/dataset definitions
2. **Validation** → `PipelineLoader` parses YAML, `TaskSchema` validates with
   Zod, `StageValidator` runs 17 rule checks
3. **Orchestration** → `WorkflowRuntime` loads pipeline and resolves checkpoints
4. **DAG Resolution** → `StageExecutionEngine` resolves stage dependency graph
   (topological sort)
5. **Stage Execution** → each stage is dispatched as `batch`, `iter`,
   `record_transform`, `workflow_delegate`, or `lua`
6. **Prompt compilation** → model calls become an agent contract, workflow
   instructions and demonstrations, structured turns, and a final current task
7. **Checkpoint** → streaming record transforms serialize resumable record
   progress and LLM metadata
8. **Output** → results written to output dataset, progress reported via
   `CliReporter`/`TxtProgress`

## Validation Pipeline

Pipeline YAML undergoes multi-stage validation:

1. **YAML parse** → structural errors
2. **Zod schema** → type/field validation via `TaskSchema`
3. **Stage validation** → 17 rule kinds including orphan stages, circular deps,
   name conflicts
4. **Runtime validation** → `ValidationScope` for field-level error context
   during execution

## Key Design Decisions

- **Vibes-backed LLM boundary:** Datagen owns stable request/result types while
  purpose-specific Vibes Agents own model execution, structured output,
  streaming, and conversational history. Only Ollama and OpenAI-compatible
  endpoints are supported.
- **Graphs are capability-driven:** no current Datagen workflow is forced into a
  Vibes Graph. A graph belongs in `lib/llm/graphs/` only when a concrete
  multi-agent flow requires one.
- **History stays semantic:** examples are Agent instructions; source and
  synthetic conversation context stays as role-bearing messages; generated
  history is opt-in, sequential, scoped, trimmed, and private.
- **Prompt rendering:** `StageTemplate.ts` uses Nunjucks for workflow fields.
  `TextTemplate.ts` resolves `{name}` / `$N` placeholders asynchronously for
  `Prompt.render` and uses JavaScript `Proxy` for callable template objects.
- **Multi-strategy JSON repair:** `ModelJson.ts` chains 7 heuristic strategies
  to recover malformed LLM output — trades precision for robustness
- **Checkpoint/restore:** JSON-serialized pipeline state enables resume after
  interruption — critical for long-running dataset generation
