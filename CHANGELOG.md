# Changelog

## [Unreleased]

### Added
- Initial project scaffolding — Deno CLI for YAML-defined LLM dataset pipeline workflows
- Zod-based schema definitions in `structures/TaskSchema.ts` (1,081 lines) covering pipeline, task, stage, model configuration, dataset, and output definitions
- Pipeline loading and validation via `lib/PipelineLoader.ts` with YAML import resolution
- Stage validation engine `lib/StageValidator.ts` with 17 rule kinds, scoped pattern matching, and similarity checks
- Workflow orchestration runtime `lib/WorkflowRuntime.ts` with checkpoint/restore, delegation, and template-stage expansion
- Stage execution engine `lib/StageExecutionEngine.ts` supporting 10 modes: llm, iter, batch, record_transform, lua, agent, delegate, fetch_url, embed, merge
- LLM chat transport `lib/ChatSession.ts` with dual support for legacy HTTP/SSE (Ollama, KoboldCPP) and AI SDK (OpenAI, Anthropic, Google)
- Lua bridge runtime `lib/LuaStageRuntime.ts` for executing Lua scripts within pipelines
- Multi-strategy JSON repair pipeline `lib/ModelJson.ts` (7 strategies with jsonrepair fallback)
- Record-by-record conversation rewrite engine `lib/ConversationRewrite.ts` with retry and validation loops
- Text templating via `lib/TextTemplate.ts` using Nunjucks with callable Proxy objects
- Input dataset loading and remapping (`lib/InputDatasetLoader.ts`, `lib/InputDatasetRemapper.ts`) with prefixed_string_array and alpaca strategies
- CLI reporting (`lib/CliReporter.ts`, `lib/TxtProgress.ts`) and retry feedback (`lib/RetryFeedback.ts`)
- Object path traversal utilities (`lib/ObjectPath.ts`) supporting triple-dot and bracket notation
- Validation scoping (`lib/ValidationScope.ts`) for field-level error context
- 18 test files with 2 opt-in live LLM integration tests
- Documentation: CLI reference, workflow reference, Lua stage reference, and example pipelines

### Changed
- (None — initial release)

### Fixed
- (None — initial release)

### Security
- Lua script execution from YAML pipelines — currently runs with no sandboxing
- Nunjucks template rendering without sandboxing
- Pipeline YAML imports resolve local files with no path traversal protection

