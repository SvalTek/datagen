import type {
  LuaRuntimeOptionsInput,
  StageInput,
} from "../structures/TaskSchema.ts";
import type { CompletionSettings, LlmRunsByStage } from "../lib/llm/types.ts";

export interface LuaStageWarning {
  kind: string;
  message: string;
}

export interface LuaStageInfo {
  kind: string;
  message: string;
}

export interface LuaStageMetric {
  name: string;
  value: number;
}

export interface LuaStageNote {
  kind: string;
  value: unknown;
}

export interface LuaStageDebugEntry {
  label: string;
  value: unknown;
}

export interface LuaStageExecutionContext {
  initialContext?: unknown;
  outputsByStage: Record<string, unknown>;
  stageInput?: unknown;
  stageIdentifier: string;
  stageIndex: number;
  /** Current iteration item when stage runs in iter/record_transform context. */
  currentIterItem?: unknown;
  /** Full pipeline input records array (after offset/limit/remap). */
  pipelineInputRecords?: unknown[];
  /** Stage metadata object (nested alternative to flat stageIdentifier/stageIndex). */
  stage?: { identifier: string; index: number };
  /** LLM execution metadata accumulated before this Lua call. */
  llmRunsByStage?: LlmRunsByStage;
  [key: string]: unknown;
}

export interface LuaLlmRequestResult {
  output: string;
  commit(): void;
}

export interface LuaLlmRequestMeta {
  exampleOffset?: number;
}

export interface ExecuteLuaStageInput {
  stage: StageInput;
  stageIdentifier: string;
  stageIndex: number;
  workflowPath: string;
  context: LuaStageExecutionContext;
  pipelineRuntime?: LuaRuntimeOptionsInput;
  abortSignal?: AbortSignal;
  llmRequest?: (
    prompt: string,
    options?: CompletionSettings,
    meta?: LuaLlmRequestMeta,
  ) => Promise<LuaLlmRequestResult>;
}

export type ExecuteLuaStageResult =
  | {
    ok: true;
    output: unknown;
    warnings: LuaStageWarning[];
    infos: LuaStageInfo[];
    metrics: LuaStageMetric[];
    notes: LuaStageNote[];
    debugEntries: LuaStageDebugEntry[];
    scriptText: string;
    resolvedFilePath?: string;
  }
  | {
    ok: false;
    errorKind:
      | "lua_execution_failed"
      | "lua_invalid_output"
      | "lua_script_load_failed";
    message: string;
    cause?: unknown;
    warnings: LuaStageWarning[];
    infos: LuaStageInfo[];
    metrics: LuaStageMetric[];
    notes: LuaStageNote[];
    debugEntries: LuaStageDebugEntry[];
    scriptText?: string;
    resolvedFilePath?: string;
  };

export interface StageBindingContext {
  context: LuaStageExecutionContext;
  stageIdentifier: string;
  stageIndex: number;
  workflowPath: string;
  runtime: Required<LuaRuntimeOptionsInput>;
  resolvedFilePath?: string;
}

export class LuaDiagnostics {
  readonly warnings: LuaStageWarning[] = [];
  readonly infos: LuaStageInfo[] = [];
  readonly metrics: LuaStageMetric[] = [];
  readonly notes: LuaStageNote[] = [];
  readonly debugEntries: LuaStageDebugEntry[] = [];
}
