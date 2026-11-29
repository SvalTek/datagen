import { VibesLlmExecutor } from "./llm/executor.ts";
import type { LlmAgentExecutor } from "./llm/internal_types.ts";
import {
  STAGE_GENERATION_INSTRUCTIONS,
  STAGE_GENERATION_SYSTEM,
  StageGenerationAgent,
} from "./llm/agents/stage_generation_agent.ts";
import {
  TEXT_GENERATION_INSTRUCTIONS,
  TEXT_GENERATION_SYSTEM,
  TextGenerationAgent,
} from "./llm/agents/text_generation_agent.ts";
import { ConversationRewriteAgent } from "./llm/agents/conversation_rewrite_agent.ts";
import type {
  CompletionSettings,
  LlmModelConfig,
  LlmRunMetadata,
  LlmRunsByStage,
} from "./llm/types.ts";
import {
  addLlmUsage,
  isAuthorizationError,
  isAuthorizationFailure,
  isLlmStructuredOutputError,
  LlmTruncatedOutputError,
  ZERO_LLM_USAGE,
} from "./llm/types.ts";
import type {
  LuaRuntimeOptionsInput,
  StageInput,
  StructuredOutputMode,
} from "../structures/TaskSchema.ts";
import { constrainToZodSchema } from "./ConstrainToZod.ts";
import type { z } from "zod";
import {
  type ConversationRewriteResult,
  type ConversationRewriteWarning,
  rewriteConversationRecord,
} from "./ConversationRewrite.ts";
import {
  validateStageValue,
  type ValidationIssue,
  type ValidationResult,
} from "./StageValidator.ts";
import {
  buildRetryFeedbackAppendix,
  type RetryFailureKind,
} from "./RetryFeedback.ts";
import { getValueAtPath } from "./ObjectPath.ts";
import { executeLuaStage } from "./LuaStageRuntime.ts";
import {
  compileLlmContext,
  prepareStageExamples,
} from "./llm/context_compiler.ts";
import {
  GeneratedHistoryController,
  resolveHistoryTokenBudget,
} from "./llm/generated_history.ts";
import { isAbortError } from "./RunUtils.ts";

export type StageExecutionErrorKind =
  | "invalid_iter_input"
  | "invalid_record_transform_input"
  | "delegated_workflow_failed"
  | "lua_execution_failed"
  | "lua_invalid_output"
  | "lua_script_load_failed"
  | "constrain_mismatch"
  | "validator_mismatch"
  | "model_call_failed"
  | "model_output_truncated"
  | "interrupted";

export interface StageExecutionError {
  kind: StageExecutionErrorKind;
  stageIdentifier: string;
  stageIndex: number;
  message: string;
  retryable: boolean;
  rawModelOutput?: string;
  cause?: unknown;
}

export interface StageExecutionTrace {
  repeatIndex?: number;
  stageIdentifier: string;
  stageIndex: number;
  stageStatus?: "executed" | "skipped" | "blocked";
  attempt?: number;
  maxAttempts?: number;
  promptSnapshot: string;
  inputContextSnapshot: {
    initialContext?: unknown;
    currentIterItem?: unknown;
    stageInput?: unknown;
    priorStageOutputs: Array<{
      stageIdentifier: string;
      output: unknown;
    }>;
  };
  rawModelOutput?: string;
  parsedJsonOutput?: unknown;
  validationIssues?: ValidationIssue[];
  subtraces?: unknown[];
  delegatedRun?: {
    workflowPath: string;
    resolvedWorkflowPath: string;
    ok: boolean;
    durationMs: number;
    childModel?: string;
    childProvider?: string;
    childEndpoint?: string;
    childStageStatuses: Record<string, "executed" | "skipped" | "blocked">;
    childWarningsCount: number;
    childTraces: StageExecutionTrace[];
  };
  luaScriptSnapshot?: string;
  luaScriptPath?: string;
  luaInfos?: Array<{ kind: string; message: string }>;
  luaMetrics?: Array<{ name: string; value: number }>;
  luaNotes?: Array<{ kind: string; value: unknown }>;
  luaDebugEntries?: Array<{ label: string; value: unknown }>;
  error?: StageExecutionError;
  success: boolean;
}

export interface StageExecutionWarning {
  repeatIndex?: number;
  stageIdentifier: string;
  stageIndex: number;
  recordIndex?: number;
  turnIndex?: number;
  attempt?: number;
  maxAttempts?: number;
  kind: string;
  message: string;
  validatorName?: string;
}

export interface StageExecutionInfo {
  repeatIndex?: number;
  stageIdentifier: string;
  stageIndex: number;
  recordIndex?: number;
  turnIndex?: number;
  attempt?: number;
  maxAttempts?: number;
  kind: string;
  message: string;
}

export interface StageExecutionResult {
  ok: boolean;
  traces: StageExecutionTrace[];
  outputsByStage: Record<string, unknown>;
  llmRunsByStage: LlmRunsByStage;
  warnings: StageExecutionWarning[];
  infos?: StageExecutionInfo[];
  stageMeta?: Record<string, {
    sampleCount: number;
    successCount: number;
    failureCount: number;
    warningCount: number;
    successRatePct: number;
    failureRatePct: number;
    warningRatePct: number;
  }>;
  stageStatuses: Record<string, "executed" | "skipped" | "blocked">;
  dependencyGraph: Record<string, string[]>;
  failedStage?: {
    repeatIndex?: number;
    stageIdentifier: string;
    stageIndex: number;
    error: StageExecutionError;
  };
}

export interface StageExecutionProgressEvent {
  stageIdentifier: string;
  stageIndex: number;
  mode: "batch" | "iter" | "record_transform" | "workflow_delegate" | "lua";
  current: number;
  total?: number;
  warningsSoFar: number;
}

export interface DelegatedWorkflowRequest {
  stageIdentifier: string;
  stageIndex: number;
  delegate: NonNullable<StageInput["delegate"]>;
  mappedInput: unknown;
  abortSignal?: AbortSignal;
}

export interface DelegatedWorkflowResult {
  ok: boolean;
  workflowPath: string;
  resolvedWorkflowPath: string;
  durationMs: number;
  model?: string;
  provider?: string;
  endpoint?: string;
  result: StageExecutionResult;
  finalStageKey: string;
  warningMessage?: string;
}

export interface StageExecutionEngineConfig {
  model: string;
  modelConfig?: LlmModelConfig;
  llmExecutor?: LlmAgentExecutor;
  resolveStageModel?: (stage: StageInput) => LlmModelConfig;
  workflowPath?: string;
  luaRuntimeDefaults?: LuaRuntimeOptionsInput;
  completionOptions?: CompletionSettings;
  structuredOutputMode?: StructuredOutputMode;
  globalParallelism?: number;
  progress?: {
    onProgress?: (event: StageExecutionProgressEvent) => void;
    onWarning?: (warning: StageExecutionWarning) => void;
    onInfo?: (info: StageExecutionInfo) => void;
  };
  runDelegatedWorkflow?: (
    request: DelegatedWorkflowRequest,
  ) => Promise<DelegatedWorkflowResult>;
}

interface StageRunContext {
  initialContext?: unknown;
  pipelineInputRecords?: unknown[];
  outputsByStage: Record<string, unknown>;
  priorStageOutputs: Array<{ stageIdentifier: string; output: unknown }>;
  llmRunsByStage: LlmRunsByStage;
  traces: StageExecutionTrace[];
  warnings: StageExecutionWarning[];
  infos: StageExecutionInfo[];
  stageStatuses: Record<string, "executed" | "skipped" | "blocked">;
  dependencyGraph: Record<string, string[]>;
  abortSignal?: AbortSignal;
}

interface StageCallResultOk {
  ok: true;
  trace: StageExecutionTrace;
  parsedJsonOutput: unknown;
  validationIssues?: ValidationIssue[];
  commitGeneratedHistory(): void;
}

interface StageCallResultErr {
  ok: false;
  trace: StageExecutionTrace;
  error: StageExecutionError;
}

type StageCallResult = StageCallResultOk | StageCallResultErr;

function stageIdentifier(stage: StageInput, index: number): string {
  return stage.id?.trim() || stage.name?.trim() || `stage-${index + 1}`;
}

function normalizeParallelism(value: number | undefined): number {
  if (!Number.isFinite(value)) return 1;
  const parsed = Math.floor(value ?? 1);
  return parsed >= 1 ? parsed : 1;
}

interface ResolvedStageNode {
  key: string;
  stage: StageInput;
  originalIndex: number;
  dependencies: string[];
}

function resolveStageGraph(stages: StageInput[]): {
  executionOrder: ResolvedStageNode[];
  dependencyGraph: Record<string, string[]>;
} {
  const nodes = stages.map((stage, index) => ({
    key: stageIdentifier(stage, index),
    stage,
    originalIndex: index,
  }));
  const nodeMap = new Map<string, (typeof nodes)[number]>();
  for (const node of nodes) {
    if (nodeMap.has(node.key)) {
      throw new Error(`Duplicate resolved stage key '${node.key}'`);
    }
    nodeMap.set(node.key, node);
  }
  const dependencyGraph: Record<string, string[]> = {};
  const resolvedNodes: ResolvedStageNode[] = [];

  for (const node of nodes) {
    const explicitDeps = node.stage.dependsOn?.map((value) => value.trim())
      .filter(Boolean);
    let dependencies: string[];
    if (explicitDeps?.length) {
      dependencies = [...new Set(explicitDeps)];
    } else if (node.originalIndex > 0) {
      dependencies = [nodes[node.originalIndex - 1].key];
    } else {
      dependencies = [];
    }

    for (const dep of dependencies) {
      if (!nodeMap.has(dep)) {
        throw new Error(
          `Stage '${node.key}' depends on unknown stage '${dep}'`,
        );
      }
      if (dep === node.key) {
        throw new Error(`Stage '${node.key}' cannot depend on itself`);
      }
    }

    dependencyGraph[node.key] = [...dependencies];
    resolvedNodes.push({ ...node, dependencies });
  }

  const inDegree = new Map<string, number>();
  const reverse: Record<string, string[]> = {};
  for (const node of resolvedNodes) {
    inDegree.set(node.key, node.dependencies.length);
    for (const dep of node.dependencies) {
      reverse[dep] ??= [];
      reverse[dep].push(node.key);
    }
  }

  const ready = resolvedNodes
    .filter((node) => (inDegree.get(node.key) ?? 0) === 0)
    .sort((a, b) => a.originalIndex - b.originalIndex);
  const ordered: ResolvedStageNode[] = [];

  while (ready.length > 0) {
    const node = ready.shift()!;
    ordered.push(node);
    for (const nextKey of reverse[node.key] ?? []) {
      const next = (inDegree.get(nextKey) ?? 0) - 1;
      inDegree.set(nextKey, next);
      if (next === 0) {
        const nextNode = resolvedNodes.find((candidate) =>
          candidate.key === nextKey
        )!;
        ready.push(nextNode);
        ready.sort((a, b) => a.originalIndex - b.originalIndex);
      }
    }
  }

  if (ordered.length !== resolvedNodes.length) {
    const unresolved = resolvedNodes.filter((node) =>
      !ordered.some((item) => item.key === node.key)
    );
    throw new Error(
      `Cycle detected in stage dependency graph involving: ${
        unresolved.map((node) => node.key).join(", ")
      }`,
    );
  }

  return {
    executionOrder: ordered,
    dependencyGraph,
  };
}

function evaluateStageWhen(
  stage: StageInput,
  context: {
    initialContext?: unknown;
    outputsByStage: Record<string, unknown>;
    llmRunsByStage: LlmRunsByStage;
  },
): boolean {
  if (!stage.when) return true;

  let target: unknown;
  try {
    target = getValueAtPath({
      initialContext: context.initialContext,
      outputsByStage: context.outputsByStage,
      llmRunsByStage: context.llmRunsByStage,
    }, stage.when.path);
  } catch (error) {
    if (stage.when.strict) {
      throw new Error(
        `when path '${stage.when.path}' does not exist` +
          (error instanceof Error ? `: ${error.message}` : ""),
      );
    }
    return false;
  }

  if (stage.when.equals !== undefined) {
    return target === stage.when.equals;
  }
  if (stage.when.notEquals !== undefined) {
    return target !== stage.when.notEquals;
  }
  if (stage.when.any !== undefined) {
    return stage.when.any.some((candidate) => target === candidate);
  }
  if (stage.when.notAny !== undefined) {
    return !stage.when.notAny.some((candidate) => target === candidate);
  }

  return true;
}

function resolveMaxAttempts(stage: StageInput): number {
  if (!stage.retry?.enabled) return 1;
  return stage.retry.maxAttempts ?? 2;
}

function isStageRetryEligible(kind: StageExecutionErrorKind): boolean {
  return kind === "model_output_truncated" || kind === "constrain_mismatch" ||
    kind === "validator_mismatch";
}

function toValidatorWarning(
  issue: ValidationIssue,
): Pick<StageExecutionWarning, "kind" | "message" | "validatorName"> {
  return {
    kind: `validator_mismatch.${issue.kind}`,
    message: issue.ruleName?.trim()
      ? `[${issue.ruleName.trim()}] ${issue.message}`
      : issue.message,
    validatorName: issue.ruleName?.trim() || undefined,
  };
}

export async function buildStagePrompt(
  _stage: StageInput,
  context: {
    initialContext?: unknown;
    currentIterItem?: unknown;
    priorStageOutputs: Array<{
      stageIdentifier: string;
      output: unknown;
    }>;
    pipelineInputRecords?: unknown[];
    llmRunsByStage?: LlmRunsByStage;
    stage?: { identifier: string; index: number };
  },
): Promise<string> {
  const sections: string[] = [];

  if (context.initialContext !== undefined) {
    sections.push(
      `Initial Context (JSON):\n${
        JSON.stringify(context.initialContext, null, 2)
      }`,
    );
  }

  if (context.pipelineInputRecords !== undefined) {
    sections.push(
      `Pipeline Input Records (JSON):\n${
        JSON.stringify(context.pipelineInputRecords, null, 2)
      }`,
    );
  }

  if (context.priorStageOutputs.length > 0) {
    sections.push(
      `Prior Stage Outputs For Chaining (JSON):\n${
        JSON.stringify(context.priorStageOutputs, null, 2)
      }`,
    );
  }

  if (context.currentIterItem !== undefined) {
    sections.push(
      `Current Iter Item (JSON):\n${
        JSON.stringify(context.currentIterItem, null, 2)
      }`,
    );
  }

  return sections.length > 0
    ? sections.join("\n\n")
    : "Generate the requested stage output.";
}

function resolveStagePromptInput(
  context: Parameters<typeof buildStagePrompt>[1],
): unknown {
  if (context.currentIterItem !== undefined) return context.currentIterItem;
  if (context.pipelineInputRecords !== undefined) {
    return context.pipelineInputRecords;
  }
  if (context.priorStageOutputs.length === 1) {
    return context.priorStageOutputs[0].output;
  }
  if (context.priorStageOutputs.length > 1) {
    return Object.fromEntries(
      context.priorStageOutputs.map((entry) => [
        entry.stageIdentifier,
        entry.output,
      ]),
    );
  }
  return context.initialContext;
}

function recordLlmRun(
  llmRunsByStage: LlmRunsByStage,
  stageKey: string,
  metadata: LlmRunMetadata,
): void {
  const current = llmRunsByStage[stageKey] ?? {
    runs: [],
    totals: { ...ZERO_LLM_USAGE },
  };
  current.runs.push(metadata);
  current.totals = addLlmUsage(current.totals, metadata.usage);
  current.last = metadata;
  llmRunsByStage[stageKey] = current;
}

function finalizeLlmRuns(llmRunsByStage: LlmRunsByStage): void {
  const coordinates: Array<keyof LlmRunMetadata> = [
    "recordIndex",
    "itemIndex",
    "turnIndex",
    "attempt",
  ];
  for (const stageRuns of Object.values(llmRunsByStage)) {
    stageRuns.runs.sort((left, right) => {
      for (const coordinate of coordinates) {
        const delta = Number(left[coordinate] ?? -1) -
          Number(right[coordinate] ?? -1);
        if (delta !== 0) return delta;
      }
      return left.callId.localeCompare(right.callId);
    });
    stageRuns.last = stageRuns.runs.at(-1);
  }
}

export class StageExecutionEngine {
  private readonly llmExecutor: LlmAgentExecutor;
  private readonly modelConfig: LlmModelConfig;
  private readonly resolveStageModel?: (stage: StageInput) => LlmModelConfig;
  private readonly completionOptions?: CompletionSettings;
  private readonly structuredOutputMode: StructuredOutputMode;
  private readonly globalParallelism: number;
  private readonly workflowPath: string;
  private readonly luaRuntimeDefaults?: LuaRuntimeOptionsInput;
  private readonly onProgress?: (event: StageExecutionProgressEvent) => void;
  private readonly onWarning?: (warning: StageExecutionWarning) => void;
  private readonly onInfo?: (info: StageExecutionInfo) => void;
  private readonly runDelegatedWorkflow?: (
    request: DelegatedWorkflowRequest,
  ) => Promise<DelegatedWorkflowResult>;

  constructor(config: StageExecutionEngineConfig) {
    this.llmExecutor = config.llmExecutor ?? new VibesLlmExecutor();
    this.modelConfig = config.modelConfig ?? {
      provider: "openai",
      model: config.model,
      endpoint: "http://localhost:11434/",
    };
    this.resolveStageModel = config.resolveStageModel;
    this.workflowPath = config.workflowPath ?? ".";
    this.luaRuntimeDefaults = config.luaRuntimeDefaults;
    this.completionOptions = config.completionOptions;
    this.structuredOutputMode = config.structuredOutputMode ?? "native";
    this.globalParallelism = normalizeParallelism(config.globalParallelism);
    this.onProgress = config.progress?.onProgress;
    this.onWarning = config.progress?.onWarning;
    this.onInfo = config.progress?.onInfo;
    this.runDelegatedWorkflow = config.runDelegatedWorkflow;
  }

  private emitProgress(event: StageExecutionProgressEvent): void {
    this.onProgress?.(event);
  }

  private appendWarnings(
    warnings: StageExecutionWarning[],
    ...newWarnings: StageExecutionWarning[]
  ): void {
    if (newWarnings.length === 0) return;
    warnings.push(...newWarnings);
    for (const warning of newWarnings) {
      this.onWarning?.(warning);
    }
  }

  private appendInfos(
    infos: StageExecutionInfo[],
    ...newInfos: StageExecutionInfo[]
  ): void {
    if (newInfos.length === 0) return;
    infos.push(...newInfos);
    for (const info of newInfos) {
      this.onInfo?.(info);
    }
  }

  private resolveStageParallelism(stage: StageInput): number {
    const stageParallelism = normalizeParallelism(stage.parallelism);
    return Math.max(1, Math.min(stageParallelism, this.globalParallelism));
  }

  private resolveModelConfig(stage: StageInput): LlmModelConfig {
    return this.resolveStageModel?.(stage) ?? {
      ...this.modelConfig,
      model: stage.model?.trim() || this.modelConfig.model,
    };
  }

  private buildFailureResult(
    ctx: StageRunContext,
    failedStageKey: string,
    failedStageIndex: number,
    error: StageExecutionError,
  ): StageExecutionResult {
    finalizeLlmRuns(ctx.llmRunsByStage);
    return {
      ok: false,
      traces: ctx.traces,
      outputsByStage: ctx.outputsByStage,
      llmRunsByStage: ctx.llmRunsByStage,
      warnings: ctx.warnings,
      infos: ctx.infos,
      stageStatuses: ctx.stageStatuses,
      dependencyGraph: ctx.dependencyGraph,
      failedStage: {
        stageIdentifier: failedStageKey,
        stageIndex: failedStageIndex,
        error,
      },
    };
  }

  private interruptedError(
    stageKey: string,
    stageIndex: number,
  ): StageExecutionError {
    return {
      kind: "interrupted",
      stageIdentifier: stageKey,
      stageIndex,
      message: "Workflow interrupted by user",
      retryable: false,
    };
  }

  private async runWithConcurrency<T>(
    total: number,
    concurrency: number,
    abortSignal: AbortSignal | undefined,
    worker: (index: number) => Promise<{ value: T; stopPool?: boolean }>,
    onCompleted?: (index: number, result: T) => void | Promise<void>,
  ): Promise<{ results: Array<T | undefined>; aborted: boolean }> {
    const results = new Array<T | undefined>(total);
    let nextIndex = 0;
    let firstError: unknown;
    let stopScheduling = false;

    const runWorker = async () => {
      while (true) {
        if (firstError || stopScheduling || abortSignal?.aborted) return;
        const current = nextIndex;
        nextIndex++;
        if (current >= total) return;

        try {
          const { value, stopPool } = await worker(current);
          results[current] = value;
          if (stopPool) stopScheduling = true;
          if (onCompleted) {
            await onCompleted(current, value);
          }
        } catch (error) {
          firstError = error;
          return;
        }
      }
    };

    const workers = Array.from(
      { length: Math.min(total, concurrency) },
      () => runWorker(),
    );
    await Promise.all(workers);
    if (firstError) {
      throw firstError;
    }
    return { results, aborted: Boolean(abortSignal?.aborted) };
  }

  private async callStageOnce(
    stage: StageInput,
    stageKey: string,
    traceIdentifier: string,
    stageIndex: number,
    llmRunsByStage: LlmRunsByStage,
    inputContextSnapshot: {
      initialContext?: unknown;
      currentIterItem?: unknown;
      priorStageOutputs: Array<{ stageIdentifier: string; output: unknown }>;
      pipelineInputRecords?: unknown[];
    },
    options: {
      itemIndex?: number;
      constrainSchema?: z.ZodType;
      promptFeedbackAppendix?: string;
      attempt?: number;
      maxAttempts?: number;
      generatedHistory?: GeneratedHistoryController;
      abortSignal?: AbortSignal;
    } = {},
  ): Promise<StageCallResult> {
    const attempt = options.attempt ?? 1;
    const maxAttempts = options.maxAttempts ?? 1;

    if (options.abortSignal?.aborted) {
      const executionError = this.interruptedError(traceIdentifier, stageIndex);
      return {
        ok: false,
        error: executionError,
        trace: {
          stageIdentifier: traceIdentifier,
          stageIndex,
          attempt,
          maxAttempts,
          promptSnapshot: "",
          inputContextSnapshot,
          error: executionError,
          success: false,
        },
      };
    }

    const renderContext = {
      ...inputContextSnapshot,
      llmRunsByStage,
    };
    const inputText = await buildStagePrompt(stage, renderContext);
    const completionOptions: CompletionSettings = {
      ...this.completionOptions,
      think: stage.reasoning ?? this.completionOptions?.think ?? false,
    };
    const coordinates = {
      stageIdentifier: stageKey,
      stageIndex,
      attempt,
      ...(options.itemIndex !== undefined
        ? { itemIndex: options.itemIndex }
        : {}),
    };
    const compiledContext = await compileLlmContext({
      stage,
      agentSystem: STAGE_GENERATION_SYSTEM,
      agentInstructions: STAGE_GENERATION_INSTRUCTIONS,
      input: resolveStagePromptInput(renderContext),
      inputText,
      exampleOffset: options.itemIndex ?? 0,
      hint: options.promptFeedbackAppendix,
      templateContext: renderContext,
    });
    const messageHistory = options.generatedHistory?.current(
      compiledContext.messageHistory,
      stage.priorTurns,
    ) ?? compiledContext.messageHistory;
    const historyTokenBudget = options.generatedHistory
      ? resolveHistoryTokenBudget(
        stage.maxHistoryTokens,
        completionOptions,
      )
      : undefined;
    const finalPrompt = compiledContext.prompt;

    let rawModelOutput: string | undefined;
    let parsedJsonOutput: unknown;
    let commitGeneratedHistory = (): void => {};
    const stageAgent = new StageGenerationAgent(
      this.llmExecutor,
      this.resolveModelConfig(stage),
    );

    try {
      if (options.constrainSchema) {
        const result = await stageAgent.run({
          prompt: finalPrompt,
          systemPrompt: compiledContext.systemPrompt,
          instructions: compiledContext.instructions,
          messageHistory,
          historyTokenBudget,
          schema: options.constrainSchema,
          outputMode: this.structuredOutputMode,
          settings: completionOptions,
          coordinates,
          abortSignal: options.abortSignal,
        });
        parsedJsonOutput = result.output;
        commitGeneratedHistory = () =>
          result.commitGeneratedHistory(options.generatedHistory);
        recordLlmRun(llmRunsByStage, stageKey, result.metadata);
        rawModelOutput = JSON.stringify(parsedJsonOutput);
      } else {
        const result = await stageAgent.run({
          prompt: finalPrompt,
          systemPrompt: compiledContext.systemPrompt,
          instructions: compiledContext.instructions,
          messageHistory,
          historyTokenBudget,
          settings: completionOptions,
          coordinates,
          abortSignal: options.abortSignal,
        });
        rawModelOutput = result.output;
        commitGeneratedHistory = () =>
          result.commitGeneratedHistory(options.generatedHistory);
        recordLlmRun(llmRunsByStage, stageKey, result.metadata);
        parsedJsonOutput = rawModelOutput;
      }
    } catch (error) {
      if (
        error && typeof error === "object" && "metadata" in error &&
        error.metadata
      ) {
        recordLlmRun(
          llmRunsByStage,
          stageKey,
          error.metadata as LlmRunMetadata,
        );
      }

      if (isAbortError(error) || options.abortSignal?.aborted) {
        const executionError = this.interruptedError(
          traceIdentifier,
          stageIndex,
        );
        return {
          ok: false,
          error: executionError,
          trace: {
            stageIdentifier: traceIdentifier,
            stageIndex,
            attempt,
            maxAttempts,
            promptSnapshot: finalPrompt,
            inputContextSnapshot,
            error: executionError,
            success: false,
          },
        };
      }

      const maybeRawOutput = error && typeof error === "object" &&
          "rawOutput" in error &&
          typeof (error as { rawOutput?: unknown }).rawOutput === "string"
        ? (error as { rawOutput: string }).rawOutput
        : undefined;
      const structuredFailure = isLlmStructuredOutputError(error);
      const executionError: StageExecutionError = {
        kind: error instanceof LlmTruncatedOutputError
          ? "model_output_truncated"
          : structuredFailure
          ? "constrain_mismatch"
          : "model_call_failed",
        stageIdentifier: traceIdentifier,
        stageIndex,
        message: structuredFailure && error instanceof Error
          ? `Model output does not satisfy stage constrain schema: ${error.message}`
          : error instanceof Error
          ? error.message
          : structuredFailure
          ? "Model output does not satisfy stage constrain schema"
          : "Model call failed",
        retryable: error instanceof LlmTruncatedOutputError ||
          structuredFailure ||
          !isAuthorizationError(error),
        rawModelOutput: maybeRawOutput,
        cause: error,
      };

      return {
        ok: false,
        error: executionError,
        trace: {
          stageIdentifier: traceIdentifier,
          stageIndex,
          attempt,
          maxAttempts,
          promptSnapshot: finalPrompt,
          inputContextSnapshot,
          rawModelOutput: maybeRawOutput,
          error: executionError,
          success: false,
        },
      };
    }

    if (stage.validate) {
      const validationResult = validateStageValue(
        parsedJsonOutput,
        stage.validate,
      );
      if (!validationResult.success) {
        if ((stage.validate.onFailure ?? "fail") === "warn") {
          return {
            ok: true,
            parsedJsonOutput,
            validationIssues: validationResult.issues,
            commitGeneratedHistory,
            trace: {
              stageIdentifier: traceIdentifier,
              stageIndex,
              attempt,
              maxAttempts,
              promptSnapshot: finalPrompt,
              inputContextSnapshot,
              rawModelOutput,
              parsedJsonOutput,
              validationIssues: validationResult.issues,
              success: true,
            },
          };
        }

        const executionError: StageExecutionError = {
          kind: "validator_mismatch",
          stageIdentifier: traceIdentifier,
          stageIndex,
          message: `Model output failed stage validators: ${
            validationResult.issues.map((issue) => issue.message).join("; ")
          }`,
          retryable: true,
          rawModelOutput,
          cause: validationResult.issues,
        };

        return {
          ok: false,
          error: executionError,
          trace: {
            stageIdentifier: traceIdentifier,
            stageIndex,
            attempt,
            maxAttempts,
            promptSnapshot: finalPrompt,
            inputContextSnapshot,
            rawModelOutput,
            parsedJsonOutput,
            validationIssues: validationResult.issues,
            error: executionError,
            success: false,
          },
        };
      }
    }

    return {
      ok: true,
      parsedJsonOutput,
      commitGeneratedHistory,
      trace: {
        stageIdentifier: traceIdentifier,
        stageIndex,
        attempt,
        maxAttempts,
        promptSnapshot: finalPrompt,
        inputContextSnapshot,
        rawModelOutput,
        parsedJsonOutput,
        success: true,
      },
    };
  }

  private async callStageWithRetry(
    stage: StageInput,
    stageKey: string,
    traceIdentifier: string,
    stageIndex: number,
    llmRunsByStage: LlmRunsByStage,
    inputContextSnapshot: {
      initialContext?: unknown;
      currentIterItem?: unknown;
      priorStageOutputs: Array<{ stageIdentifier: string; output: unknown }>;
      pipelineInputRecords?: unknown[];
    },
    options: {
      itemIndex?: number;
      generatedHistory?: GeneratedHistoryController;
      abortSignal?: AbortSignal;
    } = {},
  ): Promise<
    {
      ok: true;
      parsedJsonOutput: unknown;
      traces: StageExecutionTrace[];
      validationIssues?: ValidationIssue[];
      finalAttempt: number;
      maxAttempts: number;
    } | {
      ok: false;
      error: StageExecutionError;
      traces: StageExecutionTrace[];
      finalAttempt: number;
      maxAttempts: number;
    }
  > {
    const maxAttempts = resolveMaxAttempts(stage);
    const traces: StageExecutionTrace[] = [];

    let constrainSchema: z.ZodType | undefined;
    if (stage.constrain) {
      try {
        constrainSchema = constrainToZodSchema(stage.constrain);
      } catch (error) {
        const executionError: StageExecutionError = {
          kind: "constrain_mismatch",
          stageIdentifier: traceIdentifier,
          stageIndex,
          message: error instanceof Error
            ? `Invalid stage constrain declaration: ${error.message}`
            : "Invalid stage constrain declaration",
          retryable: false,
          cause: error,
        };
        traces.push({
          stageIdentifier: traceIdentifier,
          stageIndex,
          attempt: 1,
          maxAttempts,
          promptSnapshot: "",
          inputContextSnapshot,
          error: executionError,
          success: false,
        });
        return {
          ok: false,
          error: executionError,
          traces,
          finalAttempt: 1,
          maxAttempts,
        };
      }
    }

    let feedbackAppendix: string | undefined;
    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      const run = await this.callStageOnce(
        stage,
        stageKey,
        traceIdentifier,
        stageIndex,
        llmRunsByStage,
        inputContextSnapshot,
        {
          itemIndex: options.itemIndex,
          constrainSchema,
          promptFeedbackAppendix: feedbackAppendix,
          attempt,
          maxAttempts,
          generatedHistory: options.generatedHistory,
          abortSignal: options.abortSignal,
        },
      );

      traces.push(run.trace);
      if (run.ok) {
        run.commitGeneratedHistory();
        return {
          ok: true,
          parsedJsonOutput: run.parsedJsonOutput,
          traces,
          validationIssues: run.validationIssues,
          finalAttempt: attempt,
          maxAttempts,
        };
      }

      if (
        !stage.retry?.enabled ||
        attempt >= maxAttempts ||
        !run.error.retryable ||
        !isStageRetryEligible(run.error.kind)
      ) {
        return {
          ok: false,
          error: run.error,
          traces,
          finalAttempt: attempt,
          maxAttempts,
        };
      }

      feedbackAppendix = buildRetryFeedbackAppendix({
        attempt,
        maxAttempts,
        failureKind: run.error.kind as RetryFailureKind,
        responseFormat: stage.constrain ? "json" : "text",
        reason: run.error.message,
        validationIssues: run.trace.validationIssues,
        previousOutput: run.trace.rawModelOutput,
      });
    }

    throw new Error("Unreachable retry state");
  }

  private async executeWorkflowDelegateStage(
    node: ResolvedStageNode,
    ctx: StageRunContext,
  ): Promise<StageExecutionResult | undefined> {
    const stage = node.stage;
    const index = node.originalIndex;
    const identifier = node.key;
    const onFailure = stage.delegate?.onFailure ?? "fail";

    const failOrWarn = (
      executionError: StageExecutionError,
      delegatedRun?: StageExecutionTrace["delegatedRun"],
    ): StageExecutionResult | undefined => {
      if (
        onFailure === "warn" &&
        executionError.kind !== "interrupted" &&
        !ctx.abortSignal?.aborted
      ) {
        this.appendWarnings(ctx.warnings, {
          stageIdentifier: identifier,
          stageIndex: index,
          kind: "delegated_workflow_failed",
          message: executionError.message,
        });
        const priorSnapshot = [...ctx.priorStageOutputs];
        ctx.outputsByStage[identifier] = null;
        ctx.priorStageOutputs.push({
          stageIdentifier: identifier,
          output: null,
        });
        ctx.traces.push({
          stageIdentifier: identifier,
          stageIndex: index,
          stageStatus: "executed",
          promptSnapshot: "",
          inputContextSnapshot: {
            initialContext: ctx.initialContext,
            priorStageOutputs: priorSnapshot,
          },
          parsedJsonOutput: null,
          ...(delegatedRun ? { delegatedRun } : {}),
          success: true,
        });
        return undefined;
      }

      ctx.traces.push({
        stageIdentifier: identifier,
        stageIndex: index,
        stageStatus: "executed",
        promptSnapshot: "",
        inputContextSnapshot: {
          initialContext: ctx.initialContext,
          priorStageOutputs: [...ctx.priorStageOutputs],
        },
        ...(delegatedRun ? { delegatedRun } : {}),
        error: executionError,
        success: false,
      });
      return this.buildFailureResult(ctx, identifier, index, executionError);
    };

    if (!stage.delegate) {
      const executionError: StageExecutionError = {
        kind: "delegated_workflow_failed",
        stageIdentifier: identifier,
        stageIndex: index,
        message: "workflow_delegate stage is missing delegate config",
        retryable: false,
      };
      ctx.traces.push({
        stageIdentifier: identifier,
        stageIndex: index,
        stageStatus: "executed",
        promptSnapshot: "",
        inputContextSnapshot: {
          initialContext: ctx.initialContext,
          priorStageOutputs: [...ctx.priorStageOutputs],
        },
        error: executionError,
        success: false,
      });
      return this.buildFailureResult(ctx, identifier, index, executionError);
    }

    if (!this.runDelegatedWorkflow) {
      const executionError: StageExecutionError = {
        kind: "delegated_workflow_failed",
        stageIdentifier: identifier,
        stageIndex: index,
        message: "workflow_delegate is not configured in this runtime",
        retryable: false,
      };
      ctx.traces.push({
        stageIdentifier: identifier,
        stageIndex: index,
        stageStatus: "executed",
        promptSnapshot: "",
        inputContextSnapshot: {
          initialContext: ctx.initialContext,
          priorStageOutputs: [...ctx.priorStageOutputs],
        },
        error: executionError,
        success: false,
      });
      return this.buildFailureResult(ctx, identifier, index, executionError);
    }

    let mappedInput: unknown;
    try {
      mappedInput = getValueAtPath({
        initialContext: ctx.initialContext,
        outputsByStage: ctx.outputsByStage,
      }, stage.delegate.inputFromPath);
    } catch (error) {
      return failOrWarn({
        kind: "delegated_workflow_failed",
        stageIdentifier: identifier,
        stageIndex: index,
        message: error instanceof Error
          ? `Failed to resolve delegate inputFromPath '${stage.delegate.inputFromPath}': ${error.message}`
          : `Failed to resolve delegate inputFromPath '${stage.delegate.inputFromPath}'`,
        retryable: false,
        cause: error,
      });
    }

    if (
      (stage.delegate.inputAs ?? "initial_context") === "pipeline_input" &&
      !Array.isArray(mappedInput)
    ) {
      return failOrWarn({
        kind: "delegated_workflow_failed",
        stageIdentifier: identifier,
        stageIndex: index,
        message:
          "delegate inputAs=pipeline_input requires mapped input to be a JSON array",
        retryable: false,
      });
    }

    this.emitProgress({
      stageIdentifier: identifier,
      stageIndex: index,
      mode: "workflow_delegate",
      current: 0,
      total: 1,
      warningsSoFar: ctx.warnings.length,
    });

    let delegated: DelegatedWorkflowResult;
    try {
      delegated = await this.runDelegatedWorkflow({
        stageIdentifier: identifier,
        stageIndex: index,
        delegate: stage.delegate,
        mappedInput,
        abortSignal: ctx.abortSignal,
      });
    } catch (error) {
      if (isAbortError(error) || ctx.abortSignal?.aborted) {
        const executionError = this.interruptedError(identifier, index);
        ctx.traces.push({
          stageIdentifier: identifier,
          stageIndex: index,
          stageStatus: "executed",
          promptSnapshot: "",
          inputContextSnapshot: {
            initialContext: ctx.initialContext,
            priorStageOutputs: [...ctx.priorStageOutputs],
          },
          error: executionError,
          success: false,
        });
        return this.buildFailureResult(ctx, identifier, index, executionError);
      }
      return failOrWarn({
        kind: "delegated_workflow_failed",
        stageIdentifier: identifier,
        stageIndex: index,
        message: error instanceof Error ? error.message : String(error),
        retryable: false,
        cause: error,
      });
    }

    for (
      const [childStageKey, childRuns] of Object.entries(
        delegated.result.llmRunsByStage ?? {},
      )
    ) {
      ctx.llmRunsByStage[`${identifier}::${childStageKey}`] = structuredClone(
        childRuns,
      );
    }

    this.emitProgress({
      stageIdentifier: identifier,
      stageIndex: index,
      mode: "workflow_delegate",
      current: 1,
      total: 1,
      warningsSoFar: ctx.warnings.length,
    });

    this.appendWarnings(
      ctx.warnings,
      ...delegated.result.warnings.map((warning) => ({
        ...warning,
        stageIdentifier: `${identifier}::${warning.stageIdentifier}`,
        stageIndex: index,
      })),
    );
    this.appendInfos(
      ctx.infos,
      ...(delegated.result.infos ?? []).map((info) => ({
        ...info,
        stageIdentifier: `${identifier}::${info.stageIdentifier}`,
        stageIndex: index,
      })),
    );

    const delegatedRunMeta: NonNullable<StageExecutionTrace["delegatedRun"]> = {
      workflowPath: delegated.workflowPath,
      resolvedWorkflowPath: delegated.resolvedWorkflowPath,
      ok: delegated.ok,
      durationMs: delegated.durationMs,
      childModel: delegated.model,
      childProvider: delegated.provider,
      childEndpoint: delegated.endpoint,
      childStageStatuses: delegated.result.stageStatuses,
      childWarningsCount: delegated.result.warnings.length,
      childTraces: delegated.result.traces,
    };

    if (
      (!delegated.ok &&
        delegated.result.failedStage?.error.kind === "interrupted") ||
      ctx.abortSignal?.aborted
    ) {
      const executionError: StageExecutionError = {
        ...this.interruptedError(identifier, index),
        ...(delegated.result.failedStage?.error.message
          ? { message: delegated.result.failedStage.error.message }
          : {}),
      };
      ctx.traces.push({
        stageIdentifier: identifier,
        stageIndex: index,
        stageStatus: "executed",
        promptSnapshot: "",
        inputContextSnapshot: {
          initialContext: ctx.initialContext,
          priorStageOutputs: [...ctx.priorStageOutputs],
        },
        delegatedRun: delegatedRunMeta,
        error: executionError,
        success: false,
      });
      return this.buildFailureResult(ctx, identifier, index, executionError);
    }

    if (!delegated.ok) {
      return failOrWarn({
        kind: "delegated_workflow_failed",
        stageIdentifier: identifier,
        stageIndex: index,
        message: delegated.warningMessage ??
          delegated.result.failedStage?.error.message ??
          "Delegated workflow execution failed",
        retryable: false,
      }, delegatedRunMeta);
    }

    let selectedOutput: unknown;
    try {
      const outputFrom = stage.delegate.outputFrom ?? "final_stage_output";
      selectedOutput = outputFrom === "stage_key"
        ? delegated.result.outputsByStage[stage.delegate.outputStageKey!]
        : delegated.result.outputsByStage[delegated.finalStageKey];

      if (stage.delegate.outputSelectPath?.trim()) {
        selectedOutput = getValueAtPath(
          selectedOutput,
          stage.delegate.outputSelectPath.trim(),
        );
      }
    } catch (error) {
      return failOrWarn({
        kind: "delegated_workflow_failed",
        stageIdentifier: identifier,
        stageIndex: index,
        message: error instanceof Error ? error.message : String(error),
        retryable: false,
        cause: error,
      }, delegatedRunMeta);
    }

    const priorSnapshot = [...ctx.priorStageOutputs];
    ctx.outputsByStage[identifier] = selectedOutput;
    ctx.priorStageOutputs.push({
      stageIdentifier: identifier,
      output: selectedOutput,
    });
    ctx.traces.push({
      stageIdentifier: identifier,
      stageIndex: index,
      stageStatus: "executed",
      promptSnapshot: "",
      inputContextSnapshot: {
        initialContext: ctx.initialContext,
        priorStageOutputs: priorSnapshot,
      },
      parsedJsonOutput: selectedOutput,
      delegatedRun: delegatedRunMeta,
      success: true,
    });
    return undefined;
  }

  private async executeBatchStage(
    node: ResolvedStageNode,
    ctx: StageRunContext,
  ): Promise<StageExecutionResult | undefined> {
    const stage = node.stage;
    const index = node.originalIndex;
    const identifier = node.key;

    const source = stage.input?.source ??
      (node.dependencies.length > 0 ? "previous_stage" : "pipeline_input");

    const dependencyOutputs = node.dependencies.map((dependency) => ({
      stageIdentifier: dependency,
      output: ctx.outputsByStage[dependency],
    }));
    const inputContextSnapshot = source === "pipeline_input"
      ? {
        initialContext: ctx.initialContext,
        priorStageOutputs: [],
        pipelineInputRecords: ctx.pipelineInputRecords ?? undefined,
        stage: { identifier, index },
      }
      : {
        initialContext: ctx.initialContext,
        priorStageOutputs: dependencyOutputs,
        stage: { identifier, index },
      };

    const run = await this.callStageWithRetry(
      stage,
      identifier,
      identifier,
      index,
      ctx.llmRunsByStage,
      inputContextSnapshot,
      { abortSignal: ctx.abortSignal },
    );

    ctx.traces.push(
      ...run.traces.map((trace) => ({
        ...trace,
        stageStatus: "executed" as const,
      })),
    );
    if (!run.ok) {
      return this.buildFailureResult(ctx, identifier, index, run.error);
    }

    if (run.validationIssues?.length) {
      this.appendWarnings(
        ctx.warnings,
        ...run.validationIssues.map((issue) => ({
          stageIdentifier: identifier,
          stageIndex: index,
          attempt: run.finalAttempt,
          maxAttempts: run.maxAttempts,
          ...toValidatorWarning(issue),
        })),
      );
    }

    ctx.outputsByStage[identifier] = run.parsedJsonOutput;
    ctx.priorStageOutputs.push({
      stageIdentifier: identifier,
      output: run.parsedJsonOutput,
    });
    return undefined;
  }

  private async executeLuaStageMode(
    node: ResolvedStageNode,
    ctx: StageRunContext,
  ): Promise<StageExecutionResult | undefined> {
    const stage = node.stage;
    const index = node.originalIndex;
    const identifier = node.key;

    const source = stage.input?.source ??
      (node.dependencies.length > 0
        ? "previous_stage"
        : ctx.pipelineInputRecords !== undefined
        ? "pipeline_input"
        : undefined);

    if (source === "previous_stage" && node.dependencies.length === 0) {
      const executionError: StageExecutionError = {
        kind: "lua_execution_failed",
        stageIdentifier: identifier,
        stageIndex: index,
        message:
          "lua stage cannot read previous_stage when no dependency stage exists",
        retryable: false,
      };
      ctx.traces.push({
        stageIdentifier: identifier,
        stageIndex: index,
        stageStatus: "executed",
        promptSnapshot: "",
        inputContextSnapshot: {
          initialContext: ctx.initialContext,
          stageInput: undefined,
          priorStageOutputs: [...ctx.priorStageOutputs],
        },
        error: executionError,
        success: false,
      });
      return this.buildFailureResult(ctx, identifier, index, executionError);
    }

    const dependencyKey = node.dependencies[node.dependencies.length - 1];
    const stageInput = source === "pipeline_input"
      ? ctx.pipelineInputRecords
      : source === "previous_stage" && dependencyKey
      ? ctx.outputsByStage[dependencyKey]
      : undefined;
    const generatedHistory = stage.includeHistory
      ? new GeneratedHistoryController()
      : undefined;
    const luaTemplateContext = {
      initialContext: ctx.initialContext,
      priorStageOutputs: node.dependencies.map((dependency) => ({
        stageIdentifier: dependency,
        output: ctx.outputsByStage[dependency],
      })),
      pipelineInputRecords: ctx.pipelineInputRecords ?? undefined,
      llmRunsByStage: ctx.llmRunsByStage,
      stage: { identifier, index },
    };
    let luaCallOffset = 0;

    const run = await executeLuaStage({
      stage,
      stageIdentifier: identifier,
      stageIndex: index,
      workflowPath: this.workflowPath,
      pipelineRuntime: this.luaRuntimeDefaults,
      abortSignal: ctx.abortSignal,
      context: {
        initialContext: ctx.initialContext,
        outputsByStage: ctx.outputsByStage,
        llmRunsByStage: ctx.llmRunsByStage,
        stageInput,
        stageIdentifier: identifier,
        stageIndex: index,
        pipelineInputRecords: ctx.pipelineInputRecords ?? undefined,
        stage: { identifier, index },
      },
      llmRequest: async (prompt, options, meta) => {
        const resolvedOptions: CompletionSettings = {
          ...this.completionOptions,
          think: stage.reasoning ?? this.completionOptions?.think ?? false,
          ...options,
        };
        const exampleOffset = meta?.exampleOffset ?? luaCallOffset++;
        const compiledContext = await compileLlmContext({
          stage,
          agentSystem: TEXT_GENERATION_SYSTEM,
          agentInstructions: TEXT_GENERATION_INSTRUCTIONS,
          input: prompt,
          inputText: prompt,
          exampleOffset,
          templateContext: luaTemplateContext,
        });
        const result = await new TextGenerationAgent(
          this.llmExecutor,
          this.resolveModelConfig(stage),
        ).run({
          prompt: compiledContext.prompt,
          systemPrompt: compiledContext.systemPrompt,
          instructions: compiledContext.instructions,
          messageHistory: generatedHistory?.current(
            compiledContext.messageHistory,
            stage.priorTurns,
          ) ?? compiledContext.messageHistory,
          historyTokenBudget: generatedHistory
            ? resolveHistoryTokenBudget(
              stage.maxHistoryTokens,
              resolvedOptions,
            )
            : undefined,
          settings: resolvedOptions,
          coordinates: { stageIdentifier: identifier, stageIndex: index },
          abortSignal: ctx.abortSignal,
        });
        recordLlmRun(ctx.llmRunsByStage, identifier, result.metadata);
        return {
          output: result.output,
          commit: () => result.commitGeneratedHistory(generatedHistory),
        };
      },
    });

    if (run.warnings.length > 0) {
      this.appendWarnings(
        ctx.warnings,
        ...run.warnings.map((warning) => ({
          stageIdentifier: identifier,
          stageIndex: index,
          kind: warning.kind,
          message: warning.message,
        })),
      );
    }
    if (run.infos.length > 0) {
      this.appendInfos(
        ctx.infos,
        ...run.infos.map((info) => ({
          stageIdentifier: identifier,
          stageIndex: index,
          kind: info.kind,
          message: info.message,
        })),
      );
    }

    const luaTelemetry = {
      luaInfos: run.infos.length > 0 ? run.infos : undefined,
      luaMetrics: run.metrics.length > 0 ? run.metrics : undefined,
      luaNotes: run.notes.length > 0 ? run.notes : undefined,
      luaDebugEntries: run.debugEntries.length > 0
        ? run.debugEntries
        : undefined,
    };

    if (!run.ok) {
      const executionError: StageExecutionError = isAbortError(run.cause) ||
          ctx.abortSignal?.aborted
        ? this.interruptedError(identifier, index)
        : {
          kind: run.errorKind,
          stageIdentifier: identifier,
          stageIndex: index,
          message: run.message,
          retryable: false,
          cause: run.cause,
        };
      ctx.traces.push({
        stageIdentifier: identifier,
        stageIndex: index,
        stageStatus: "executed",
        promptSnapshot: "",
        inputContextSnapshot: {
          initialContext: ctx.initialContext,
          stageInput,
          priorStageOutputs: [...ctx.priorStageOutputs],
        },
        luaScriptSnapshot: run.scriptText,
        luaScriptPath: run.resolvedFilePath,
        ...luaTelemetry,
        error: executionError,
        success: false,
      });
      return this.buildFailureResult(ctx, identifier, index, executionError);
    }

    if (ctx.abortSignal?.aborted) {
      const executionError = this.interruptedError(identifier, index);
      ctx.traces.push({
        stageIdentifier: identifier,
        stageIndex: index,
        stageStatus: "executed",
        promptSnapshot: "",
        inputContextSnapshot: {
          initialContext: ctx.initialContext,
          stageInput,
          priorStageOutputs: [...ctx.priorStageOutputs],
        },
        luaScriptSnapshot: run.scriptText,
        luaScriptPath: run.resolvedFilePath,
        ...luaTelemetry,
        error: executionError,
        success: false,
      });
      return this.buildFailureResult(ctx, identifier, index, executionError);
    }

    let luaOutput: unknown = run.output;
    if (stage.constrain) {
      let constrainSchema: z.ZodType;
      try {
        constrainSchema = constrainToZodSchema(stage.constrain);
      } catch (error) {
        const executionError: StageExecutionError = {
          kind: "constrain_mismatch",
          stageIdentifier: identifier,
          stageIndex: index,
          message: error instanceof Error
            ? `Invalid stage constrain declaration: ${error.message}`
            : "Invalid stage constrain declaration",
          retryable: false,
          cause: error,
        };
        ctx.traces.push({
          stageIdentifier: identifier,
          stageIndex: index,
          stageStatus: "executed",
          promptSnapshot: "",
          inputContextSnapshot: {
            initialContext: ctx.initialContext,
            stageInput,
            priorStageOutputs: [...ctx.priorStageOutputs],
          },
          parsedJsonOutput: luaOutput,
          luaScriptSnapshot: run.scriptText,
          luaScriptPath: run.resolvedFilePath,
          ...luaTelemetry,
          error: executionError,
          success: false,
        });
        return this.buildFailureResult(ctx, identifier, index, executionError);
      }

      const parsed = constrainSchema.safeParse(luaOutput);
      if (!parsed.success) {
        const executionError: StageExecutionError = {
          kind: "constrain_mismatch",
          stageIdentifier: identifier,
          stageIndex: index,
          message: `Model output does not satisfy stage constrain schema: ${
            parsed.error.issues.map((issue) => issue.message).join("; ")
          }`,
          retryable: false,
          cause: parsed.error,
        };
        ctx.traces.push({
          stageIdentifier: identifier,
          stageIndex: index,
          stageStatus: "executed",
          promptSnapshot: "",
          inputContextSnapshot: {
            initialContext: ctx.initialContext,
            stageInput,
            priorStageOutputs: [...ctx.priorStageOutputs],
          },
          parsedJsonOutput: luaOutput,
          luaScriptSnapshot: run.scriptText,
          luaScriptPath: run.resolvedFilePath,
          ...luaTelemetry,
          error: executionError,
          success: false,
        });
        return this.buildFailureResult(ctx, identifier, index, executionError);
      }
      luaOutput = parsed.data;
    }

    const validationResult = validateStageValue(luaOutput, stage.validate);
    if (
      !validationResult.success &&
      (stage.validate?.onFailure ?? "fail") === "fail"
    ) {
      const executionError: StageExecutionError = {
        kind: "validator_mismatch",
        stageIdentifier: identifier,
        stageIndex: index,
        message: validationResult.issues.map((issue) => issue.message).join(
          "; ",
        ),
        retryable: false,
        cause: validationResult.issues,
      };
      ctx.traces.push({
        stageIdentifier: identifier,
        stageIndex: index,
        stageStatus: "executed",
        promptSnapshot: "",
        inputContextSnapshot: {
          initialContext: ctx.initialContext,
          stageInput,
          priorStageOutputs: [...ctx.priorStageOutputs],
        },
        parsedJsonOutput: luaOutput,
        validationIssues: validationResult.issues,
        luaScriptSnapshot: run.scriptText,
        luaScriptPath: run.resolvedFilePath,
        ...luaTelemetry,
        error: executionError,
        success: false,
      });
      return this.buildFailureResult(ctx, identifier, index, executionError);
    }

    if (!validationResult.success) {
      this.appendWarnings(
        ctx.warnings,
        ...validationResult.issues.map((issue) => ({
          stageIdentifier: identifier,
          stageIndex: index,
          ...toValidatorWarning(issue),
        })),
      );
    }

    ctx.traces.push({
      stageIdentifier: identifier,
      stageIndex: index,
      stageStatus: "executed",
      promptSnapshot: "",
      inputContextSnapshot: {
        initialContext: ctx.initialContext,
        stageInput,
        priorStageOutputs: [...ctx.priorStageOutputs],
      },
      parsedJsonOutput: luaOutput,
      validationIssues: validationResult.success
        ? undefined
        : validationResult.issues,
      luaScriptSnapshot: run.scriptText,
      luaScriptPath: run.resolvedFilePath,
      ...luaTelemetry,
      success: true,
    });
    ctx.outputsByStage[identifier] = luaOutput;
    ctx.priorStageOutputs.push({
      stageIdentifier: identifier,
      output: luaOutput,
    });
    return undefined;
  }

  private async executeRecordTransformStage(
    node: ResolvedStageNode,
    ctx: StageRunContext,
  ): Promise<StageExecutionResult | undefined> {
    const stage = node.stage;
    const index = node.originalIndex;
    const identifier = node.key;

    const source = stage.input?.source ??
      (node.dependencies.length > 0 ? "previous_stage" : "pipeline_input");

    let sourceRecords: unknown;
    if (source === "pipeline_input") {
      sourceRecords = ctx.pipelineInputRecords;
    } else {
      const dependencyKey = node.dependencies[node.dependencies.length - 1];
      if (!dependencyKey) {
        const executionError: StageExecutionError = {
          kind: "invalid_record_transform_input",
          stageIdentifier: identifier,
          stageIndex: index,
          message:
            "record_transform stage cannot read previous_stage when no previous stage exists",
          retryable: false,
        };
        ctx.traces.push({
          stageIdentifier: identifier,
          stageIndex: index,
          stageStatus: "executed",
          promptSnapshot: "",
          inputContextSnapshot: {
            initialContext: ctx.initialContext,
            priorStageOutputs: [...ctx.priorStageOutputs],
          },
          error: executionError,
          success: false,
        });
        return this.buildFailureResult(ctx, identifier, index, executionError);
      }
      sourceRecords = ctx.outputsByStage[dependencyKey];
    }

    if (!Array.isArray(sourceRecords)) {
      const executionError: StageExecutionError = {
        kind: "invalid_record_transform_input",
        stageIdentifier: identifier,
        stageIndex: index,
        message: source === "pipeline_input"
          ? "record_transform requires pipeline input to be a loaded JSON array"
          : "record_transform requires previous stage output to be a JSON array",
        retryable: false,
      };
      ctx.traces.push({
        stageIdentifier: identifier,
        stageIndex: index,
        stageStatus: "executed",
        promptSnapshot: "",
        inputContextSnapshot: {
          initialContext: ctx.initialContext,
          priorStageOutputs: [...ctx.priorStageOutputs],
        },
        error: executionError,
        success: false,
      });
      return this.buildFailureResult(ctx, identifier, index, executionError);
    }

    if (
      !stage.transform || stage.transform.kind !== "conversation_rewrite"
    ) {
      const executionError: StageExecutionError = {
        kind: "invalid_record_transform_input",
        stageIdentifier: identifier,
        stageIndex: index,
        message:
          "record_transform stages require a valid conversation_rewrite transform config",
        retryable: false,
      };
      ctx.traces.push({
        stageIdentifier: identifier,
        stageIndex: index,
        stageStatus: "executed",
        promptSnapshot: "",
        inputContextSnapshot: {
          initialContext: ctx.initialContext,
          priorStageOutputs: [...ctx.priorStageOutputs],
        },
        error: executionError,
        success: false,
      });
      return this.buildFailureResult(ctx, identifier, index, executionError);
    }

    const transformedRecords: unknown[] = new Array(sourceRecords.length);
    const progressState = {
      completed: 0,
      warningsSoFar: 0,
    };
    this.emitProgress({
      stageIdentifier: identifier,
      stageIndex: index,
      mode: "record_transform",
      current: 0,
      total: sourceRecords.length,
      warningsSoFar: ctx.warnings.length,
    });

    type RecordTransformPoolItem =
      | {
        ok: true;
        recordIndex: number;
        inputContextSnapshot: StageExecutionTrace["inputContextSnapshot"];
        rewriteResult: ConversationRewriteResult;
        recordValidationResult: ValidationResult;
        rewriteWarnings: Array<
          StageExecutionWarning & { fatalAuthorization?: boolean }
        >;
        rewriteInfos: StageExecutionInfo[];
        validationWarnings: StageExecutionWarning[];
      }
      | {
        ok: false;
        recordIndex: number;
        inputContextSnapshot: StageExecutionTrace["inputContextSnapshot"];
        error: unknown;
      };

    const stageModel = this.resolveModelConfig(stage);
    const poolResult = await this.runWithConcurrency<RecordTransformPoolItem>(
      sourceRecords.length,
      this.resolveStageParallelism(stage),
      ctx.abortSignal,
      async (recordIndex) => {
        const currentRecord = sourceRecords[recordIndex];
        const inputContextSnapshot = {
          initialContext: ctx.initialContext,
          currentIterItem: currentRecord,
          priorStageOutputs: [...ctx.priorStageOutputs],
          pipelineInputRecords: ctx.pipelineInputRecords ?? undefined,
          stage: { identifier, index },
        };

        try {
          const rewriteResult = await rewriteConversationRecord({
            record: currentRecord,
            stage,
            agentFactory: () =>
              new ConversationRewriteAgent(this.llmExecutor, stageModel),
            textAgentFactory: () =>
              new TextGenerationAgent(this.llmExecutor, stageModel),
            completionOptions: this.completionOptions,
            workflowPath: this.workflowPath,
            pipelineRuntime: this.luaRuntimeDefaults,
            initialContext: ctx.initialContext,
            outputsByStage: ctx.outputsByStage,
            pipelineInputRecords: ctx.pipelineInputRecords,
            stageIndex: index,
            recordIndex,
            llmRunsByStage: ctx.llmRunsByStage,
            abortSignal: ctx.abortSignal,
          });
          for (const metadata of rewriteResult.llmRuns) {
            recordLlmRun(ctx.llmRunsByStage, identifier, {
              ...metadata,
              stageIdentifier: identifier,
              stageIndex: index,
              recordIndex,
            });
          }
          const recordValidationResult = validateStageValue(
            rewriteResult.record,
            stage.validate,
            { skipInapplicablePaths: true },
          );
          const hasFatalAuth = rewriteResult.warnings.some((warning) =>
            warning.kind === "model_call_failed" &&
            (warning.fatalAuthorization ||
              isAuthorizationFailure(warning.message))
          );

          return {
            stopPool: hasFatalAuth,
            value: {
              ok: true as const,
              recordIndex,
              inputContextSnapshot,
              rewriteResult,
              recordValidationResult,
              rewriteWarnings: rewriteResult.warnings.map((
                warning: ConversationRewriteWarning,
              ) => ({
                stageIdentifier: identifier,
                stageIndex: index,
                recordIndex,
                turnIndex: warning.turnIndex,
                attempt: warning.attempt,
                maxAttempts: warning.maxAttempts,
                kind: warning.kind,
                message: warning.message,
                validatorName: warning.validatorName,
                fatalAuthorization: warning.fatalAuthorization,
              })),
              rewriteInfos: rewriteResult.infos.map((info) => ({
                stageIdentifier: identifier,
                stageIndex: index,
                recordIndex,
                turnIndex: info.turnIndex,
                attempt: info.attempt,
                maxAttempts: info.maxAttempts,
                kind: info.kind,
                message: info.message,
              })),
              validationWarnings: !recordValidationResult.success &&
                  (stage.validate?.onFailure ?? "fail") !== "fail"
                ? recordValidationResult.issues.map((issue) => ({
                  stageIdentifier: identifier,
                  stageIndex: index,
                  recordIndex,
                  ...toValidatorWarning(issue),
                }))
                : [],
            },
          };
        } catch (error) {
          return {
            stopPool: isAbortError(error) || isAuthorizationError(error),
            value: {
              ok: false as const,
              recordIndex,
              inputContextSnapshot,
              error,
            },
          };
        }
      },
      (_recordIndex, item) => {
        progressState.completed++;

        if (item.ok) {
          const liveWarnings = item.rewriteWarnings.filter((warning) =>
            warning.kind !== "model_call_failed" ||
            !(warning.fatalAuthorization ||
              isAuthorizationFailure(warning.message))
          );
          this.appendWarnings(
            ctx.warnings,
            ...liveWarnings,
            ...item.validationWarnings,
          );
          this.appendInfos(ctx.infos, ...item.rewriteInfos);
          progressState.warningsSoFar = ctx.warnings.length;
        }

        this.emitProgress({
          stageIdentifier: identifier,
          stageIndex: index,
          mode: "record_transform",
          current: progressState.completed,
          total: sourceRecords.length,
          warningsSoFar: progressState.warningsSoFar,
        });
      },
    );

    const recordLevelTraces: StageExecutionTrace[] = [];
    for (const item of poolResult.results) {
      if (!item) continue;

      if (!item.ok) {
        const executionError: StageExecutionError =
          isAbortError(item.error) || ctx.abortSignal?.aborted
            ? this.interruptedError(identifier, index)
            : {
              kind: "invalid_record_transform_input",
              stageIdentifier: identifier,
              stageIndex: index,
              message: item.error instanceof Error
                ? item.error.message
                : String(item.error),
              retryable: false,
              cause: item.error,
            };
        ctx.traces.push(...recordLevelTraces, {
          stageIdentifier: `${identifier}[${item.recordIndex}]`,
          stageIndex: index,
          stageStatus: "executed",
          promptSnapshot: "",
          inputContextSnapshot: item.inputContextSnapshot,
          error: executionError,
          success: false,
        });
        return this.buildFailureResult(ctx, identifier, index, executionError);
      }

      const {
        recordIndex,
        rewriteResult,
        recordValidationResult,
        inputContextSnapshot,
      } = item;
      transformedRecords[recordIndex] = rewriteResult.record;

      const fatalRewriteWarning = item.rewriteWarnings.find((warning) =>
        warning.kind === "model_call_failed" &&
        (warning.fatalAuthorization || isAuthorizationFailure(warning.message))
      );
      if (fatalRewriteWarning) {
        this.appendWarnings(ctx.warnings, fatalRewriteWarning);
        const executionError: StageExecutionError = {
          kind: "model_call_failed",
          stageIdentifier: identifier,
          stageIndex: index,
          message: fatalRewriteWarning.message,
          retryable: false,
        };
        ctx.traces.push(...recordLevelTraces, {
          stageIdentifier: `${identifier}[${recordIndex}]`,
          stageIndex: index,
          stageStatus: "executed",
          promptSnapshot: "",
          inputContextSnapshot,
          parsedJsonOutput: rewriteResult.record,
          subtraces: rewriteResult.traces,
          error: executionError,
          success: false,
        });
        return this.buildFailureResult(ctx, identifier, index, executionError);
      }

      if (
        !recordValidationResult.success &&
        (stage.validate?.onFailure ?? "fail") === "fail"
      ) {
        const executionError: StageExecutionError = {
          kind: "validator_mismatch",
          stageIdentifier: identifier,
          stageIndex: index,
          message: `Transformed record failed stage validators: ${
            recordValidationResult.issues.map((issue) => issue.message)
              .join("; ")
          }`,
          retryable: false,
          cause: recordValidationResult.issues,
        };
        ctx.traces.push(...recordLevelTraces, {
          stageIdentifier: `${identifier}[${recordIndex}]`,
          stageIndex: index,
          stageStatus: "executed",
          promptSnapshot: "",
          inputContextSnapshot,
          parsedJsonOutput: rewriteResult.record,
          validationIssues: recordValidationResult.issues,
          subtraces: rewriteResult.traces,
          error: executionError,
          success: false,
        });
        return this.buildFailureResult(ctx, identifier, index, executionError);
      }

      recordLevelTraces.push({
        stageIdentifier: `${identifier}[${recordIndex}]`,
        stageIndex: index,
        stageStatus: "executed",
        promptSnapshot: "",
        inputContextSnapshot,
        parsedJsonOutput: rewriteResult.record,
        validationIssues: recordValidationResult.success
          ? undefined
          : recordValidationResult.issues,
        subtraces: rewriteResult.traces,
        success: true,
      });
    }

    if (poolResult.aborted) {
      const executionError = this.interruptedError(identifier, index);
      ctx.traces.push(...recordLevelTraces, {
        stageIdentifier: identifier,
        stageIndex: index,
        stageStatus: "executed",
        promptSnapshot: "",
        inputContextSnapshot: {
          initialContext: ctx.initialContext,
          priorStageOutputs: [...ctx.priorStageOutputs],
        },
        error: executionError,
        success: false,
      });
      return this.buildFailureResult(ctx, identifier, index, executionError);
    }

    ctx.traces.push(...recordLevelTraces);
    ctx.outputsByStage[identifier] = transformedRecords;
    ctx.priorStageOutputs.push({
      stageIdentifier: identifier,
      output: transformedRecords,
    });
    return undefined;
  }

  private async executeIterStage(
    node: ResolvedStageNode,
    ctx: StageRunContext,
  ): Promise<StageExecutionResult | undefined> {
    const stage = node.stage;
    const index = node.originalIndex;
    const identifier = node.key;

    if (node.dependencies.length === 0) {
      const executionError: StageExecutionError = {
        kind: "invalid_iter_input",
        stageIdentifier: identifier,
        stageIndex: index,
        message: "Iter mode requires a previous stage output array",
        retryable: false,
      };
      ctx.traces.push({
        stageIdentifier: identifier,
        stageIndex: index,
        stageStatus: "executed",
        promptSnapshot: "",
        inputContextSnapshot: {
          initialContext: ctx.initialContext,
          priorStageOutputs: [...ctx.priorStageOutputs],
        },
        error: executionError,
        success: false,
      });
      return this.buildFailureResult(ctx, identifier, index, executionError);
    }

    const previousIdentifier = node.dependencies[node.dependencies.length - 1];
    const previousOutput = ctx.outputsByStage[previousIdentifier];
    if (!Array.isArray(previousOutput)) {
      const executionError: StageExecutionError = {
        kind: "invalid_iter_input",
        stageIdentifier: identifier,
        stageIndex: index,
        message:
          `Iter mode requires previous stage '${previousIdentifier}' output to be a JSON array`,
        retryable: false,
      };
      ctx.traces.push({
        stageIdentifier: identifier,
        stageIndex: index,
        stageStatus: "executed",
        promptSnapshot: "",
        inputContextSnapshot: {
          initialContext: ctx.initialContext,
          priorStageOutputs: [...ctx.priorStageOutputs],
        },
        error: executionError,
        success: false,
      });
      return this.buildFailureResult(ctx, identifier, index, executionError);
    }

    const iterResults: unknown[] = new Array(previousOutput.length);
    const generatedHistory = stage.includeHistory
      ? new GeneratedHistoryController()
      : undefined;
    const otherDependencyOutputs = node.dependencies
      .filter((dependency) => dependency !== previousIdentifier)
      .map((dependency) => ({
        stageIdentifier: dependency,
        output: ctx.outputsByStage[dependency],
      }));
    const effectiveParallelism = stage.includeHistory
      ? 1
      : this.resolveStageParallelism(stage);
    const completedState = { count: 0 };
    this.emitProgress({
      stageIdentifier: identifier,
      stageIndex: index,
      mode: "iter",
      current: 0,
      total: previousOutput.length,
      warningsSoFar: ctx.warnings.length,
    });

    const poolResult = await this.runWithConcurrency(
      previousOutput.length,
      effectiveParallelism,
      ctx.abortSignal,
      async (itemIndex) => {
        const currentIterItem = previousOutput[itemIndex];
        const inputContextSnapshot = {
          initialContext: ctx.initialContext,
          currentIterItem,
          priorStageOutputs: [
            ...otherDependencyOutputs,
            {
              stageIdentifier: previousIdentifier,
              output: currentIterItem,
            },
          ],
          pipelineInputRecords: ctx.pipelineInputRecords ?? undefined,
          stage: { identifier, index },
        };
        const run = await this.callStageWithRetry(
          stage,
          identifier,
          `${identifier}[${itemIndex}]`,
          index,
          ctx.llmRunsByStage,
          inputContextSnapshot,
          {
            itemIndex,
            generatedHistory,
            abortSignal: ctx.abortSignal,
          },
        );
        completedState.count++;
        this.emitProgress({
          stageIdentifier: identifier,
          stageIndex: index,
          mode: "iter",
          current: completedState.count,
          total: previousOutput.length,
          warningsSoFar: ctx.warnings.length,
        });
        const stopPool = !run.ok && (
          run.error.kind === "interrupted" ||
          (run.error.kind === "model_call_failed" &&
            isAuthorizationError(run.error.cause ?? run.error))
        );
        return { stopPool, value: { itemIndex, run } };
      },
    );

    for (const item of poolResult.results) {
      if (!item) continue;
      ctx.traces.push(
        ...item.run.traces.map((trace) => ({
          ...trace,
          stageStatus: "executed" as const,
        })),
      );
      if (!item.run.ok) {
        return this.buildFailureResult(ctx, identifier, index, {
          ...item.run.error,
          stageIdentifier: identifier,
          message: item.run.error.kind === "interrupted"
            ? item.run.error.message
            : `Iter item ${item.itemIndex} failed: ${item.run.error.message}`,
        });
      }

      if (item.run.validationIssues?.length) {
        this.appendWarnings(
          ctx.warnings,
          ...item.run.validationIssues.map((issue) => ({
            stageIdentifier: identifier,
            stageIndex: index,
            recordIndex: item.itemIndex,
            attempt: item.run.finalAttempt,
            maxAttempts: item.run.maxAttempts,
            ...toValidatorWarning(issue),
          })),
        );
      }
      iterResults[item.itemIndex] = item.run.parsedJsonOutput;
    }

    if (poolResult.aborted) {
      const executionError = this.interruptedError(identifier, index);
      ctx.traces.push({
        stageIdentifier: identifier,
        stageIndex: index,
        stageStatus: "executed",
        promptSnapshot: "",
        inputContextSnapshot: {
          initialContext: ctx.initialContext,
          priorStageOutputs: [...ctx.priorStageOutputs],
        },
        error: executionError,
        success: false,
      });
      return this.buildFailureResult(ctx, identifier, index, executionError);
    }

    ctx.outputsByStage[identifier] = iterResults;
    ctx.priorStageOutputs.push({
      stageIdentifier: identifier,
      output: iterResults,
    });
    return undefined;
  }

  async executeStages(
    stages: StageInput[],
    initialContext?: unknown,
    pipelineInputRecords?: unknown[],
    abortSignal?: AbortSignal,
  ): Promise<StageExecutionResult> {
    const preparedStages = stages.map(prepareStageExamples);
    const ctx: StageRunContext = {
      initialContext,
      pipelineInputRecords,
      outputsByStage: {},
      priorStageOutputs: [],
      llmRunsByStage: {},
      traces: [],
      warnings: [],
      infos: [],
      stageStatuses: {},
      dependencyGraph: {},
      abortSignal,
    };

    let resolvedGraph: {
      executionOrder: ResolvedStageNode[];
      dependencyGraph: Record<string, string[]>;
    };
    try {
      resolvedGraph = resolveStageGraph(preparedStages);
      ctx.dependencyGraph = resolvedGraph.dependencyGraph;
    } catch (error) {
      const stageIndex = 0;
      const stageIdentifierValue = preparedStages[0]
        ? stageIdentifier(preparedStages[0], 0)
        : "stage-1";
      const executionError: StageExecutionError = {
        kind: "invalid_record_transform_input",
        stageIdentifier: stageIdentifierValue,
        stageIndex,
        message: error instanceof Error ? error.message : String(error),
        retryable: false,
      };
      ctx.traces.push({
        stageIdentifier: stageIdentifierValue,
        stageIndex,
        stageStatus: "blocked",
        promptSnapshot: "",
        inputContextSnapshot: {
          initialContext,
          priorStageOutputs: [],
        },
        error: executionError,
        success: false,
      });
      return this.buildFailureResult(
        ctx,
        stageIdentifierValue,
        stageIndex,
        executionError,
      );
    }

    for (const node of resolvedGraph.executionOrder) {
      const stage = node.stage;
      const index = node.originalIndex;
      const identifier = node.key;
      const mode = stage.mode ?? "batch";

      if (ctx.abortSignal?.aborted) {
        const executionError = this.interruptedError(identifier, index);
        ctx.stageStatuses[identifier] = "executed";
        ctx.traces.push({
          stageIdentifier: identifier,
          stageIndex: index,
          stageStatus: "executed",
          promptSnapshot: "",
          inputContextSnapshot: {
            initialContext: ctx.initialContext,
            priorStageOutputs: [...ctx.priorStageOutputs],
          },
          error: executionError,
          success: false,
        });
        return this.buildFailureResult(ctx, identifier, index, executionError);
      }

      const blockedDependency = node.dependencies.find((dep) =>
        ctx.stageStatuses[dep] === "blocked" ||
        ctx.stageStatuses[dep] === "skipped"
      );
      if (blockedDependency) {
        ctx.stageStatuses[identifier] = "blocked";
        ctx.traces.push({
          stageIdentifier: identifier,
          stageIndex: index,
          stageStatus: "blocked",
          promptSnapshot: "",
          inputContextSnapshot: {
            initialContext: ctx.initialContext,
            priorStageOutputs: [...ctx.priorStageOutputs],
          },
          success: true,
        });
        continue;
      }

      let shouldRun: boolean;
      try {
        shouldRun = evaluateStageWhen(stage, {
          initialContext: ctx.initialContext,
          outputsByStage: ctx.outputsByStage,
          llmRunsByStage: ctx.llmRunsByStage,
        });
      } catch (error) {
        ctx.stageStatuses[identifier] = "executed";
        const executionError: StageExecutionError = {
          kind: "invalid_record_transform_input",
          stageIdentifier: identifier,
          stageIndex: index,
          message: error instanceof Error ? error.message : String(error),
          retryable: false,
          cause: error,
        };
        ctx.traces.push({
          stageIdentifier: identifier,
          stageIndex: index,
          stageStatus: "executed",
          promptSnapshot: "",
          inputContextSnapshot: {
            initialContext: ctx.initialContext,
            priorStageOutputs: [...ctx.priorStageOutputs],
          },
          error: executionError,
          success: false,
        });
        return this.buildFailureResult(ctx, identifier, index, executionError);
      }

      if (!shouldRun) {
        ctx.stageStatuses[identifier] = "skipped";
        ctx.traces.push({
          stageIdentifier: identifier,
          stageIndex: index,
          stageStatus: "skipped",
          promptSnapshot: "",
          inputContextSnapshot: {
            initialContext: ctx.initialContext,
            priorStageOutputs: [...ctx.priorStageOutputs],
          },
          success: true,
        });
        continue;
      }

      ctx.stageStatuses[identifier] = "executed";

      let failure: StageExecutionResult | undefined;
      if (mode === "workflow_delegate") {
        failure = await this.executeWorkflowDelegateStage(node, ctx);
      } else if (mode === "batch") {
        failure = await this.executeBatchStage(node, ctx);
      } else if (mode === "lua") {
        failure = await this.executeLuaStageMode(node, ctx);
      } else if (mode === "record_transform") {
        failure = await this.executeRecordTransformStage(node, ctx);
      } else {
        failure = await this.executeIterStage(node, ctx);
      }

      if (failure) {
        return failure;
      }
    }

    finalizeLlmRuns(ctx.llmRunsByStage);
    return {
      ok: true,
      traces: ctx.traces,
      outputsByStage: ctx.outputsByStage,
      llmRunsByStage: ctx.llmRunsByStage,
      warnings: ctx.warnings,
      infos: ctx.infos,
      stageStatuses: ctx.stageStatuses,
      dependencyGraph: ctx.dependencyGraph,
    };
  }
}
