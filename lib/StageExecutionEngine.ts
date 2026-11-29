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
import {
  type ConversationRewriteWarning,
  rewriteConversationRecord,
} from "./ConversationRewrite.ts";
import { validateStageValue, type ValidationIssue } from "./StageValidator.ts";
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
  const nodeMap = new Map(nodes.map((node) => [node.key, node]));
  const dependencyGraph: Record<string, string[]> = {};
  const resolvedNodes: ResolvedStageNode[] = [];

  for (const node of nodes) {
    const explicitDeps = node.stage.dependsOn?.map((value) => value.trim())
      .filter(Boolean);
    let dependencies: string[];
    if (explicitDeps?.length) {
      dependencies = explicitDeps;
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

function isIterRetryEligible(kind: StageExecutionErrorKind): boolean {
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

export class StageExecutionEngine {
  private readonly llmExecutor: LlmAgentExecutor;
  private readonly modelConfig: LlmModelConfig;
  private readonly resolveStageModel?: (stage: StageInput) => LlmModelConfig;
  private llmRunsByStage: LlmRunsByStage = {};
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

  private createStageAgent(stage: StageInput): StageGenerationAgent {
    const model = this.resolveStageModel?.(stage) ?? {
      ...this.modelConfig,
      model: stage.model?.trim() || this.modelConfig.model,
    };
    return new StageGenerationAgent(this.llmExecutor, model);
  }

  private createTextAgent(stage: StageInput): TextGenerationAgent {
    const model = this.resolveStageModel?.(stage) ?? {
      ...this.modelConfig,
      model: stage.model?.trim() || this.modelConfig.model,
    };
    return new TextGenerationAgent(this.llmExecutor, model);
  }

  private createConversationRewriteAgent(
    stage: StageInput,
  ): ConversationRewriteAgent {
    const model = this.resolveStageModel?.(stage) ?? {
      ...this.modelConfig,
      model: stage.model?.trim() || this.modelConfig.model,
    };
    return new ConversationRewriteAgent(this.llmExecutor, model);
  }

  private recordLlmRun(
    stageIdentifier: string,
    metadata: LlmRunMetadata,
  ): void {
    const key = stageIdentifier.replace(/\[\d+\]$/, "");
    const current = this.llmRunsByStage[key] ?? {
      runs: [],
      totals: { ...ZERO_LLM_USAGE },
    };
    current.runs.push(metadata);
    current.totals = addLlmUsage(current.totals, metadata.usage);
    current.last = metadata;
    this.llmRunsByStage[key] = current;
  }

  private finalizeLlmRuns(): void {
    const coordinates: Array<keyof LlmRunMetadata> = [
      "recordIndex",
      "itemIndex",
      "turnIndex",
      "attempt",
    ];
    for (const stageRuns of Object.values(this.llmRunsByStage)) {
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

  private async runWithConcurrency<T>(
    total: number,
    concurrency: number,
    worker: (index: number) => Promise<T>,
    onCompleted?: (index: number, result: T) => void | Promise<void>,
  ): Promise<T[]> {
    const results = new Array<T>(total);
    let nextIndex = 0;
    let firstError: unknown;

    const runWorker = async () => {
      while (true) {
        if (firstError) return;
        const current = nextIndex;
        nextIndex++;
        if (current >= total) return;

        try {
          const result = await worker(current);
          results[current] = result;
          if (onCompleted) {
            await onCompleted(current, result);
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
    return results;
  }

  private async callStageOnce(
    stage: StageInput,
    stageIdentifierValue: string,
    stageIndex: number,
    inputContextSnapshot: {
      initialContext?: unknown;
      currentIterItem?: unknown;
      priorStageOutputs: Array<{ stageIdentifier: string; output: unknown }>;
      pipelineInputRecords?: unknown[];
    },
    promptFeedbackAppendix?: string,
    attempt = 1,
    maxAttempts = 1,
    generatedHistory?: GeneratedHistoryController,
  ): Promise<
    {
      ok: true;
      trace: StageExecutionTrace;
      parsedJsonOutput: unknown;
      validationIssues?: ValidationIssue[];
      commitGeneratedHistory(): void;
    } | {
      ok: false;
      trace: StageExecutionTrace;
      error: StageExecutionError;
    }
  > {
    const renderContext = {
      ...inputContextSnapshot,
      llmRunsByStage: this.llmRunsByStage,
    };
    const inputText = await buildStagePrompt(stage, renderContext);
    const completionOptions = {
      ...this.completionOptions,
      think: stage.reasoning ?? false,
    };
    const itemMatch = /\[(\d+)\]$/.exec(stageIdentifierValue);
    const coordinates = {
      stageIdentifier: stageIdentifierValue.replace(/\[\d+\]$/, ""),
      stageIndex,
      attempt,
      ...(itemMatch ? { itemIndex: Number(itemMatch[1]) } : {}),
    };
    const compiledContext = await compileLlmContext({
      stage,
      agentSystem: STAGE_GENERATION_SYSTEM,
      agentInstructions: STAGE_GENERATION_INSTRUCTIONS,
      input: resolveStagePromptInput(renderContext),
      inputText,
      // Rotating per item keeps a retry on the same item testing the same
      // demonstrations, so `attempt` is deliberately not part of the offset.
      exampleOffset: coordinates.itemIndex ?? 0,
      hint: promptFeedbackAppendix,
      templateContext: renderContext,
    });
    const messageHistory = generatedHistory?.current(
      compiledContext.messageHistory,
      stage.priorTurns,
    ) ?? compiledContext.messageHistory;
    const historyTokenBudget = generatedHistory
      ? resolveHistoryTokenBudget(
        stage.maxHistoryTokens,
        completionOptions,
      )
      : undefined;
    const finalPrompt = compiledContext.prompt;

    let rawModelOutput: string | undefined;
    let parsedJsonOutput: unknown;
    let commitGeneratedHistory = (): void => {};
    const stageAgent = this.createStageAgent(stage);

    if (stage.constrain) {
      let constrainSchema;
      try {
        constrainSchema = constrainToZodSchema(stage.constrain);
      } catch (error) {
        const executionError: StageExecutionError = {
          kind: "constrain_mismatch",
          stageIdentifier: stageIdentifierValue,
          stageIndex,
          message: error instanceof Error
            ? `Invalid stage constrain declaration: ${error.message}`
            : "Invalid stage constrain declaration",
          retryable: true,
          cause: error,
        };

        return {
          ok: false,
          error: executionError,
          trace: {
            stageIdentifier: stageIdentifierValue,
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

      try {
        const result = await stageAgent.run({
          prompt: finalPrompt,
          systemPrompt: compiledContext.systemPrompt,
          instructions: compiledContext.instructions ?? "",
          messageHistory,
          historyTokenBudget,
          schema: constrainSchema,
          outputMode: this.structuredOutputMode,
          settings: completionOptions,
          coordinates,
        });
        parsedJsonOutput = result.output;
        commitGeneratedHistory = () =>
          result.commitGeneratedHistory(generatedHistory);
        this.recordLlmRun(stageIdentifierValue, result.metadata);
        rawModelOutput = JSON.stringify(parsedJsonOutput);
      } catch (error) {
        if (
          error && typeof error === "object" && "metadata" in error &&
          error.metadata
        ) {
          this.recordLlmRun(
            stageIdentifierValue,
            error.metadata as LlmRunMetadata,
          );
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
          stageIdentifier: stageIdentifierValue,
          stageIndex,
          message: structuredFailure && error instanceof Error
            ? `Model output does not satisfy stage constrain schema: ${error.message}`
            : error instanceof Error
            ? error.message
            : structuredFailure
            ? "Model output does not satisfy stage constrain schema"
            : "Model call failed",
          retryable: true,
          rawModelOutput: maybeRawOutput,
          cause: error,
        };

        return {
          ok: false,
          error: executionError,
          trace: {
            stageIdentifier: stageIdentifierValue,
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
    } else {
      try {
        const result = await stageAgent.run({
          prompt: finalPrompt,
          systemPrompt: compiledContext.systemPrompt,
          instructions: compiledContext.instructions ?? "",
          messageHistory,
          historyTokenBudget,
          settings: completionOptions,
          coordinates,
        });
        rawModelOutput = result.output as string;
        commitGeneratedHistory = () =>
          result.commitGeneratedHistory(generatedHistory);
        this.recordLlmRun(stageIdentifierValue, result.metadata);
      } catch (error) {
        if (
          error && typeof error === "object" && "metadata" in error &&
          error.metadata
        ) {
          this.recordLlmRun(
            stageIdentifierValue,
            error.metadata as LlmRunMetadata,
          );
        }
        const executionError: StageExecutionError = {
          kind: error instanceof LlmTruncatedOutputError
            ? "model_output_truncated"
            : "model_call_failed",
          stageIdentifier: stageIdentifierValue,
          stageIndex,
          message: error instanceof Error ? error.message : "Model call failed",
          retryable: true,
          rawModelOutput:
            error && typeof error === "object" && "rawOutput" in error &&
              typeof error.rawOutput === "string"
              ? error.rawOutput
              : undefined,
          cause: error,
        };

        return {
          ok: false,
          error: executionError,
          trace: {
            stageIdentifier: stageIdentifierValue,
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

      parsedJsonOutput = rawModelOutput;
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
              stageIdentifier: stageIdentifierValue,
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
          stageIdentifier: stageIdentifierValue,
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
            stageIdentifier: stageIdentifierValue,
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
        stageIdentifier: stageIdentifierValue,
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
    stageIdentifierValue: string,
    stageIndex: number,
    inputContextSnapshot: {
      initialContext?: unknown;
      currentIterItem?: unknown;
      priorStageOutputs: Array<{ stageIdentifier: string; output: unknown }>;
      pipelineInputRecords?: unknown[];
    },
    generatedHistory?: GeneratedHistoryController,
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
    let feedbackAppendix: string | undefined;

    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      const run = await this.callStageOnce(
        stage,
        stageIdentifierValue,
        stageIndex,
        inputContextSnapshot,
        feedbackAppendix,
        attempt,
        maxAttempts,
        generatedHistory,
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
        !isIterRetryEligible(run.error.kind)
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

  async executeStages(
    stages: StageInput[],
    initialContext?: unknown,
    pipelineInputRecords?: unknown[],
  ): Promise<StageExecutionResult> {
    stages = stages.map(prepareStageExamples);
    this.llmRunsByStage = {};

    const traces: StageExecutionTrace[] = [];
    const outputsByStage: Record<string, unknown> = {};
    const warnings: StageExecutionWarning[] = [];
    const infos: StageExecutionInfo[] = [];
    const stageStatuses: Record<string, "executed" | "skipped" | "blocked"> =
      {};
    const priorStageOutputs: Array<
      { stageIdentifier: string; output: unknown }
    > = [];
    let dependencyGraph: Record<string, string[]> = {};

    let resolvedGraph: {
      executionOrder: ResolvedStageNode[];
      dependencyGraph: Record<string, string[]>;
    };
    try {
      resolvedGraph = resolveStageGraph(stages);
      dependencyGraph = resolvedGraph.dependencyGraph;
    } catch (error) {
      const stageIndex = 0;
      const stageIdentifierValue = stages[0]
        ? stageIdentifier(stages[0], 0)
        : "stage-1";
      const executionError: StageExecutionError = {
        kind: "invalid_record_transform_input",
        stageIdentifier: stageIdentifierValue,
        stageIndex,
        message: error instanceof Error ? error.message : String(error),
        retryable: false,
      };
      traces.push({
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
      return {
        ok: false,
        traces,
        outputsByStage,
        llmRunsByStage: this.llmRunsByStage,
        warnings,
        stageStatuses,
        dependencyGraph,
        failedStage: {
          stageIdentifier: stageIdentifierValue,
          stageIndex,
          error: executionError,
        },
      };
    }

    for (const node of resolvedGraph.executionOrder) {
      const stage = node.stage;
      const index = node.originalIndex;
      const identifier = node.key;
      const mode = stage.mode ?? "batch";

      const blockedDependency = node.dependencies.find((dep) =>
        stageStatuses[dep] === "blocked" || stageStatuses[dep] === "skipped"
      );
      if (blockedDependency) {
        stageStatuses[identifier] = "blocked";
        traces.push({
          stageIdentifier: identifier,
          stageIndex: index,
          stageStatus: "blocked",
          promptSnapshot: "",
          inputContextSnapshot: {
            initialContext,
            priorStageOutputs: [...priorStageOutputs],
          },
          success: true,
        });
        continue;
      }

      const shouldRun = evaluateStageWhen(stage, {
        initialContext,
        outputsByStage,
        llmRunsByStage: this.llmRunsByStage,
      });
      if (!shouldRun) {
        stageStatuses[identifier] = "skipped";
        traces.push({
          stageIdentifier: identifier,
          stageIndex: index,
          stageStatus: "skipped",
          promptSnapshot: "",
          inputContextSnapshot: {
            initialContext,
            priorStageOutputs: [...priorStageOutputs],
          },
          success: true,
        });
        continue;
      }

      stageStatuses[identifier] = "executed";

      if (mode === "workflow_delegate") {
        if (!stage.delegate) {
          const executionError: StageExecutionError = {
            kind: "delegated_workflow_failed",
            stageIdentifier: identifier,
            stageIndex: index,
            message: "workflow_delegate stage is missing delegate config",
            retryable: false,
          };
          traces.push({
            stageIdentifier: identifier,
            stageIndex: index,
            stageStatus: "executed",
            promptSnapshot: "",
            inputContextSnapshot: {
              initialContext,
              priorStageOutputs: [...priorStageOutputs],
            },
            error: executionError,
            success: false,
          });
          return {
            ok: false,
            traces,
            outputsByStage,
            llmRunsByStage: this.llmRunsByStage,
            warnings,
            stageStatuses,
            dependencyGraph,
            failedStage: {
              stageIdentifier: identifier,
              stageIndex: index,
              error: executionError,
            },
          };
        }

        if (!this.runDelegatedWorkflow) {
          const executionError: StageExecutionError = {
            kind: "delegated_workflow_failed",
            stageIdentifier: identifier,
            stageIndex: index,
            message: "workflow_delegate is not configured in this runtime",
            retryable: false,
          };
          traces.push({
            stageIdentifier: identifier,
            stageIndex: index,
            stageStatus: "executed",
            promptSnapshot: "",
            inputContextSnapshot: {
              initialContext,
              priorStageOutputs: [...priorStageOutputs],
            },
            error: executionError,
            success: false,
          });
          return {
            ok: false,
            traces,
            outputsByStage,
            llmRunsByStage: this.llmRunsByStage,
            warnings,
            stageStatuses,
            dependencyGraph,
            failedStage: {
              stageIdentifier: identifier,
              stageIndex: index,
              error: executionError,
            },
          };
        }

        let mappedInput: unknown;
        try {
          mappedInput = getValueAtPath({
            initialContext,
            outputsByStage,
          }, stage.delegate.inputFromPath);
        } catch (error) {
          const executionError: StageExecutionError = {
            kind: "delegated_workflow_failed",
            stageIdentifier: identifier,
            stageIndex: index,
            message: error instanceof Error
              ? `Failed to resolve delegate inputFromPath '${stage.delegate.inputFromPath}': ${error.message}`
              : `Failed to resolve delegate inputFromPath '${stage.delegate.inputFromPath}'`,
            retryable: false,
            cause: error,
          };

          if ((stage.delegate.onFailure ?? "fail") === "warn") {
            this.appendWarnings(warnings, {
              stageIdentifier: identifier,
              stageIndex: index,
              kind: "delegated_workflow_failed",
              message: executionError.message,
            });
            outputsByStage[identifier] = null;
            traces.push({
              stageIdentifier: identifier,
              stageIndex: index,
              stageStatus: "executed",
              promptSnapshot: "",
              inputContextSnapshot: {
                initialContext,
                priorStageOutputs: [...priorStageOutputs],
              },
              parsedJsonOutput: null,
              success: true,
            });
            continue;
          }

          traces.push({
            stageIdentifier: identifier,
            stageIndex: index,
            stageStatus: "executed",
            promptSnapshot: "",
            inputContextSnapshot: {
              initialContext,
              priorStageOutputs: [...priorStageOutputs],
            },
            error: executionError,
            success: false,
          });
          return {
            ok: false,
            traces,
            outputsByStage,
            llmRunsByStage: this.llmRunsByStage,
            warnings,
            stageStatuses,
            dependencyGraph,
            failedStage: {
              stageIdentifier: identifier,
              stageIndex: index,
              error: executionError,
            },
          };
        }

        if (
          (stage.delegate.inputAs ?? "initial_context") === "pipeline_input" &&
          !Array.isArray(mappedInput)
        ) {
          const executionError: StageExecutionError = {
            kind: "delegated_workflow_failed",
            stageIdentifier: identifier,
            stageIndex: index,
            message:
              "delegate inputAs=pipeline_input requires mapped input to be a JSON array",
            retryable: false,
          };
          if ((stage.delegate.onFailure ?? "fail") === "warn") {
            this.appendWarnings(warnings, {
              stageIdentifier: identifier,
              stageIndex: index,
              kind: "delegated_workflow_failed",
              message: executionError.message,
            });
            outputsByStage[identifier] = null;
            traces.push({
              stageIdentifier: identifier,
              stageIndex: index,
              stageStatus: "executed",
              promptSnapshot: "",
              inputContextSnapshot: {
                initialContext,
                priorStageOutputs: [...priorStageOutputs],
              },
              parsedJsonOutput: null,
              success: true,
            });
            continue;
          }
          traces.push({
            stageIdentifier: identifier,
            stageIndex: index,
            stageStatus: "executed",
            promptSnapshot: "",
            inputContextSnapshot: {
              initialContext,
              priorStageOutputs: [...priorStageOutputs],
            },
            error: executionError,
            success: false,
          });
          return {
            ok: false,
            traces,
            outputsByStage,
            llmRunsByStage: this.llmRunsByStage,
            warnings,
            stageStatuses,
            dependencyGraph,
            failedStage: {
              stageIdentifier: identifier,
              stageIndex: index,
              error: executionError,
            },
          };
        }

        this.emitProgress({
          stageIdentifier: identifier,
          stageIndex: index,
          mode: "workflow_delegate",
          current: 0,
          total: 1,
          warningsSoFar: warnings.length,
        });

        const delegated = await this.runDelegatedWorkflow({
          stageIdentifier: identifier,
          stageIndex: index,
          delegate: stage.delegate,
          mappedInput,
        });
        for (
          const [childStageKey, childRuns] of Object.entries(
            delegated.result.llmRunsByStage ?? {},
          )
        ) {
          this.llmRunsByStage[`${identifier}::${childStageKey}`] =
            structuredClone(childRuns);
        }

        this.emitProgress({
          stageIdentifier: identifier,
          stageIndex: index,
          mode: "workflow_delegate",
          current: 1,
          total: 1,
          warningsSoFar: warnings.length,
        });

        this.appendWarnings(
          warnings,
          ...delegated.result.warnings.map((warning) => ({
            ...warning,
            stageIdentifier: `${identifier}::${warning.stageIdentifier}`,
            stageIndex: index,
          })),
        );
        this.appendInfos(
          infos,
          ...(delegated.result.infos ?? []).map((info) => ({
            ...info,
            stageIdentifier: `${identifier}::${info.stageIdentifier}`,
            stageIndex: index,
          })),
        );

        let selectedOutput: unknown;
        try {
          const outputFrom = stage.delegate.outputFrom ?? "final_stage_output";
          if (outputFrom === "stage_key") {
            selectedOutput =
              delegated.result.outputsByStage[stage.delegate.outputStageKey!];
          } else {
            selectedOutput =
              delegated.result.outputsByStage[delegated.finalStageKey];
          }

          if (stage.delegate.outputSelectPath?.trim()) {
            selectedOutput = getValueAtPath(
              selectedOutput,
              stage.delegate.outputSelectPath.trim(),
            );
          }
        } catch (error) {
          if ((stage.delegate.onFailure ?? "fail") === "warn") {
            this.appendWarnings(warnings, {
              stageIdentifier: identifier,
              stageIndex: index,
              kind: "delegated_workflow_failed",
              message: error instanceof Error ? error.message : String(error),
            });
            selectedOutput = null;
          } else {
            const executionError: StageExecutionError = {
              kind: "delegated_workflow_failed",
              stageIdentifier: identifier,
              stageIndex: index,
              message: error instanceof Error ? error.message : String(error),
              retryable: false,
              cause: error,
            };
            traces.push({
              stageIdentifier: identifier,
              stageIndex: index,
              stageStatus: "executed",
              promptSnapshot: "",
              inputContextSnapshot: {
                initialContext,
                priorStageOutputs: [...priorStageOutputs],
              },
              delegatedRun: {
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
              },
              error: executionError,
              success: false,
            });
            return {
              ok: false,
              traces,
              outputsByStage,
              llmRunsByStage: this.llmRunsByStage,
              warnings,
              stageStatuses,
              dependencyGraph,
              failedStage: {
                stageIdentifier: identifier,
                stageIndex: index,
                error: executionError,
              },
            };
          }
        }

        const delegatedExecutionError: StageExecutionError | undefined =
          delegated.ok ? undefined : {
            kind: "delegated_workflow_failed",
            stageIdentifier: identifier,
            stageIndex: index,
            message: delegated.warningMessage ??
              delegated.result.failedStage?.error.message ??
              "Delegated workflow execution failed",
            retryable: false,
          };

        if (
          delegatedExecutionError &&
          (stage.delegate.onFailure ?? "fail") === "fail"
        ) {
          traces.push({
            stageIdentifier: identifier,
            stageIndex: index,
            stageStatus: "executed",
            promptSnapshot: "",
            inputContextSnapshot: {
              initialContext,
              priorStageOutputs: [...priorStageOutputs],
            },
            delegatedRun: {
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
            },
            error: delegatedExecutionError,
            success: false,
          });
          return {
            ok: false,
            traces,
            outputsByStage,
            llmRunsByStage: this.llmRunsByStage,
            warnings,
            stageStatuses,
            dependencyGraph,
            failedStage: {
              stageIdentifier: identifier,
              stageIndex: index,
              error: delegatedExecutionError,
            },
          };
        }

        if (
          delegatedExecutionError &&
          (stage.delegate.onFailure ?? "fail") === "warn"
        ) {
          this.appendWarnings(warnings, {
            stageIdentifier: identifier,
            stageIndex: index,
            kind: "delegated_workflow_failed",
            message: delegatedExecutionError.message,
          });
          selectedOutput = null;
        }

        outputsByStage[identifier] = selectedOutput;
        priorStageOutputs.push({
          stageIdentifier: identifier,
          output: selectedOutput,
        });
        traces.push({
          stageIdentifier: identifier,
          stageIndex: index,
          stageStatus: "executed",
          promptSnapshot: "",
          inputContextSnapshot: {
            initialContext,
            priorStageOutputs: [...priorStageOutputs],
          },
          parsedJsonOutput: selectedOutput,
          delegatedRun: {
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
          },
          success: true,
        });
        continue;
      }

      if (mode === "batch") {
        const source = stage.input?.source ??
          (index === 0 ? "pipeline_input" : "previous_stage");

        const dependencyOutputs = node.dependencies.map((dependency) => ({
          stageIdentifier: dependency,
          output: outputsByStage[dependency],
        }));
        const inputContextSnapshot = source === "pipeline_input"
          ? {
            initialContext,
            priorStageOutputs: [],
            pipelineInputRecords: pipelineInputRecords ?? undefined,
            stage: { identifier, index },
          }
          : {
            initialContext,
            priorStageOutputs: dependencyOutputs,
            stage: { identifier, index },
          };

        const run = await this.callStageOnce(
          stage,
          identifier,
          index,
          inputContextSnapshot,
        );

        traces.push({ ...run.trace, stageStatus: "executed" });
        if (!run.ok) {
          return {
            ok: false,
            traces,
            outputsByStage,
            llmRunsByStage: this.llmRunsByStage,
            warnings,
            stageStatuses,
            dependencyGraph,
            failedStage: {
              stageIdentifier: identifier,
              stageIndex: index,
              error: run.error,
            },
          };
        }

        if (run.validationIssues?.length) {
          this.appendWarnings(
            warnings,
            ...run.validationIssues.map((issue) => ({
              stageIdentifier: identifier,
              stageIndex: index,
              ...toValidatorWarning(issue),
            })),
          );
        }

        outputsByStage[identifier] = run.parsedJsonOutput;
        priorStageOutputs.push({
          stageIdentifier: identifier,
          output: run.parsedJsonOutput,
        });
        continue;
      }

      if (mode === "lua") {
        const source = stage.input?.source ??
          (node.dependencies.length > 0
            ? "previous_stage"
            : pipelineInputRecords !== undefined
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
          traces.push({
            stageIdentifier: identifier,
            stageIndex: index,
            stageStatus: "executed",
            promptSnapshot: "",
            inputContextSnapshot: {
              initialContext,
              stageInput: undefined,
              priorStageOutputs: [...priorStageOutputs],
            },
            error: executionError,
            success: false,
          });
          return {
            ok: false,
            traces,
            outputsByStage,
            llmRunsByStage: this.llmRunsByStage,
            warnings,
            stageStatuses,
            dependencyGraph,
            failedStage: {
              stageIdentifier: identifier,
              stageIndex: index,
              error: executionError,
            },
          };
        }

        const dependencyKey = node.dependencies[node.dependencies.length - 1];
        const stageInput = source === "pipeline_input"
          ? pipelineInputRecords
          : source === "previous_stage" && dependencyKey
          ? outputsByStage[dependencyKey]
          : undefined;
        const generatedHistory = stage.includeHistory
          ? new GeneratedHistoryController()
          : undefined;
        const luaTemplateContext = {
          initialContext,
          priorStageOutputs: node.dependencies.map((dependency) => ({
            stageIdentifier: dependency,
            output: outputsByStage[dependency],
          })),
          pipelineInputRecords: pipelineInputRecords ?? undefined,
          llmRunsByStage: this.llmRunsByStage,
          stage: { identifier, index },
        };
        // Counts this stage's model calls so repeated Lua helpers can rotate
        // demonstrations. Declared here, not inside llmRequest, so it survives
        // across invocations.
        let luaCallOffset = 0;

        const run = await executeLuaStage({
          stage,
          stageIdentifier: identifier,
          stageIndex: index,
          workflowPath: this.workflowPath,
          pipelineRuntime: this.luaRuntimeDefaults,
          context: {
            initialContext,
            outputsByStage,
            llmRunsByStage: this.llmRunsByStage,
            stageInput,
            stageIdentifier: identifier,
            stageIndex: index,
            pipelineInputRecords: pipelineInputRecords ?? undefined,
            stage: { identifier, index },
          },
          llmRequest: async (prompt, options) => {
            const resolvedOptions: CompletionSettings = {
              ...this.completionOptions,
              think: stage.reasoning ?? false,
              ...options,
            };
            const compiledContext = await compileLlmContext({
              stage,
              agentSystem: TEXT_GENERATION_SYSTEM,
              agentInstructions: TEXT_GENERATION_INSTRUCTIONS,
              input: prompt,
              inputText: prompt,
              // Every helper invocation is its own model call, so a counter is
              // what lets `randomExamples` deal a different slice to each one.
              exampleOffset: luaCallOffset++,
              templateContext: luaTemplateContext,
            });
            const result = await this.createTextAgent(stage).run({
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
            });
            this.recordLlmRun(identifier, result.metadata);
            return {
              output: result.output,
              commit: () => result.commitGeneratedHistory(generatedHistory),
            };
          },
        });

        if (run.warnings.length > 0) {
          this.appendWarnings(
            warnings,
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
            infos,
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
          const executionError: StageExecutionError = {
            kind: run.errorKind,
            stageIdentifier: identifier,
            stageIndex: index,
            message: run.message,
            retryable: false,
            cause: run.cause,
          };
          traces.push({
            stageIdentifier: identifier,
            stageIndex: index,
            stageStatus: "executed",
            promptSnapshot: "",
            inputContextSnapshot: {
              initialContext,
              stageInput,
              priorStageOutputs: [...priorStageOutputs],
            },
            luaScriptSnapshot: run.scriptText,
            luaScriptPath: run.resolvedFilePath,
            ...luaTelemetry,
            error: executionError,
            success: false,
          });
          return {
            ok: false,
            traces,
            outputsByStage,
            llmRunsByStage: this.llmRunsByStage,
            warnings,
            stageStatuses,
            dependencyGraph,
            failedStage: {
              stageIdentifier: identifier,
              stageIndex: index,
              error: executionError,
            },
          };
        }

        let luaOutput: unknown = run.output;
        if (stage.constrain) {
          let constrainSchema;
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
            traces.push({
              stageIdentifier: identifier,
              stageIndex: index,
              stageStatus: "executed",
              promptSnapshot: "",
              inputContextSnapshot: {
                initialContext,
                stageInput,
                priorStageOutputs: [...priorStageOutputs],
              },
              parsedJsonOutput: luaOutput,
              luaScriptSnapshot: run.scriptText,
              luaScriptPath: run.resolvedFilePath,
              ...luaTelemetry,
              error: executionError,
              success: false,
            });
            return {
              ok: false,
              traces,
              outputsByStage,
              llmRunsByStage: this.llmRunsByStage,
              warnings,
              stageStatuses,
              dependencyGraph,
              failedStage: {
                stageIdentifier: identifier,
                stageIndex: index,
                error: executionError,
              },
            };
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
            traces.push({
              stageIdentifier: identifier,
              stageIndex: index,
              stageStatus: "executed",
              promptSnapshot: "",
              inputContextSnapshot: {
                initialContext,
                stageInput,
                priorStageOutputs: [...priorStageOutputs],
              },
              parsedJsonOutput: luaOutput,
              luaScriptSnapshot: run.scriptText,
              luaScriptPath: run.resolvedFilePath,
              ...luaTelemetry,
              error: executionError,
              success: false,
            });
            return {
              ok: false,
              traces,
              outputsByStage,
              llmRunsByStage: this.llmRunsByStage,
              warnings,
              stageStatuses,
              dependencyGraph,
              failedStage: {
                stageIdentifier: identifier,
                stageIndex: index,
                error: executionError,
              },
            };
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
          traces.push({
            stageIdentifier: identifier,
            stageIndex: index,
            stageStatus: "executed",
            promptSnapshot: "",
            inputContextSnapshot: {
              initialContext,
              stageInput,
              priorStageOutputs: [...priorStageOutputs],
            },
            parsedJsonOutput: luaOutput,
            validationIssues: validationResult.issues,
            luaScriptSnapshot: run.scriptText,
            luaScriptPath: run.resolvedFilePath,
            ...luaTelemetry,
            error: executionError,
            success: false,
          });
          return {
            ok: false,
            traces,
            outputsByStage,
            llmRunsByStage: this.llmRunsByStage,
            warnings,
            stageStatuses,
            dependencyGraph,
            failedStage: {
              stageIdentifier: identifier,
              stageIndex: index,
              error: executionError,
            },
          };
        }

        if (!validationResult.success) {
          this.appendWarnings(
            warnings,
            ...validationResult.issues.map((issue) => ({
              stageIdentifier: identifier,
              stageIndex: index,
              ...toValidatorWarning(issue),
            })),
          );
        }

        traces.push({
          stageIdentifier: identifier,
          stageIndex: index,
          stageStatus: "executed",
          promptSnapshot: "",
          inputContextSnapshot: {
            initialContext,
            stageInput,
            priorStageOutputs: [...priorStageOutputs],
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
        outputsByStage[identifier] = luaOutput;
        priorStageOutputs.push({
          stageIdentifier: identifier,
          output: luaOutput,
        });
        continue;
      }

      if (mode === "record_transform") {
        const source = stage.input?.source ??
          (index === 0 ? "pipeline_input" : "previous_stage");

        let sourceRecords: unknown;
        if (source === "pipeline_input") {
          sourceRecords = pipelineInputRecords;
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
            traces.push({
              stageIdentifier: identifier,
              stageIndex: index,
              stageStatus: "executed",
              promptSnapshot: "",
              inputContextSnapshot: {
                initialContext,
                priorStageOutputs: [...priorStageOutputs],
              },
              error: executionError,
              success: false,
            });
            return {
              ok: false,
              traces,
              outputsByStage,
              llmRunsByStage: this.llmRunsByStage,
              warnings,
              stageStatuses,
              dependencyGraph,
              failedStage: {
                stageIdentifier: identifier,
                stageIndex: index,
                error: executionError,
              },
            };
          }
          sourceRecords = outputsByStage[dependencyKey];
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
          traces.push({
            stageIdentifier: identifier,
            stageIndex: index,
            stageStatus: "executed",
            promptSnapshot: "",
            inputContextSnapshot: {
              initialContext,
              priorStageOutputs: [...priorStageOutputs],
            },
            error: executionError,
            success: false,
          });
          return {
            ok: false,
            traces,
            outputsByStage,
            llmRunsByStage: this.llmRunsByStage,
            warnings,
            stageStatuses,
            dependencyGraph,
            failedStage: {
              stageIdentifier: identifier,
              stageIndex: index,
              error: executionError,
            },
          };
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
          traces.push({
            stageIdentifier: identifier,
            stageIndex: index,
            stageStatus: "executed",
            promptSnapshot: "",
            inputContextSnapshot: {
              initialContext,
              priorStageOutputs: [...priorStageOutputs],
            },
            error: executionError,
            success: false,
          });
          return {
            ok: false,
            traces,
            outputsByStage,
            llmRunsByStage: this.llmRunsByStage,
            warnings,
            stageStatuses,
            dependencyGraph,
            failedStage: {
              stageIdentifier: identifier,
              stageIndex: index,
              error: executionError,
            },
          };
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
          warningsSoFar: warnings.length,
        });
        const perRecord = await this.runWithConcurrency(
          sourceRecords.length,
          this.resolveStageParallelism(stage),
          async (recordIndex) => {
            const currentRecord = sourceRecords[recordIndex];
            const inputContextSnapshot = {
              initialContext,
              currentIterItem: currentRecord,
              priorStageOutputs: [...priorStageOutputs],
              pipelineInputRecords: pipelineInputRecords ?? undefined,
              stage: { identifier, index },
            };

            try {
              const rewriteResult = await rewriteConversationRecord(
                currentRecord,
                stage,
                () => this.createConversationRewriteAgent(stage),
                this.completionOptions,
                this.workflowPath,
                this.luaRuntimeDefaults,
                initialContext,
                outputsByStage,
                pipelineInputRecords,
                recordIndex,
                false,
                () => {},
                this.llmRunsByStage,
                () => this.createTextAgent(stage),
              );
              for (const metadata of rewriteResult.llmRuns) {
                this.recordLlmRun(identifier, {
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

              return {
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
              };
            } catch (error) {
              return {
                ok: false as const,
                recordIndex,
                inputContextSnapshot,
                error,
              };
            }
          },
          async (_recordIndex, item) => {
            progressState.completed++;

            if (item.ok) {
              const liveWarnings = item.rewriteWarnings.filter((warning) =>
                warning.kind !== "model_call_failed" ||
                !isAuthorizationFailure(warning.message)
              );
              this.appendWarnings(
                warnings,
                ...liveWarnings,
                ...item.validationWarnings,
              );
              this.appendInfos(
                infos,
                ...item.rewriteInfos,
              );
              progressState.warningsSoFar = warnings.length;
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
        for (const item of perRecord) {
          if (!item.ok) {
            const executionError: StageExecutionError = {
              kind: "invalid_record_transform_input",
              stageIdentifier: identifier,
              stageIndex: index,
              message: item.error instanceof Error
                ? item.error.message
                : String(item.error),
              retryable: false,
              cause: item.error,
            };
            traces.push({
              stageIdentifier: `${identifier}[${item.recordIndex}]`,
              stageIndex: index,
              stageStatus: "executed",
              promptSnapshot: "",
              inputContextSnapshot: item.inputContextSnapshot,
              error: executionError,
              success: false,
            });
            return {
              ok: false,
              traces,
              outputsByStage,
              llmRunsByStage: this.llmRunsByStage,
              warnings,
              stageStatuses,
              dependencyGraph,
              failedStage: {
                stageIdentifier: identifier,
                stageIndex: index,
                error: executionError,
              },
            };
          }

          const {
            recordIndex,
            rewriteResult,
            recordValidationResult,
            inputContextSnapshot,
          } = item;
          transformedRecords[recordIndex] = rewriteResult.record;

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
            traces.push({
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
            return {
              ok: false,
              traces,
              outputsByStage,
              llmRunsByStage: this.llmRunsByStage,
              warnings,
              stageStatuses,
              dependencyGraph,
              failedStage: {
                stageIdentifier: identifier,
                stageIndex: index,
                error: executionError,
              },
            };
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

          const fatalRewriteWarning = rewriteResult.warnings.find((warning) =>
            warning.kind === "model_call_failed" &&
            isAuthorizationFailure(warning.message)
          );
          if (fatalRewriteWarning) {
            this.appendWarnings(warnings, {
              stageIdentifier: identifier,
              stageIndex: index,
              recordIndex,
              turnIndex: fatalRewriteWarning.turnIndex,
              attempt: fatalRewriteWarning.attempt,
              maxAttempts: fatalRewriteWarning.maxAttempts,
              kind: fatalRewriteWarning.kind,
              message: fatalRewriteWarning.message,
              validatorName: fatalRewriteWarning.validatorName,
            });
            const executionError: StageExecutionError = {
              kind: "model_call_failed",
              stageIdentifier: identifier,
              stageIndex: index,
              message: fatalRewriteWarning.message,
              retryable: false,
            };
            traces.push(...recordLevelTraces, {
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
            return {
              ok: false,
              traces,
              outputsByStage,
              llmRunsByStage: this.llmRunsByStage,
              warnings,
              stageStatuses,
              dependencyGraph,
              failedStage: {
                stageIdentifier: identifier,
                stageIndex: index,
                error: executionError,
              },
            };
          }
        }

        traces.push(...recordLevelTraces);
        outputsByStage[identifier] = transformedRecords;
        priorStageOutputs.push({
          stageIdentifier: identifier,
          output: transformedRecords,
        });
        continue;
      }

      if (index === 0) {
        const executionError: StageExecutionError = {
          kind: "invalid_iter_input",
          stageIdentifier: identifier,
          stageIndex: index,
          message: "Iter mode requires a previous stage output array",
          retryable: false,
        };
        traces.push({
          stageIdentifier: identifier,
          stageIndex: index,
          stageStatus: "executed",
          promptSnapshot: "",
          inputContextSnapshot: {
            initialContext,
            priorStageOutputs: [...priorStageOutputs],
          },
          error: executionError,
          success: false,
        });
        return {
          ok: false,
          traces,
          outputsByStage,
          llmRunsByStage: this.llmRunsByStage,
          warnings,
          stageStatuses,
          dependencyGraph,
          failedStage: {
            stageIdentifier: identifier,
            stageIndex: index,
            error: executionError,
          },
        };
      }

      const previousIdentifier =
        node.dependencies[node.dependencies.length - 1];
      if (!previousIdentifier) {
        const executionError: StageExecutionError = {
          kind: "invalid_iter_input",
          stageIdentifier: identifier,
          stageIndex: index,
          message: "Iter mode requires a dependency stage output array",
          retryable: false,
        };
        traces.push({
          stageIdentifier: identifier,
          stageIndex: index,
          stageStatus: "executed",
          promptSnapshot: "",
          inputContextSnapshot: {
            initialContext,
            priorStageOutputs: [...priorStageOutputs],
          },
          error: executionError,
          success: false,
        });
        return {
          ok: false,
          traces,
          outputsByStage,
          llmRunsByStage: this.llmRunsByStage,
          warnings,
          stageStatuses,
          dependencyGraph,
          failedStage: {
            stageIdentifier: identifier,
            stageIndex: index,
            error: executionError,
          },
        };
      }

      const previousOutput = outputsByStage[previousIdentifier];
      if (!Array.isArray(previousOutput)) {
        const executionError: StageExecutionError = {
          kind: "invalid_iter_input",
          stageIdentifier: identifier,
          stageIndex: index,
          message:
            `Iter mode requires previous stage '${previousIdentifier}' output to be a JSON array`,
          retryable: false,
        };
        traces.push({
          stageIdentifier: identifier,
          stageIndex: index,
          stageStatus: "executed",
          promptSnapshot: "",
          inputContextSnapshot: {
            initialContext,
            priorStageOutputs: [...priorStageOutputs],
          },
          error: executionError,
          success: false,
        });
        return {
          ok: false,
          traces,
          outputsByStage,
          llmRunsByStage: this.llmRunsByStage,
          warnings,
          stageStatuses,
          dependencyGraph,
          failedStage: {
            stageIdentifier: identifier,
            stageIndex: index,
            error: executionError,
          },
        };
      }

      const iterResults: unknown[] = new Array(previousOutput.length);
      const generatedHistory = stage.includeHistory
        ? new GeneratedHistoryController()
        : undefined;
      const nonArrayPriorStageOutputs = node.dependencies.map((dependency) => ({
        stageIdentifier: dependency,
        output: outputsByStage[dependency],
      })).filter((entry) => !Array.isArray(entry.output));
      const completedState = { count: 0 };
      this.emitProgress({
        stageIdentifier: identifier,
        stageIndex: index,
        mode: "iter",
        current: 0,
        total: previousOutput.length,
        warningsSoFar: warnings.length,
      });
      const iterRuns = await this.runWithConcurrency(
        previousOutput.length,
        this.resolveStageParallelism(stage),
        async (itemIndex) => {
          const currentIterItem = previousOutput[itemIndex];
          const inputContextSnapshot = {
            initialContext,
            currentIterItem,
            priorStageOutputs: [
              ...nonArrayPriorStageOutputs,
              {
                stageIdentifier: previousIdentifier,
                output: currentIterItem,
              },
            ],
            pipelineInputRecords: pipelineInputRecords ?? undefined,
            stage: { identifier, index },
          };
          const run = await this.callStageWithRetry(
            stage,
            `${identifier}[${itemIndex}]`,
            index,
            inputContextSnapshot,
            generatedHistory,
          );
          completedState.count++;
          this.emitProgress({
            stageIdentifier: identifier,
            stageIndex: index,
            mode: "iter",
            current: completedState.count,
            total: previousOutput.length,
            warningsSoFar: warnings.length,
          });
          return { itemIndex, run };
        },
      );

      for (const item of iterRuns) {
        traces.push(
          ...item.run.traces.map((trace) => ({
            ...trace,
            stageStatus: "executed" as const,
          })),
        );
        if (!item.run.ok) {
          return {
            ok: false,
            traces,
            outputsByStage,
            llmRunsByStage: this.llmRunsByStage,
            warnings,
            stageStatuses,
            dependencyGraph,
            failedStage: {
              stageIdentifier: identifier,
              stageIndex: index,
              error: {
                ...item.run.error,
                stageIdentifier: identifier,
                message:
                  `Iter item ${item.itemIndex} failed: ${item.run.error.message}`,
              },
            },
          };
        }

        if (item.run.validationIssues?.length) {
          this.appendWarnings(
            warnings,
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

      outputsByStage[identifier] = iterResults;
      priorStageOutputs.push({
        stageIdentifier: identifier,
        output: iterResults,
      });
    }

    this.finalizeLlmRuns();
    return {
      ok: true,
      traces,
      outputsByStage,
      llmRunsByStage: this.llmRunsByStage,
      warnings,
      infos,
      stageStatuses,
      dependencyGraph,
    };
  }
}
