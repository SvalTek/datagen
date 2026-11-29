import {
  loadPipelineFromFile,
  PipelineValidationError,
} from "./PipelineLoader.ts";
import {
  type DelegatedWorkflowResult,
  StageExecutionEngine,
  type StageExecutionResult,
} from "./StageExecutionEngine.ts";
import { VibesLlmExecutor } from "./llm/executor.ts";
import type { LlmAgentExecutor } from "./llm/internal_types.ts";
import { ConversationRewriteAgent } from "./llm/agents/conversation_rewrite_agent.ts";
import { TextGenerationAgent } from "./llm/agents/text_generation_agent.ts";
import type {
  CompletionSettings,
  LlmExecutionHooks,
  LlmModelConfig,
  LlmRunsByStage,
  LlmStageRuns,
} from "./llm/types.ts";
import {
  addLlmUsage,
  isAuthorizationFailure,
  ZERO_LLM_USAGE,
} from "./llm/types.ts";
import { prepareStageExamples } from "./llm/context_compiler.ts";
import {
  countInputDatasetRecords,
  loadInputDataset,
  streamInputDataset,
} from "./InputDatasetLoader.ts";
import { rewriteConversationRecord } from "./ConversationRewrite.ts";
import { validateStageValue } from "./StageValidator.ts";
import {
  ensureParentDir,
  isAbortError,
  resolveTaskName,
  stringifyJson,
} from "./RunUtils.ts";
import type {
  PipelineDocument,
  PipelineProvider,
  StageInput,
} from "../structures/TaskSchema.ts";
import type { CliReporter } from "./CliReporter.ts";
import { dirname, isAbsolute, relative, resolve } from "@std/path";

export interface WorkflowRunOverrides {
  model?: string;
  apiKey?: string;
  httpReferer?: string;
  xTitle?: string;
  outputPath?: string;
  outputDir?: string;
  endpoint?: string;
  provider?: PipelineProvider;
  completionOptions?: CompletionSettings;
  parallelism?: number;
  resumePath?: string;
  checkpointEvery?: number;
}

export interface DelegationContext {
  depth: number;
  maxDepth: number;
  ancestryWorkflowPaths: string[];
}

export interface ExecuteWorkflowFileInput {
  pipelinePath: string;
  pipeline?: PipelineDocument;
  overrides: WorkflowRunOverrides;
  initialContext?: unknown;
  pipelineInputRecordsOverride?: unknown[];
  showThoughts?: boolean;
  reporter?: CliReporter;
  allowStreaming?: boolean;
  writeArtifacts?: boolean;
  delegation?: DelegationContext;
  abortSignal?: AbortSignal;
}

export interface WorkflowRunSuccess {
  ok: true;
  report: Record<string, unknown>;
  reportJson: string;
  reportPath: string;
  outputJsonlPath: string;
  result: StageExecutionResult;
  warnings: StageExecutionResult["warnings"];
  durationMs: number;
  pipelineName?: string;
  resolvedWorkflowPath: string;
  model: string;
  provider: PipelineProvider;
  endpoint?: string;
  finalStageKey: string;
}

interface RunCheckpoint {
  pipelinePath: string;
  inputPath?: string;
  stageIdentifier: string;
  nextRecordOffset: number;
  outputJsonlPath?: string;
  updatedAt: string;
  llmRunsByStage?: LlmRunsByStage;
}

async function resolveCanonicalWorkflowPath(path: string): Promise<string> {
  try {
    return await Deno.realPath(path);
  } catch (error) {
    throw new Error(
      `Workflow path '${path}' could not be resolved: ${error instanceof Error ? error.message : String(error)
      }`,
      { cause: error },
    );
  }
}

function canUseStreamingRecordTransform(
  stages: StageInput[],
): boolean {
  if (stages.length !== 1) return false;
  const stage = stages[0];
  if (stage.when) return false;
  if ((stage.mode ?? "batch") !== "record_transform") return false;
  if (!stage.transform || stage.transform.kind !== "conversation_rewrite") {
    return false;
  }
  return (stage.input?.source ?? "pipeline_input") === "pipeline_input";
}

function stageIdentifier(stage: StageInput, index: number): string {
  return stage.id?.trim() || stage.name?.trim() || `stage-${index + 1}`;
}

function toJsonl(output: unknown): string {
  if (output === undefined) return "";
  if (Array.isArray(output)) {
    return output.map((item) => JSON.stringify(item)).join("\n");
  }
  return JSON.stringify(output);
}

function normalizeComparablePath(path: string): string {
  const normalized = resolve(path).replace(/\\/g, "/");
  return Deno.build.os === "windows" ? normalized.toLowerCase() : normalized;
}

function isPathInside(parent: string, child: string): boolean {
  const relativePath = relative(resolve(parent), resolve(child));
  return relativePath === "" ||
    (!relativePath.startsWith("..") && !isAbsolute(relativePath));
}

function resolveArtifactPath(outputDir: string, fileName: string): string {
  const resolvedOutputDir = resolve(outputDir);
  const artifactPath = resolve(resolvedOutputDir, fileName);
  if (!isPathInside(resolvedOutputDir, artifactPath)) {
    throw new Error(
      `Artifact path '${artifactPath}' escapes output directory '${resolvedOutputDir}'`,
    );
  }
  return artifactPath;
}

function resolveApiKey(
  overrides: WorkflowRunOverrides,
  pipelineApiKeyEnv?: string,
): string | undefined {
  if (overrides.apiKey?.trim()) {
    return overrides.apiKey.trim();
  }

  if (pipelineApiKeyEnv?.trim()) {
    const envName = pipelineApiKeyEnv.trim();
    const value = Deno.env.get(envName)?.trim();
    if (value) return value;
    throw new Error(
      `Pipeline requires API key env '${envName}', but it is not set or is empty.`,
    );
  }

  const fallbackEnvVars = [
    "DATAGEN_OPENAI_API_KEY",
    "OPENAI_API_KEY",
    "OPENROUTER_API_KEY",
  ];

  for (const envName of fallbackEnvVars) {
    const value = Deno.env.get(envName)?.trim();
    if (value) return value;
  }

  return undefined;
}

function resolvePreferredValue(
  cliValue: string | undefined,
  pipelineValue: string | undefined,
  envNames: string[],
): string | undefined {
  if (cliValue?.trim()) {
    return cliValue.trim();
  }

  if (pipelineValue?.trim()) {
    return pipelineValue.trim();
  }

  for (const envName of envNames) {
    const value = Deno.env.get(envName)?.trim();
    if (value) return value;
  }

  return undefined;
}

function resolveProvider(
  cliValue: PipelineProvider | undefined,
  pipelineValue: PipelineProvider | undefined,
): PipelineProvider {
  if (cliValue) return cliValue;
  if (pipelineValue) return pipelineValue;

  const fromEnv = Deno.env.get("DATAGEN_PROVIDER")?.trim().toLowerCase();
  if (fromEnv === "openai" || fromEnv === "ollama") {
    return fromEnv;
  }

  return "openai";
}

function resolveEndpoint(
  provider: PipelineProvider,
  cliValue: string | undefined,
  pipelineValue: string | undefined,
): string {
  const envVars = provider === "ollama"
    ? ["DATAGEN_OLLAMA_ENDPOINT", "OLLAMA_HOST"]
    : ["DATAGEN_OPENAI_ENDPOINT"];
  return resolvePreferredValue(cliValue, pipelineValue, envVars) ??
    "http://localhost:11434";
}

function validateCheckpointLlmRuns(raw: unknown): LlmRunsByStage | undefined {
  if (raw === undefined) return undefined;
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    throw new Error("Checkpoint llmRunsByStage must be an object");
  }
  const output: LlmRunsByStage = {};
  for (const [key, entry] of Object.entries(raw)) {
    if (!entry || typeof entry !== "object" || Array.isArray(entry)) {
      throw new Error(
        `Checkpoint llmRunsByStage['${key}'] must be an object`,
      );
    }
    const candidate = entry as Partial<LlmStageRuns>;
    if (!Array.isArray(candidate.runs)) {
      throw new Error(
        `Checkpoint llmRunsByStage['${key}'].runs must be an array`,
      );
    }
    if (!candidate.totals || typeof candidate.totals !== "object") {
      throw new Error(
        `Checkpoint llmRunsByStage['${key}'].totals must be an object`,
      );
    }
    output[key] = entry as LlmStageRuns;
  }
  return output;
}

async function loadRunCheckpoint(path: string): Promise<RunCheckpoint> {
  const text = await Deno.readTextFile(path);
  const parsed = JSON.parse(text);
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error("Checkpoint file must contain a JSON object");
  }
  const candidate = parsed as Record<string, unknown>;
  if (
    typeof candidate.pipelinePath !== "string" ||
    candidate.pipelinePath.length === 0
  ) {
    throw new Error("Checkpoint is missing pipelinePath");
  }
  if (
    typeof candidate.stageIdentifier !== "string" ||
    candidate.stageIdentifier.length === 0
  ) {
    throw new Error("Checkpoint is missing stageIdentifier");
  }
  if (
    !Number.isInteger(candidate.nextRecordOffset) ||
    Number(candidate.nextRecordOffset) < 0
  ) {
    throw new Error("Checkpoint is missing valid nextRecordOffset");
  }
  return {
    pipelinePath: candidate.pipelinePath,
    inputPath: typeof candidate.inputPath === "string"
      ? candidate.inputPath
      : undefined,
    stageIdentifier: candidate.stageIdentifier,
    nextRecordOffset: Number(candidate.nextRecordOffset),
    outputJsonlPath: typeof candidate.outputJsonlPath === "string"
      ? candidate.outputJsonlPath
      : undefined,
    updatedAt: typeof candidate.updatedAt === "string"
      ? candidate.updatedAt
      : new Date().toISOString(),
    llmRunsByStage: validateCheckpointLlmRuns(candidate.llmRunsByStage),
  };
}

async function writeFileAtomically(
  path: string,
  content: string,
): Promise<void> {
  await ensureParentDir(path);
  const tempPath = `${path}.tmp-${crypto.randomUUID()}`;
  try {
    await Deno.writeTextFile(tempPath, content);
    await Deno.rename(tempPath, path);
  } catch (error) {
    await Deno.remove(tempPath).catch(() => { });
    throw error;
  }
}

function writeRunCheckpoint(
  path: string,
  checkpoint: RunCheckpoint,
): Promise<void> {
  return writeFileAtomically(path, JSON.stringify(checkpoint, null, 2));
}

async function reconcileOutputJsonlToRecordCount(
  path: string,
  expectedRecords: number,
): Promise<void> {
  if (expectedRecords < 0) {
    throw new Error("Expected record count must be non-negative");
  }

  let text: string;
  try {
    text = await Deno.readTextFile(path);
  } catch (error) {
    if (error instanceof Deno.errors.NotFound) {
      if (expectedRecords === 0) return;
      throw new Error(
        `Cannot resume because output file '${path}' is missing but checkpoint expects ${expectedRecords} record(s)`,
        { cause: error },
      );
    }
    throw error;
  }

  const lines = text.split(/\r?\n/).filter((line) => line.trim().length > 0);
  if (lines.length < expectedRecords) {
    throw new Error(
      `Cannot resume because output file '${path}' has ${lines.length} record(s), but checkpoint expects ${expectedRecords}`,
    );
  }

  if (lines.length === expectedRecords) return;
  await writeFileAtomically(
    path,
    expectedRecords === 0
      ? ""
      : `${lines.slice(0, expectedRecords).join("\n")}\n`,
  );
}

async function runStreamingRecordTransform(
  input: {
    pipeline: PipelineDocument;
    stage: StageInput;
    stageIdentifier: string;
    stageIndex: number;
    inputRecords: AsyncGenerator<unknown>;
    llmExecutor: LlmAgentExecutor;
    modelConfig: LlmModelConfig;
    initialContext?: unknown;
    initialLlmRunsByStage?: LlmRunsByStage;
    completionOptions: CompletionSettings;
    reporter?: CliReporter;
    outputJsonlPath: string;
    appendOutput: boolean;
    checkpointPath?: string;
    checkpointEvery?: number;
    checkpointBaseOffset: number;
    pipelinePath: string;
    resolvedPipelinePath: string;
    inputPath?: string;
    writeArtifacts: boolean;
    totalRecords?: number;
    abortSignal?: AbortSignal;
  },
): Promise<StageExecutionResult & { processedCount: number }> {
  input = { ...input, stage: prepareStageExamples(input.stage) };
  const warnings: StageExecutionResult["warnings"] = [];
  const infos: StageExecutionResult["infos"] = [];
  const traces: StageExecutionResult["traces"] = [];
  const outputsByStage: StageExecutionResult["outputsByStage"] = {};
  const llmRunsByStage: LlmRunsByStage = structuredClone(
    input.initialLlmRunsByStage ?? {},
  );
  const stageStatuses: StageExecutionResult["stageStatuses"] = {
    [input.stageIdentifier]: "executed",
  };
  const dependencyGraph: StageExecutionResult["dependencyGraph"] = {
    [input.stageIdentifier]: [],
  };

  if (input.writeArtifacts && !input.appendOutput) {
    await ensureParentDir(input.outputJsonlPath);
    await Deno.writeTextFile(input.outputJsonlPath, "");
  }

  let processedCount = 0;
  input.reporter?.onProgress({
    stageIdentifier: input.stageIdentifier,
    stageIndex: input.stageIndex,
    mode: "record_transform",
    current: 0,
    total: input.totalRecords,
    warningsSoFar: warnings.length,
  });

  const persistCheckpoint = async () => {
    if (input.writeArtifacts && input.checkpointPath) {
      await writeRunCheckpoint(input.checkpointPath, {
        pipelinePath: input.resolvedPipelinePath,
        inputPath: input.inputPath,
        stageIdentifier: input.stageIdentifier,
        nextRecordOffset: input.checkpointBaseOffset + processedCount,
        outputJsonlPath: input.outputJsonlPath,
        updatedAt: new Date().toISOString(),
        llmRunsByStage,
      });
    }
  };

  const buildInterruptedResult = async (): Promise<
    StageExecutionResult & { processedCount: number }
  > => {
    const executionError = {
      kind: "interrupted" as const,
      stageIdentifier: input.stageIdentifier,
      stageIndex: input.stageIndex,
      message: "Workflow interrupted by user",
      retryable: false,
    };
    traces.push({
      stageIdentifier: input.stageIdentifier,
      stageIndex: input.stageIndex,
      stageStatus: "executed",
      promptSnapshot: "",
      inputContextSnapshot: {
        initialContext: input.initialContext,
        priorStageOutputs: [],
      },
      error: executionError,
      success: false,
    });
    outputsByStage[input.stageIdentifier] = {
      streamedOutputPath: input.outputJsonlPath,
      processedCount,
      interrupted: true,
    };
    await persistCheckpoint();
    return {
      ok: false,
      traces,
      outputsByStage,
      llmRunsByStage,
      warnings,
      infos,
      stageStatuses,
      dependencyGraph,
      failedStage: {
        stageIdentifier: input.stageIdentifier,
        stageIndex: input.stageIndex,
        error: executionError,
      },
      processedCount,
    };
  };

  for await (const record of input.inputRecords) {
    if (input.abortSignal?.aborted) {
      return await buildInterruptedResult();
    }

    const recordIndex = input.checkpointBaseOffset + processedCount;
    const inputContextSnapshot = {
      initialContext: input.initialContext,
      currentIterItem: record,
      priorStageOutputs: [] as Array<
        { stageIdentifier: string; output: unknown }
      >,
    };

    let rewriteResult;
    try {
      rewriteResult = await rewriteConversationRecord({
        record,
        stage: input.stage,
        agentFactory: () =>
          new ConversationRewriteAgent(input.llmExecutor, input.modelConfig),
        textAgentFactory: () =>
          new TextGenerationAgent(input.llmExecutor, input.modelConfig),
        completionOptions: input.completionOptions,
        workflowPath: input.pipelinePath,
        pipelineRuntime: input.pipeline.luaRuntime,
        initialContext: input.initialContext,
        stageIndex: input.stageIndex,
        recordIndex,
        streamModelCalls: true,
        llmRunsByStage,
        abortSignal: input.abortSignal,
      });
    } catch (error) {
      if (isAbortError(error) || input.abortSignal?.aborted) {
        return await buildInterruptedResult();
      }
      throw error;
    }

    if (input.abortSignal?.aborted) {
      return await buildInterruptedResult();
    }

    for (const metadata of rewriteResult.llmRuns) {
      const current = llmRunsByStage[input.stageIdentifier] ?? {
        runs: [],
        totals: { ...ZERO_LLM_USAGE },
      };
      const normalized = {
        ...metadata,
        stageIdentifier: input.stageIdentifier,
        stageIndex: input.stageIndex,
        recordIndex,
      };
      current.runs.push(normalized);
      current.totals = addLlmUsage(current.totals, normalized.usage);
      current.last = normalized;
      llmRunsByStage[input.stageIdentifier] = current;
    }

    const fatalRewriteWarning = rewriteResult.warnings.find((warning) =>
      warning.kind === "model_call_failed" &&
      (warning.fatalAuthorization || isAuthorizationFailure(warning.message))
    );
    if (fatalRewriteWarning) {
      const warningEntry = {
        stageIdentifier: input.stageIdentifier,
        stageIndex: input.stageIndex,
        recordIndex,
        turnIndex: fatalRewriteWarning.turnIndex,
        attempt: fatalRewriteWarning.attempt,
        maxAttempts: fatalRewriteWarning.maxAttempts,
        kind: fatalRewriteWarning.kind,
        message: fatalRewriteWarning.message,
        validatorName: fatalRewriteWarning.validatorName,
      };
      warnings.push(warningEntry);
      input.reporter?.onWarning(warningEntry);
      const executionError = {
        kind: "model_call_failed" as const,
        stageIdentifier: input.stageIdentifier,
        stageIndex: input.stageIndex,
        message: fatalRewriteWarning.message,
        retryable: false,
      };
      traces.push({
        stageIdentifier: `${input.stageIdentifier}[${recordIndex}]`,
        stageIndex: input.stageIndex,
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
        llmRunsByStage,
        warnings,
        infos,
        stageStatuses,
        dependencyGraph,
        failedStage: {
          stageIdentifier: input.stageIdentifier,
          stageIndex: input.stageIndex,
          error: executionError,
        },
        processedCount,
      };
    }

    const mappedRewriteWarnings = rewriteResult.warnings.map((warning) => ({
      stageIdentifier: input.stageIdentifier,
      stageIndex: input.stageIndex,
      recordIndex,
      turnIndex: warning.turnIndex,
      attempt: warning.attempt,
      maxAttempts: warning.maxAttempts,
      kind: warning.kind,
      message: warning.message,
      validatorName: warning.validatorName,
    }));
    warnings.push(...mappedRewriteWarnings);
    for (const warning of mappedRewriteWarnings) {
      input.reporter?.onWarning(warning);
    }

    const mappedInfos = rewriteResult.infos.map((info) => ({
      stageIdentifier: input.stageIdentifier,
      stageIndex: input.stageIndex,
      recordIndex,
      turnIndex: info.turnIndex,
      attempt: info.attempt,
      maxAttempts: info.maxAttempts,
      kind: info.kind,
      message: info.message,
    }));
    infos.push(...mappedInfos);
    for (const info of mappedInfos) {
      input.reporter?.onInfo(info);
    }

    const recordValidationResult = validateStageValue(
      rewriteResult.record,
      input.stage.validate,
      { skipInapplicablePaths: true },
    );
    if (
      !recordValidationResult.success &&
      (input.stage.validate?.onFailure ?? "fail") === "fail"
    ) {
      const executionError = {
        kind: "validator_mismatch" as const,
        stageIdentifier: input.stageIdentifier,
        stageIndex: input.stageIndex,
        message: `Transformed record failed stage validators: ${recordValidationResult.issues.map((issue) => issue.message).join("; ")
          }`,
        retryable: false,
      };
      traces.push({
        stageIdentifier: `${input.stageIdentifier}[${recordIndex}]`,
        stageIndex: input.stageIndex,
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
        llmRunsByStage,
        warnings,
        infos,
        stageStatuses,
        dependencyGraph,
        failedStage: {
          stageIdentifier: input.stageIdentifier,
          stageIndex: input.stageIndex,
          error: executionError,
        },
        processedCount,
      };
    }

    if (!recordValidationResult.success) {
      const valWarnings = recordValidationResult.issues.map((issue) => ({
        stageIdentifier: input.stageIdentifier,
        stageIndex: input.stageIndex,
        recordIndex,
        kind: `validator_mismatch.${issue.kind}`,
        message: issue.message,
        validatorName: issue.ruleName?.trim() || undefined,
      }));
      warnings.push(...valWarnings);
      for (const warning of valWarnings) {
        input.reporter?.onWarning(warning);
      }
    }

    traces.push({
      stageIdentifier: `${input.stageIdentifier}[${recordIndex}]`,
      stageIndex: input.stageIndex,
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

    if (input.writeArtifacts) {
      await Deno.writeTextFile(
        input.outputJsonlPath,
        `${JSON.stringify(rewriteResult.record)}\n`,
        { append: true },
      );
    }
    processedCount++;

    input.reporter?.onProgress({
      stageIdentifier: input.stageIdentifier,
      stageIndex: input.stageIndex,
      mode: "record_transform",
      current: processedCount,
      total: input.totalRecords,
      warningsSoFar: warnings.length,
    });

    if (
      input.checkpointEvery &&
      processedCount % input.checkpointEvery === 0
    ) {
      await persistCheckpoint();
    }

    if (input.abortSignal?.aborted) {
      return await buildInterruptedResult();
    }
  }

  outputsByStage[input.stageIdentifier] = {
    streamedOutputPath: input.outputJsonlPath,
    processedCount,
  };

  await persistCheckpoint();

  return {
    ok: true,
    traces,
    outputsByStage,
    llmRunsByStage,
    warnings,
    infos,
    stageStatuses,
    dependencyGraph,
    processedCount,
  };
}

function buildRunReport(
  input: {
    pipelinePath: string;
    pipelineName?: string;
    model: string;
    provider: PipelineProvider;
    endpoint?: string;
    inputPath?: string;
    inputFormat?: string;
    inputRecordCount?: number;
    outputJsonlPath: string;
    repeatCount?: number;
    resumeFrom?: number;
    completedRepeats?: number;
    processedCount?: number;
    remainingCount?: number;
    startedAt: Date;
    endedAt: Date;
    result: StageExecutionResult;
  },
): Record<string, unknown> {
  return {
    ok: input.result.ok,
    pipeline: {
      source: input.pipelinePath,
      name: input.pipelineName,
    },
    model: input.model,
    provider: input.provider,
    endpoint: input.endpoint,
    inputPath: input.inputPath,
    inputFormat: input.inputFormat,
    inputRecordCount: input.inputRecordCount,
    outputJsonlPath: input.outputJsonlPath,
    repeatCount: input.repeatCount,
    resumeFrom: input.resumeFrom,
    completedRepeats: input.completedRepeats,
    processedCount: input.processedCount,
    remainingCount: input.remainingCount,
    startedAt: input.startedAt.toISOString(),
    endedAt: input.endedAt.toISOString(),
    durationMs: input.endedAt.getTime() - startedAtMs(input.startedAt),
    result: input.result,
  };
}

function startedAtMs(date: Date): number {
  return date.getTime();
}

function roundPct(value: number): number {
  return Math.round(value * 100) / 100;
}

function resolveTraceStageKey(
  traceStageIdentifier: string,
  knownStageKeys: Set<string>,
): string {
  if (knownStageKeys.has(traceStageIdentifier)) {
    return traceStageIdentifier;
  }

  let candidate = traceStageIdentifier;
  while (/\[\d+\]$/.test(candidate)) {
    candidate = candidate.replace(/\[\d+\]$/, "");
    if (knownStageKeys.has(candidate)) {
      return candidate;
    }
  }

  return traceStageIdentifier;
}

function buildTraceSampleKey(
  trace: Pick<
    StageExecutionResult["traces"][number],
    "stageIdentifier" | "repeatIndex"
  >,
): string {
  return `${trace.repeatIndex ?? 0}::${trace.stageIdentifier}`;
}

function buildStageMeta(
  result: StageExecutionResult,
): NonNullable<StageExecutionResult["stageMeta"]> {
  const knownStageKeys = new Set<string>([
    ...Object.keys(result.stageStatuses),
    ...Object.keys(result.dependencyGraph),
    ...Object.keys(result.outputsByStage),
  ]);
  const stats = new Map<string, {
    sampleCount: number;
    successCount: number;
    failureCount: number;
    warningCount: number;
  }>();

  const ensure = (stageKey: string) => {
    const existing = stats.get(stageKey);
    if (existing) return existing;
    const created = {
      sampleCount: 0,
      successCount: 0,
      failureCount: 0,
      warningCount: 0,
    };
    stats.set(stageKey, created);
    return created;
  };

  for (const stageKey of knownStageKeys) {
    ensure(stageKey);
  }

  const finalTraceBySampleKey = new Map<
    string,
    StageExecutionResult["traces"][number]
  >();
  for (const trace of result.traces) {
    if (trace.stageStatus === "blocked" || trace.stageStatus === "skipped") {
      continue;
    }
    finalTraceBySampleKey.set(buildTraceSampleKey(trace), trace);
  }

  for (const trace of finalTraceBySampleKey.values()) {
    const stageKey = resolveTraceStageKey(
      trace.stageIdentifier,
      knownStageKeys,
    );
    const entry = ensure(stageKey);
    entry.sampleCount += 1;
    if (trace.success) {
      entry.successCount += 1;
    } else {
      entry.failureCount += 1;
    }
  }

  for (const warning of result.warnings) {
    const stageKey = knownStageKeys.has(warning.stageIdentifier)
      ? warning.stageIdentifier
      : resolveTraceStageKey(warning.stageIdentifier, knownStageKeys);
    ensure(stageKey).warningCount += 1;
  }

  return Object.fromEntries(
    [...stats.entries()].map(([stageKey, entry]) => {
      const denominator = entry.sampleCount > 0 ? entry.sampleCount : 1;
      return [
        stageKey,
        {
          ...entry,
          successRatePct: roundPct((entry.successCount / denominator) * 100),
          failureRatePct: roundPct((entry.failureCount / denominator) * 100),
          warningRatePct: roundPct((entry.warningCount / denominator) * 100),
        },
      ];
    }),
  );
}

function buildCompletionOptions(
  overrides: WorkflowRunOverrides,
  pipeline: PipelineDocument,
): CompletionSettings {
  return {
    max_tokens: overrides.completionOptions?.max_tokens ?? pipeline.maxTokens,
    temperature: overrides.completionOptions?.temperature ??
      pipeline.temperature,
    num_ctx: overrides.completionOptions?.num_ctx ?? pipeline.numCtx,
    top_p: overrides.completionOptions?.top_p ?? pipeline.topP,
    top_k: overrides.completionOptions?.top_k ?? pipeline.topK,
    min_p: overrides.completionOptions?.min_p ?? pipeline.minP,
    reasoning_mode: pipeline.reasoningMode ?? "off",
    reasoning_effort: pipeline.reasoningEffort,
  };
}

export async function executeWorkflowFile(
  input: ExecuteWorkflowFileInput,
): Promise<WorkflowRunSuccess> {
  const startedAt = new Date();
  const resolvedWorkflowPath = await resolveCanonicalWorkflowPath(
    input.pipelinePath,
  );
  const pipeline = input.pipeline ??
    await loadPipelineFromFile(input.pipelinePath);
  const allowStreaming = input.allowStreaming ?? true;
  const writeArtifacts = input.writeArtifacts ?? true;

  const globalParallelism = input.overrides.parallelism ?? 1;
  const concurrentHistoryStage = pipeline.stages.find((stage) => {
    if (!stage.includeHistory || (stage.mode ?? "batch") !== "iter") {
      return false;
    }
    return Math.min(stage.parallelism ?? 1, globalParallelism) > 1;
  });
  if (concurrentHistoryStage) {
    throw new PipelineValidationError(
      `Pipeline configuration is invalid: includeHistory requires sequential execution, but stage '${concurrentHistoryStage.id ?? concurrentHistoryStage.name ?? "iter"
      }' has effective parallelism greater than 1`,
    );
  }

  const checkpoint = input.overrides.resumePath
    ? await loadRunCheckpoint(input.overrides.resumePath)
    : undefined;
  const resolvedCheckpointWorkflowPath = checkpoint
    ? await resolveCanonicalWorkflowPath(checkpoint.pipelinePath).catch(
      (error) => {
        throw new Error(
          `Checkpoint references a missing workflow file '${checkpoint.pipelinePath}': ${error instanceof Error ? error.message : String(error)
          }`,
          { cause: error },
        );
      },
    )
    : undefined;
  if (checkpoint) {
    if (
      resolvedCheckpointWorkflowPath &&
      resolvedCheckpointWorkflowPath !== resolvedWorkflowPath
    ) {
      throw new Error(
        `Checkpoint pipelinePath '${checkpoint.pipelinePath}' does not match requested pipeline '${input.pipelinePath}'`,
      );
    }
  }

  const baseInputOffset = pipeline.input?.offset ?? 0;
  const resumeOffset = checkpoint?.nextRecordOffset ?? baseInputOffset;
  const effectiveOffset = Math.max(baseInputOffset, resumeOffset);
  const effectiveLimit = pipeline.input?.limit === undefined
    ? undefined
    : Math.max(0, baseInputOffset + pipeline.input.limit - effectiveOffset);
  const effectiveInput = pipeline.input
    ? {
      ...pipeline.input,
      offset: effectiveOffset,
      limit: effectiveLimit,
    }
    : undefined;

  const streamingCompatible = !!effectiveInput &&
    canUseStreamingRecordTransform(pipeline.stages);
  const wantsResumeOrCheckpoint = Boolean(
    input.overrides.resumePath || input.overrides.checkpointEvery,
  );
  if (wantsResumeOrCheckpoint && !streamingCompatible) {
    throw new Error(
      "--resume and --checkpoint-every are only supported for single-stage streaming-compatible record_transform workflows with pipeline.input",
    );
  }

  const shouldUseStreamingPath = allowStreaming &&
    streamingCompatible &&
    (effectiveInput?.readMode === "stream" || wantsResumeOrCheckpoint);

  const repeatCount = pipeline.repeat ?? 1;
  if (shouldUseStreamingPath && repeatCount > 1) {
    throw new Error(
      "pipeline.repeat > 1 is not supported for streaming workflows",
    );
  }

  const hasOverrideRecords = input.pipelineInputRecordsOverride !== undefined;
  const loadedInput = shouldUseStreamingPath || hasOverrideRecords
    ? undefined
    : effectiveInput
      ? await loadInputDataset(effectiveInput)
      : undefined;
  const streamingInputRecordCount = shouldUseStreamingPath && effectiveInput
    ? await countInputDatasetRecords(effectiveInput)
    : undefined;
  const effectiveInputRecords = input.pipelineInputRecordsOverride ??
    loadedInput?.records;

  const model = input.overrides.model ?? pipeline.model ??
    Deno.env.get("DATAGEN_MODEL") ??
    Deno.env.get("OLLAMA_MODEL");
  if (!model) {
    throw new Error(
      "Model is required. Set pipeline.model, pass --model, or set DATAGEN_MODEL (or OLLAMA_MODEL).",
    );
  }

  const provider = resolveProvider(input.overrides.provider, pipeline.provider);
  const endpoint = resolveEndpoint(
    provider,
    input.overrides.endpoint,
    pipeline.endpoint,
  );
  const apiKey = resolveApiKey(input.overrides, pipeline.apiKeyEnv);
  const httpReferer = resolvePreferredValue(
    input.overrides.httpReferer,
    pipeline.httpReferer,
    ["DATAGEN_HTTP_REFERER"],
  );
  const xTitle = resolvePreferredValue(
    input.overrides.xTitle,
    pipeline.xTitle,
    ["DATAGEN_X_TITLE"],
  );
  const outputDir = input.overrides.outputDir ?? pipeline.outputDir ??
    "./output";
  const taskName = resolveTaskName(pipeline.name, input.pipelinePath);
  if (writeArtifacts) {
    await Deno.mkdir(outputDir, { recursive: true });
  }
  const outputJsonlPath = resolveArtifactPath(
    outputDir,
    `${taskName}.jsonl`,
  );
  const reportPath = input.overrides.outputPath ??
    resolveArtifactPath(outputDir, `${taskName}.report.json`);
  const checkpointPath = input.overrides.resumePath ??
    resolveArtifactPath(outputDir, `${taskName}.checkpoint.json`);

  if (
    checkpoint?.outputJsonlPath &&
    normalizeComparablePath(checkpoint.outputJsonlPath) !==
    normalizeComparablePath(outputJsonlPath)
  ) {
    throw new Error(
      `Checkpoint outputJsonlPath '${checkpoint.outputJsonlPath}' does not match current output path '${outputJsonlPath}'`,
    );
  }
  const currentStageIdentifier = stageIdentifier(pipeline.stages[0], 0);
  if (checkpoint?.stageIdentifier !== undefined) {
    if (checkpoint.stageIdentifier !== currentStageIdentifier) {
      throw new Error(
        `Checkpoint stageIdentifier '${checkpoint.stageIdentifier}' does not match current streaming stage '${currentStageIdentifier}'`,
      );
    }
    if (
      checkpoint.inputPath && effectiveInput?.path &&
      normalizeComparablePath(checkpoint.inputPath) !==
      normalizeComparablePath(effectiveInput.path)
    ) {
      throw new Error(
        `Checkpoint inputPath '${checkpoint.inputPath}' does not match current input path '${effectiveInput.path}'`,
      );
    }
    if (writeArtifacts && shouldUseStreamingPath) {
      await reconcileOutputJsonlToRecordCount(
        outputJsonlPath,
        Math.max(0, checkpoint.nextRecordOffset - baseInputOffset),
      );
    }
  }

  const debugHooks: LlmExecutionHooks = {
    ...(input.showThoughts
      ? {
        onThoughts: (thoughts: string) => input.reporter?.onThoughts(thoughts),
      }
      : {}),
    onMetadataWarning: (message) =>
      input.reporter?.onWarning({
        stageIdentifier: "llm",
        stageIndex: -1,
        kind: "llm_metadata_omitted",
        message,
      }),
  };

  const delegation = input.delegation ?? {
    depth: 0,
    maxDepth: 3,
    ancestryWorkflowPaths: [resolvedWorkflowPath],
  };

  const llmExecutor = new VibesLlmExecutor(debugHooks);
  const modelConfig: LlmModelConfig = {
    provider,
    endpoint,
    model,
    apiKey,
    httpReferer,
    xTitle,
  };
  const completionOptions = buildCompletionOptions(input.overrides, pipeline);

  const buildEngine = () =>
    new StageExecutionEngine({
      model,
      modelConfig,
      llmExecutor,
      workflowPath: resolvedWorkflowPath,
      luaRuntimeDefaults: pipeline.luaRuntime,
      resolveStageModel: (stage) => ({
        ...modelConfig,
        model: stage.model?.trim() || modelConfig.model,
      }),
      structuredOutputMode: pipeline.structuredOutputMode,
      globalParallelism: input.overrides.parallelism,
      completionOptions,
      progress: {
        onProgress: (event) => input.reporter?.onProgress(event),
        onWarning: (warning) => input.reporter?.onWarning(warning),
        onInfo: (info) => input.reporter?.onInfo(info),
      },
      runDelegatedWorkflow: async (request) => {
        const baseDir = dirname(resolvedWorkflowPath);
        const joinedPath = isAbsolute(request.delegate.workflowPath)
          ? request.delegate.workflowPath
          : resolve(baseDir, request.delegate.workflowPath);
        const resolvedChildPath = await Deno.realPath(joinedPath);
        if (delegation.ancestryWorkflowPaths.includes(resolvedChildPath)) {
          throw new Error(
            `Delegation cycle detected for workflow '${resolvedChildPath}'`,
          );
        }
        if (delegation.depth + 1 > delegation.maxDepth) {
          throw new Error(
            `Delegation max depth ${delegation.maxDepth} exceeded at '${resolvedChildPath}'`,
          );
        }

        const inheritMode = request.delegate.inheritParentCli ?? "none";
        const childOverrides: WorkflowRunOverrides = (() => {
          if (inheritMode === "all") {
            return {
              ...input.overrides,
              outputPath: undefined,
              outputDir: undefined,
              resumePath: undefined,
              checkpointEvery: undefined,
            };
          }
          if (inheritMode === "completion") {
            return {
              completionOptions: input.overrides.completionOptions,
              parallelism: input.overrides.parallelism,
            };
          }
          return {};
        })();

        const childRun = await executeWorkflowFile({
          pipelinePath: resolvedChildPath,
          overrides: childOverrides,
          initialContext: (request.delegate.inputAs ?? "initial_context") ===
            "initial_context"
            ? request.mappedInput
            : undefined,
          pipelineInputRecordsOverride:
            (request.delegate.inputAs ?? "initial_context") === "pipeline_input"
              ? request.mappedInput as unknown[]
              : undefined,
          reporter: undefined,
          showThoughts: false,
          allowStreaming: false,
          writeArtifacts: false,
          abortSignal: request.abortSignal ?? input.abortSignal,
          delegation: {
            depth: delegation.depth + 1,
            maxDepth: delegation.maxDepth,
            ancestryWorkflowPaths: [
              ...delegation.ancestryWorkflowPaths,
              resolvedChildPath,
            ],
          },
        });

        const delegatedResult: DelegatedWorkflowResult = {
          ok: childRun.result.ok,
          workflowPath: request.delegate.workflowPath,
          resolvedWorkflowPath: resolvedChildPath,
          durationMs: childRun.durationMs,
          model: childRun.model,
          provider: childRun.provider,
          endpoint: childRun.endpoint,
          result: childRun.result,
          finalStageKey: childRun.finalStageKey,
        };
        return delegatedResult;
      },
    });

  const inputRecordCountForReport = shouldUseStreamingPath
    ? streamingInputRecordCount
    : effectiveInputRecords?.length;

  input.reporter?.startRun({
    pipelineName: pipeline.name,
    pipelinePath: input.pipelinePath,
    model,
    provider,
    endpoint,
    inputPath: effectiveInput?.path,
    inputRecordCount: inputRecordCountForReport,
    outputJsonlPath,
    stageCount: pipeline.stages.length,
    firstStageMode: pipeline.stages[0]?.mode ?? "batch",
  });

  const buildInterruptedResult = (
    stage: StageInput,
    stageIndex: number,
    repeatIndex?: number,
    traces: StageExecutionResult["traces"] = [],
    outputsByStage: StageExecutionResult["outputsByStage"] = {},
    warnings: StageExecutionResult["warnings"] = [],
    infos: NonNullable<StageExecutionResult["infos"]> = [],
    stageStatuses?: StageExecutionResult["stageStatuses"],
    dependencyGraph?: StageExecutionResult["dependencyGraph"],
    llmRunsByStage: LlmRunsByStage = {},
  ): StageExecutionResult => {
    const interruptedStageIdentifier = stageIdentifier(stage, stageIndex);
    const executionError = {
      kind: "interrupted" as const,
      stageIdentifier: interruptedStageIdentifier,
      stageIndex,
      message: "Workflow interrupted by user",
      retryable: false,
    };
    return {
      ok: false,
      traces: [
        ...traces,
        {
          ...(repeatIndex !== undefined ? { repeatIndex } : {}),
          stageIdentifier: interruptedStageIdentifier,
          stageIndex,
          stageStatus: "executed",
          promptSnapshot: "",
          inputContextSnapshot: {
            initialContext: input.initialContext,
            priorStageOutputs: [],
          },
          error: executionError,
          success: false,
        },
      ],
      outputsByStage,
      llmRunsByStage,
      warnings,
      infos,
      stageStatuses: stageStatuses ?? {
        [interruptedStageIdentifier]: "executed",
      },
      dependencyGraph: dependencyGraph ?? {
        [interruptedStageIdentifier]: [],
      },
      failedStage: {
        ...(repeatIndex !== undefined ? { repeatIndex } : {}),
        stageIdentifier: interruptedStageIdentifier,
        stageIndex,
        error: executionError,
      },
    };
  };

  const result = input.abortSignal?.aborted
    ? buildInterruptedResult(
      pipeline.stages[0],
      0,
      repeatCount > 1 ? 1 : undefined,
    )
    : shouldUseStreamingPath
      ? await runStreamingRecordTransform({
        pipeline,
        stage: pipeline.stages[0],
        stageIdentifier: currentStageIdentifier,
        stageIndex: 0,
        inputRecords: streamInputDataset(effectiveInput!),
        llmExecutor,
        modelConfig: {
          ...modelConfig,
          model: pipeline.stages[0].model?.trim() || modelConfig.model,
        },
        initialContext: input.initialContext,
        initialLlmRunsByStage: checkpoint?.llmRunsByStage,
        completionOptions,
        reporter: input.reporter,
        outputJsonlPath,
        appendOutput: Boolean(input.overrides.resumePath),
        checkpointPath: wantsResumeOrCheckpoint ? checkpointPath : undefined,
        checkpointEvery: input.overrides.checkpointEvery,
        checkpointBaseOffset: effectiveInput?.offset ?? 0,
        pipelinePath: input.pipelinePath,
        resolvedPipelinePath: resolvedWorkflowPath,
        inputPath: effectiveInput?.path,
        writeArtifacts,
        totalRecords: streamingInputRecordCount,
        abortSignal: input.abortSignal,
      })
      : await (async () => {
        if (repeatCount <= 1) {
          return await buildEngine().executeStages(
            pipeline.stages,
            input.initialContext,
            effectiveInputRecords,
            input.abortSignal,
          );
        }

        const aggregatedOutputsByStage: Record<string, unknown[]> = {};
        const aggregatedWarnings: StageExecutionResult["warnings"] = [];
        const aggregatedInfos: NonNullable<StageExecutionResult["infos"]> = [];
        const aggregatedTraces: StageExecutionResult["traces"] = [];
        const aggregatedLlmRunsByStage: LlmRunsByStage = {};
        let lastIterationResult: StageExecutionResult | undefined;

        for (let repeatIndex = 0; repeatIndex < repeatCount; repeatIndex++) {
          if (input.abortSignal?.aborted) {
            return buildInterruptedResult(
              pipeline.stages[0],
              0,
              repeatIndex + 1,
              aggregatedTraces,
              aggregatedOutputsByStage,
              aggregatedWarnings,
              aggregatedInfos,
              lastIterationResult?.stageStatuses,
              lastIterationResult?.dependencyGraph,
              aggregatedLlmRunsByStage,
            );
          }

          const iterationEngine = buildEngine();
          const iterationResult = await iterationEngine.executeStages(
            pipeline.stages,
            input.initialContext,
            effectiveInputRecords,
            input.abortSignal,
          );

          aggregatedTraces.push(
            ...iterationResult.traces.map((trace) => ({
              ...trace,
              repeatIndex: repeatIndex + 1,
            })),
          );
          aggregatedWarnings.push(
            ...iterationResult.warnings.map((warning) => ({
              ...warning,
              repeatIndex: repeatIndex + 1,
            })),
          );
          aggregatedInfos.push(
            ...(iterationResult.infos ?? []).map((info) => ({
              ...info,
              repeatIndex: repeatIndex + 1,
            })),
          );

          for (
            const [stageKey, stageOutput] of Object.entries(
              iterationResult.outputsByStage,
            )
          ) {
            (aggregatedOutputsByStage[stageKey] ??= []).push(stageOutput);
          }
          for (
            const [stageKey, stageRuns] of Object.entries(
              iterationResult.llmRunsByStage ?? {},
            )
          ) {
            const aggregated = aggregatedLlmRunsByStage[stageKey] ?? {
              runs: [],
              totals: { ...ZERO_LLM_USAGE },
            };
            aggregated.runs.push(...stageRuns.runs);
            aggregated.totals = addLlmUsage(aggregated.totals, stageRuns.totals);
            aggregated.last = stageRuns.last;
            aggregatedLlmRunsByStage[stageKey] = aggregated;
          }

          lastIterationResult = iterationResult;
          if (!iterationResult.ok) {
            return {
              ok: false,
              traces: aggregatedTraces,
              outputsByStage: aggregatedOutputsByStage,
              llmRunsByStage: aggregatedLlmRunsByStage,
              warnings: aggregatedWarnings,
              infos: aggregatedInfos,
              stageStatuses: iterationResult.stageStatuses,
              dependencyGraph: iterationResult.dependencyGraph,
              failedStage: iterationResult.failedStage
                ? {
                  ...iterationResult.failedStage,
                  repeatIndex: repeatIndex + 1,
                }
                : undefined,
            } satisfies StageExecutionResult;
          }
        }

        return {
          ok: true,
          traces: aggregatedTraces,
          outputsByStage: aggregatedOutputsByStage,
          llmRunsByStage: aggregatedLlmRunsByStage,
          warnings: aggregatedWarnings,
          infos: aggregatedInfos,
          stageStatuses: lastIterationResult?.stageStatuses ?? {},
          dependencyGraph: lastIterationResult?.dependencyGraph ?? {},
        } satisfies StageExecutionResult;
      })();
  const endedAt = new Date();
  result.stageMeta = buildStageMeta(result);

  const lastStage = pipeline.stages[pipeline.stages.length - 1];
  const lastStageKey = stageIdentifier(
    lastStage,
    pipeline.stages.length - 1,
  );

  if (result.ok && !shouldUseStreamingPath && writeArtifacts) {
    const finalOutput = result.outputsByStage[lastStageKey];
    if (repeatCount > 1 && Array.isArray(finalOutput)) {
      const lines = finalOutput
        .map((repeatOutput) => toJsonl(repeatOutput))
        .filter((chunk) => chunk.length > 0);
      await Deno.writeTextFile(
        outputJsonlPath,
        lines.length > 0 ? `${lines.join("\n")}\n` : "",
      );
    } else {
      const serialized = toJsonl(finalOutput);
      await Deno.writeTextFile(
        outputJsonlPath,
        serialized.length > 0 ? `${serialized}\n` : "",
      );
    }
  }

  const streamedProcessedCount = shouldUseStreamingPath
    ? (result as StageExecutionResult & { processedCount?: number })
      .processedCount
    : undefined;

  const report = buildRunReport({
    pipelinePath: input.pipelinePath,
    pipelineName: pipeline.name,
    model,
    provider,
    endpoint,
    inputPath: effectiveInput?.path,
    inputFormat: loadedInput?.format,
    inputRecordCount: inputRecordCountForReport,
    outputJsonlPath,
    repeatCount,
    resumeFrom: shouldUseStreamingPath ? effectiveInput?.offset : undefined,
    completedRepeats: shouldUseStreamingPath
      ? undefined
      : result.ok
        ? repeatCount
        : result.failedStage?.repeatIndex
          ? result.failedStage.repeatIndex - 1
          : 0,
    processedCount: shouldUseStreamingPath
      ? streamedProcessedCount
      : effectiveInputRecords?.length,
    remainingCount:
      shouldUseStreamingPath && streamingInputRecordCount !== undefined
        ? Math.max(
          0,
          streamingInputRecordCount - (streamedProcessedCount ?? 0),
        )
        : undefined,
    startedAt,
    endedAt,
    result,
  });

  const reportJson = stringifyJson(report);
  if (writeArtifacts) {
    await ensureParentDir(reportPath);
    await Deno.writeTextFile(reportPath, reportJson);
  }

  return {
    ok: true,
    report,
    reportJson,
    reportPath,
    outputJsonlPath,
    result,
    warnings: result.warnings,
    durationMs: endedAt.getTime() - startedAt.getTime(),
    pipelineName: pipeline.name,
    resolvedWorkflowPath,
    model,
    provider,
    endpoint,
    finalStageKey: lastStageKey,
  };
}
